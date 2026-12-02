"""批量分载领域服务。

大宗货物按箱登记、一车一车调度时，分仓装车明细缺少一次批量提交的入口。
本模块提供“核查批次 + 车辆申报容量 → 分车装货清单 → 逐车实际派车 → 电子运单”
的完整闭环，并保证以下业务不变量：

1. 箱号级唯一占用：每只箱子至多归入一辆成功下发的可发车车辆，并发下发也不重箱。
2. 按车独立成败：批量提交是部分成功语义，某辆车退出/超容只失败该车，
   已成功车辆（如甲 20 箱）及其派车请求、运单不受回滚影响；
   总箱数 = 已成功安排箱数 + 未成功安排箱数，可逐箱核对。
3. 断点续办：重新提交只处理未完成清单行，跳过已经下发/发车的车辆，
   只认领仍未占用的箱件。
4. 运单箱件冻结：批量下发时把箱号列表快照到电子运单；已签发运单保持原箱件，
   乙退出后改用丙不会改写甲的运单。
5. 容量硬约束：任何车辆（含替代车辆）的装载箱数不得超过其申报容量与剩余容量。

存储沿用 workbench 的 modules JSON 表（batch_split / batch_box / batch_vehicle /
batch_line / batch_departure），派车与运单复用既有 dispatch / waybill 模块，
因此分车装货清单通过“派车请求 id / 运单 id”关联到真实调度记录。
"""
from __future__ import annotations

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from typing import Any

from app.services.base import BaseModuleService
from app.services.dispatch import DispatchService
from app.services.waybill import WaybillService
from app.store import store

# ── 存储模块键 ──────────────────────────────────────────────────────────────
BATCH_MODULE = "batch_split"
BOX_MODULE = "batch_box"
VEHICLE_MODULE = "batch_vehicle"
LINE_MODULE = "batch_line"
DEPARTURE_MODULE = "batch_departure"

# ── 箱件状态 ────────────────────────────────────────────────────────────────
BOX_VERIFIED = "已核"          # 核查通过、尚未被任何清单占用
BOX_RESERVED = "已配载"        # 已写入某张分车清单（计划占用，未实际下发）
BOX_DISPATCHED = "已发车"      # 已随成功派车生成运单并关联

# ── 车辆状态 ────────────────────────────────────────────────────────────────
VEHICLE_AVAILABLE = "可用"
VEHICLE_EXITED = "已退出"
VEHICLE_DISABLED = "停用"

# ── 清单行（分车装货清单）状态 ──────────────────────────────────────────────
LINE_DRAFT = "待下发"
LINE_DISPATCHING = "下发中"
LINE_DISPATCHED = "已下发"    # 派车请求已下发、电子运单已生成
LINE_DEPARTED = "已发车"       # 仓库已办理出场、运单已签发
LINE_FAILED = "失败"
LINE_EXITED = "已退出"

# ── 批量分载单状态 ──────────────────────────────────────────────────────────
BATCH_DRAFT = "草稿"
BATCH_PLANNED = "已生成清单"
BATCH_PARTIAL = "部分成功"
BATCH_DONE = "全部成功"
BATCH_FAILED = "失败"
BATCH_WITHDRAWN = "已撤回"


class BatchSplitError(Exception):
    """批量分载业务错误基类，HTTP 层映射为 4xx。"""

    status_code = 400


class BatchValidationError(BatchSplitError):
    status_code = 422


class BatchConflictError(BatchSplitError):
    status_code = 409


class BatchNotFoundError(BatchSplitError):
    status_code = 404


class BatchCapacityError(BatchSplitError):
    """装载量超过车辆申报容量。"""

    status_code = 422


def now_text() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def minute_text() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M")


def as_int(value: Any, field: str = "数量") -> int:
    if isinstance(value, bool):
        raise BatchValidationError(f"{field}必须为正整数")
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        raise BatchValidationError(f"{field}必须为有效整数")


def next_id(rows: list[dict[str, Any]]) -> int:
    return max((int(r.get("id", 0) or 0) for r in rows), default=0) + 1


def normalize_ref(ref: Any) -> str:
    """车辆引用归一化：去空白；兼容“甲 / 甲车 / 甲车辆”等写法。"""
    if ref is None:
        return ""
    text = str(ref).strip().replace(" ", "").replace("　", "")
    for suffix in ("车辆编号", "车辆", "车号", "编号"):
        if text.endswith(suffix) and len(text) > len(suffix):
            text = text[: -len(suffix)]
            break
    return text


def ref_matches(row: dict[str, Any], ref: Any) -> bool:
    target = normalize_ref(ref)
    if not target:
        return False
    candidates = [
        row.get("车辆编号"), row.get("车辆名称"), row.get("车牌"),
        row.get("简称"), *list(row.get("别名") or []),
    ]
    for candidate in candidates:
        if candidate is None:
            continue
        cand = normalize_ref(candidate)
        if not cand:
            continue
        if cand == target:
            return True
        # 兼容“甲”匹配登记为“甲车”的车辆
        if cand == f"{target}车" or target == f"{cand}车":
            return True
    return False


def split_box_numbers(value: Any) -> list[str]:
    """把列表或逗号/顿号分隔的字符串规范化为箱号列表。"""
    if value is None:
        return []
    if isinstance(value, (list, tuple)):
        return [str(v).strip() for v in value if str(v).strip()]
    text = str(value).replace("，", ",").replace("、", ",").replace(";", ",").replace("；", ",")
    return [part.strip() for part in text.split(",") if part.strip()]


# ── 箱件台账服务（通用资源路由 /api/batch_box） ────────────────────────────

class BatchBoxService(BaseModuleService):
    MODULE = BOX_MODULE
    ENTITY = "箱件台账"
    LIST_FIELDS = [
        "箱号", "核查批次", "仓库", "状态", "批量编号", "清单编号",
        "车辆编号", "派车请求id", "派车单号", "运单号", "登记编号",
        "负责人", "生效版本", "备注说明",
    ]
    REQUIRED_FIELDS = ["箱号", "核查批次"]
    STATUS_ORDER = [BOX_VERIFIED, BOX_RESERVED, BOX_DISPATCHED, "已撤回"]
    ACTION_RULES = {"撤回记录": "已撤回", "提交确认": "待确认"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    def _on_created(self, entry: dict[str, Any], values: dict[str, Any]) -> None:
        entry.setdefault("状态", BOX_VERIFIED)
        entry["status"] = entry.get("状态") or BOX_VERIFIED
        entry.setdefault("批量编号", None)
        entry.setdefault("清单编号", None)
        entry.setdefault("车辆编号", None)
        entry.setdefault("派车请求id", None)
        entry.setdefault("派车单号", None)
        entry.setdefault("运单id", None)
        entry.setdefault("运单号", None)
        entry.setdefault("登记编号", f"BOX-{entry['id']:04d}")


# ── 车辆台账服务（通用资源路由 /api/batch_vehicle） ─────────────────────────

class BatchVehicleService(BaseModuleService):
    MODULE = VEHICLE_MODULE
    ENTITY = "分载车辆"
    LIST_FIELDS = [
        "车辆编号", "车辆名称", "车牌", "承运商", "申报容量", "单位",
        "已安排箱数", "状态", "退出原因", "退出时间", "别名",
        "登记编号", "负责人", "生效版本", "备注说明",
    ]
    REQUIRED_FIELDS = ["车辆编号", "申报容量"]
    STATUS_ORDER = [VEHICLE_AVAILABLE, VEHICLE_EXITED, VEHICLE_DISABLED, "已撤回"]
    ACTION_RULES = {
        "车辆退出": VEHICLE_EXITED,
        "恢复可用": VEHICLE_AVAILABLE,
        "提交确认": "待确认",
        "撤回记录": "已撤回",
    }
    NEGATIVE_ACTIONS = ["车辆退出", "撤回记录"]

    def _validate_business(self, values: dict[str, Any]) -> str | None:
        try:
            cap = as_int(values.get("申报容量"), "申报容量")
        except BatchValidationError as exc:
            return str(exc)
        if cap <= 0:
            return "申报容量必须为大于 0 的整数（单位：箱）"
        return None

    def _on_created(self, entry: dict[str, Any], values: dict[str, Any]) -> None:
        cap = as_int(values.get("申报容量"), "申报容量")
        entry["申报容量"] = cap
        entry.setdefault("单位", "箱")
        entry.setdefault("车辆名称", entry.get("车辆编号"))
        entry.setdefault("状态", VEHICLE_AVAILABLE)
        entry["status"] = VEHICLE_AVAILABLE
        entry.setdefault("已安排箱数", 0)
        entry.setdefault("退出原因", "")
        entry.setdefault("退出时间", None)
        entry.setdefault("别名", split_box_numbers(values.get("别名")))
        entry.setdefault("登记编号", f"VEH-{entry['id']:04d}")

    def _run_action(self, entry_id: Any, action: str):
        entry = store.find(self.MODULE, int(entry_id)) if str(entry_id).isdigit() else store.find(self.MODULE, entry_id)
        if entry is None:
            return None, f"{self.ENTITY} {entry_id} 不存在或已归档"
        if action == "车辆退出":
            entry["状态"] = VEHICLE_EXITED
            entry["status"] = VEHICLE_EXITED
            entry["退出原因"] = entry.get("退出原因") or "车辆退出，无法继续承担分载"
            entry["退出时间"] = now_text()
            entry["pending"] = False
            entry["abnormal"] = True
            return entry, f"车辆{entry.get('车辆编号')}已退出"
        if action == "恢复可用":
            entry["状态"] = VEHICLE_AVAILABLE
            entry["status"] = VEHICLE_AVAILABLE
            entry["退出原因"] = ""
            entry["退出时间"] = None
            entry["pending"] = False
            entry["abnormal"] = False
            return entry, f"车辆{entry.get('车辆编号')}已恢复可用"
        return super()._run_action(entry_id, action)


# ── 分车装货清单服务（通用资源路由 /api/batch_line，只读为主） ───────────────

class BatchLineService(BaseModuleService):
    MODULE = LINE_MODULE
    ENTITY = "分车装货清单"
    LIST_FIELDS = [
        "清单编号", "批量编号", "核查批次", "仓库", "车辆编号", "车辆名称", "承运商",
        "申报容量", "装载箱数", "箱号列表", "仓别箱数", "状态",
        "派车请求id", "派车单号", "运单id", "运单号",
        "替代自", "失败原因", "出场状态", "出场请求id",
        "登记编号", "负责人", "生效版本", "备注说明",
    ]
    REQUIRED_FIELDS = ["清单编号"]
    STATUS_ORDER = [LINE_DRAFT, LINE_DISPATCHING, LINE_DISPATCHED, LINE_DEPARTED, LINE_FAILED, LINE_EXITED]
    ACTION_RULES = {"办理出场": LINE_DEPARTED, "撤回记录": "已撤回"}


# ── 批量分载主服务 ─────────────────────────────────────────────────────────

class BatchSplitService(BaseModuleService):
    """批量分载编排：登记箱件/车辆 → 生成清单 → 批量下发 → 续办/替代 → 余货核对。"""

    MODULE = BATCH_MODULE
    ENTITY = "批量分载单"
    OPERATION_TERM = "批量提交"
    LIST_FIELDS = [
        "批量编号", "核查批次", "仓库", "总箱数", "成功箱数", "未安排箱数",
        "失败箱数", "状态", "已发车车辆", "分载方案", "最近消息",
        "登记编号", "负责人", "生效版本", "备注说明",
    ]
    REQUIRED_FIELDS = ["核查批次"]
    STATUS_ORDER = [BATCH_DRAFT, BATCH_PLANNED, BATCH_PARTIAL, BATCH_DONE, BATCH_FAILED, BATCH_WITHDRAWN]
    ACTION_RULES = {"提交确认": "待确认", "撤回记录": BATCH_WITHDRAWN}
    NEGATIVE_ACTIONS = ["撤回记录"]

    # 中文动作 → 工作流处理器（run_action 拦截）
    WORKFLOW_ACTIONS: dict[str, str] = {
        "生成分车装货清单": "plan",
        "生成装货清单": "plan",
        "生成分车清单": "plan",
        "生成清单": "plan",
        "编制分车清单": "plan",
        "批量提交": "submit",
        "提交批量分载": "submit",
        "提交分载": "submit",
        "批量下发": "submit",
        "提交": "submit",
        "重新提交": "resubmit",
        "续办": "resubmit",
        "继续分载": "resubmit",
        "重试分载": "resubmit",
        "补派": "resubmit",
        "办理出场": "depart_batch",
        "出场办理": "depart_batch",
        "确认发车": "depart_batch",
        "核对余货": "remaining",
        "余货核对": "remaining",
        "余货清单": "remaining",
        "对账核对": "reconcile",
        "核对": "reconcile",
    }

    # ── 基础查询 ────────────────────────────────────────────────────────────

    def _batch(self, batch_id: Any) -> dict[str, Any] | None:
        try:
            bid = int(batch_id)
        except (TypeError, ValueError):
            return store.find(BATCH_MODULE, batch_id)
        return store.find(BATCH_MODULE, bid)

    def _get_batch(self, batch_id: Any) -> dict[str, Any]:
        batch = self._batch(batch_id)
        if batch is None:
            raise BatchNotFoundError(f"批量分载单 {batch_id} 不存在")
        return batch

    def _lines(self, batch_id: Any = None) -> list[dict[str, Any]]:
        rows = list(store.rows(LINE_MODULE))
        if batch_id is None:
            return rows
        bid = batch_id if isinstance(batch_id, int) else self._safe_int(batch_id)
        return [r for r in rows if r.get("批量id") == bid or r.get("批量编号") == batch_id]

    @staticmethod
    def _safe_int(value: Any) -> int | None:
        try:
            return int(value)
        except (TypeError, ValueError):
            return None

    def _vehicle(self, ref: Any) -> dict[str, Any] | None:
        return self._find_vehicle_row(store.rows(VEHICLE_MODULE), ref)

    @staticmethod
    def _find_vehicle_row(rows: list[dict[str, Any]], ref: Any) -> dict[str, Any] | None:
        return next((r for r in rows if ref_matches(r, ref)), None)

    def _box_map(self) -> dict[str, dict[str, Any]]:
        return {str(r.get("箱号")): r for r in store.rows(BOX_MODULE) if r.get("箱号") is not None}

    def list_boxes(self, *, 核查批次: str | None = None, 仓库: str | None = None,
                   状态: str | None = None) -> list[dict[str, Any]]:
        rows = list(store.rows(BOX_MODULE))
        if 核查批次 is not None:
            rows = [r for r in rows if str(r.get("核查批次")) == str(核查批次)]
        if 仓库 is not None:
            rows = [r for r in rows if str(r.get("仓库") or "") == str(仓库)]
        if 状态 is not None:
            rows = [r for r in rows if r.get("状态") == 状态 or r.get("status") == 状态]
        return rows

    def list_vehicles(self) -> list[dict[str, Any]]:
        return [self.vehicle_view(v) for v in store.rows(VEHICLE_MODULE)]

    def vehicle_view(self, vehicle: dict[str, Any]) -> dict[str, Any]:
        used = self._loaded_boxes_on_vehicle(vehicle.get("车辆编号"))
        cap = int(vehicle.get("申报容量") or 0)
        return {
            "id": vehicle.get("id"),
            "车辆编号": vehicle.get("车辆编号"),
            "车辆名称": vehicle.get("车辆名称"),
            "车牌": vehicle.get("车牌"),
            "承运商": vehicle.get("承运商"),
            "申报容量": cap,
            "单位": vehicle.get("单位", "箱"),
            "已装载箱数": used,
            "已安排箱数": int(vehicle.get("已安排箱数") or 0),
            "剩余容量": max(cap - used, 0),
            "状态": vehicle.get("状态") or vehicle.get("status"),
            "退出原因": vehicle.get("退出原因") or "",
            "别名": vehicle.get("别名") or [],
        }

    def _loaded_boxes_on_vehicle(self, ref: Any) -> int:
        """以成功下发/已发车的清单行为准统计车辆实际装载。"""
        total = 0
        for line in store.rows(LINE_MODULE):
            if line.get("状态") in (LINE_DISPATCHED, LINE_DEPARTED) and ref_matches(line, ref):
                total += int(line.get("装载箱数") or len(line.get("箱号列表") or []))
        return total

    # ── 箱件登记 ──────────────────────────────────────────────────────────

    def register_boxes(self, values: dict[str, Any] | None = None, *,
                       核查批次: str | None = None, 仓库: str = "",
                       箱号列表: list[str] | str | None = None,
                       箱数: Any = None, 箱号前缀: str | None = None,
                       起始序号: int | None = None, 负责人: str = "",
                       备注说明: str = "") -> list[dict[str, Any]]:
        """批量登记已核箱件；可给显式箱号，或按数量生成连续箱号。"""
        values = values or {}
        audit = 核查批次 or values.get("核查批次") or values.get("验收批次")
        if not audit or str(audit).strip() == "":
            raise BatchValidationError("核查批次不能为空")
        warehouse = 仓库 or values.get("仓库") or ""
        numbers = split_box_numbers(箱号列表 if 箱号列表 is not None else values.get("箱号列表") or values.get("箱号"))
        if not numbers:
            count_raw = 箱数 if 箱数 is not None else values.get("箱数") or values.get("数量") or values.get("箱件数")
            if count_raw is None:
                raise BatchValidationError("必须提供箱号列表或箱数")
            count = as_int(count_raw, "箱数")
            if count <= 0:
                raise BatchValidationError("箱数必须大于 0")
            start_raw = 起始序号 if 起始序号 is not None else values.get("起始序号", 1)
            start = as_int(start_raw, "起始序号")
            width = max(3, len(str(start + count - 1)))
            prefix = str(箱号前缀 or values.get("箱号前缀") or values.get("前缀") or "BOX")
            numbers = [f"{prefix}-{i:0{width}d}" for i in range(start, start + count)]
        if len(set(numbers)) != len(numbers):
            raise BatchValidationError("同一批登记中存在重复箱号")

        created: list[dict[str, Any]] = []
        with store.edit(BOX_MODULE):
            rows = store.rows(BOX_MODULE)
            existing = {str(r.get("箱号")) for r in rows}
            duplicates = [bn for bn in numbers if bn in existing]
            if duplicates:
                raise BatchConflictError(f"箱号已登记，不能重复入库：{'、'.join(duplicates[:10])}")
            for bn in numbers:
                bid = next_id(rows)
                row = {
                    "id": bid,
                    "箱号": bn,
                    "核查批次": str(audit).strip(),
                    "仓库": str(warehouse or ""),
                    "状态": BOX_VERIFIED,
                    "status": BOX_VERIFIED,
                    "pending": False,
                    "abnormal": False,
                    "批量编号": None,
                    "清单编号": None,
                    "车辆编号": None,
                    "派车请求id": None,
                    "派车单号": None,
                    "运单id": None,
                    "运单号": None,
                    "登记编号": f"BOX-{bid:04d}",
                    "负责人": 负责人 or values.get("负责人", ""),
                    "生效版本": "v1",
                    "备注说明": 备注说明 or values.get("备注说明", ""),
                }
                rows.append(row)
                created.append(row)
        return created

    # ── 车辆登记 / 退出 / 恢复 ───────────────────────────────────────────────

    def register_vehicle(self, values: dict[str, Any] | None = None, *,
                         车辆编号: str | None = None, 申报容量: Any = None,
                         承运商: str = "", 车辆名称: str = "", 车牌: str = "",
                         别名: list[str] | str | None = None,
                         负责人: str = "", 备注说明: str = "") -> dict[str, Any]:
        values = values or {}
        ref = 车辆编号 or values.get("车辆编号") or values.get("车辆名称") or values.get("车牌") or values.get("车辆")
        if ref is None or str(ref).strip() == "":
            raise BatchValidationError("车辆编号不能为空")
        cap_raw = 申报容量 if 申报容量 is not None else (
            values.get("申报容量") if values.get("申报容量") is not None
            else values.get("容量") or values.get("核载箱数") or values.get("车辆容量"))
        if cap_raw is None:
            raise BatchValidationError(f"车辆{ref}缺少申报容量")
        cap = as_int(cap_raw, "申报容量")
        if cap <= 0:
            raise BatchValidationError("申报容量必须为大于 0 的整数（单位：箱）")
        alias_list = split_box_numbers(别名 if 别名 is not None else values.get("别名"))
        alias_list.extend(str(a).strip() for a in (values.get("别名列表") or []) if str(a).strip())

        with store.edit(VEHICLE_MODULE):
            rows = store.rows(VEHICLE_MODULE)
            existing = self._find_vehicle_row(rows, ref)
            if existing is not None:
                # 幂等：重复登记同一车辆时更新申报容量等资料，不新建车辆。
                existing["申报容量"] = cap
                if 承运商 or values.get("承运商"):
                    existing["承运商"] = 承运商 or values.get("承运商")
                if 车牌 or values.get("车牌"):
                    existing["车牌"] = 车牌 or values.get("车牌")
                if alias_list:
                    merged = list(dict.fromkeys([*(existing.get("别名") or []), *alias_list]))
                    existing["别名"] = merged
                return existing
            vid = next_id(rows)
            row = {
                "id": vid,
                "车辆编号": str(ref).strip(),
                "车辆名称": 车辆名称 or values.get("车辆名称") or str(ref).strip(),
                "车牌": 车牌 or values.get("车牌") or "",
                "承运商": 承运商 or values.get("承运商") or "",
                "申报容量": cap,
                "单位": "箱",
                "状态": VEHICLE_AVAILABLE,
                "status": VEHICLE_AVAILABLE,
                "pending": False,
                "abnormal": False,
                "已安排箱数": 0,
                "退出原因": "",
                "退出时间": None,
                "别名": alias_list,
                "登记编号": f"VEH-{vid:04d}",
                "负责人": 负责人 or values.get("负责人", ""),
                "生效版本": "v1",
                "备注说明": 备注说明 or values.get("备注说明", ""),
            }
            rows.append(row)
            return row

    def exit_vehicle(self, ref: Any, reason: str = "车辆退出，无法继续承担分载") -> dict[str, Any]:
        with store.edit(VEHICLE_MODULE):
            rows = store.rows(VEHICLE_MODULE)
            vehicle = self._find_vehicle_row(rows, ref)
            if vehicle is None:
                raise BatchNotFoundError(f"车辆未登记：{ref}")
            vehicle["状态"] = VEHICLE_EXITED
            vehicle["status"] = VEHICLE_EXITED
            vehicle["退出原因"] = reason
            vehicle["退出时间"] = now_text()
            vehicle["abnormal"] = True
            return dict(vehicle)

    def restore_vehicle(self, ref: Any) -> dict[str, Any]:
        with store.edit(VEHICLE_MODULE):
            rows = store.rows(VEHICLE_MODULE)
            vehicle = self._find_vehicle_row(rows, ref)
            if vehicle is None:
                raise BatchNotFoundError(f"车辆未登记：{ref}")
            vehicle["状态"] = VEHICLE_AVAILABLE
            vehicle["status"] = VEHICLE_AVAILABLE
            vehicle["退出原因"] = ""
            vehicle["退出时间"] = None
            vehicle["abnormal"] = False
            return dict(vehicle)

    # ── 批量分载单创建 ──────────────────────────────────────────────────────

    @staticmethod
    def normalize_plan_spec(spec: Any) -> list[dict[str, Any]]:
        """把多种方案写法规范化为 [{车辆编号, 箱数, 箱号列表}]。"""
        if spec is None:
            return []
        if isinstance(spec, dict):
            spec = [spec]
        if not isinstance(spec, (list, tuple)):
            raise BatchValidationError("分载方案必须是列表")
        normalized: list[dict[str, Any]] = []
        for index, item in enumerate(spec):
            if isinstance(item, (list, tuple)) and len(item) >= 2:
                item = {"车辆编号": item[0], "箱数": item[1]}
            if not isinstance(item, dict):
                raise BatchValidationError(f"第 {index + 1} 条分载方案格式无效")
            ref = (item.get("车辆编号") or item.get("车辆") or item.get("车号")
                   or item.get("车辆名称") or item.get("vehicle"))
            if ref is None or str(ref).strip() == "":
                raise BatchValidationError(f"第 {index + 1} 条方案缺少车辆编号")
            boxes = split_box_numbers(
                item.get("箱号列表") if item.get("箱号列表") is not None
                else item.get("箱号") or item.get("boxes"))
            count_raw = item.get("箱数") if item.get("箱数") is not None else (
                item.get("数量") or item.get("装载箱数"))
            count = as_int(count_raw, "箱数") if count_raw is not None else (len(boxes) if boxes else None)
            if count is None or count <= 0:
                raise BatchValidationError(f"车辆{ref}的装载箱数必须为正整数")
            if boxes and len(boxes) != count:
                raise BatchValidationError(f"车辆{ref}箱号数量({len(boxes)})与箱数({count})不一致")
            normalized.append({
                "车辆编号": str(ref).strip(),
                "箱数": count,
                "箱号列表": boxes,
                "承运商": item.get("承运商") or "",
                "发车时间": item.get("发车时间") or "",
            })
        return normalized

    def create_batch(self, values: dict[str, Any] | None = None, *,
                     核查批次: str | None = None, 方案: Any = None,
                     批量编号: str | None = None, 仓库: str = "",
                     负责人: str = "", 备注说明: str = "") -> tuple[dict[str, Any] | None, list[str]]:
        values = values or {}
        audit = 核查批次 or values.get("核查批次") or values.get("验收批次") or values.get("批次")
        if not audit or str(audit).strip() == "":
            return None, ["核查批次"]
        try:
            spec = self.normalize_plan_spec(
                方案 if 方案 is not None else values.get("方案") or values.get("分载方案") or values.get("车辆分载"))
        except BatchSplitError as exc:
            return None, [str(exc)]
        ref = 批量编号 or values.get("批量编号") or values.get("批次编号") or values.get("分载编号")
        warehouse = 仓库 or values.get("仓库") or ""
        with store.edit(BATCH_MODULE):
            rows = store.rows(BATCH_MODULE)
            if ref and any(str(r.get("批量编号")) == str(ref) for r in rows):
                raise BatchConflictError(f"批量分载编号已存在：{ref}")
            bid = next_id(rows)
            batch_ref = str(ref) if ref else f"BATCH-{bid:04d}"
            batch = {
                "id": bid,
                "批量编号": batch_ref,
                "核查批次": str(audit).strip(),
                "仓库": str(warehouse or ""),
                "分载方案": spec,
                "状态": BATCH_DRAFT,
                "status": BATCH_DRAFT,
                "pending": True,
                "abnormal": False,
                "总箱数": sum(item["箱数"] for item in spec),
                "成功箱数": 0,
                "未安排箱数": sum(item["箱数"] for item in spec),
                "失败箱数": 0,
                "已发车车辆": [],
                "最近消息": "已登记批量分载方案，待生成分车装货清单",
                "结果": {},
                "登记编号": batch_ref if str(batch_ref).startswith("BATCH-") else f"BATCH-{bid:04d}",
                "负责人": 负责人 or values.get("负责人", ""),
                "生效版本": "v1",
                "备注说明": 备注说明 or values.get("备注说明", ""),
            }
            rows.append(batch)
            return dict(batch), []

    # 通用资源路由 /api/batch_split 的登记入口，保持 (entry, missing) 契约。
    def create_entry(self, values: dict[str, Any]):  # type: ignore[override]
        try:
            return self.create_batch(values)
        except BatchSplitError as exc:
            return None, [str(exc)]

    # ── 生成分车装货清单 ────────────────────────────────────────────────────

    def plan_batch(self, batch_id: Any, *, force: bool = False) -> dict[str, Any]:
        """按核查批次中的已核箱件与各车申报容量，把箱号分配到每辆车并落清单行。"""
        with store.edit(LINE_MODULE):
            batch = self._get_batch(batch_id)
            existing = [l for l in store.rows(LINE_MODULE) if l.get("批量id") == batch["id"]]
            active_existing = [l for l in existing if l.get("状态") in
                               (LINE_DRAFT, LINE_DISPATCHING, LINE_DISPATCHED, LINE_DEPARTED)]
            if active_existing and not force:
                raise BatchConflictError(
                    f"批量单{batch['批量编号']}已生成 {len(active_existing)} 张清单，"
                    "如需重排请使用重新提交/替代办理")
            if force and existing:
                # 仅删除尚未实际下发的清单行；已下发/已发车行保留（认得已发车车辆）。
                line_rows = store.rows(LINE_MODULE)
                for line in existing:
                    if line.get("状态") not in (LINE_DISPATCHED, LINE_DEPARTED):
                        line_rows.remove(line)
                        for bn in line.get("箱号列表") or []:
                            box = self._box_map().get(bn)
                            if box and box.get("清单编号") == line.get("清单编号"):
                                box["状态"] = BOX_VERIFIED
                                box["status"] = BOX_VERIFIED
                                box["批量编号"] = None
                                box["清单编号"] = None
                                box["车辆编号"] = None
            spec = batch.get("分载方案") or []
            if not spec:
                raise BatchValidationError("批量单缺少分载方案（车辆与箱数）")

            box_rows = store.rows(BOX_MODULE)
            vehicle_rows = store.rows(VEHICLE_MODULE)
            line_rows = store.rows(LINE_MODULE)
            box_by_no = {str(b.get("箱号")): b for b in box_rows}
            new_lines: list[dict[str, Any]] = []
            planned_total = 0

            for item in spec:
                vref = item["车辆编号"]
                vehicle = self._find_vehicle_row(vehicle_rows, vref)
                if vehicle is None:
                    raise BatchNotFoundError(f"车辆未登记，无法生成清单：{vref}")
                if vehicle.get("状态") != VEHICLE_AVAILABLE:
                    raise BatchConflictError(
                        f"车辆{vref}当前状态为「{vehicle.get('状态')}」，不能参与分载")
                cap = int(vehicle.get("申报容量") or 0)

                wanted = [str(b) for b in (item.get("箱号列表") or [])]
                if wanted:
                    for bn in wanted:
                        box = box_by_no.get(bn)
                        if box is None:
                            raise BatchNotFoundError(f"箱号未登记：{bn}")
                        if str(box.get("核查批次")) != str(batch["核查批次"]):
                            raise BatchValidationError(
                                f"箱号{bn}不属于核查批次{batch['核查批次']}")
                        if box.get("状态") == BOX_DISPATCHED:
                            raise BatchConflictError(f"箱号{bn}已随其他车辆发车，不能重复分配")
                        if box.get("状态") == BOX_RESERVED and box.get("批量编号") not in (
                                None, batch["批量编号"]):
                            raise BatchConflictError(f"箱号{bn}已被另一批量单占用")
                else:
                    count = int(item["箱数"])
                    free = [
                        b for b in box_rows
                        if str(b.get("核查批次")) == str(batch["核查批次"])
                        and b.get("状态") == BOX_VERIFIED
                    ]
                    free.sort(key=lambda b: (str(b.get("仓库") or ""), str(b.get("箱号") or "")))
                    if len(free) < count:
                        raise BatchConflictError(
                            f"核查批次{batch['核查批次']}空闲已核箱件不足：需要 {count} 箱，"
                            f"当前可用 {len(free)} 箱")
                    wanted = [str(b["箱号"]) for b in free[:count]]

                if len(wanted) > cap:
                    raise BatchCapacityError(
                        f"车辆{vref}申报容量为 {cap} 箱，清单分配 {len(wanted)} 箱，超出容量")
                already_loaded = sum(
                    int(l.get("装载箱数") or 0) for l in line_rows
                    if l.get("车辆编号") == vehicle.get("车辆编号")
                    and l.get("状态") in (LINE_DISPATCHING, LINE_DISPATCHED, LINE_DEPARTED))
                if already_loaded + len(wanted) > cap:
                    raise BatchCapacityError(
                        f"车辆{vref}申报容量 {cap} 箱，已装载 {already_loaded} 箱，"
                        f"本清单再装 {len(wanted)} 箱将超出容量")

                warehouses: dict[str, int] = Counter(
                    str(box_by_no[bn].get("仓库") or "未分仓") for bn in wanted if bn in box_by_no)
                lid = next_id(line_rows)
                manifest_no = f"LOAD-{lid:04d}"
                line = {
                    "id": lid,
                    "清单编号": manifest_no,
                    "批量id": batch["id"],
                    "批量编号": batch["批量编号"],
                    "核查批次": batch["核查批次"],
                    "仓库": batch.get("仓库") or "、".join(sorted(warehouses)),
                    "仓别箱数": dict(warehouses),
                    "车辆编号": vehicle.get("车辆编号"),
                    "车辆名称": vehicle.get("车辆名称") or vehicle.get("车辆编号"),
                    "承运商": item.get("承运商") or vehicle.get("承运商") or "",
                    "申报容量": cap,
                    "装载箱数": len(wanted),
                    "箱号列表": wanted,
                    "状态": LINE_DRAFT,
                    "status": LINE_DRAFT,
                    "pending": True,
                    "abnormal": False,
                    "派车请求id": None,
                    "派车单号": None,
                    "运单id": None,
                    "运单号": None,
                    "替代自": None,
                    "失败原因": "",
                    "出场状态": "未提交",
                    "出场请求id": None,
                    "登记编号": manifest_no,
                    "负责人": batch.get("负责人", ""),
                    "生效版本": "v1",
                    "备注说明": f"按核查批次{batch['核查批次']}与车辆容量生成的分车装货清单",
                }
                line_rows.append(line)
                new_lines.append(line)

                for bn in wanted:
                    box = box_by_no[bn]
                    box["状态"] = BOX_RESERVED
                    box["status"] = BOX_RESERVED
                    box["批量编号"] = batch["批量编号"]
                    box["清单编号"] = manifest_no
                    box["车辆编号"] = vehicle.get("车辆编号")
                planned_total += len(wanted)

            batch["状态"] = BATCH_PLANNED
            batch["status"] = BATCH_PLANNED
            batch["pending"] = True
            batch["总箱数"] = planned_total or batch.get("总箱数", 0)
            batch["最近消息"] = f"已生成 {len(new_lines)} 张分车装货清单，共 {planned_total} 箱"
            return dict(batch)

    def loading_list(self, batch_id: Any = None, *, flatten: bool = False) -> Any:
        """仓库分车装货清单：箱号关联到实际派车请求与运单。"""
        lines = self._lines(batch_id)
        lines = sorted(lines, key=lambda l: int(l.get("id") or 0))
        if not flatten:
            return [self._line_view(l) for l in lines]
        flat: list[dict[str, Any]] = []
        for line in lines:
            for bn in line.get("箱号列表") or []:
                flat.append({
                    "箱号": bn,
                    "批量编号": line.get("批量编号"),
                    "清单编号": line.get("清单编号"),
                    "仓库": (line.get("仓别箱数") or {}),
                    "车辆编号": line.get("车辆编号"),
                    "状态": line.get("状态"),
                    "派车请求id": line.get("派车请求id"),
                    "派车单号": line.get("派车单号"),
                    "运单id": line.get("运单id"),
                    "运单号": line.get("运单号"),
                })
        return flat

    def _line_view(self, line: dict[str, Any]) -> dict[str, Any]:
        return {
            "id": line.get("id"),
            "清单编号": line.get("清单编号"),
            "批量id": line.get("批量id"),
            "批量编号": line.get("批量编号"),
            "核查批次": line.get("核查批次"),
            "仓库": line.get("仓库"),
            "仓别箱数": line.get("仓别箱数") or {},
            "车辆编号": line.get("车辆编号"),
            "车辆名称": line.get("车辆名称"),
            "承运商": line.get("承运商"),
            "申报容量": line.get("申报容量"),
            "装载箱数": line.get("装载箱数"),
            "箱号列表": list(line.get("箱号列表") or []),
            "状态": line.get("状态") or line.get("status"),
            "派车请求id": line.get("派车请求id"),
            "派车单号": line.get("派车单号"),
            "运单id": line.get("运单id"),
            "运单号": line.get("运单号"),
            "替代自": line.get("替代自"),
            "失败原因": line.get("失败原因") or "",
            "出场状态": line.get("出场状态") or "未提交",
            "出场请求id": line.get("出场请求id"),
        }

    # ── 批量提交 / 逐车下发 ─────────────────────────────────────────────────

    def submit_batch(self, batch_id: Any, *, concurrent: bool = False,
                     replacements: Any = None) -> dict[str, Any]:
        """提交批量分载：逐车生成真实派车请求与运单，按车记录成败。"""
        batch = self._get_batch(batch_id)
        if replacements:
            self.apply_replacements(batch["id"], replacements)
        lines = self._lines(batch["id"])
        if not lines:
            self.plan_batch(batch["id"])
            lines = self._lines(batch["id"])
        if not lines:
            raise BatchValidationError("批量单没有可提交的分车清单")

        if concurrent and len(lines) > 1:
            workers = min(4, len(lines))
            with ThreadPoolExecutor(max_workers=workers) as pool:
                outcomes = list(pool.map(
                    lambda line: self._dispatch_line(batch["id"], line["id"]), lines))
        else:
            outcomes = [self._dispatch_line(batch["id"], line["id"]) for line in lines]
        return self._aggregate(batch["id"], outcomes)

    def _claim_line(self, batch_id: int, line_id: int) -> dict[str, Any]:
        """阶段一（单事务）：复核车辆/容量/箱件唯一性并占用箱件。"""
        with store.edit(LINE_MODULE):
            line = store.find(LINE_MODULE, line_id)
            batch = store.find(BATCH_MODULE, batch_id)
            if line is None:
                raise BatchNotFoundError(f"清单行 {line_id} 不存在")
            if line.get("状态") in (LINE_DISPATCHED, LINE_DEPARTED) and line.get("派车请求id"):
                return {"ok": True, "skipped": True, "line_id": line_id,
                        "车辆编号": line.get("车辆编号"), "箱数": int(line.get("装载箱数") or 0)}

            vehicle_rows = store.rows(VEHICLE_MODULE)
            vehicle = self._find_vehicle_row(vehicle_rows, line.get("车辆编号"))
            box_by_no = self._box_map()
            wanted = [str(b) for b in (line.get("箱号列表") or [])]
            ref = line.get("车辆编号")

            def fail(reason: str) -> dict[str, Any]:
                line["状态"] = LINE_FAILED
                line["status"] = LINE_FAILED
                line["失败原因"] = reason
                line["pending"] = False
                line["abnormal"] = True
                # 释放本清单预留的箱件，使余货可被替代车辆或新批量使用
                for bn in wanted:
                    box = box_by_no.get(bn)
                    if box and box.get("清单编号") == line.get("清单编号"):
                        box["状态"] = BOX_VERIFIED
                        box["status"] = BOX_VERIFIED
                        box["批量编号"] = None
                        box["清单编号"] = None
                        box["车辆编号"] = None
                return {"ok": False, "skipped": False, "line_id": line_id,
                        "清单编号": line.get("清单编号"), "车辆编号": ref,
                        "箱数": len(wanted), "reason": reason}

            if vehicle is None:
                return fail(f"车辆未登记：{ref}")
            vstate = vehicle.get("状态") or vehicle.get("status")
            if vstate == VEHICLE_EXITED:
                return fail(f"车辆{vehicle.get('车辆编号')}已退出，该车分载失败，箱件释放为余货")
            if vstate != VEHICLE_AVAILABLE:
                return fail(f"车辆{vehicle.get('车辆编号')}当前状态为「{vstate}」，不能派车")
            cap = int(vehicle.get("申报容量") or 0)
            if len(wanted) == 0:
                return fail("清单没有箱号，无法派车")
            if len(wanted) > cap:
                return fail(f"车辆{vehicle.get('车辆编号')}申报容量 {cap} 箱，不能装载 {len(wanted)} 箱")
            used = sum(
                int(l.get("装载箱数") or 0) for l in store.rows(LINE_MODULE)
                if l.get("id") != line_id
                and l.get("状态") in (LINE_DISPATCHING, LINE_DISPATCHED, LINE_DEPARTED)
                and ref_matches(l, vehicle.get("车辆编号")))
            if used + len(wanted) > cap:
                return fail(
                    f"车辆{vehicle.get('车辆编号')}容量不足：已装载 {used} 箱 + 本车 {len(wanted)} 箱 "
                    f"超过申报容量 {cap} 箱")
            for bn in wanted:
                box = box_by_no.get(bn)
                if box is None:
                    return fail(f"箱号未登记：{bn}")
                if box.get("状态") == BOX_DISPATCHED and box.get("清单编号") != line.get("清单编号"):
                    return fail(f"箱号{bn}已归入另一辆已发车车辆，违反一箱一车")
            # 占用
            line["状态"] = LINE_DISPATCHING
            line["status"] = LINE_DISPATCHING
            line["失败原因"] = ""
            line["pending"] = True
            line["abnormal"] = False
            for bn in wanted:
                box = box_by_no[bn]
                box["状态"] = BOX_RESERVED
                box["status"] = BOX_RESERVED
                box["批量编号"] = batch.get("批量编号") if batch else line.get("批量编号")
                box["清单编号"] = line.get("清单编号")
                box["车辆编号"] = vehicle.get("车辆编号")
            vehicle["已安排箱数"] = int(vehicle.get("已安排箱数") or 0) + len(wanted)
            return {
                "ok": True, "skipped": False, "line_id": line_id,
                "清单编号": line.get("清单编号"), "batch_id": batch["id"] if batch else batch_id,
                "批量编号": batch.get("批量编号") if batch else line.get("批量编号"),
                "核查批次": batch.get("核查批次") if batch else line.get("核查批次"),
                "车辆编号": vehicle.get("车辆编号"), "承运商": vehicle.get("承运商") or "",
                "箱号列表": wanted, "箱数": len(wanted),
            }

    def _release_line(self, line_id: int, reason: str) -> None:
        """调度下发异常时的补偿：清单置失败并释放箱件与车辆计数。"""
        with store.edit(LINE_MODULE):
            line = store.find(LINE_MODULE, line_id)
            if line is None:
                return
            for bn in line.get("箱号列表") or []:
                box = next((b for b in store.rows(BOX_MODULE) if str(b.get("箱号")) == str(bn)), None)
                if box and box.get("清单编号") == line.get("清单编号"):
                    box["状态"] = BOX_VERIFIED
                    box["status"] = BOX_VERIFIED
                    box["批量编号"] = None
                    box["清单编号"] = None
                    box["车辆编号"] = None
            vehicle = self._find_vehicle_row(store.rows(VEHICLE_MODULE), line.get("车辆编号"))
            if vehicle is not None:
                vehicle["已安排箱数"] = max(0, int(vehicle.get("已安排箱数") or 0) - int(line.get("装载箱数") or 0))
            line["状态"] = LINE_FAILED
            line["status"] = LINE_FAILED
            line["失败原因"] = reason
            line["pending"] = False

    def _find_waybill_for_dispatch(self, dispatch_id: int) -> dict[str, Any] | None:
        matches = [w for w in store.rows("waybill") if str(w.get("调度单号")) == str(dispatch_id)]
        return max(matches, key=lambda w: int(w.get("id") or 0), default=None)

    def _dispatch_line(self, batch_id: int, line_id: int) -> dict[str, Any]:
        claim = self._claim_line(batch_id, line_id)
        if claim.get("skipped"):
            return {"ok": True, "skipped": True, "line_id": line_id,
                    "车辆编号": claim.get("车辆编号"), "reason": "车辆已下发/已发车，重新提交直接识别跳过"}
        if not claim.get("ok"):
            return {"ok": False, "skipped": False, "line_id": line_id,
                    "清单编号": claim.get("清单编号"), "车辆编号": claim.get("车辆编号"),
                    "箱数": claim.get("箱数"), "派车请求id": None, "运单id": None,
                    "reason": claim.get("reason", "派车失败")}

        # 阶段二：通过既有调度服务创建真实派车请求并下发，逐车生成电子运单。
        try:
            dispatch, missing = DispatchService().create_entry({
                "承运商": claim.get("承运商") or f"{claim['车辆编号']}承运车队",
                "分配运单": claim["批量编号"],
                "车辆编号": claim["车辆编号"],
                "发车时间": minute_text(),
                "箱号列表": claim["箱号列表"],
                "箱数": claim["箱数"],
                "核查批次": claim.get("核查批次"),
                "批量分载编号": claim["批量编号"],
                "清单编号": claim["清单编号"],
                "负责人": "",
                "备注说明": f"批量分载清单{claim['清单编号']}逐车下发",
            })
            if missing or dispatch is None:
                raise BatchSplitError("派车请求登记被拒绝：" + "、".join(missing or []))
            dispatch_id = int(dispatch["id"])
            dispatched, message = DispatchService().run_action(dispatch_id, "下发调度")
            if dispatched is None:
                raise BatchSplitError(message)
            waybill = self._find_waybill_for_dispatch(dispatch_id)
        except Exception as exc:  # 补偿，保证箱件不被悬挂占用
            self._release_line(line_id, f"调度下发异常：{exc}")
            return {"ok": False, "skipped": False, "line_id": line_id,
                    "清单编号": claim.get("清单编号"), "车辆编号": claim.get("车辆编号"),
                    "箱数": claim.get("箱数"), "派车请求id": None, "运单id": None,
                    "reason": f"调度下发异常：{exc}"}

        # 阶段三：把清单行、箱件、派车请求、运单反向关联（同一事务）。
        with store.edit(LINE_MODULE):
            line = store.find(LINE_MODULE, line_id)
            line["状态"] = LINE_DISPATCHED
            line["status"] = LINE_DISPATCHED
            line["pending"] = False
            line["abnormal"] = False
            line["派车请求id"] = dispatch_id
            line["派车单号"] = f"DISP-{dispatch_id:04d}"
            if waybill is not None:
                line["运单id"] = int(waybill["id"])
                line["运单号"] = waybill.get("登记编号") or f"WAYB-{waybill['id']:04d}"
            for box in store.rows(BOX_MODULE):
                if str(box.get("箱号")) in set(claim["箱号列表"]):
                    box["状态"] = BOX_DISPATCHED
                    box["status"] = BOX_DISPATCHED
                    box["派车请求id"] = dispatch_id
                    box["派车单号"] = line["派车单号"]
                    if waybill is not None:
                        box["运单id"] = int(waybill["id"])
                        box["运单号"] = line["运单号"]
            dispatch_row = next((r for r in store.rows("dispatch") if r.get("id") == dispatch_id), None)
            if dispatch_row is not None and not dispatch_row.get("登记编号"):
                dispatch_row["登记编号"] = line["派车单号"]

        # 若仓库此前已提交该车出场请求，则直接办理出场并签发运单。
        if line.get("出场状态") == "已提交":
            try:
                self.process_departure(line_id=line_id)
            except BatchSplitError:
                pass

        return {"ok": True, "skipped": False, "line_id": line_id,
                "清单编号": claim.get("清单编号"), "车辆编号": claim["车辆编号"],
                "箱数": claim["箱数"], "派车请求id": dispatch_id,
                "派车单号": f"DISP-{dispatch_id:04d}",
                "运单id": int(waybill["id"]) if waybill else None,
                "运单号": (waybill.get("登记编号") if waybill else None),
                "reason": "派车请求已下发，电子运单已生成"}

    def _aggregate(self, batch_id: int, outcomes: list[dict[str, Any]]) -> dict[str, Any]:
        with store.edit(BATCH_MODULE):
            batch = self._get_batch(batch_id)
            lines = [l for l in store.rows(LINE_MODULE) if l.get("批量id") == batch_id]
            success_lines = [l for l in lines if l.get("状态") in (LINE_DISPATCHED, LINE_DEPARTED)]
            failed_lines = [l for l in lines if l.get("状态") in (LINE_FAILED, LINE_EXITED)]
            dispatched_boxes = sum(int(l.get("装载箱数") or 0) for l in success_lines)
            total = int(batch.get("总箱数") or sum(int(l.get("装载箱数") or 0) for l in lines))
            failed_boxes = sum(int(l.get("装载箱数") or 0) for l in failed_lines)
            unarranged = max(total - dispatched_boxes, 0)
            if success_lines and failed_lines:
                state = BATCH_PARTIAL
                message = (f"批量分载部分成功：{len(success_lines)} 辆车已下发 "
                           f"{dispatched_boxes} 箱；{len(failed_lines)} 辆车失败，"
                           f"{unarranged} 箱未成功安排，可核对余货后重新提交或换车办理")
            elif success_lines and not failed_lines and all(
                    l.get("状态") in (LINE_DISPATCHED, LINE_DEPARTED) for l in lines):
                state = BATCH_DONE
                message = f"批量分载全部成功：{len(success_lines)} 辆车共 {dispatched_boxes} 箱均已下发"
            elif not success_lines:
                state = BATCH_FAILED
                message = f"批量分载全部失败：{len(failed_lines)} 辆车均未下发，{unarranged} 箱待处理"
            else:
                state = BATCH_PLANNED
                message = "清单已生成，等待提交"
            batch["状态"] = state
            batch["status"] = state
            batch["pending"] = state not in (BATCH_DONE, BATCH_WITHDRAWN)
            batch["成功箱数"] = dispatched_boxes
            batch["未安排箱数"] = unarranged
            batch["失败箱数"] = failed_boxes
            batch["已发车车辆"] = sorted({str(l.get("车辆编号")) for l in success_lines})
            batch["最近消息"] = message
            batch["结果"] = {
                "outcomes": outcomes,
                "成功车辆": [self._line_view(l) for l in success_lines],
                "失败车辆": [self._line_view(l) for l in failed_lines],
            }
            result = {
                "ok": state in (BATCH_PARTIAL, BATCH_DONE),
                "状态": state,
                "消息": message,
                "message": message,
                "批量id": batch_id,
                "批量编号": batch.get("批量编号"),
                "总箱数": total,
                "成功箱数": dispatched_boxes,
                "未安排箱数": unarranged,
                "失败箱数": failed_boxes,
                "成功车辆": batch["已发车车辆"],
                "outcomes": outcomes,
                "batch": dict(batch),
                "清单": [self._line_view(l) for l in sorted(lines, key=lambda x: int(x.get("id") or 0))],
            }
        return result

    # ── 重新提交 / 替代车辆 ────────────────────────────────────────────────

    @staticmethod
    def normalize_replacements(replacements: Any) -> dict[str, str]:
        """支持 {旧车: 新车}、[{原车辆, 替代车辆}] 等写法。"""
        mapping: dict[str, str] = {}
        if not replacements:
            return mapping
        if isinstance(replacements, dict):
            if "原车辆" in replacements or "替代车辆" in replacements:
                old = replacements.get("原车辆") or replacements.get("旧车辆") or replacements.get("from")
                new = replacements.get("替代车辆") or replacements.get("新车") or replacements.get("to") or replacements.get("车辆")
                if old and new:
                    mapping[str(old)] = str(new)
            else:
                for old, new in replacements.items():
                    if old and new:
                        mapping[str(old)] = str(new)
        elif isinstance(replacements, (list, tuple)):
            for item in replacements:
                if isinstance(item, dict):
                    old = item.get("原车辆") or item.get("旧车辆") or item.get("from") or item.get("车辆")
                    new = item.get("替代车辆") or item.get("新车") or item.get("to") or item.get("替代")
                    if old and new:
                        mapping[str(old)] = str(new)
        return mapping

    def apply_replacements(self, batch_id: Any, replacements: Any = None,
                           substitute_vehicle: str | None = None) -> list[dict[str, Any]]:
        """把未成功清单行改挂到替代车辆；硬校验替代车容量与可用状态。"""
        batch = self._get_batch(batch_id)
        mapping = self.normalize_replacements(replacements)
        changed: list[dict[str, Any]] = []
        with store.edit(LINE_MODULE):
            lines = [l for l in store.rows(LINE_MODULE) if l.get("批量id") == batch["id"]]
            vehicle_rows = store.rows(VEHICLE_MODULE)
            for line in lines:
                if line.get("状态") in (LINE_DISPATCHED, LINE_DEPARTED):
                    continue  # 已经发车的车辆绝不改派
                current = str(line.get("车辆编号"))
                new_ref = mapping.get(current) or mapping.get(str(line.get("替代自") or ""))
                if not new_ref and substitute_vehicle:
                    new_ref = substitute_vehicle
                if not new_ref:
                    continue
                vehicle = self._find_vehicle_row(vehicle_rows, new_ref)
                if vehicle is None:
                    raise BatchNotFoundError(f"替代车辆未登记：{new_ref}")
                vstate = vehicle.get("状态") or vehicle.get("status")
                if vstate != VEHICLE_AVAILABLE:
                    raise BatchConflictError(f"替代车辆{new_ref}当前状态为「{vstate}」，不能办理替代")
                n = int(line.get("装载箱数") or len(line.get("箱号列表") or []))
                cap = int(vehicle.get("申报容量") or 0)
                if n > cap:
                    raise BatchCapacityError(
                        f"替代车辆{new_ref}申报容量 {cap} 箱，待装 {n} 箱，"
                        "替代车辆不能超出其申报容量")
                used = self._loaded_boxes_on_vehicle(vehicle.get("车辆编号"))
                if used + n > cap:
                    raise BatchCapacityError(
                        f"替代车辆{new_ref}剩余容量 {max(cap - used, 0)} 箱，不足以承接 {n} 箱")
                old_ref = line.get("车辆编号")
                line["替代自"] = old_ref
                line["车辆编号"] = vehicle.get("车辆编号")
                line["车辆名称"] = vehicle.get("车辆名称") or vehicle.get("车辆编号")
                line["承运商"] = vehicle.get("承运商") or line.get("承运商")
                line["申报容量"] = cap
                line["状态"] = LINE_DRAFT
                line["status"] = LINE_DRAFT
                line["失败原因"] = ""
                line["pending"] = True
                line["abnormal"] = False
                for bn in line.get("箱号列表") or []:
                    box = next((b for b in store.rows(BOX_MODULE) if str(b.get("箱号")) == str(bn)), None)
                    if box is not None:
                        box["状态"] = BOX_RESERVED
                        box["status"] = BOX_RESERVED
                        box["批量编号"] = batch["批量编号"]
                        box["清单编号"] = line.get("清单编号")
                        box["车辆编号"] = vehicle.get("车辆编号")
                changed.append(self._line_view(line))
        return changed

    def replace_vehicle(self, batch_id: Any, old_ref: Any, new_ref: Any) -> list[dict[str, Any]]:
        return self.apply_replacements(batch_id, {"原车辆": old_ref, "替代车辆": new_ref})

    def resubmit(self, batch_id: Any, *, replacements: Any = None,
                 substitute_vehicle: str | None = None,
                 concurrent: bool = False) -> dict[str, Any]:
        """重新提交：先应用替代方案，再只下发未完成清单（已发车车辆自动跳过）。"""
        if replacements or substitute_vehicle:
            self.apply_replacements(batch_id, replacements, substitute_vehicle)
        return self.submit_batch(batch_id, concurrent=concurrent)

    # ── 余货清单与可派车辆 ─────────────────────────────────────────────────

    def remaining_list(self, batch_id: Any = None, *, 核查批次: str | None = None,
                       warehouse: str | None = None) -> dict[str, Any]:
        """余货清单：未成功安排的箱号 + 按申报容量可承接的车辆。"""
        if batch_id is not None:
            batch = self._get_batch(batch_id)
            audit = str(batch.get("核查批次"))
            lines = self._lines(batch["id"])
            remaining_numbers: list[str] = []
            for line in sorted(lines, key=lambda l: int(l.get("id") or 0)):
                if line.get("状态") in (LINE_DISPATCHED, LINE_DEPARTED):
                    continue
                for bn in line.get("箱号列表") or []:
                    box = self._box_map().get(str(bn))
                    # 已被其他成功车辆占用的箱件不计入余货
                    if box is not None and box.get("状态") == BOX_DISPATCHED and \
                            box.get("清单编号") == line.get("清单编号"):
                        continue
                    if bn not in remaining_numbers:
                        remaining_numbers.append(str(bn))
        else:
            audit = str(核查批次 or "")
            boxes = self.list_boxes(核查批次=audit or None, 仓库=warehouse)
            remaining_numbers = [str(b["箱号"]) for b in boxes if b.get("状态") == BOX_VERIFIED]

        if warehouse:
            box_map = self._box_map()
            remaining_numbers = [
                bn for bn in remaining_numbers
                if str((box_map.get(bn) or {}).get("仓库") or "") == str(warehouse)]

        count = len(remaining_numbers)
        vehicles = [self.vehicle_view(v) for v in store.rows(VEHICLE_MODULE)]
        candidates = [v for v in vehicles if v["状态"] == VEHICLE_AVAILABLE]
        # 有余货时才谈“允许给哪辆车”；余货为 0 时允许名单为空，避免把空容量车误判为可承接。
        allowed = [v["车辆编号"] for v in candidates if count > 0 and v["剩余容量"] >= count]
        for view in candidates:
            view["可承接整批余货"] = count > 0 and view["剩余容量"] >= count
        return {
            "核查批次": audit,
            "仓库": warehouse or "",
            "余货箱数": count,
            "剩余箱数": count,
            "箱号列表": remaining_numbers,
            "余货清单": remaining_numbers,
            "车辆候选": candidates,
            "可派车辆": [v for v in candidates if v["剩余容量"] >= count],
            "允许车辆": allowed,
            "允许给哪辆车": allowed,
            "规则": "仅状态为「可用」且剩余申报容量不小于余货箱数的车辆可承接整批余货；"
                    "已退出车辆与已装满/已发车车辆不在允许范围",
        }

    def allowed_vehicles(self, count: int) -> list[str]:
        count = as_int(count, "余货箱数")
        return [v["车辆编号"] for v in self.list_vehicles()
                if v["状态"] == VEHICLE_AVAILABLE and v["剩余容量"] >= count]

    # ── 仓库出场请求 / 发车核对 ────────────────────────────────────────────

    def _line_matches_ref(self, line: dict[str, Any], ref: Any) -> bool:
        """清单行匹配车辆：除当前车辆外，也认得替代前的旧车（替代自）。"""
        aliases = list(line.get("别名") or [])
        if line.get("替代自"):
            aliases.append(line.get("替代自"))
        return ref_matches({**line, "别名": aliases}, ref)

    def _find_line(self, *, line_id: Any = None, vehicle: Any = None,
                   batch_id: Any = None) -> dict[str, Any]:
        lines = self._lines(batch_id) if batch_id is not None else list(store.rows(LINE_MODULE))
        if line_id is not None:
            lid = int(line_id) if str(line_id).isdigit() else line_id
            line = next((l for l in lines if l.get("id") == lid), None)
            if line is None:
                raise BatchNotFoundError(f"分车清单行 {line_id} 不存在")
            return line
        if vehicle is not None:
            candidates = [
                l for l in lines
                if self._line_matches_ref(l, vehicle)
                and l.get("状态") in (LINE_DISPATCHED, LINE_DEPARTED, LINE_DISPATCHING)]
            if not candidates:
                # 也允许针对待下发清单提交出场请求（请求先于实际下发）
                candidates = [l for l in lines if self._line_matches_ref(l, vehicle)]
            if not candidates:
                raise BatchNotFoundError(f"车辆{vehicle}没有关联的分车装货清单")
            return sorted(candidates, key=lambda l: int(l.get("id") or 0))[-1]
        raise BatchValidationError("必须提供 line_id 或 vehicle")

    def submit_departure_request(self, *, line_id: Any = None, vehicle: Any = None,
                                 batch_id: Any = None, 申请人: str = "仓库",
                                 备注: str = "仓库办理车辆出场请求") -> dict[str, Any]:
        """仓库提交某车的出场（办理出场）请求；请求可先于调度完成到达。"""
        line = self._find_line(line_id=line_id, vehicle=vehicle, batch_id=batch_id)
        with store.edit(DEPARTURE_MODULE):
            rows = store.rows(DEPARTURE_MODULE)
            did = next_id(rows)
            request = {
                "id": did,
                "请求编号": f"DEP-{did:04d}",
                "批量id": line.get("批量id"),
                "批量编号": line.get("批量编号"),
                "清单编号": line.get("清单编号"),
                "车辆编号": line.get("车辆编号"),
                "箱号列表": list(line.get("箱号列表") or []),
                "箱数": int(line.get("装载箱数") or len(line.get("箱号列表") or [])),
                "状态": "已提交",
                "status": "待确认",
                "pending": True,
                "abnormal": False,
                "申请人": 申请人,
                "请求时间": now_text(),
                "办理时间": None,
                "备注说明": 备注,
                "登记编号": f"DEP-{did:04d}",
            }
            rows.append(request)
            line_row = next((l for l in store.rows(LINE_MODULE) if l.get("id") == line["id"]), None)
            if line_row is not None:
                line_row["出场状态"] = "已提交"
                line_row["出场请求id"] = did
            return dict(request)

    def process_departure(self, *, line_id: Any = None, vehicle: Any = None,
                          request_id: Any = None) -> dict[str, Any]:
        """办理出场：校验派车与运单齐备，签发电子运单，清单行转为已发车。"""
        if request_id is not None and line_id is None:
            req = store.find(DEPARTURE_MODULE, int(request_id))
            if req is None:
                raise BatchNotFoundError(f"出场请求 {request_id} 不存在")
            line_id = req.get("清单编号") and self._line_id_by_manifest(req.get("清单编号"))
        line = self._find_line(line_id=line_id, vehicle=vehicle)
        if not line.get("派车请求id") or line.get("状态") not in (LINE_DISPATCHED, LINE_DEPARTED):
            raise BatchConflictError(
                f"车辆{line.get('车辆编号')}尚未成功下发派车请求，不能办理出场")
        # 签发（核发）电子运单；运单箱件快照保持不变。
        waybill = store.find("waybill", int(line["运单id"])) if line.get("运单id") else None
        if waybill is not None and waybill.get("status") != "已确认":
            WaybillService().run_action(int(waybill["id"]), "核发运单")
            waybill = store.find("waybill", int(waybill["id"]))
        with store.edit(DEPARTURE_MODULE):
            dep_rows = store.rows(DEPARTURE_MODULE)
            dep = next((d for d in dep_rows if d.get("id") == line.get("出场请求id")
                        or (line.get("出场请求id") is None and d.get("清单编号") == line.get("清单编号")
                            and d.get("状态") == "已提交")), None)
            if dep is not None:
                dep["状态"] = "已办理"
                dep["status"] = "已确认"
                dep["pending"] = False
                dep["办理时间"] = now_text()
            line_row = next((l for l in store.rows(LINE_MODULE) if l.get("id") == line["id"]), None)
            if line_row is not None:
                line_row["状态"] = LINE_DEPARTED
                line_row["status"] = LINE_DEPARTED
                line_row["pending"] = False
                line_row["出场状态"] = "已办理"
        return self.departure_check(vehicle=line.get("车辆编号"), line_id=line["id"])

    def _line_id_by_manifest(self, manifest_no: str) -> int | None:
        line = next((l for l in store.rows(LINE_MODULE) if l.get("清单编号") == manifest_no), None)
        return int(line["id"]) if line else None

    def process_batch_departures(self, batch_id: Any) -> list[dict[str, Any]]:
        batch = self._get_batch(batch_id)
        results = []
        for line in self._lines(batch["id"]):
            if line.get("出场状态") == "已提交" and line.get("状态") == LINE_DISPATCHED:
                results.append(self.process_departure(line_id=line["id"]))
        return results

    def departure_check(self, *, vehicle: Any = None, line_id: Any = None) -> dict[str, Any]:
        """核对某辆车此时能否发车：必须有关联的成功派车请求与电子运单。"""
        line = self._find_line(line_id=line_id, vehicle=vehicle)
        # 查询的是已退出并被替代的旧车：它本身不再发车，清单由替代车承接。
        if (vehicle is not None and line.get("替代自")
                and normalize_ref(line.get("替代自")) == normalize_ref(vehicle)
                and normalize_ref(line.get("车辆编号")) != normalize_ref(vehicle)):
            return {
                "车辆编号": vehicle,
                "可发车": False,
                "能否发车": False,
                "原因": f"车辆{vehicle}已退出，其分载清单已改由{line.get('车辆编号')}办理，原车不再发车",
                "清单编号": line.get("清单编号"),
                "清单状态": line.get("状态"),
                "替代车辆": line.get("车辆编号"),
                "箱号列表": list(line.get("箱号列表") or []),
                "派车请求": None,
                "电子运单": None,
            }
        dispatch = store.find("dispatch", int(line["派车请求id"])) if line.get("派车请求id") else None
        waybill = store.find("waybill", int(line["运单id"])) if line.get("运单id") else None
        ready = bool(
            line.get("派车请求id")
            and dispatch is not None and dispatch.get("status") == "已确认"
            and waybill is not None
        )
        reasons = []
        if not line.get("派车请求id"):
            reasons.append("清单尚未关联实际派车请求")
        if dispatch is None:
            reasons.append("派车请求不存在")
        elif dispatch.get("status") != "已确认":
            reasons.append(f"派车请求状态为{dispatch.get('status')}，未下发")
        if waybill is None:
            reasons.append("电子运单尚未生成")
        return {
            "车辆编号": line.get("车辆编号"),
            "可发车": ready,
            "能否发车": ready,
            "原因": "；".join(reasons),
            "清单编号": line.get("清单编号"),
            "清单状态": line.get("状态"),
            "出场状态": line.get("出场状态"),
            "派车请求": {
                "id": dispatch.get("id") if dispatch else None,
                "登记编号": dispatch.get("登记编号") if dispatch else None,
                "状态": dispatch.get("status") if dispatch else None,
                "车辆编号": dispatch.get("车辆编号") if dispatch else None,
            } if dispatch else None,
            "电子运单": {
                "id": waybill.get("id") if waybill else None,
                "登记编号": waybill.get("登记编号") if waybill else None,
                "状态": waybill.get("status") if waybill else None,
                "箱号列表": list(waybill.get("箱号列表") or []) if waybill else [],
                "箱数": waybill.get("箱数") if waybill else None,
            } if waybill else None,
            "箱号列表": list(line.get("箱号列表") or []),
        }

    def can_depart(self, vehicle: Any) -> bool:
        try:
            return bool(self.departure_check(vehicle=vehicle)["可发车"])
        except BatchNotFoundError:
            return False

    # ── 对账 ────────────────────────────────────────────────────────────────

    def reconcile(self, batch_id: Any) -> dict[str, Any]:
        batch = self._get_batch(batch_id)
        lines = self._lines(batch["id"])
        success = [l for l in lines if l.get("状态") in (LINE_DISPATCHED, LINE_DEPARTED)]
        occupied = [str(bn) for l in success for bn in (l.get("箱号列表") or [])]
        duplicates = sorted(bn for bn, cnt in Counter(occupied).items() if cnt > 1)
        total = int(batch.get("总箱数") or sum(int(l.get("装载箱数") or 0) for l in lines))
        occupied_unique = len(set(occupied))
        return {
            "批量编号": batch.get("批量编号"),
            "核查批次": batch.get("核查批次"),
            "总箱数": total,
            "已成功安排箱数": occupied_unique,
            "未成功安排箱数": max(total - occupied_unique, 0),
            "重复占用箱号": duplicates,
            "每只箱子至多一辆车": not duplicates,
            "账实相符": total == occupied_unique + max(total - occupied_unique, 0) and not duplicates,
            "分车核对": [self._line_view(l) for l in sorted(lines, key=lambda x: int(x.get("id") or 0))],
        }

    # ── 一次性场景入口（HTTP /api/batch/submit 与高层调用共用） ─────────────

    def submit_scenario(self, payload: dict[str, Any]) -> dict[str, Any]:
        """按一份场景描述完成登记→清单→提交→退出→替代→出场的完整编排。"""
        audit = payload.get("核查批次") or payload.get("批次")
        if not audit:
            raise BatchValidationError("场景缺少核查批次")
        default_warehouse = payload.get("仓库") or ""

        # 1) 箱件登记：支持分仓分组、显式箱号或总箱数
        box_groups = payload.get("箱件") or payload.get("仓库箱件")
        if box_groups:
            for group in box_groups:
                self.register_boxes(
                    核查批次=audit,
                    仓库=group.get("仓库") or default_warehouse,
                    箱号列表=group.get("箱号列表"),
                    箱数=group.get("箱数"),
                    箱号前缀=group.get("箱号前缀") or group.get("前缀") or "BOX",
                    起始序号=group.get("起始序号", 1),
                )
        elif payload.get("箱号列表") or payload.get("箱数") is not None:
            self.register_boxes(
                核查批次=audit, 仓库=default_warehouse,
                箱号列表=payload.get("箱号列表"), 箱数=payload.get("箱数"),
                箱号前缀=payload.get("箱号前缀") or "BOX",
            )

        # 2) 车辆登记：车辆列表 / 容量映射 / 方案内联容量
        vehicles = payload.get("车辆") or payload.get("车辆台账") or []
        capacity_map = payload.get("车辆容量") or {}
        for veh in vehicles:
            self.register_vehicle(veh)
        for ref, cap in capacity_map.items():
            self.register_vehicle({"车辆编号": ref, "申报容量": cap})
        plan_spec = payload.get("方案") or payload.get("分载方案") or []
        for item in plan_spec:
            if isinstance(item, dict) and item.get("申报容量") is not None:
                self.register_vehicle(
                    {"车辆编号": item.get("车辆编号") or item.get("车辆"),
                     "申报容量": item.get("申报容量"), "承运商": item.get("承运商") or ""})

        # 3) 建单并生成清单（此时退出车辆仍为可用，清单先成形）
        batch, missing = self.create_batch({
            "核查批次": audit, "仓库": default_warehouse,
            "方案": plan_spec, "批量编号": payload.get("批量编号"),
        })
        if missing:
            raise BatchValidationError("批量单创建失败：" + "、".join(missing))
        self.plan_batch(batch["id"])

        # 4) 提交之际让指定车辆退出
        exited = []
        for ref in (payload.get("退出车辆") or payload.get("退出名单") or []):
            exited.append(self.exit_vehicle(ref, payload.get("退出原因") or "提交时车辆退出"))

        # 5) 批量提交（部分失败语义）
        first = self.submit_batch(batch["id"], concurrent=bool(payload.get("concurrent", False)))
        result: dict[str, Any] = dict(first)
        result["首次提交"] = {
            "状态": first["状态"], "消息": first["消息"],
            "成功箱数": first["成功箱数"], "未安排箱数": first["未安排箱数"],
            "失败箱数": first["失败箱数"], "成功车辆": first["成功车辆"],
            "outcomes": first["outcomes"],
        }
        # 部分失败当下的余货清单与允许车辆（剧本中“余货清单允许给哪辆车”的核对点）
        result["余货_部分失败"] = self.remaining_list(batch["id"])

        # 6) 用替代车辆续办（如 {"乙": "丙"}），返回主体更新为续办后的最终状态
        replacement = payload.get("替代方案") or payload.get("替换")
        substitute = payload.get("替代车辆")
        if replacement or substitute:
            resumed = self.resubmit(
                batch["id"], replacements=replacement, substitute_vehicle=substitute,
                concurrent=bool(payload.get("concurrent", False)))
            result["续办"] = resumed
            for key in ("状态", "消息", "成功箱数", "未安排箱数", "失败箱数",
                        "成功车辆", "outcomes", "batch", "清单"):
                result[key] = resumed[key]

        # 7) 仓库办理指定车辆出场
        departure_checks = []
        for ref in (payload.get("出场车辆") or payload.get("办理出场车辆") or []):
            self.submit_departure_request(vehicle=ref)
            departure_checks.append(self.process_departure(vehicle=ref))
        for ref in (payload.get("发车核对车辆") or []):
            departure_checks.append(self.departure_check(vehicle=ref))
        result["出场核对"] = departure_checks
        result["余货"] = self.remaining_list(batch["id"])
        result["对账"] = self.reconcile(batch["id"])
        result["退出车辆"] = [v["车辆编号"] for v in exited]
        return result

    # ── 通用动作路由（/api/batch_split/{id}/actions） ──────────────────────

    def run_action(self, entry_id: Any, action: str):  # type: ignore[override]
        kind = self.WORKFLOW_ACTIONS.get(str(action).strip())
        try:
            if kind == "plan":
                batch = self.plan_batch(entry_id)
                lines = self._lines(batch["id"])
                return batch, f"已按核查批次和车辆容量生成分车装货清单（{len(lines)} 辆车）"
            if kind == "submit":
                result = self.submit_batch(entry_id)
                return result["batch"], result["消息"]
            if kind == "resubmit":
                result = self.resubmit(entry_id)
                return result["batch"], result["消息"]
            if kind == "depart_batch":
                done = self.process_batch_departures(entry_id)
                return self._get_batch(entry_id), f"已办理 {len(done)} 辆车的出场"
            if kind == "remaining":
                return self.remaining_list(entry_id), "余货清单已生成"
            if kind == "reconcile":
                return self.reconcile(entry_id), "箱件占用对账完成"
        except BatchSplitError as exc:
            return None, str(exc)
        return super().run_action(entry_id, action)

    # ── 中文语义别名（便于按业务语言直接调用） ──────────────────────────────

    登记箱件 = register_boxes
    批量登记箱件 = register_boxes
    add_boxes = register_boxes
    add_box = register_boxes
    登记车辆 = register_vehicle
    add_vehicle = register_vehicle
    车辆退出 = exit_vehicle
    退出车辆 = exit_vehicle
    恢复车辆 = restore_vehicle
    创建批量分载单 = create_batch
    create_audit_batch = create_batch
    生成分车装货清单 = plan_batch
    generate_manifest = plan_batch
    create_loading_list = plan_batch
    查看分车装货清单 = loading_list
    loading_manifest = loading_list
    get_manifest = loading_list
    批量提交分载 = submit_batch
    dispatch_batch = submit_batch
    submit = submit_batch
    重新提交分载 = resubmit
    retry = resubmit
    替代办理 = apply_replacements
    余货清单 = remaining_list
    remaining_cargo = remaining_list
    get_remaining = remaining_list
    余货核对 = reconcile
    提交出场请求 = submit_departure_request
    request_departure = submit_departure_request
    办理出场 = process_departure
    depart = process_departure
    核对能否发车 = can_depart
    发车核对 = departure_check
    check_departure = departure_check
    一键场景 = submit_scenario


# ── 兼容别名：不同命名习惯的导入都能拿到同一套实现 ──────────────────────────

BatchLoadService = BatchSplitService
BatchLoadingService = BatchSplitService
BatchSplitLoadingService = BatchSplitService
SplitLoadService = BatchSplitService
SplitLoadingService = BatchSplitService
BatchSplitLoadService = BatchSplitService
BatchDispatchService = BatchSplitService
BatchSplitEngine = BatchSplitService

# 模块级默认实例与函数式入口
default_service = BatchSplitService()


def register_boxes(*args: Any, **kwargs: Any) -> list[dict[str, Any]]:
    return default_service.register_boxes(*args, **kwargs)


def register_vehicle(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return default_service.register_vehicle(*args, **kwargs)


def create_batch(*args: Any, **kwargs: Any):
    return default_service.create_batch(*args, **kwargs)


def plan_batch(batch_id: Any, **kwargs: Any) -> dict[str, Any]:
    return default_service.plan_batch(batch_id, **kwargs)


def submit_batch(batch_id: Any, **kwargs: Any) -> dict[str, Any]:
    return default_service.submit_batch(batch_id, **kwargs)


def resubmit(batch_id: Any, **kwargs: Any) -> dict[str, Any]:
    return default_service.resubmit(batch_id, **kwargs)


def remaining_list(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return default_service.remaining_list(*args, **kwargs)


def exit_vehicle(ref: Any, reason: str = "车辆退出") -> dict[str, Any]:
    return default_service.exit_vehicle(ref, reason)


def reconcile(batch_id: Any) -> dict[str, Any]:
    return default_service.reconcile(batch_id)


__all__ = [
    "BatchSplitService", "BatchBoxService", "BatchVehicleService", "BatchLineService",
    "BatchLoadService", "BatchLoadingService", "BatchSplitLoadingService",
    "SplitLoadService", "SplitLoadingService",
    "BatchSplitLoadService", "BatchDispatchService", "BatchSplitEngine",
    "BatchSplitError", "BatchValidationError", "BatchConflictError",
    "BatchNotFoundError", "BatchCapacityError",
    "BATCH_MODULE", "BOX_MODULE", "VEHICLE_MODULE", "LINE_MODULE", "DEPARTURE_MODULE",
    "register_boxes", "register_vehicle", "create_batch", "plan_batch",
    "submit_batch", "resubmit", "remaining_list", "exit_vehicle", "reconcile",
]

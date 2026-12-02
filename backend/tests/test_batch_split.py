"""批量分载（批量分载 / 分车装货清单）确定性场景测试。

覆盖任务叙述的完整业务剧本：
两个仓共 60 箱已核，安排甲 20 箱、乙 40 箱；提交甲乙之际乙退出，
同一批分载部分失败，仓库已提交甲出场请求；随后用丙办理，
核对甲能否发车、余货清单允许哪辆车；并验证一箱一车、断点续办、
运单箱件冻结、替代车容量硬约束与并发下发安全。
"""
from __future__ import annotations

import json
import os
import tempfile
import unittest
from contextlib import closing
from pathlib import Path


class BatchSplitScenarioTests(unittest.TestCase):
    """每个测试方法使用独立临时数据库与种子数据。"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        db_path = str(Path(self.tmp.name) / "test_batch.sqlite3")
        os.environ["WORKBENCH_DB"] = db_path
        from app.store import store, _txn_ctx
        _txn_ctx.set(None)
        store.path = Path(db_path)
        store.path.parent.mkdir(parents=True, exist_ok=True)
        from app.seed import SEED_ROWS
        with closing(store.connect()) as db, db:
            db.execute("DROP TABLE IF EXISTS modules")
            db.execute("CREATE TABLE IF NOT EXISTS modules (name TEXT PRIMARY KEY, records TEXT NOT NULL)")
            db.executemany(
                "INSERT OR IGNORE INTO modules VALUES (?,?)",
                [(name, json.dumps(rows, ensure_ascii=False)) for name, rows in SEED_ROWS.items()],
            )
        from app.services.batch_split import BatchSplitService
        self.svc = BatchSplitService()

    def tearDown(self):
        from app.store import _txn_ctx
        _txn_ctx.set(None)
        self.tmp.cleanup()

    # ── 场景装配辅助 ──

    def _prepare_60_boxes_and_vehicles(self, *, bing_capacity=40, ding_capacity=10):
        """两个仓 60 箱已核；甲 20 / 乙 40 / 丙（替代）/ 丁（容量干扰）。"""
        self.svc.register_boxes(核查批次="PC-BATCH-001", 仓库="东仓",
                               箱数=30, 箱号前缀="DONG")
        self.svc.register_boxes(核查批次="PC-BATCH-001", 仓库="西仓",
                               箱数=30, 箱号前缀="XI")
        self.svc.register_vehicle({"车辆编号": "甲", "申报容量": 20, "承运商": "甲车队"})
        self.svc.register_vehicle({"车辆编号": "乙", "申报容量": 40, "承运商": "乙车队"})
        self.svc.register_vehicle({"车辆编号": "丙", "申报容量": bing_capacity, "承运商": "丙车队"})
        self.svc.register_vehicle({"车辆编号": "丁", "申报容量": ding_capacity})
        batch, missing = self.svc.create_batch({
            "核查批次": "PC-BATCH-001",
            "方案": [
                {"车辆编号": "甲", "箱数": 20},
                {"车辆编号": "乙", "箱数": 40},
            ],
        })
        self.assertEqual(missing, [])
        self.svc.plan_batch(batch["id"])
        return batch["id"]

    def _jia_boxes(self, batch_id):
        lines = {l["车辆编号"]: l for l in self.svc.loading_list(batch_id)}
        return list(lines["甲"]["箱号列表"]), list(lines["乙"]["箱号列表"])

    # ── 核心剧本 ──

    def test_canonical_partial_failure_then_bing_replaces(self):
        from app.store import store
        bid = self._prepare_60_boxes_and_vehicles()
        jia_boxes, yi_boxes = self._jia_boxes(bid)
        self.assertEqual(len(jia_boxes), 20)
        self.assertEqual(len(yi_boxes), 40)
        self.assertEqual(len(set(jia_boxes) & set(yi_boxes)), 0)
        self.assertEqual(len(set(jia_boxes) | set(yi_boxes)), 60)

        # 提交甲乙两车之际乙退出
        self.svc.exit_vehicle("乙", "提交瞬间车辆故障退出")
        result = self.svc.submit_batch(bid)

        # 同一批分载部分失败：甲成功、乙失败
        self.assertEqual(result["状态"], "部分成功")
        self.assertEqual(result["总箱数"], 60)
        self.assertEqual(result["成功箱数"], 20)
        self.assertEqual(result["未安排箱数"], 40)
        self.assertEqual(result["成功车辆"], ["甲"])
        outcomes = {o["车辆编号"]: o for o in result["outcomes"]}
        self.assertTrue(outcomes["甲"]["ok"])
        self.assertFalse(outcomes["乙"]["ok"])
        self.assertIn("已退出", outcomes["乙"]["reason"])
        # 乙没有产生任何实际派车请求
        self.assertIsNone(outcomes["乙"]["派车请求id"])
        self.assertIsNotNone(outcomes["甲"]["派车请求id"])

        # 甲的派车请求与电子运单真实落库，且运单冻结 20 个原箱号
        jia_line = next(l for l in self.svc.loading_list(bid) if l["车辆编号"] == "甲")
        dispatch = store.find("dispatch", jia_line["派车请求id"])
        self.assertIsNotNone(dispatch)
        self.assertEqual(dispatch["status"], "已确认")  # 调度已实际下发
        waybill = store.find("waybill", jia_line["运单id"])
        self.assertIsNotNone(waybill)
        self.assertEqual(waybill["箱号列表"], jia_boxes)
        self.assertEqual(waybill["箱数"], 20)
        jia_waybill_id = waybill["id"]

        # 仓库办理甲出场的请求已经提交并办理
        request = self.svc.submit_departure_request(vehicle="甲", 申请人="东仓仓库")
        self.assertEqual(request["状态"], "已提交")
        check = self.svc.process_departure(vehicle="甲")
        self.assertTrue(check["可发车"])
        self.assertEqual(check["清单状态"], "已发车")
        self.assertEqual(check["电子运单"]["状态"], "已确认")  # 运单已签发
        self.assertTrue(self.svc.can_depart("甲"))
        # 乙退出且无成功派车，此时不能发车
        self.assertFalse(self.svc.can_depart("乙"))

        # 余货清单：40 箱，只允许容量足够且可用的丙（丁仅 10 箱、甲已装满、乙已退出）
        remaining = self.svc.remaining_list(bid)
        self.assertEqual(remaining["余货箱数"], 40)
        self.assertEqual(set(remaining["箱号列表"]), set(yi_boxes))
        self.assertEqual(remaining["允许车辆"], ["丙"])

        # 用丙办理同一批余货（替代续办）
        resumed = self.svc.resubmit(bid, replacements={"乙": "丙"})
        self.assertEqual(resumed["状态"], "全部成功")
        self.assertEqual(resumed["成功箱数"], 60)
        self.assertEqual(resumed["未安排箱数"], 0)
        outcomes2 = {o["车辆编号"]: o for o in resumed["outcomes"]}
        # 重新提交认得已经发车的甲：跳过，不重复派车
        self.assertTrue(outcomes2["甲"]["skipped"])
        self.assertTrue(outcomes2["丙"]["ok"])
        self.assertFalse(outcomes2["丙"].get("skipped"))

        # 清单把箱号关联到实际派车请求
        lines = {l["车辆编号"]: l for l in self.svc.loading_list(bid)}
        self.assertEqual(lines["甲"]["派车请求id"], jia_line["派车请求id"])
        self.assertIsNotNone(lines["丙"]["派车请求id"])
        self.assertEqual(lines["丙"]["替代自"], "乙")
        self.assertEqual(lines["丙"]["装载箱数"], 40)

        # 已签发的甲运单保持原箱件，未被替代改派回写
        jia_after = store.find("waybill", jia_waybill_id)
        self.assertEqual(jia_after["箱号列表"], jia_boxes)
        self.assertEqual(jia_after["status"], "已确认")
        bing_wb = store.find("waybill", lines["丙"]["运单id"])
        self.assertEqual(len(bing_wb["箱号列表"]), 40)
        self.assertEqual(set(bing_wb["箱号列表"]), set(yi_boxes))
        self.assertEqual(set(bing_wb["箱号列表"]) & set(jia_boxes), set())

        # 对账：每只箱子至多归入一辆车，未成功安排数可核对为 0
        report = self.svc.reconcile(bid)
        self.assertTrue(report["每只箱子至多一辆车"])
        self.assertEqual(report["重复占用箱号"], [])
        self.assertEqual(report["总箱数"], 60)
        self.assertEqual(report["已成功安排箱数"], 60)
        self.assertEqual(report["未成功安排箱数"], 0)
        self.assertTrue(report["账实相符"])

        # 实际 dispatch / waybill 模块中恰好两辆车各一张单（甲、丙），乙无派车
        dispatch_rows = [r for r in store.rows("dispatch") if str(r.get("分配运单")) == "BATCH-0001"]
        self.assertEqual(sorted(r["车辆编号"] for r in dispatch_rows), ["丙", "甲"])

    def test_remaining_allows_vehicles_by_declared_capacity(self):
        bid = self._prepare_60_boxes_and_vehicles(bing_capacity=30, ding_capacity=50)
        self.svc.exit_vehicle("乙")
        self.svc.submit_batch(bid)
        remaining = self.svc.remaining_list(bid)
        # 余货 40：丙容量 30 不够；丁容量 50 可用；甲容量 20 且已装 20；乙退出
        self.assertEqual(remaining["余货箱数"], 40)
        self.assertEqual(remaining["允许车辆"], ["丁"])
        views = {v["车辆编号"]: v for v in remaining["车辆候选"]}
        self.assertEqual(views["丙"]["剩余容量"], 30)
        self.assertFalse(views["丙"]["可承接整批余货"])
        self.assertTrue(views["丁"]["可承接整批余货"])

    def test_warehouse_opens_another_batch_with_unoccupied_boxes(self):
        """部分失败后，仓库用未占用的 40 箱续开另一批给丙。"""
        bid1 = self._prepare_60_boxes_and_vehicles()
        _jia, yi_boxes = self._jia_boxes(bid1)
        self.svc.exit_vehicle("乙")
        first = self.svc.submit_batch(bid1)
        self.assertEqual(first["未安排箱数"], 40)

        # 余货箱件已释放为“已核”，可被新批量认领
        free = self.svc.list_boxes(核查批次="PC-BATCH-001", 状态="已核")
        self.assertEqual(len(free), 40)

        bid2, missing = self.svc.create_batch({
            "核查批次": "PC-BATCH-001",
            "批量编号": "BATCH-RESUME-01",
            "方案": [{"车辆编号": "丙", "箱数": 40}],
        })
        self.assertEqual(missing, [])
        self.svc.plan_batch(bid2["id"])
        second_lines = self.svc.loading_list(bid2["id"])
        self.assertEqual(second_lines[0]["箱号列表"], yi_boxes)
        second = self.svc.submit_batch(bid2["id"])
        self.assertEqual(second["状态"], "全部成功")
        self.assertEqual(second["成功箱数"], 40)

        # 第一批甲的 20 箱与运单不受第二批影响
        rep1 = self.svc.reconcile(bid1)
        self.assertEqual(rep1["已成功安排箱数"], 20)
        self.assertEqual(rep1["未成功安排箱数"], 40)
        rep2 = self.svc.reconcile(bid2["id"])
        self.assertEqual(rep2["已成功安排箱数"], 40)
        # 全局箱号唯一占用
        occupied = []
        for b in self.svc.list_boxes(核查批次="PC-BATCH-001"):
            if b["状态"] == "已发车":
                occupied.append(b["箱号"])
        self.assertEqual(len(occupied), 60)
        self.assertEqual(len(set(occupied)), 60)

    def test_resubmit_without_replacement_is_idempotent(self):
        bid = self._prepare_60_boxes_and_vehicles()
        self.svc.exit_vehicle("乙")
        first = self.svc.submit_batch(bid)
        jia_dispatch = next(l for l in self.svc.loading_list(bid) if l["车辆编号"] == "甲")["派车请求id"]

        # 再次原样提交：甲被识别跳过，乙仍因退出失败；不新增甲的派车/运单
        again = self.svc.submit_batch(bid)
        outcomes = {o["车辆编号"]: o for o in again["outcomes"]}
        self.assertTrue(outcomes["甲"]["skipped"])
        self.assertFalse(outcomes["乙"]["ok"])
        jia_line = next(l for l in self.svc.loading_list(bid) if l["车辆编号"] == "甲")
        self.assertEqual(jia_line["派车请求id"], jia_dispatch)
        from app.store import store
        self.assertEqual(
            sum(1 for r in store.rows("dispatch") if str(r.get("分配运单")) == "BATCH-0001"), 1)
        self.assertEqual(again["成功箱数"], 20)
        self.assertEqual(again["未安排箱数"], 40)

    def test_substitute_over_capacity_rejected_without_state_change(self):
        bid = self._prepare_60_boxes_and_vehicles(bing_capacity=30)
        self.svc.exit_vehicle("乙")
        self.svc.submit_batch(bid)
        # 丙申报容量 30 < 待替代 40，必须拒绝，且不得改派
        with self.assertRaises(Exception) as ctx:
            self.svc.resubmit(bid, replacements={"乙": "丙"})
        self.assertIn("申报容量", str(ctx.exception))
        lines = {l["车辆编号"]: l for l in self.svc.loading_list(bid)}
        self.assertEqual(lines["乙"]["状态"], "失败")
        self.assertNotIn("丙", lines)  # 容量校验失败，替代行未落任何变更
        # 余货仍为 40，允许车辆为空（丙不够、丁未注册足够容量——丁容量10）
        rem = self.svc.remaining_list(bid)
        self.assertEqual(rem["余货箱数"], 40)
        self.assertEqual(rem["允许车辆"], [])

    def test_plan_rejects_over_capacity_assignment(self):
        self.svc.register_boxes(核查批次="PC-CAP", 箱数=5, 箱号前缀="CAP")
        self.svc.register_vehicle({"车辆编号": "小车", "申报容量": 3})
        batch, missing = self.svc.create_batch({
            "核查批次": "PC-CAP", "方案": [{"车辆编号": "小车", "箱数": 5}]})
        self.assertEqual(missing, [])
        with self.assertRaises(Exception) as ctx:
            self.svc.plan_batch(batch["id"])
        self.assertIn("超出容量", str(ctx.exception))
        # 清单未生成、箱件仍为已核
        self.assertEqual(self.svc.loading_list(batch["id"]), [])
        self.assertTrue(all(b["状态"] == "已核" for b in self.svc.list_boxes(核查批次="PC-CAP")))

    def test_concurrent_dispatch_generates_one_waybill_per_vehicle(self):
        self.svc.register_boxes(核查批次="PC-CONC", 箱数=80, 箱号前缀="CONC")
        self.svc.register_vehicle({"车辆编号": "V1", "申报容量": 40})
        self.svc.register_vehicle({"车辆编号": "V2", "申报容量": 40})
        batch, _ = self.svc.create_batch({"核查批次": "PC-CONC", "方案": [
            {"车辆编号": "V1", "箱数": 40}, {"车辆编号": "V2", "箱数": 40}]})
        self.svc.plan_batch(batch["id"])
        result = self.svc.submit_batch(batch["id"], concurrent=True)
        self.assertEqual(result["状态"], "全部成功")
        self.assertEqual(len(result["outcomes"]), 2)
        self.assertTrue(all(o["ok"] for o in result["outcomes"]))
        lines = self.svc.loading_list(batch["id"])
        from app.store import store
        dispatch_ids = [l["派车请求id"] for l in lines]
        waybill_ids = [l["运单id"] for l in lines]
        self.assertEqual(len(set(dispatch_ids)), 2)  # 逐车生成派车请求
        self.assertEqual(len(set(waybill_ids)), 2)  # 逐车生成运单
        all_boxes = [bn for l in lines for bn in l["箱号列表"]]
        self.assertEqual(len(all_boxes), 80)
        self.assertEqual(len(set(all_boxes)), 80)  # 并发下无一箱重复
        waybill_boxes = []
        for wid in waybill_ids:
            wb = store.find("waybill", wid)
            waybill_boxes.extend(wb["箱号列表"])
        self.assertEqual(sorted(waybill_boxes), sorted(all_boxes))

    def test_generic_resource_contract_and_chinese_actions(self):
        from app.services import service_for
        # 别名模块键指向同一套领域服务
        self.assertIs(service_for("batch_load"), service_for("batch_split"))
        self.assertIsNotNone(service_for("batch_vehicle"))
        self.assertIsNotNone(service_for("batch_line"))
        # 通用登记 + 中文动作路由
        svc = service_for("batch_split")
        self.svc.register_boxes(核查批次="PC-GEN", 箱数=10, 箱号前缀="GEN")
        self.svc.register_vehicle({"车辆编号": "G1", "申报容量": 10})
        entry, missing = svc.create_entry({
            "核查批次": "PC-GEN",
            "方案": [{"车辆编号": "G1", "箱数": 10}],
        })
        self.assertEqual(missing, [])
        planned, msg = svc.run_action(entry["id"], "生成分车装货清单")
        self.assertIsNotNone(planned)
        self.assertIn("清单", msg)
        self.svc.exit_vehicle("G1")
        # 唯一车辆退出后提交：整车失败，动作仍返回批量单与消息
        batch_row, message = svc.run_action(entry["id"], "批量提交")
        self.assertEqual(batch_row["status"], "失败")
        self.assertIn("失败", message)
        self.assertEqual(batch_row["成功箱数"], 0)
        # 车辆子表通用动作
        vehicle_svc = service_for("batch_vehicle")
        vid = self.svc._vehicle("G1")["id"]
        row, msg = vehicle_svc.run_action(vid, "恢复可用")
        self.assertEqual(row["状态"], "可用")
        # 清单可经通用服务列出
        line_svc = service_for("batch_line")
        items, total = line_svc.list_entries(size=100)
        self.assertEqual(total, 1)
        self.assertEqual(items[0]["车辆编号"], "G1")

    def test_one_shot_scenario_entry(self):
        result = self.svc.submit_scenario({
            "核查批次": "PC-ONE",
            "箱件": [
                {"仓库": "仓A", "箱数": 12, "箱号前缀": "OA"},
                {"仓库": "仓B", "箱数": 28, "箱号前缀": "OB"},
            ],
            "车辆": [
                {"车辆编号": "甲", "申报容量": 12},
                {"车辆编号": "乙", "申报容量": 28},
                {"车辆编号": "丙", "申报容量": 28},
            ],
            "方案": [
                {"车辆编号": "甲", "箱数": 12},
                {"车辆编号": "乙", "箱数": 28},
            ],
            "退出车辆": ["乙"],
            "替代方案": {"乙": "丙"},
            "出场车辆": ["甲"],
        })
        self.assertEqual(result["总箱数"], 40)
        self.assertEqual(result["状态"], "全部成功")  # 丙续办后
        # 部分失败当下：余货 28 箱（乙的份额）只允许容量足够的丙
        mid_remaining = result["余货_部分失败"]
        self.assertEqual(mid_remaining["余货箱数"], 28)
        self.assertEqual(mid_remaining["允许车辆"], ["丙"])
        self.assertEqual(result["余货"]["余货箱数"], 0)
        self.assertEqual(result["余货"]["允许车辆"], [])
        jia_check = result["出场核对"][0]
        self.assertTrue(jia_check["可发车"])
        self.assertTrue(result["对账"]["每只箱子至多一辆车"])
        self.assertEqual(result["对账"]["重复占用箱号"], [])


if __name__ == "__main__":
    unittest.main()

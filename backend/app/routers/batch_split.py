"""批量分载 HTTP 入口。

主路径族 /api/batch-split，同时挂载 /api/batch-load 与 /api/batch 别名，
便于不同调用方按既有命名习惯接入；领域逻辑全部在 BatchSplitService。
"""
from __future__ import annotations

from typing import Any, Callable

from fastapi import APIRouter, Body, Query

from app.services import service_for
from app.services.batch_split import BatchSplitService

router = APIRouter(tags=["批量分载"])

svc: BatchSplitService = service_for("batch_split")  # type: ignore[assignment]


def _routes(paths: list[str], method: str = "POST", **kwargs: Any) -> Callable:
    """把同一个处理函数注册到多个路径族；仅主路径进入 OpenAPI。"""

    def decorator(func: Callable) -> Callable:
        for index, path in enumerate(paths):
            router.add_api_route(
                path,
                func,
                methods=[method],
                include_in_schema=(index == 0),
                name=f"{func.__name__}_alias_{index}" if index else func.__name__,
                **kwargs,
            )
        return func

    return decorator


BOX_PATHS = ["/api/batch-split/boxes", "/api/batch-load/boxes", "/api/batch/boxes"]
VEHICLE_PATHS = ["/api/batch-split/vehicles", "/api/batch-load/vehicles", "/api/batch/vehicles"]
BATCH_PATHS = ["/api/batch-split/batches", "/api/batch-load/batches", "/api/batch/batches"]
SCENARIO_PATHS = ["/api/batch-split/submit", "/api/batch-load/submit", "/api/batch/submit"]


@_routes(BOX_PATHS)
def register_boxes(body: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    boxes = svc.register_boxes(body)
    return {"ok": True, "箱数": len(boxes), "箱号列表": [b["箱号"] for b in boxes], "boxes": boxes}


@_routes(VEHICLE_PATHS)
def register_vehicle(body: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    vehicle = svc.register_vehicle(body)
    return {"ok": True, "vehicle": svc.vehicle_view(vehicle)}


@_routes([f"{p}/{{ref}}/exit" for p in [
    "/api/batch-split/vehicles", "/api/batch-load/vehicles", "/api/batch/vehicles"]])
def exit_vehicle(ref: str, body: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    vehicle = svc.exit_vehicle(ref, body.get("原因") or body.get("reason") or "车辆退出")
    return {"ok": True, "vehicle": svc.vehicle_view(vehicle)}


@_routes([f"{p}/{{ref}}/restore" for p in [
    "/api/batch-split/vehicles", "/api/batch-load/vehicles", "/api/batch/vehicles"]])
def restore_vehicle(ref: str) -> dict[str, Any]:
    vehicle = svc.restore_vehicle(ref)
    return {"ok": True, "vehicle": svc.vehicle_view(vehicle)}


@_routes([f"{p}" for p in VEHICLE_PATHS], method="GET")
def list_vehicles() -> dict[str, Any]:
    return {"ok": True, "items": svc.list_vehicles(), "total": len(svc.list_vehicles())}


@_routes([f"{p}" for p in BOX_PATHS], method="GET")
def list_boxes(
    核查批次: str | None = Query(default=None),
    仓库: str | None = Query(default=None),
    状态: str | None = Query(default=None),
) -> dict[str, Any]:
    boxes = svc.list_boxes(核查批次=核查批次, 仓库=仓库, 状态=状态)
    return {"ok": True, "items": boxes, "total": len(boxes)}


@_routes(BATCH_PATHS)
def create_batch(body: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    batch, missing = svc.create_batch(body)
    if missing:
        from fastapi import HTTPException
        raise HTTPException(status_code=422, detail={"missing": missing})
    if body.get("生成清单", True) and (batch.get("分载方案") or body.get("方案")):
        svc.plan_batch(batch["id"])
    return {"ok": True, "batch": svc._get_batch(batch["id"]), "清单": svc.loading_list(batch["id"])}


@_routes([f"{p}/{{batch_id}}" for p in BATCH_PATHS], method="GET")
def get_batch(batch_id: int) -> dict[str, Any]:
    batch = svc._get_batch(batch_id)
    return {"ok": True, "batch": batch, "清单": svc.loading_list(batch_id),
            "余货": svc.remaining_list(batch_id), "对账": svc.reconcile(batch_id)}


@_routes(["/api/batch-split/batches", "/api/batch-load/batches"], method="GET")
def list_batches() -> dict[str, Any]:
    rows = list(svc.list_entries(size=1_000_000)[0])
    return {"ok": True, "items": rows, "total": len(rows)}


@_routes([f"{p}/{{batch_id}}/plan" for p in BATCH_PATHS])
def plan_batch(batch_id: int, body: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    batch = svc.plan_batch(batch_id, force=bool(body.get("force", False)))
    return {"ok": True, "batch": batch, "清单": svc.loading_list(batch_id)}


@_routes([f"{p}/{{batch_id}}/submit" for p in BATCH_PATHS])
def submit_batch(batch_id: int, body: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return svc.submit_batch(
        batch_id,
        concurrent=bool(body.get("concurrent", False)),
        replacements=body.get("replacements") or body.get("替代方案"),
    )


@_routes([f"{p}/{{batch_id}}/resubmit" for p in BATCH_PATHS])
def resubmit_batch(batch_id: int, body: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return svc.resubmit(
        batch_id,
        replacements=body.get("replacements") or body.get("替代方案"),
        substitute_vehicle=body.get("车辆") or body.get("替代车辆"),
        concurrent=bool(body.get("concurrent", False)),
    )


@_routes([f"{p}/{{batch_id}}/replace" for p in BATCH_PATHS])
def replace_vehicle(batch_id: int, body: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    changed = svc.replace_vehicle(
        batch_id, body.get("原车辆") or body.get("old"), body.get("替代车辆") or body.get("new"))
    return {"ok": True, "changed": changed, "清单": svc.loading_list(batch_id)}


@_routes([f"{p}/{{batch_id}}/manifest" for p in BATCH_PATHS], method="GET")
def manifest(batch_id: int, flatten: bool = Query(default=False)) -> dict[str, Any]:
    return {"ok": True, "batch": svc._get_batch(batch_id),
            "清单": svc.loading_list(batch_id, flatten=flatten)}


@_routes([f"{p}/{{batch_id}}/reconcile" for p in BATCH_PATHS], method="GET")
def reconcile(batch_id: int) -> dict[str, Any]:
    return {"ok": True, "对账": svc.reconcile(batch_id)}


@_routes([f"{p}/{{batch_id}}/remaining" for p in BATCH_PATHS], method="GET")
def batch_remaining(batch_id: int) -> dict[str, Any]:
    return {"ok": True, "余货": svc.remaining_list(batch_id)}


@_routes(["/api/batch-split/remaining", "/api/batch-load/remaining", "/api/batch/remaining"], method="GET")
def remaining(
    batch_id: int | None = Query(default=None),
    audit: str | None = Query(default=None, alias="核查批次"),
    仓库: str | None = Query(default=None),
) -> dict[str, Any]:
    return {"ok": True, "余货": svc.remaining_list(batch_id, 核查批次=audit, warehouse=仓库)}


@_routes(["/api/batch-split/lines/{line_id}/departure-request",
          "/api/batch-load/lines/{line_id}/departure-request",
          "/api/batch/lines/{line_id}/departure-request"])
def departure_request(line_id: int, body: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    request = svc.submit_departure_request(
        line_id=line_id, 申请人=body.get("申请人", "仓库"), 备注=body.get("备注", ""))
    return {"ok": True, "request": request}


@_routes(["/api/batch-split/lines/{line_id}/depart",
          "/api/batch-load/lines/{line_id}/depart",
          "/api/batch/lines/{line_id}/depart"])
def depart_line(line_id: int) -> dict[str, Any]:
    return {"ok": True, "check": svc.process_departure(line_id=line_id)}


@_routes([f"{p}/{{batch_id}}/depart" for p in BATCH_PATHS])
def process_batch_departures(batch_id: int) -> dict[str, Any]:
    return {"ok": True, "departures": svc.process_batch_departures(batch_id)}


@_routes([f"{p}/{{ref}}/can-depart" for p in [
    "/api/batch-split/vehicles", "/api/batch-load/vehicles", "/api/batch/vehicles"]], method="GET")
def can_depart(ref: str) -> dict[str, Any]:
    return {"ok": True, "check": svc.departure_check(vehicle=ref), "可发车": svc.can_depart(ref)}


@_routes(SCENARIO_PATHS)
def submit_scenario(body: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return svc.submit_scenario(body)

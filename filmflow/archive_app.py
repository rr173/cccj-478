"""底片档案借阅台 HTTP 后端。

独立进程、独立 SQLite 库（archive.db），可随时重启；借阅期间无需任何
现场台在线——收档时的现场证据在收档那一刻核实并快照落库。

职责：
  * 收档：登记卷号/总帧数/初始夹，并从现场台核实该卷配方每一步都有
    合格（verdict=within）的实际取出记录；仅有计划、记录缺失或拿不到
    现场证据一律拒绝；同一卷只收一次，帧号从 1 起。
  * 重装（换夹）：整批重装指定在库夹，保证原夹每帧恰好进入一个新夹、
    退役编号不复用；换夹后每张待领取单仍须满足全部预约条件，否则整批失败。
  * 预约：一次锁定覆盖全部申请帧的现存夹，夹内其他帧也必须在许可内，
    同一夹不能同时被两张有效借阅单占用。
  * 领取/取消/归还：领取按当时夹内实际帧范围整单出库并快照；待领取可
    取消；出库后按原交付清单整单归还，历史交付不可改写。
  * 所有写操作以 op_id 幂等：同号同内容重送返回原结果，同号改内容 409。

用法:
    python -m filmflow.archive_app --db runtime/demo/archive.db --port 8103 \
        --station D1=http://127.0.0.1:8101 --station D2=http://127.0.0.1:8102 \
        [--scheduler http://127.0.0.1:8100]
"""
from __future__ import annotations

import argparse
import os
from typing import Any, Optional

from .archive_store import ArchiveError, ArchiveStore
from .httpkit import FaultBoard, HttpError, Request, Router, make_server, request_json, TransportError
from .storage import now_ts


def _raise(err: ArchiveError) -> None:
    raise HttpError(err.status, err.code, err.message, err.extra)


# ---------------------------------------------------------------------------
# 现场证据核实（仅在收档时需要现场台/排程台）
# ---------------------------------------------------------------------------

def gather_intake_evidence(
    roll_id: str,
    stations: dict[str, str],
    scheduler_url: Optional[str],
    timeout: float = 8.0,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """从排程台（可选）与各现场台收集卷配方与合格取出证据。

    返回 (recipe, evidence, fetch_log)。证据取现场台 events 中该卷的
    roll_actuals 合格记录；配方优先取排程台，其次从现场台处理单载荷补全。
    """
    fetch_log: list[dict[str, Any]] = []
    recipe_by_step: dict[int, dict[str, Any]] = {}
    evidence: list[dict[str, Any]] = []

    # 1) 排程台目录里的权威配方
    if scheduler_url:
        try:
            status, data = request_json(
                "GET", scheduler_url.rstrip("/") + "/api/catalog", timeout=timeout
            )
            if status == 200:
                for roll in data.get("rolls", []):
                    if roll.get("roll_id") == roll_id:
                        for step in roll.get("recipe", []):
                            idx = int(step["step_index"])
                            recipe_by_step.setdefault(idx, dict(step))
                        break
                fetch_log.append({"source": "scheduler", "url": scheduler_url,
                                  "ok": True, "recipe_steps": len(recipe_by_step)})
            else:
                fetch_log.append({"source": "scheduler", "url": scheduler_url,
                                  "ok": False, "status": status})
        except TransportError as exc:
            fetch_log.append({"source": "scheduler", "url": scheduler_url,
                              "ok": False, "error": str(exc)})

    # 2) 各现场台：处理单载荷里的配方（补全）+ 实绩取出判定（证据）
    for site_id, url in stations.items():
        base = url.rstrip("/")
        recipe_added = 0
        try:
            status, data = request_json("GET", base + "/api/orders", timeout=timeout)
            if status != 200:
                fetch_log.append({"source": site_id, "url": base, "ok": False, "status": status})
                continue
            order_recipes: dict[int, dict[str, Any]] = {}
            for order in data.get("orders", []):
                if roll_id not in order.get("roll_ids", []):
                    continue
                for roll in order.get("payload", {}).get("rolls", []):
                    if roll.get("roll_id") != roll_id:
                        continue
                    for step in roll.get("recipe", []):
                        idx = int(step["step_index"])
                        order_recipes[idx] = step
            for idx, step in sorted(order_recipes.items()):
                if idx not in recipe_by_step:
                    recipe_by_step[idx] = dict(step)
                    recipe_added += 1

            # 现场台 events 不支持按卷过滤，拉全量后本地筛
            status, ev_data = request_json("GET", base + "/api/events", timeout=timeout)
            if status != 200:
                fetch_log.append({"source": site_id, "url": base, "ok": False,
                                  "status": status, "stage": "events"})
                continue
            site_evidence = 0
            for event in ev_data.get("events", []):
                if event.get("kind") != "remove":
                    continue
                for actual in event.get("roll_actuals", []):
                    if actual.get("roll_id") != roll_id:
                        continue
                    evidence.append({
                        "site_id": site_id,
                        "order_id": event.get("order_id"),
                        "step_index": int(event.get("step_index")),
                        "event_id": event.get("event_id"),
                        "removed_at": event.get("occurred_at"),
                        "verdict": actual.get("verdict"),
                        "soak_seconds": actual.get("soak_seconds"),
                        "bound_min": actual.get("bound_min"),
                        "bound_max": actual.get("bound_max"),
                    })
                    site_evidence += 1
            fetch_log.append({"source": site_id, "url": base, "ok": True,
                              "recipe_steps_added": recipe_added,
                              "remove_actuals": site_evidence})
        except TransportError as exc:
            fetch_log.append({"source": site_id, "url": base, "ok": False, "error": str(exc)})

    recipe = [recipe_by_step[idx] for idx in sorted(recipe_by_step)]
    return recipe, evidence, fetch_log


def verify_intake(
    roll_id: str,
    recipe: list[dict[str, Any]],
    evidence: list[dict[str, Any]],
    fetch_log: list[dict[str, Any]],
) -> None:
    """核实配方每一步都有合格（within）的实际取出记录，否则拒绝收档。"""
    reached = {entry["source"] for entry in fetch_log if entry.get("ok")}
    if not reached:
        raise HttpError(
            409, "field_evidence_unavailable",
            "所有现场台（及排程台）均无法取得现场证据，不能收档；借阅系统不接受无证据收档",
            {"fetch_log": fetch_log},
        )
    if not recipe:
        raise HttpError(
            409, "recipe_missing",
            f"未能从排程台/现场台取得卷 {roll_id} 的配方，无法核实每步取出，不能收档",
            {"roll_id": roll_id, "fetch_log": fetch_log},
        )
    qualified = {
        int(e["step_index"]) for e in evidence if e.get("verdict") == "within"
    }
    missing = [int(step["step_index"]) for step in recipe
               if int(step["step_index"]) not in qualified]
    if missing:
        raise HttpError(
            409, "qualified_evidence_missing",
            f"卷 {roll_id} 配方第 {missing} 步没有合格的实际取出记录"
            "（仅有计划、记录缺失、早取/晚取均不合格），不能收档",
            {"roll_id": roll_id, "missing_step_indices": missing,
             "qualified_step_indices": sorted(qualified), "fetch_log": fetch_log},
        )


def build_router(
    store: ArchiveStore,
    stations: Optional[dict[str, str]] = None,
    scheduler_url: Optional[str] = None,
    faults: Optional[FaultBoard] = None,
) -> Router:
    router = Router()
    faults = faults or FaultBoard()
    stations = stations or {}

    @router.get("/api/health")
    def health(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "service": "archive", "db": store.path,
                     "time": now_ts(), "stations": stations,
                     "scheduler_url": scheduler_url}

    @router.post("/api/sim/faults")
    def add_fault(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "rule": faults.add(req.body or {})}

    @router.get("/api/sim/faults")
    def list_faults(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "rules": faults.list()}

    @router.delete("/api/sim/faults/{rule_id}")
    def clear_fault(req: Request, rule_id: str) -> tuple[int, dict]:
        faults.clear(rule_id)
        return 200, {"ok": True}

    # -- 收档 ---------------------------------------------------------------
    @router.post("/api/rolls/intake")
    def intake(req: Request) -> tuple[int, dict]:
        body = req.body or {}
        if not body.get("op_id"):
            raise HttpError(400, "op_id_required", "写操作必须携带客户端幂等号 op_id")
        # 重送短路：重放时不再访问现场台（借阅期间现场台可能离线）
        try:
            replayed = store.replay_or_none(body["op_id"], body)
        except ArchiveError as err:
            _raise(err)
        if replayed is not None:
            return 200, {"ok": True, "replayed": True, **replayed}

        roll_id = body.get("roll_id")
        if not roll_id:
            raise HttpError(400, "bad_intake", "收档缺少 roll_id")
        recipe, evidence, fetch_log = gather_intake_evidence(roll_id, stations, scheduler_url)
        verify_intake(roll_id, recipe, evidence, fetch_log)
        try:
            result, is_replay = store.intake_roll(body, recipe, evidence, fetch_log)
        except ArchiveError as err:
            _raise(err)
        return 200, {"ok": True, "replayed": is_replay,
                     "message": "收档成功：配方每步均有合格实际取出证据，已随卷快照落库", **result}

    @router.get("/api/rolls")
    def list_rolls(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "rolls": store.list_rolls()}

    # -- 档案夹 --------------------------------------------------------------
    @router.get("/api/folders/lent")
    def lent_folders(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "folders": store.list_folders(status="lent")}

    @router.get("/api/folders")
    def list_folders(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "folders": store.list_folders(status=req.q("status"))}

    @router.get("/api/folders/{folder_id}")
    def folder_detail(req: Request, folder_id: str) -> tuple[int, dict]:
        folder = store.get_folder(folder_id)
        if folder is None:
            raise HttpError(404, "folder_not_found", f"档案夹不存在: {folder_id}")
        return 200, {"ok": True, "folder": folder}

    # -- 重装 ----------------------------------------------------------------
    @router.post("/api/remounts")
    def remount(req: Request) -> tuple[int, dict]:
        body = req.body or {}
        try:
            result, is_replay = store.remount(body)
        except ArchiveError as err:
            _raise(err)
        return 200, {"ok": True, "replayed": is_replay,
                     "message": ("重装成功：原夹退役，新夹在库，待领取单锁已按新布局迁移"
                                 if not is_replay else "幂等重送，返回原重装结果"),
                     **result}

    @router.get("/api/remounts")
    def list_remounts(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "remounts": store.list_remounts()}

    # -- 借阅单：预约/查询/领取/取消/归还 -------------------------------------
    @router.post("/api/loans")
    def create_loan(req: Request) -> tuple[int, dict]:
        body = req.body or {}
        try:
            result, is_replay = store.create_loan(body)
        except ArchiveError as err:
            _raise(err)
        return 200, {"ok": True, "replayed": is_replay,
                     "message": "预约已接受：覆盖全部申请帧的现存夹已一次锁定"
                                if not is_replay else "幂等重送，返回原预约结果",
                     "loan": result}

    @router.get("/api/loans")
    def list_loans(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "loans": store.list_loans(status=req.q("status"))}

    @router.get("/api/loans/{loan_id}")
    def loan_detail(req: Request, loan_id: str) -> tuple[int, dict]:
        loan = store.get_loan(loan_id)
        if loan is None:
            raise HttpError(404, "loan_not_found", f"借阅单不存在: {loan_id}")
        return 200, {"ok": True, "loan": loan}

    @router.get("/api/loans/{loan_id}/delivery-plan")
    def delivery_plan(req: Request, loan_id: str) -> tuple[int, dict]:
        try:
            plan = store.delivery_plan(loan_id)
        except ArchiveError as err:
            _raise(err)
        return 200, {"ok": True, **plan}

    @router.post("/api/loans/{loan_id}/pickup")
    def pickup(req: Request, loan_id: str) -> tuple[int, dict]:
        body = req.body or {}
        try:
            result, is_replay = store.pickup(loan_id, body)
        except ArchiveError as err:
            _raise(err)
        return 200, {"ok": True, "replayed": is_replay, **result}

    @router.post("/api/loans/{loan_id}/cancel")
    def cancel(req: Request, loan_id: str) -> tuple[int, dict]:
        body = req.body or {}
        try:
            result, is_replay = store.cancel(loan_id, body)
        except ArchiveError as err:
            _raise(err)
        return 200, {"ok": True, "replayed": is_replay, **result}

    @router.post("/api/loans/{loan_id}/return")
    def return_loan(req: Request, loan_id: str) -> tuple[int, dict]:
        body = req.body or {}
        try:
            result, is_replay = store.return_loan(loan_id, body)
        except ArchiveError as err:
            _raise(err)
        return 200, {"ok": True, "replayed": is_replay, **result}

    @router.get("/api/deliveries")
    def list_deliveries(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "deliveries": store.list_deliveries(req.q("loan_id"))}

    # -- 药液台账（管理员） ---------------------------------------------------
    @router.post("/api/solutions/adds")
    def solution_add(req: Request) -> tuple[int, dict]:
        try:
            result, is_replay = store.solution_add(req.body or {})
        except ArchiveError as err:
            _raise(err)
        return 200, {"ok": True, "replayed": is_replay, **result}

    @router.post("/api/solutions/transfers")
    def solution_transfer(req: Request) -> tuple[int, dict]:
        try:
            result, is_replay = store.solution_transfer(req.body or {})
        except ArchiveError as err:
            _raise(err)
        return 200, {"ok": True, "replayed": is_replay, **result}

    @router.post("/api/solutions/discards")
    def solution_discard(req: Request) -> tuple[int, dict]:
        try:
            result, is_replay = store.solution_discard(req.body or {})
        except ArchiveError as err:
            _raise(err)
        return 200, {"ok": True, "replayed": is_replay, **result}

    @router.post("/api/solutions/adds/{add_id}/correct")
    def solution_correct(req: Request, add_id: str) -> tuple[int, dict]:
        try:
            result, is_replay = store.solution_correct(add_id, req.body or {})
        except ArchiveError as err:
            _raise(err)
        return 200, {"ok": True, "replayed": is_replay, **result}

    @router.get("/api/solutions")
    def solutions(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "solutions": store.list_solutions(
            container_id=req.q("container_id"),
            current_only=req.q("current") in ("1", "true", "yes"))}

    @router.get("/api/solutions/{solution_id}")
    def solution_detail(req: Request, solution_id: str) -> tuple[int, dict]:
        sol = store.get_solution(solution_id)
        if sol is None:
            raise HttpError(404, "solution_not_found", f"药液编号不存在: {solution_id}")
        return 200, {"ok": True, "solution": sol}

    @router.get("/api/containers")
    def containers(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "containers": store.list_containers()}

    @router.get("/api/containers/{container_id}")
    def container_detail(req: Request, container_id: str) -> tuple[int, dict]:
        return 200, {"ok": True, "container": store.get_container(container_id)}

    @router.get("/api/solution-ops")
    def solution_ops(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, **store.list_solution_ops()}

    # -- 用液实绩导入（按已配置的现场台） --------------------------------------
    @router.post("/api/imports/field-usage")
    def import_field_usage(req: Request) -> tuple[int, dict]:
        body = req.body or {}
        if not body.get("op_id"):
            raise HttpError(400, "op_id_required", "写操作必须携带客户端幂等号 op_id")
        # 重送短路：重放不再访问现场台（已导入的记录日后判定无需现场台在线）
        try:
            replayed = store.replay_or_none(body["op_id"], body)
        except ArchiveError as err:
            _raise(err)
        if replayed is not None:
            return 200, {"ok": True, "replayed": True, **replayed}

        only_site = body.get("site_id")
        if only_site and only_site not in stations:
            raise HttpError(404, "station_unknown",
                            f"现场台 {only_site} 未配置（--station）", {"stations": stations})
        targets = {only_site: stations[only_site]} if only_site else dict(stations)
        if not targets:
            raise HttpError(409, "no_stations", "未配置任何现场台（--station），无法导入")
        site_events: list[dict[str, Any]] = []
        fetch_log: list[dict[str, Any]] = []
        for sid, url in sorted(targets.items()):
            base = url.rstrip("/")
            try:
                status, data = request_json("GET", base + "/api/events", timeout=8.0)
            except TransportError as exc:
                if only_site:
                    raise HttpError(409, "station_unreachable",
                                    f"现场台 {sid} 暂时不可达，本次导入未生效，可稍后重试: {exc}",
                                    {"site_id": sid})
                fetch_log.append({"site_id": sid, "ok": False, "error": str(exc)})
                continue
            if status != 200:
                if only_site:
                    raise HttpError(409, "station_unreachable",
                                    f"现场台 {sid} 返回 {status}，本次导入未生效",
                                    {"site_id": sid, "status": status})
                fetch_log.append({"site_id": sid, "ok": False, "status": status})
                continue
            events = data.get("events", [])
            fetch_log.append({"site_id": sid, "ok": True, "events": len(events)})
            site_events.append({"site_id": sid, "events": events})
        try:
            result, is_replay = store.import_field_usage(body, site_events)
        except ArchiveError as err:
            _raise(err)
        return 200, {"ok": True, "replayed": is_replay, "fetch_log": fetch_log, **result}

    @router.get("/api/usage/events")
    def usage_events(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "events": store.list_usage_events(
            site_id=req.q("site_id"), roll_id=req.q("roll_id"))}

    @router.get("/api/usage/exposures")
    def usage_exposures(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "exposures": store.list_exposures(roll_id=req.q("roll_id"))}

    @router.get("/api/rolls/{roll_id}/exposure")
    def roll_exposure(req: Request, roll_id: str) -> tuple[int, dict]:
        return 200, {"ok": True, **store.roll_exposure(roll_id)}

    # -- 停借通知（质检） ------------------------------------------------------
    @router.post("/api/notices")
    def notice_register(req: Request) -> tuple[int, dict]:
        try:
            result, is_replay = store.notice_register(req.body or {})
        except ArchiveError as err:
            _raise(err)
        return 200, {"ok": True, "replayed": is_replay, **result}

    @router.post("/api/notices/{notice_id}/lift")
    def notice_lift(req: Request, notice_id: str) -> tuple[int, dict]:
        try:
            result, is_replay = store.notice_lift(notice_id, req.body or {})
        except ArchiveError as err:
            _raise(err)
        return 200, {"ok": True, "replayed": is_replay, **result}

    @router.get("/api/notices")
    def notices(req: Request) -> tuple[int, dict]:
        active_only = req.q("status") == "active"
        return 200, {"ok": True, "notices": store.list_notices(active_only=active_only)}

    @router.get("/api/notices/{notice_id}/impact")
    def notice_impact(req: Request, notice_id: str) -> tuple[int, dict]:
        impact = store.notice_impact(notice_id)
        if impact is None:
            raise HttpError(404, "notice_not_found", f"停借通知不存在: {notice_id}")
        return 200, {"ok": True, **impact}

    return router


def create_server(db_path: str, host: str = "127.0.0.1", port: int = 8103,
                  stations: Optional[dict[str, str]] = None,
                  scheduler_url: Optional[str] = None,
                  faults: Optional[FaultBoard] = None) -> Any:
    store = ArchiveStore(db_path)
    router = build_router(store, stations=stations, scheduler_url=scheduler_url, faults=faults)
    server = make_server(router, host, port, faults)
    server.store = store  # type: ignore[attr-defined]
    return server


def main(argv: Optional[list[str]] = None) -> None:
    parser = argparse.ArgumentParser(description="摄影学校底片档案借阅台")
    parser.add_argument("--db", required=True, help="档案借阅台独立 SQLite 库路径")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8103)
    parser.add_argument("--station", action="append", default=[],
                        help="现场台，格式 SITE_ID=URL，可多次；仅收档核实证据时使用")
    parser.add_argument("--scheduler", default=None,
                        help="排程台 URL（可选，用于取卷配方权威版本）")
    args = parser.parse_args(argv)

    stations = {}
    for item in args.station:
        if "=" not in item:
            parser.error(f"--station 格式应为 SITE=URL，收到: {item}")
        sid, url = item.split("=", 1)
        stations[sid.strip()] = url.strip()

    server = create_server(args.db, args.host, args.port, stations=stations,
                           scheduler_url=args.scheduler)
    print(f"[archive] 底片档案借阅台启动: http://{args.host}:{args.port}  db={args.db}"
          f" stations={stations} scheduler={args.scheduler}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()

"""暗房现场台 HTTP 后端。

每个现场台独立进程、独立 SQLite 库，可随时重启；与排程台断开时，
仍可凭已摄入的处理单记录入槽/取出/清洗/封管等实绩。

跨台移交协议（与另一现场台直接 HTTP 交互）：
  1. 原台 POST /api/tubes/{tube}/seal  —— 先持久封管，取得封管凭据；
  2. 原台 POST /api/handoffs          —— 创建（幂等）移交授权；
  3. 原台 POST /api/handoffs/{id}/send —— 携带凭据调用目标台
     POST /api/handoffs/inbound；目标验签、核对已领处理单、落库并生成回执；
  4. 响应丢失时原台状态为 receipt_unknown，不重复授权；/resend 用同一
     handoff_id 重送，目标幂等返回原回执（保留原结果）；
  5. 目标台只有在收到对应管+凭据（存在 received 的 inbound handoff）后，
     才允许对跨场地到达的处理单记录入槽。

用法:
    python -m filmflow.field_app --db runtime/demo/field_d1.db \
        --site-id D1 --site-name 文华暗房 --port 8101 \
        --peer D2=http://127.0.0.1:8102
"""
from __future__ import annotations

import argparse
import json
import os
from typing import Any, Optional

from .httpkit import FaultBoard, HttpError, Request, Router, make_server, request_json
from .security import make_receipt, sign_seal, verify_seal
from .storage import FieldStore, new_id, now_ts
from .domain import parse_ts

SEAL_SECRET = os.environ.get("FILMFLOW_SEAL_SECRET", "filmflow-demo-seal-secret")


def build_router(store: FieldStore, secret: str = SEAL_SECRET,
                 faults: Optional[FaultBoard] = None) -> Router:
    router = Router()
    faults = faults or FaultBoard()
    site_id = store.site_id()

    # -- 基础 ---------------------------------------------------------------
    @router.get("/api/health")
    def health(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "service": "field", "site_id": store.site_id(),
                     "site_name": store.site_name(), "db": store.path, "time": now_ts()}

    @router.get("/api/meta")
    def meta(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "site_id": store.site_id(), "site_name": store.site_name(),
                     "peers": store.list_peers()}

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

    # -- 处理单 -------------------------------------------------------------
    @router.post("/api/orders/ingest")
    def ingest(req: Request) -> tuple[int, dict]:
        p = req.body or {}
        for key in ("order_id", "plan_id", "tube_id", "site_id", "roll_ids", "steps"):
            if key not in p:
                raise HttpError(400, "bad_order", f"处理单缺少字段: {key}")
        out = store.ingest_order(p)
        return 200, {"ok": True, **out}

    @router.post("/api/orders/plan-revision")
    def revise(req: Request) -> tuple[int, dict]:
        body = req.body or {}
        try:
            out = store.revise_order_steps(body["order_id"], body.get("revisions", []))
        except KeyError:
            raise HttpError(404, "order_not_found", f"处理单不存在: {body.get('order_id')}")
        return 200, {"ok": True, **out}

    @router.get("/api/orders")
    def orders(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "site_id": store.site_id(), "orders": store.list_orders()}

    @router.get("/api/orders/{order_id}")
    def order_detail(req: Request, order_id: str) -> tuple[int, dict]:
        order = store.get_order(order_id)
        if not order:
            raise HttpError(404, "order_not_found", f"处理单不存在: {order_id}")
        return 200, {"ok": True, "order": order}

    # -- 实绩事件 -----------------------------------------------------------
    def _roll_bounds(order: dict, roll_id: str, step_index: int) -> tuple[int, int]:
        for r in order.get("payload", {}).get("rolls", []):
            if r.get("roll_id") == roll_id:
                for s in r.get("recipe", []):
                    if int(s.get("step_index", -1)) == step_index:
                        return int(s["min_seconds"]), int(s["max_seconds"])
        step = store.get_step(order["order_id"], step_index)
        if step:
            return int(step["soak_min"]), int(step["soak_max"])
        raise HttpError(400, "bounds_missing", f"缺少卷 {roll_id} 工序 {step_index} 的浸泡上下界")

    def _receipt_gate(order: dict) -> None:
        inbound = order.get("inbound")
        if inbound and inbound.get("requires_receipt"):
            incoming = store.list_handoffs(direction="in", tube_id=order["tube_id"])
            allowed = any(
                h["status"] == "received"
                and h.get("to_site_id") == order["site_id"]
                and h.get("credential_verified")
                for h in incoming
            )
            if not allowed:
                raise HttpError(
                    409, "handoff_required",
                    f"管 {order['tube_id']} 跨场地到达本台，须先收到对应管及封管凭据并取得回执；"
                    "回执未明期间不得操作",
                    extra={"tube_id": order["tube_id"], "site_id": order["site_id"]},
                )

    @router.post("/api/events/enter")
    def enter_slot(req: Request) -> tuple[int, dict]:
        body = req.body or {}
        order_id = body.get("order_id")
        step_index = int(body.get("step_index", -1))
        order = store.get_order(order_id) if order_id else None
        if not order:
            raise HttpError(404, "order_not_found", f"处理单不存在: {order_id}")
        if not store.get_step(order_id, step_index):
            raise HttpError(404, "step_not_found", f"处理单 {order_id} 没有工序 {step_index}")
        _receipt_gate(order)
        if store.has_event(order_id, step_index, "enter"):
            raise HttpError(409, "event_exists", "该工序已有入槽记录，实绩不得重复登记/改写")
        solution_id = body.get("solution_id")
        if solution_id is not None and (not isinstance(solution_id, str) or not solution_id.strip()):
            raise HttpError(400, "bad_solution_id",
                            "solution_id（药液编号）必须是非空字符串；"
                            "只凭计划不能登记用液，编号随实际入槽记录保存")
        at = parse_ts(body.get("at")) or now_ts()
        reported_at = parse_ts(body.get("reported_at")) or at
        event_id = body.get("event_id") or new_id("EVT")
        ev = store.add_event(
            event_id, order, step_index, "enter", at, reported_at,
            payload={"operator": body.get("operator", "现场操作员"), "note": body.get("note", "")},
            solution_id=(solution_id.strip() if isinstance(solution_id, str) else None),
        )
        msg = "已记录实际入槽"
        if solution_id:
            msg += f"，药液编号 {solution_id.strip()} 已随入槽实绩保存（断开档案台也可登记）"
        return 200, {"ok": True, "event": ev, "message": msg}

    @router.post("/api/events/remove")
    def remove_slot(req: Request) -> tuple[int, dict]:
        body = req.body or {}
        order_id = body.get("order_id")
        step_index = int(body.get("step_index", -1))
        order = store.get_order(order_id) if order_id else None
        if not order:
            raise HttpError(404, "order_not_found", f"处理单不存在: {order_id}")
        enter_ev = store.get_lifecycle_event(order_id, step_index, "enter")
        if not enter_ev:
            raise HttpError(409, "enter_missing", "尚未记录入槽，不能登记取出")
        if store.has_event(order_id, step_index, "remove"):
            raise HttpError(409, "event_exists", "该工序已有取出记录；已取出的卷不得补记成仍在原槽")

        roll_time_map: dict[str, int] = {}
        explicit_rolls = body.get("rolls")
        if explicit_rolls is not None:
            # 显式逐卷取出：只登记本次实际取出的卷（例如超窗卷已退出后续，
            # 存活卷单独续排时不会把已剔除卷补记到本工序）。
            target_ids: list[str] = []
            for item in explicit_rolls:
                rid = item.get("roll_id")
                if rid not in order["roll_ids"]:
                    raise HttpError(400, "unknown_roll", f"卷 {rid} 不属于处理单 {order_id}")
                target_ids.append(rid)
                roll_time_map[rid] = parse_ts(item.get("at")) or enter_ev["occurred_at"]
        else:
            # 未逐卷上报时，按管级取出时刻为单内每一卷生成实际时长
            target_ids = list(order["roll_ids"])

        tube_at = parse_ts(body.get("at"))
        if tube_at is None:
            tube_at = max(roll_time_map.values()) if roll_time_map else enter_ev["occurred_at"]
        reported_at = parse_ts(body.get("reported_at")) or now_ts()
        enter_at = int(enter_ev["occurred_at"])

        roll_actuals = []
        verdict_counts = {"within": 0, "early": 0, "late": 0}
        for rid in target_ids:
            rat = roll_time_map.get(rid, tube_at)
            lo, hi = _roll_bounds(order, rid, step_index)
            soak = int(rat - enter_at)
            if soak < lo:
                verdict = "early"
            elif soak > hi:
                verdict = "late"
            else:
                verdict = "within"
            verdict_counts[verdict] += 1
            roll_actuals.append({
                "roll_id": rid, "at": rat, "soak_seconds": soak,
                "verdict": verdict, "bound_min": lo, "bound_max": hi,
            })

        event_id = body.get("event_id") or new_id("EVT")
        ev = store.add_event(
            event_id, order, step_index, "remove", tube_at, reported_at,
            roll_actuals=roll_actuals,
            payload={
                "operator": body.get("operator", "现场操作员"),
                "note": body.get("note", ""),
                "report_lag_seconds": int(reported_at - tube_at),
                "verdict_counts": verdict_counts,
            },
        )
        return 200, {
            "ok": True, "event": ev, "verdict_counts": verdict_counts,
            "message": "已按实际时长逐卷判定晚取/早取",
        }

    @router.post("/api/events/clean")
    def clean_slot(req: Request) -> tuple[int, dict]:
        body = req.body or {}
        order_id = body.get("order_id")
        step_index = int(body.get("step_index", -1))
        order = store.get_order(order_id) if order_id else None
        if not order:
            raise HttpError(404, "order_not_found", f"处理单不存在: {order_id}")
        if not store.get_lifecycle_event(order_id, step_index, "remove"):
            raise HttpError(409, "remove_missing", "尚未记录取出，不能登记槽体清洗完成")
        if store.has_event(order_id, step_index, "clean"):
            raise HttpError(409, "event_exists", "该工序清洗已登记")
        at = parse_ts(body.get("at")) or now_ts()
        reported_at = parse_ts(body.get("reported_at")) or at
        event_id = body.get("event_id") or new_id("EVT")
        ev = store.add_event(
            event_id, order, step_index, "clean", at, reported_at,
            payload={"operator": body.get("operator", "现场操作员"), "note": body.get("note", "")},
        )
        updated = store.get_order(order_id)
        return 200, {"ok": True, "event": ev, "order_status": updated["status"] if updated else None,
                    "message": "清洗完成，槽位方可办理下一批"}

    @router.get("/api/events")
    def events(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True,
                     "events": store.list_events(order_id=req.q("order_id"), tube_id=req.q("tube_id"))}

    @router.get("/api/export/state")
    def export_state(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, **store.export_state()}

    # -- 槽位状态 -----------------------------------------------------------
    @router.get("/api/slots")
    def slots(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "slots": store.list_slots()}

    @router.get("/api/slots/{slot_id}/status")
    def slot_status(req: Request, slot_id: str) -> tuple[int, dict]:
        status = store.slot_status(slot_id)
        if not status:
            raise HttpError(404, "slot_not_found", f"槽位不在本台目录: {slot_id}")
        return 200, {"ok": True, "slot_status": status}

    # -- 封管 ---------------------------------------------------------------
    @router.post("/api/tubes/{tube_id}/seal")
    def seal_tube(req: Request, tube_id: str) -> tuple[int, dict]:
        body = req.body or {}
        order_id = body.get("order_id")
        order = store.get_order(order_id) if order_id else None
        if order_id and not order:
            raise HttpError(404, "order_not_found", f"处理单不存在: {order_id}")
        if order and order["tube_id"] != tube_id:
            raise HttpError(400, "tube_order_mismatch", "处理单与管号不一致")
        at = parse_ts(body.get("at")) or now_ts()
        latest = store.latest_seal(tube_id)
        seq = int(latest["seq"]) + 1 if latest else 1
        credential = sign_seal(tube_id, seq, at, secret)
        seal = store.seal_tube(tube_id, order_id, store.site_id(), at, credential)
        return 200, {"ok": True, "seal": seal,
                    "message": "管已持久封管，封管凭据已落库；此后方可发起跨台移交授权"}

    @router.get("/api/tubes/{tube_id}/seal")
    def get_seal(req: Request, tube_id: str) -> tuple[int, dict]:
        seal = store.latest_seal(tube_id)
        if not seal:
            raise HttpError(404, "seal_not_found", f"本台没有管 {tube_id} 的封管记录")
        return 200, {"ok": True, "seal": seal}

    @router.get("/api/tubes/{tube_id}/seals")
    def list_seals(req: Request, tube_id: str) -> tuple[int, dict]:
        return 200, {"ok": True, "seals": store.list_seals(tube_id)}

    # -- 跨台移交 -----------------------------------------------------------
    @router.post("/api/handoffs")
    def create_handoff(req: Request) -> tuple[int, dict]:
        body = req.body or {}
        tube_id = body.get("tube_id")
        to_site = body.get("to_site_id")
        if not tube_id or not to_site:
            raise HttpError(400, "bad_handoff", "缺少 tube_id / to_site_id")
        seal = store.latest_seal(tube_id)
        if not seal:
            raise HttpError(409, "seal_required",
                            f"原台必须先对管 {tube_id} 持久封管，才能创建移交授权")
        existing = store.find_out_handoff(tube_id, to_site)
        if existing and existing["status"] in ("created", "sent", "receipt_unknown", "received"):
            # 回执未明期间不得重复授权：复用同一条移交，不新建
            return 200, {"ok": True, "reused": True, "handoff": existing,
                         "message": "已有移交授权，按幂等规则复用，不重复授权"}
        at = parse_ts(body.get("at")) or int(seal["sealed_at"])
        handoff_id = f"HO-{tube_id}-S{seal['seq']}"
        h = store.create_out_handoff(
            handoff_id, tube_id, store.site_id(), to_site, body.get("route_id"),
            seal["credential"], at,
        )
        return 200, {"ok": True, "reused": False, "handoff": h,
                     "message": "移交授权已持久化，可调用 /send 送达目标台"}

    @router.get("/api/handoffs")
    def list_handoffs(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True,
                     "handoffs": store.list_handoffs(
                         direction=req.q("direction"), tube_id=req.q("tube_id"))}

    @router.get("/api/handoffs/inbound/{handoff_id}")
    def inbound_lookup(req: Request, handoff_id: str) -> tuple[int, dict]:
        h = store.get_handoff(handoff_id)
        if not h or h["direction"] != "in":
            raise HttpError(404, "handoff_not_found", f"目标台没有移交记录: {handoff_id}")
        receipt = {"receipt_id": h["receipt_id"], "receipt_token": h["receipt_token"]}
        return 200, {"ok": True, "handoff": h, "receipt": receipt}

    @router.post("/api/handoffs/inbound")
    def inbound_receive(req: Request) -> tuple[int, dict]:
        env = req.body or {}
        for key in ("handoff_id", "tube_id", "from_site_id", "to_site_id", "seal_credential"):
            if not env.get(key):
                raise HttpError(400, "bad_envelope", f"移交报文缺少字段: {key}")
        if env["to_site_id"] != store.site_id():
            raise HttpError(409, "wrong_target",
                            f"本台是 {store.site_id()}，报文目标为 {env['to_site_id']}")
        claims = verify_seal(env["seal_credential"], secret)
        if not claims or claims.get("tube_id") != env["tube_id"]:
            raise HttpError(401, "bad_seal_credential", "封管凭据验真失败或与管号不符")
        order_here = next(
            (o for o in store.list_orders()
             if o["tube_id"] == env["tube_id"] and o["site_id"] == store.site_id() and o.get("inbound")),
            None,
        )
        if not order_here:
            raise HttpError(409, "order_not_issued",
                            f"本台没有管 {env['tube_id']} 到达 {store.site_id()} 的已领处理单，不能接收")
        receipt = make_receipt(env["handoff_id"], secret)
        at = parse_ts(env.get("at")) or now_ts()
        h, replayed = store.receive_inbound(env, True, receipt, at)
        return 200, {
            "ok": True, "replayed": replayed, "receipt": receipt, "handoff": h,
            "message": "回执重送，保留原结果" if replayed else "目标已收到对应管及封管凭据，回执已生成",
        }

    def _deliver(handoff_id: str) -> tuple[int, dict]:
        h = store.get_handoff(handoff_id)
        if not h or h["direction"] != "out":
            raise HttpError(404, "handoff_not_found", f"原台没有移交记录: {handoff_id}")
        peer_url = store.peer_url(h["to_site_id"])
        if not peer_url:
            raise HttpError(400, "peer_unknown",
                            f"本台未配置目标场地 {h['to_site_id']} 的地址（--peer）")
        envelope = {
            "handoff_id": h["handoff_id"],
            "tube_id": h["tube_id"],
            "from_site_id": h["from_site_id"],
            "to_site_id": h["to_site_id"],
            "route_id": h.get("route_id"),
            "seal_credential": h["seal_credential"],
            "at": now_ts(),
        }
        url = peer_url.rstrip("/") + "/api/handoffs/inbound"
        try:
            status, data = request_json("POST", url, envelope, timeout=6.0)
        except Exception as exc:  # TransportError：结果不确定（含回执丢失）
            updated = store.update_handoff_delivery(
                handoff_id, "receipt_unknown", now_ts(), error=str(exc),
                log_action="delivery_uncertain",
                log_detail=f"送达结果不明（可能回执丢失）: {exc}",
            )
            return 200, {"ok": True, "delivery": "uncertain", "handoff": updated, "error": str(exc),
                         "hint": "用 /api/handoffs/{id}/resend 以同一 handoff_id 重送，不会重复授权"}
        if 200 <= status < 300 and data.get("receipt"):
            updated = store.update_handoff_delivery(
                handoff_id, "received", now_ts(), receipt=data["receipt"],
                log_action="receipt_received",
                log_detail=data.get("message", "目标台回执已确认"),
            )
            return 200, {"ok": True, "delivery": "delivered", "handoff": updated,
                         "target_response": data}
        updated = store.update_handoff_delivery(
            handoff_id, "failed", now_ts(), error=json.dumps(data, ensure_ascii=False)[:600],
            log_action="delivery_rejected", log_detail=f"目标返回 {status}")
        return 502, {"ok": False, "delivery": "rejected", "status": status,
                     "handoff": updated, "target_response": data}

    @router.post("/api/handoffs/{handoff_id}/send")
    def send_handoff(req: Request, handoff_id: str) -> tuple[int, dict]:
        return _deliver(handoff_id)

    @router.post("/api/handoffs/{handoff_id}/resend")
    def resend_handoff(req: Request, handoff_id: str) -> tuple[int, dict]:
        return _deliver(handoff_id)

    @router.get("/api/handoffs/{handoff_id}")
    def handoff_detail(req: Request, handoff_id: str) -> tuple[int, dict]:
        h = store.get_handoff(handoff_id)
        if not h:
            raise HttpError(404, "handoff_not_found", f"移交记录不存在: {handoff_id}")
        return 200, {"ok": True, "handoff": h}

    return router


def create_server(db_path: str, host: str = "127.0.0.1", port: int = 8101,
                  site_id: str = "FIELD", site_name: Optional[str] = None,
                  peers: Optional[dict[str, str]] = None,
                  secret: str = SEAL_SECRET) -> Any:
    store = FieldStore(db_path)
    store.configure_site(site_id, site_name, peers or {})
    faults = FaultBoard()
    router = build_router(store, secret=secret, faults=faults)
    server = make_server(router, host, port, faults)
    server.store = store  # type: ignore[attr-defined]
    return server


def main(argv: Optional[list[str]] = None) -> None:
    parser = argparse.ArgumentParser(description="胶片处理管系统 - 暗房现场台")
    parser.add_argument("--db", required=True, help="本台独立 SQLite 库路径")
    parser.add_argument("--site-id", required=True, help="场地编号，如 D1")
    parser.add_argument("--site-name", default=None)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--peer", action="append", default=[],
                        help="对端现场台，格式 SITE_ID=http://127.0.0.1:8102，可多次")
    args = parser.parse_args(argv)

    peers = {}
    for item in args.peer:
        if "=" not in item:
            parser.error(f"--peer 格式应为 SITE=URL，收到: {item}")
        pid, url = item.split("=", 1)
        peers[pid.strip()] = url.strip()

    server = create_server(args.db, args.host, args.port, args.site_id, args.site_name, peers)
    print(f"[field:{args.site_id}] 现场台启动: http://{args.host}:{args.port}  db={args.db} peers={peers}",
          flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()

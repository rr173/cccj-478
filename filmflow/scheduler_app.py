"""排程台 HTTP 后端：主数据、排程/评估、处理单下发、实绩续排。

独立进程、独立 SQLite 库（scheduler.db）。
用法:
    python -m filmflow.scheduler_app --db runtime/demo/scheduler.db --port 8100 \
        [--seed-demo]
"""
from __future__ import annotations

import argparse
import json
import os
import time
from typing import Any, Optional

from .domain import Roll, Route, Site, Slot, parse_ts
from .httpkit import FaultBoard, HttpError, Request, Router, make_server, request_json, wait_health
from .planner import build_request, public_plan, solve
from .replan import replan_from_actuals
from .seed import demo_scenario
from .storage import SchedulerStore, now_ts

SEAL_SECRET = os.environ.get("FILMFLOW_SEAL_SECRET", "filmflow-demo-seal-secret")


# ---------------------------------------------------------------------------
# 从库中装载排程请求
# ---------------------------------------------------------------------------

def load_request(
    store: SchedulerStore,
    now: int,
    roll_ids: Optional[list[str]] = None,
    deadline_offset: Optional[int] = None,
    deadline_at: Optional[int] = None,
    disable_slot_types: Optional[list[str]] = None,
    tube_capacity: Optional[int] = None,
) -> Any:
    sites = [Site(site_id=r["site_id"], name=r["name"] or r["site_id"]) for r in store.list_sites()]
    slots = [
        Slot(
            slot_id=r["slot_id"], site_id=r["site_id"], slot_type=r["slot_type"],
            capacity_rolls=int(r["capacity_rolls"]), clean_seconds=int(r["clean_seconds"] or 0),
            active=bool(r["active"]),
        )
        for r in store.list_slots()
    ]
    routes = [
        Route(
            route_id=r["route_id"], from_site_id=r["from_site_id"],
            to_site_id=r["to_site_id"], travel_seconds=int(r["travel_seconds"]),
        )
        for r in store.list_routes()
    ]
    roll_dicts = store.list_rolls(roll_ids)
    rolls = [Roll.from_dict(d) for d in roll_dicts]
    if deadline_at is not None:
        rolls = [
            Roll(roll_id=r.roll_id, label=r.label, recipe=r.recipe, deadline_at=deadline_at,
                 release_at=r.release_at)
            for r in rolls
        ]
    elif deadline_offset is not None:
        rolls = [
            Roll(roll_id=r.roll_id, label=r.label, recipe=r.recipe,
                 deadline_at=now + int(deadline_offset), release_at=r.release_at)
            for r in rolls
        ]
    if disable_slot_types:
        banned = set(disable_slot_types)
        slots = [s for s in slots if s.slot_type not in banned]
    cap = tube_capacity or int(store.get_meta("tube_capacity", "4") or 4)
    return build_request(sites, slots, routes, rolls, now, tube_capacity=cap)


def order_payloads(store: SchedulerStore, plan_row: dict[str, Any]) -> list[dict[str, Any]]:
    """把计划的「管×场地到访」展开为发给现场台的处理单载荷。"""
    result = plan_row["result"]
    roll_map = {r["roll_id"]: r for r in store.list_rolls()}
    slots_by_site: dict[str, list[dict]] = {}
    for sl in store.list_slots():
        slots_by_site.setdefault(sl["site_id"], []).append(sl)

    payloads = []
    for tube in result["tubes"]:
        visits = tube["venue_visits"]
        route_summary = []
        for seq, visit in enumerate(visits):
            site_id = visit["site_id"]
            order_id = f"ORD-{tube['tube_id']}-{site_id}"
            route_summary.append(
                {
                    "site_id": site_id,
                    "order_id": order_id,
                    "step_indices": visit["step_indices"],
                    "start_enter_at": visit["start_enter_at"],
                    "clean_end_at": visit["clean_end_at"],
                }
            )
        for seq, visit in enumerate(visits):
            site_id = visit["site_id"]
            order_id = f"ORD-{tube['tube_id']}-{site_id}"
            own_step_recs = [st for st in tube["steps"] if st["site_id"] == site_id]
            own_step_recs.sort(key=lambda st: st["step_index"])
            inbound = None
            if seq > 0:
                first = own_step_recs[0]
                inbound = {
                    "from_site_id": first.get("transport_from_site") or visits[seq - 1]["site_id"],
                    "route_id": first.get("route_id"),
                    "requires_receipt": True,
                }
            payloads.append(
                {
                    "order_id": order_id,
                    "plan_id": plan_row["plan_id"],
                    "tube_id": tube["tube_id"],
                    "site_id": site_id,
                    "visit_seq": seq,
                    "roll_ids": list(tube["roll_ids"]),
                    "rolls": [roll_map[rid] for rid in tube["roll_ids"] if rid in roll_map],
                    "steps": [
                        {
                            "step_index": st["step_index"],
                            "slot_type": st["slot_type"],
                            "slot_id": st["slot_id"],
                            "soak_seconds": st["soak_seconds"],
                            "soak_min": st["soak_min"],
                            "soak_max": st["soak_max"],
                            "enter_at": st["enter_at"],
                            "remove_at": st["remove_at"],
                            "clean_end_at": st["clean_end_at"],
                        }
                        for st in own_step_recs
                    ],
                    "site_slots": slots_by_site.get(site_id, []),
                    "route_summary": route_summary,
                    "inbound": inbound,
                    "created_at": now_ts(),
                }
            )
    return payloads


# ---------------------------------------------------------------------------
# 应用装配
# ---------------------------------------------------------------------------

def create_server(db_path: str, host: str = "127.0.0.1", port: int = 8100,
                  secret: str = SEAL_SECRET) -> Any:
    store = SchedulerStore(db_path)
    router = Router()
    faults = FaultBoard()

    @router.get("/api/health")
    def health(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "service": "scheduler", "db": store.path, "time": now_ts(),
                     "secret_configured": bool(secret)}

    @router.post("/api/demo/seed")
    def seed(req: Request) -> tuple[int, dict]:
        scenario = demo_scenario()
        counts = store.seed_demo(scenario)
        return 200, {"ok": True, "scenario_id": scenario["scenario_id"], "base_ts": scenario["base_ts"],
                     "base_iso": scenario["base_iso"], "counts": counts}

    @router.get("/api/catalog")
    def catalog(req: Request) -> tuple[int, dict]:
        return 200, {
            "base_ts": store.base_ts(),
            "tube_capacity": int(store.get_meta("tube_capacity", "4") or 4),
            "sites": store.list_sites(),
            "slots": store.list_slots(),
            "routes": store.list_routes(),
            "stations": store.list_stations(),
            "rolls": store.list_rolls(),
        }

    @router.post("/api/plans")
    def create_plan(req: Request) -> tuple[int, dict]:
        body = req.body or {}
        base = store.base_ts() or now_ts()
        now = parse_ts(body.get("now")) or base
        rq = load_request(
            store, now,
            roll_ids=body.get("roll_ids"),
            deadline_offset=body.get("deadline_offset_seconds"),
            deadline_at=parse_ts(body.get("deadline_at")) if body.get("deadline_at") else None,
            disable_slot_types=body.get("disable_slot_types"),
            tube_capacity=body.get("tube_capacity"),
        )
        result = public_plan(solve(rq))
        saved = store.save_plan(
            result,
            {"now": now, "roll_ids": body.get("roll_ids"), "kind": "initial"},
            kind="initial", as_of=now,
        )
        return 200, {"ok": True, "plan_id": saved["plan_id"], "version": saved["version"],
                     "feasible": result["feasible"], "plan": result}

    @router.post("/api/plans/evaluate")
    def evaluate(req: Request) -> tuple[int, dict]:
        body = req.body or {}
        base = store.base_ts() or now_ts()
        now = parse_ts(body.get("now")) or base
        rq = load_request(
            store, now,
            roll_ids=body.get("roll_ids"),
            deadline_offset=body.get("deadline_offset_seconds"),
            deadline_at=parse_ts(body.get("deadline_at")) if body.get("deadline_at") else None,
            disable_slot_types=body.get("disable_slot_types"),
        )
        result = public_plan(solve(rq))
        return 200, {"ok": True, "now": now, "feasible": result["feasible"],
                    "unsettled": result["unsettled"], "plan": result if result["feasible"] else None}

    @router.get("/api/plans")
    def plans_list(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "plans": store.list_plans()}

    @router.get("/api/plans/{plan_id}")
    def plan_get(req: Request, plan_id: str) -> tuple[int, dict]:
        plan = store.get_plan(plan_id)
        if not plan:
            raise HttpError(404, "plan_not_found", f"计划不存在: {plan_id}")
        return 200, {"ok": True, "plan": plan}

    @router.post("/api/orders/dispatch")
    def dispatch(req: Request) -> tuple[int, dict]:
        body = req.body or {}
        plan_row = store.get_plan(body["plan_id"]) if body.get("plan_id") else store.latest_plan()
        if not plan_row:
            raise HttpError(404, "no_plan", "还没有可下发的计划，请先 POST /api/plans")
        payloads = order_payloads(store, plan_row)
        store.upsert_orders_for_plan(plan_row, payloads)

        results = []
        for p in payloads:
            station = store.get_station(p["site_id"])
            if not station:
                results.append({"order_id": p["order_id"], "site_id": p["site_id"], "ok": False,
                                 "error": "排程台未配置该场地现场台地址"})
                store.add_dispatch_log(p["order_id"], "", False, None, "no station")
                store.mark_order_dispatched(p["order_id"], False)
                continue
            url = station["base_url"].rstrip("/") + "/api/orders/ingest"
            try:
                status, data = request_json("POST", url, p, timeout=10)
                ok = 200 <= status < 300 and data.get("ok", True) is not False
                err = None if ok else json.dumps(data, ensure_ascii=False)[:600]
            except Exception as exc:  # TransportError
                status, data, ok, err = None, {"error": str(exc)}, False, str(exc)
            store.add_dispatch_log(p["order_id"], url, ok, status, err)
            store.mark_order_dispatched(p["order_id"], ok)
            results.append({"order_id": p["order_id"], "site_id": p["site_id"], "station_url": url,
                            "ok": ok, "status": status, "response": data})
        failed = [r for r in results if not r["ok"]]
        return 200, {"ok": not failed, "plan_id": plan_row["plan_id"],
                     "dispatched": results, "failed_count": len(failed)}

    @router.post("/api/plans/replan")
    def replan(req: Request) -> tuple[int, dict]:
        body = req.body or {}
        as_of = parse_ts(body.get("as_of")) or now_ts()
        based = store.get_plan(body["based_on_plan_id"]) if body.get("based_on_plan_id") else store.latest_plan()
        if not based:
            raise HttpError(404, "no_plan", "没有可续排的基准计划")

        pull_info = []
        events = body.get("events")
        if events is None:
            events = []
            for st in store.list_stations():
                url = st["base_url"].rstrip("/") + "/api/export/state"
                try:
                    status, data = request_json("GET", url, timeout=8)
                    if status == 200:
                        evs = data.get("events", [])
                        events.extend(evs)
                        pull_info.append({"site_id": st["site_id"], "ok": True,
                                          "events": len(evs), "orders": len(data.get("orders", []))})
                    else:
                        pull_info.append({"site_id": st["site_id"], "ok": False, "status": status})
                except Exception as exc:
                    pull_info.append({"site_id": st["site_id"], "ok": False, "error": str(exc)})

        master = [Roll.from_dict(d) for d in store.list_rolls()]
        sites = [Site(site_id=r["site_id"], name=r["name"] or r["site_id"]) for r in store.list_sites()]
        slots = [Slot(slot_id=r["slot_id"], site_id=r["site_id"], slot_type=r["slot_type"],
                      capacity_rolls=int(r["capacity_rolls"]), clean_seconds=int(r["clean_seconds"] or 0),
                      active=bool(r["active"])) for r in store.list_slots()]
        routes = [Route(route_id=r["route_id"], from_site_id=r["from_site_id"],
                        to_site_id=r["to_site_id"], travel_seconds=int(r["travel_seconds"]))
                  for r in store.list_routes()]
        cap = int(store.get_meta("tube_capacity", "4") or 4)

        analysis = replan_from_actuals(
            master, based["result"], events, as_of, sites, slots, routes, tube_capacity=cap
        )

        new_plan_row = store.save_plan(
            analysis["plan"],
            {"as_of": as_of, "based_on": based["plan_id"], "event_count": len(events)},
            kind="replan", based_on=based["plan_id"], as_of=as_of,
        )
        run = store.save_replan(as_of, based["plan_id"],
                                {"event_count": len(events), "pull": pull_info}, analysis)

        push_info = []
        if body.get("push") and analysis["plan"].get("feasible"):
            for tube in analysis["plan"].get("tubes", []):
                for st in tube["steps"]:
                    order_id = f"ORD-{tube['tube_id']}-{st['site_id']}"
                    station = store.get_station(st["site_id"])
                    if not station:
                        continue
                    url = station["base_url"].rstrip("/") + "/api/orders/plan-revision"
                    payload = {
                        "order_id": order_id,
                        "revisions": [{
                            "step_index": st["step_index"],
                            "enter_at": st["enter_at"], "remove_at": st["remove_at"],
                            "clean_end_at": st["clean_end_at"],
                        }],
                    }
                    try:
                        status, data = request_json("POST", url, payload, timeout=8)
                        push_info.append({"order_id": order_id, "ok": 200 <= status < 300,
                                          "status": status, "response": data})
                    except Exception as exc:
                        push_info.append({"order_id": order_id, "ok": False, "error": str(exc)})

        return 200, {
            "ok": True,
            "replan_id": run["replan_id"],
            "plan_id": new_plan_row["plan_id"],
            "based_on": based["plan_id"],
            "pull": pull_info,
            "event_count": len(events),
            "push": push_info,
            **analysis,
        }

    @router.post("/api/sim/faults")
    def add_fault(req: Request) -> tuple[int, dict]:
        rule = req.body or {}
        return 200, {"ok": True, "rule": faults.add(rule)}

    @router.get("/api/sim/faults")
    def list_faults(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "rules": faults.list()}

    server = make_server(router, host, port, faults)
    server.store = store  # type: ignore[attr-defined]
    return server


def main(argv: Optional[list[str]] = None) -> None:
    parser = argparse.ArgumentParser(description="胶片处理管系统 - 排程台")
    parser.add_argument("--db", default=os.path.join("data", "scheduler.db"))
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8100)
    parser.add_argument("--seed-demo", action="store_true", help="启动时写入演示场景数据")
    args = parser.parse_args(argv)

    store = SchedulerStore(args.db)
    if args.seed_demo:
        counts = store.seed_demo(demo_scenario())
        print(f"[scheduler] 演示数据已写入 {args.db}: {counts}", flush=True)
    server = create_server(args.db, args.host, args.port)
    print(f"[scheduler] 排程台启动: http://{args.host}:{args.port}  db={args.db}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()

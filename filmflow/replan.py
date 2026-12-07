"""从现场实绩续排。

铁律
----
* 实际入槽/取出/清洗/封管只作为既成事实读取，绝不被计划改写；
* 晚取/早取按每一卷自己的浸泡上下界逐卷判定（within/early/late）；
* 一旦某卷在某工序超窗（early/late），该卷退出后续排程并上报；
* 已取出的工序不会出现在新计划里（不补记回原槽），只为仍可达成的卷
  重排「尚未取出」的后续工序；
* 槽位占用以已上报的实绩生命周期为准：未闭合的槽在续排中直接禁用。
"""
from __future__ import annotations

from typing import Any, Optional

from .domain import PlanRequest, Roll, StepSpec, iso
from .planner import solve, public_plan


def collect_verdicts(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rows = []
    for ev in events:
        if ev.get("kind") != "remove":
            continue
        for ra in ev.get("roll_actuals", []):
            rows.append(
                {
                    "roll_id": ra["roll_id"],
                    "tube_id": ev.get("tube_id"),
                    "order_id": ev.get("order_id"),
                    "site_id": ev.get("site_id"),
                    "step_index": int(ev["step_index"]),
                    "at": ra["at"],
                    "soak_seconds": ra["soak_seconds"],
                    "verdict": ra["verdict"],
                    "bound_min": ra["bound_min"],
                    "bound_max": ra["bound_max"],
                    "event_id": ev["event_id"],
                    "reported_at": ev.get("reported_at"),
                    "occurred_at": ev.get("occurred_at"),
                }
            )
    return rows


def slot_bookkeeping(
    events: list[dict[str, Any]],
    clean_seconds_by_slot: Optional[dict[str, int]] = None,
) -> tuple[dict[str, int], set[str], list[dict[str, Any]]]:
    """从实绩事件重建槽日历与未闭合槽。

    返回 (initial_cal[slot]=已占用到的时刻, blocked_slots, lifecycles)。
    """
    clean_seconds_by_slot = clean_seconds_by_slot or {}
    lifecycles: dict[tuple[str, int], dict[str, Any]] = {}
    for ev in events:
        key = (ev.get("order_id", ""), int(ev.get("step_index", -1)))
        lc = lifecycles.setdefault(
            key,
            {"slot_id": ev.get("slot_id"), "site_id": ev.get("site_id"), "tube_id": ev.get("tube_id")},
        )
        lc[ev["kind"]] = ev
        if ev.get("slot_id"):
            lc["slot_id"] = ev["slot_id"]

    cal: dict[str, int] = {}
    blocked: set[str] = set()
    out_lc = []
    for key, lc in lifecycles.items():
        sid = lc.get("slot_id")
        out_lc.append({"key": key, **{k: (v.get("event_id") if isinstance(v, dict) else v) for k, v in lc.items()}})
        if not sid:
            continue
        enter = lc.get("enter")
        remove = lc.get("remove")
        clean = lc.get("clean")
        if clean:
            cal[sid] = max(cal.get(sid, 0), int(clean["occurred_at"]))
        elif remove:
            # 取出已报、清洗未报：按该槽清洗复位时长保守占用
            tail = int(clean_seconds_by_slot.get(sid, 0))
            cal[sid] = max(cal.get(sid, 0), int(remove["occurred_at"]) + tail)
        elif enter:
            # 入槽后取出尚未上报 —— 取出迟报前槽仍占用，续排不得派新批
            blocked.add(sid)
    return cal, blocked, out_lc


def replan_from_actuals(
    master_rolls: list[Roll],
    plan_result: dict[str, Any],
    events: list[dict[str, Any]],
    as_of: int,
    sites: list[Any],
    slots: list[Any],
    routes: list[Any],
    tube_capacity: int = 4,
) -> dict[str, Any]:
    roll_map = {r.roll_id: r for r in master_rolls}
    verdicts = collect_verdicts(events)

    breach_map: dict[str, dict[str, Any]] = {}
    for v in verdicts:
        if v["verdict"] in ("early", "late") and v["roll_id"] not in breach_map:
            breach_map[v["roll_id"]] = {
                "roll_id": v["roll_id"],
                "tube_id": v["tube_id"],
                "step_index": v["step_index"],
                "slot_type": _slot_type_of(plan_result, v["tube_id"], v["step_index"]),
                "verdict": v["verdict"],
                "soak_seconds": v["soak_seconds"],
                "bound_min": v["bound_min"],
                "bound_max": v["bound_max"],
                "actual_at": v["at"],
                "occurred_at": v["occurred_at"],
                "reported_at": v["reported_at"],
                "report_lag_seconds": (
                    int(v["reported_at"] - v["occurred_at"])
                    if v.get("reported_at") is not None and v.get("occurred_at") is not None
                    else None
                ),
            }

    clean_seconds_map = {s.slot_id: int(s.clean_seconds) for s in slots}
    cal, blocked, _lc = slot_bookkeeping(events, clean_seconds_map)

    # 每卷每个已判定工序的最大完成下标
    done_index: dict[str, int] = {}
    for v in verdicts:
        rid = v["roll_id"]
        done_index[rid] = max(done_index.get(rid, -1), v["step_index"])

    membership: dict[str, list[str]] = {}
    current_site: dict[str, str] = {}
    ready: dict[str, int] = {}
    cont_rolls: list[Roll] = []
    continued: list[dict[str, Any]] = []
    completed_summary: list[dict[str, Any]] = []

    for tube in plan_result.get("tubes", []):
        tid = tube["tube_id"]
        members = list(tube["roll_ids"])
        survivors = [rid for rid in members if rid not in breach_map and rid in roll_map]
        breached_here = [rid for rid in members if rid in breach_map]
        for rid in breached_here:
            completed_summary.append({"roll_id": rid, "status": "window_breached", **breach_map[rid]})
        for rid in survivors:
            last_idx = done_index.get(rid, -1)
            completed_steps = [
                v["step_index"] for v in verdicts
                if v["roll_id"] == rid and v["verdict"] == "within"
            ]
            completed_summary.append(
                {"roll_id": rid, "status": "on_track", "completed_step_indices": sorted(set(completed_steps))}
            )

        if not survivors:
            continued.append(
                {"tube_id": tid, "roll_ids": [], "excluded_roll_ids": breached_here,
                 "remaining_step_indices": [], "action": "all_rolls_excluded"}
            )
            continue

        # 同管成员工序同步推进，取幸存者共同的最后已取出下标
        cut = min(done_index.get(rid, -1) for rid in survivors)
        base_roll = roll_map[survivors[0]]
        remaining_specs = [s for s in base_roll.recipe if s.index > cut]

        # 承接场地：最后一个已完成工序实绩所在场地
        site_id = _site_at_step(events, tid, cut) or _plan_site_at_step(plan_result, tid, cut)
        if site_id is None and remaining_specs:
            site_id = tube["steps"][0]["site_id"]

        remaining_indices = [s.index for s in remaining_specs]
        if not remaining_specs:
            continued.append(
                {"tube_id": tid, "roll_ids": survivors, "excluded_roll_ids": breached_here,
                 "cut_after_step_index": cut, "remaining_step_indices": [], "action": "already_complete"}
            )
            continue

        membership[tid] = survivors
        if site_id:
            current_site[tid] = site_id
        ready[tid] = int(as_of)

        for rid in survivors:
            src = roll_map[rid]
            suffix = [StepSpec(index=s.index, slot_type=s.slot_type,
                               min_seconds=s.min_seconds, max_seconds=s.max_seconds)
                      for s in src.recipe if s.index > cut]
            cont_rolls.append(
                Roll(roll_id=rid, label=src.label, recipe=suffix, deadline_at=src.deadline_at,
                     release_at=as_of)
            )

        continued.append(
            {
                "tube_id": tid,
                "roll_ids": survivors,
                "excluded_roll_ids": breached_here,
                "cut_after_step_index": cut,
                "current_site_id": site_id,
                "ready_at": as_of,
                "ready_iso": iso(as_of),
                "remaining_step_indices": remaining_indices,
                "action": "reschedule_remaining",
            }
        )

    req = PlanRequest(
        sites=list(sites),
        slots=list(slots),
        routes=list(routes),
        rolls=cont_rolls,
        now=int(as_of),
        tube_capacity=int(tube_capacity),
        initial_cal=cal,
        blocked_slots=blocked,
        tube_membership=membership or None,
        tube_current_site=current_site or None,
        tube_ready=ready or None,
    )

    if membership:
        raw_plan = solve(req)
        new_plan = public_plan(raw_plan)
    else:
        new_plan = {"feasible": True, "tubes": [], "unsettled": [], "note": "没有需要续排的存活卷"}

    return {
        "as_of": int(as_of),
        "as_of_iso": iso(int(as_of)),
        "verdicts": verdicts,
        "excluded_rolls": [breach_map[r] for r in sorted(breach_map)],
        "continued_tubes": continued,
        "actual_slot_calendar": cal,
        "blocked_slots": sorted(blocked),
        "completed_summary": completed_summary,
        "plan": new_plan,
        "feasible": bool(new_plan.get("feasible")),
        "unsettled": new_plan.get("unsettled", []),
    }


def _slot_type_of(plan_result: dict[str, Any], tube_id: str, step_index: int) -> Optional[str]:
    for t in plan_result.get("tubes", []):
        if t["tube_id"] != tube_id:
            continue
        for st in t.get("steps", []):
            if int(st["step_index"]) == int(step_index):
                return st["slot_type"]
    return None


def _site_at_step(events: list[dict[str, Any]], tube_id: str, step_index: int) -> Optional[str]:
    for ev in events:
        if ev.get("kind") == "remove" and ev.get("tube_id") == tube_id and int(ev["step_index"]) == int(step_index):
            return ev.get("site_id")
    return None


def _plan_site_at_step(plan_result: dict[str, Any], tube_id: str, step_index: int) -> Optional[str]:
    for t in plan_result.get("tubes", []):
        if t["tube_id"] != tube_id:
            continue
        for st in t.get("steps", []):
            if int(st["step_index"]) == int(step_index):
                return st["site_id"]
    return None

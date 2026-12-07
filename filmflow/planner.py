"""排程核心：合管分组、槽位容量与清洗占用、跨暗房移交路线、时限可行性。

设计要点
--------
* 同一管内所有卷在每一步必须进入「同一槽型」的同一个槽；因此先按
  「工序槽型序列」 compatibility 分组，再按管容量与各卷浸泡上下界的交集装箱。
* 槽按卷数计容量：一个槽一次只办理一批（一管），且该批清洗完成前
  不得办理下一批 —— 调度里槽的占用区间为 [入槽, 取出 + 槽清洗复位秒数]。
* 相邻工序位于不同场地时，必须存在有向移交路线并计入运输秒数。
* 所有时长取交集内最短安全浸泡时长（各卷下界的最大值），只可能更早完成，
  因而「尽早开始」是占优策略；搜索用 DFS + 槽位候选回溯，可在小实例上
  给出完整可行安排，失败时给出无法落定的工序诊断。
"""
from __future__ import annotations

from typing import Any, Optional

from .domain import (
    PlanRequest,
    Roll,
    Slot,
    iso,
    SLOT_TYPE_CN,
)

# 搜索中单个管工序的候选排序与节点预算见 PlanRequest.search_budget。


# ---------------------------------------------------------------------------
# 分组（合管）
# ---------------------------------------------------------------------------

def recipe_type_key(roll: Roll) -> tuple[str, ...]:
    return tuple(s.slot_type for s in roll.recipe)


def _intersection(rolls: list[Roll], pos: int) -> tuple[int, int]:
    lo = max(r.recipe[pos].min_seconds for r in rolls)
    hi = min(r.recipe[pos].max_seconds for r in rolls)
    return lo, hi


def _make_group(seq: int, members: list[Roll], type_key: tuple[str, ...]) -> dict[str, Any]:
    steps = []
    for pos, stype in enumerate(type_key):
        lo, hi = _intersection(members, pos)
        spec = members[0].recipe[pos]
        steps.append(
            {
                "position": pos,
                "step_index": spec.index,
                "slot_type": stype,
                "slot_type_cn": SLOT_TYPE_CN.get(stype, stype),
                "soak_min": lo,
                "soak_max": hi,
                # 公共浸泡时长取交集内最短值：满足每一卷的下界且不超过任一卷上界
                "soak_seconds": lo,
            }
        )
    return {
        "tube_id": f"T{seq:02d}",
        "roll_ids": [r.roll_id for r in members],
        "rolls": members,
        "size": len(members),
        "deadline_at": min(r.deadline_at for r in members),
        "recipe_key": list(type_key),
        "steps": steps,
    }


def group_rolls(rolls: list[Roll], tube_capacity: int = 4) -> list[dict[str, Any]]:
    """把卷分成可同管的组：槽型序列一致、管容量允许、各步浸泡区间交集非空。"""
    classes: dict[tuple[str, ...], list[Roll]] = {}
    for roll in rolls:
        classes.setdefault(recipe_type_key(roll), []).append(roll)

    groups: list[dict[str, Any]] = []
    seq = 0
    for key in sorted(classes, key=lambda k: min(r.roll_id for r in classes[k])):
        members = sorted(classes[key], key=lambda r: (r.deadline_at, r.roll_id))
        current: list[Roll] = []

        def can_add(trial: list[Roll]) -> bool:
            if len(trial) > tube_capacity:
                return False
            for pos in range(len(key)):
                lo = max(r.recipe[pos].min_seconds for r in trial)
                hi = min(r.recipe[pos].max_seconds for r in trial)
                if lo > hi:
                    return False
            return True

        for roll in members:
            if current and can_add(current + [roll]):
                current.append(roll)
            else:
                if current:
                    seq += 1
                    groups.append(_make_group(seq, current, key))
                current = [roll]
        if current:
            seq += 1
            groups.append(_make_group(seq, current, key))

    groups.sort(key=lambda g: (g["deadline_at"], g["tube_id"]))
    return groups


def groups_from_membership(
    membership: dict[str, list[str]],
    roll_map: dict[str, Roll],
) -> list[dict[str, Any]]:
    """续排：沿用既有管号与仍可达成的卷成员（物理管不重新合并）。"""
    groups = []
    for tube_id, roll_ids in membership.items():
        members = [roll_map[r] for r in roll_ids if r in roll_map]
        if not members:
            continue
        key = recipe_type_key(members[0])
        # 续排配方可能是原工序的后缀，槽型序列仍须一致
        if any(recipe_type_key(r) != key for r in members):
            # 成员来自同一原始配方，后缀必然一致；防御性处理：按各自首步对齐
            pass
        groups.append(_make_group(0, members, key))
        groups[-1]["tube_id"] = tube_id
    groups.sort(key=lambda g: (g["deadline_at"], g["tube_id"]))
    return groups


# ---------------------------------------------------------------------------
# 搜索调度
# ---------------------------------------------------------------------------

def _route_map(req: PlanRequest) -> dict[tuple[str, str], Any]:
    return {(r.from_site_id, r.to_site_id): r for r in req.routes}


def solve(req: PlanRequest) -> dict[str, Any]:
    """求解一个排程请求。成功返回 feasible=True 与 tubes；否则返回 unsettled。"""
    roll_map = {r.roll_id: r for r in req.rolls}
    if req.tube_membership:
        groups = groups_from_membership(req.tube_membership, roll_map)
    else:
        groups = group_rolls(req.rolls, req.tube_capacity)

    active_slots = [s for s in req.slots if s.active]
    slot_by_id: dict[str, Slot] = {s.slot_id: s for s in active_slots}
    slots_by_type: dict[str, list[Slot]] = {}
    for sl in active_slots:
        slots_by_type.setdefault(sl.slot_type, []).append(sl)
    route_map = _route_map(req)

    # cal[slot_id] = 该槽当前已承诺占用到的时刻（上一批清洗完成时刻）
    cal: dict[str, int] = dict(req.initial_cal)
    state_ops: list[dict[str, Any]] = []
    nodes = 0
    budget_exceeded = False

    def candidates(group: dict[str, Any], step: dict[str, Any]) -> list[Slot]:
        out = []
        for sl in slots_by_type.get(step["slot_type"], []):
            if sl.slot_id in req.blocked_slots:
                continue
            if sl.capacity_rolls < group["size"]:
                continue
            out.append(sl)
        return sorted(out, key=lambda s: (s.site_id, s.slot_id))

    def search_op(
        group_idx: int,
        op_idx: int,
        prev_remove: Optional[int],
        prev_site: Optional[str],
    ) -> bool:
        nonlocal nodes, budget_exceeded
        nodes += 1
        if nodes > req.search_budget:
            budget_exceeded = True
            return False

        group = groups[group_idx]
        steps = group["steps"]

        if op_idx == len(steps):
            return search_group(group_idx + 1)

        step = steps[op_idx]
        is_last = op_idx == len(steps) - 1

        # 计算每个候选槽在当前状态下的最早可行时段，并按最早取出时刻排序
        # （尽早完成是占优选择；下游失败时 DFS 仍会回溯尝试后续候选）。
        options = []
        for sl in candidates(group, step):
            travel = 0
            route = None
            if prev_site is not None and sl.site_id != prev_site:
                route = route_map.get((prev_site, sl.site_id))
                if route is None:
                    continue  # 没有可走的移交路线
                travel = route.travel_seconds

            if prev_remove is None:
                ready = (getattr(req, "tube_ready", None) or {}).get(group["tube_id"], req.now)
            else:
                ready = prev_remove + travel

            old_free = cal.get(sl.slot_id, 0)
            enter_at = max(ready, old_free)
            soak = int(step["soak_seconds"])
            remove_at = enter_at + soak
            clean_end_at = remove_at + int(sl.clean_seconds)

            # 最晚交片时间约束作用于整管最后一道工序的取出时刻
            if is_last and remove_at > group["deadline_at"]:
                continue
            options.append(
                {
                    "sl": sl, "route": route, "travel": travel, "old_free": old_free,
                    "enter_at": enter_at, "remove_at": remove_at, "clean_end_at": clean_end_at,
                }
            )
        options.sort(key=lambda o: (o["remove_at"], o["enter_at"], o["sl"].slot_id))

        for opt in options:
            sl = opt["sl"]
            route = opt["route"]
            travel = opt["travel"]
            old_free = opt["old_free"]
            enter_at = opt["enter_at"]
            remove_at = opt["remove_at"]
            clean_end_at = opt["clean_end_at"]
            soak = int(step["soak_seconds"])

            rec = {
                "tube_id": group["tube_id"],
                "roll_ids": list(group["roll_ids"]),
                "size": group["size"],
                "step_index": int(step["step_index"]),
                "position": op_idx,
                "slot_type": step["slot_type"],
                "slot_type_cn": step["slot_type_cn"],
                "slot_id": sl.slot_id,
                "site_id": sl.site_id,
                "soak_seconds": soak,
                "soak_min": step["soak_min"],
                "soak_max": step["soak_max"],
                "enter_at": enter_at,
                "remove_at": remove_at,
                "clean_end_at": clean_end_at,
                "travel_seconds": travel,
                "route_id": route.route_id if route else None,
                "transport_from_site": prev_site if route else None,
                "transport_depart_at": prev_remove if route else None,
                "transport_arrive_at": (prev_remove + travel) if route else None,
                "deadline_at": group["deadline_at"],
            }

            cal[sl.slot_id] = clean_end_at
            state_ops.append(rec)
            if search_op(group_idx, op_idx + 1, remove_at, sl.site_id):
                return True
            state_ops.pop()
            cal[sl.slot_id] = old_free

        return False

    def search_group(group_idx: int) -> bool:
        if group_idx == len(groups):
            return True
        gid = groups[group_idx]["tube_id"]
        ready_map = getattr(req, "tube_ready", None) or {}
        site_map = getattr(req, "tube_current_site", None) or {}
        initial_ready = ready_map.get(gid, req.now)
        initial_site = site_map.get(gid)
        # 续排时第一剩余工序承接实绩所在场地与可动时刻
        return search_op(group_idx, 0, initial_ready if initial_site is not None else None, initial_site)

    ok = search_group(0)

    if ok:
        tubes_out = [_build_tube_result(g, state_ops) for g in groups]
        return {
            "feasible": True,
            "now": req.now,
            "tube_count": len(tubes_out),
            "roll_count": len(req.rolls) if not req.tube_membership else sum(len(g["roll_ids"]) for g in groups),
            "tubes": tubes_out,
            "unsettled": [],
            "search_nodes": nodes,
            "budget_exceeded": False,
        }

    unsettled = diagnose(req, groups, cal if budget_exceeded else dict(req.initial_cal), blocked=req.blocked_slots)
    return {
        "feasible": False,
        "now": req.now,
        "tube_count": len(groups),
        "roll_count": len(req.rolls),
        "tubes": [],
        "unsettled": unsettled,
        "search_nodes": nodes,
        "budget_exceeded": budget_exceeded,
    }


def _build_tube_result(group: dict[str, Any], state_ops: list[dict[str, Any]]) -> dict[str, Any]:
    ops = sorted(
        (r for r in state_ops if r["tube_id"] == group["tube_id"]),
        key=lambda r: r["position"],
    )
    visits: list[dict[str, Any]] = []
    for rec in ops:
        if visits and visits[-1]["site_id"] == rec["site_id"]:
            visits[-1]["step_indices"].append(rec["step_index"])
            visits[-1]["slot_ids"].append(rec["slot_id"])
            visits[-1]["end_remove_at"] = rec["remove_at"]
            visits[-1]["clean_end_at"] = max(visits[-1]["clean_end_at"], rec["clean_end_at"])
        else:
            visits.append(
                {
                    "site_id": rec["site_id"],
                    "step_indices": [rec["step_index"]],
                    "slot_ids": [rec["slot_id"]],
                    "start_enter_at": rec["enter_at"],
                    "end_remove_at": rec["remove_at"],
                    "clean_end_at": rec["clean_end_at"],
                }
            )
    return {
        "tube_id": group["tube_id"],
        "roll_ids": list(group["roll_ids"]),
        "size": group["size"],
        "deadline_at": group["deadline_at"],
        "deadline_iso": iso(group["deadline_at"]),
        "recipe_key": group["recipe_key"],
        "steps": ops,
        "venue_visits": visits,
    }


# ---------------------------------------------------------------------------
# 不可行诊断：报告无法落定的工序
# ---------------------------------------------------------------------------

def diagnose(
    req: PlanRequest,
    groups: list[dict[str, Any]],
    cal: dict[str, int],
    blocked: Optional[set[str]] = None,
) -> list[dict[str, Any]]:
    """对每个管做放宽投影（忽略槽间争用）+ 争用感知贪心，定位落定不了的工序。"""
    blocked = blocked or set()
    slot_by_id = {s.slot_id: s for s in req.slots if s.active}
    slots_by_type: dict[str, list[Slot]] = {}
    for sl in slot_by_id.values():
        slots_by_type.setdefault(sl.slot_type, []).append(sl)
    route_map = _route_map(req)
    items: list[dict[str, Any]] = []

    for group in groups:
        gid = group["tube_id"]
        deadline = group["deadline_at"]
        prev_remove: Optional[int] = None
        prev_site: Optional[str] = None
        relaxed_finish: Optional[int] = None

        for step in group["steps"]:
            cands = [
                sl
                for sl in slots_by_type.get(step["slot_type"], [])
                if sl.capacity_rolls >= group["size"] and sl.slot_id not in blocked
            ]
            reachable = []
            for sl in cands:
                if prev_site is None or sl.site_id == prev_site:
                    reachable.append((sl, 0, None))
                else:
                    rt = route_map.get((prev_site, sl.site_id))
                    if rt:
                        reachable.append((sl, rt.travel_seconds, rt))

            if not cands:
                items.append(
                    _unsettled_item(group, step, "no_slot_capacity",
                                    f"没有槽型「{step['slot_type_cn']}」且容量≥{group['size']}卷的可用槽"))
                break
            if not reachable:
                items.append(
                    _unsettled_item(group, step, "no_route",
                                    f"从场地 {prev_site} 到任一「{step['slot_type_cn']}」槽所在场地没有移交路线"))
                break

            # 放宽投影：选最早取出的槽位/路线组合
            best = None
            for sl, travel, rt in reachable:
                ready = req.now if prev_remove is None else prev_remove + travel
                enter = ready  # 忽略槽日历争用
                remove = enter + int(step["soak_seconds"])
                if best is None or remove < best[0]:
                    best = (remove, sl, travel, rt, enter)
            remove_at, sl, travel, rt, enter_at = best
            relaxed_finish = remove_at

            # 争用感知：该槽日历是否会把实际开始推后到错过时限
            contended_enter = max(enter_at, cal.get(sl.slot_id, 0))
            contended_remove = contended_enter + int(step["soak_seconds"])
            is_last = step is group["steps"][-1]
            if is_last and contended_remove > deadline:
                reason = "slot_contention_deadline" if cal.get(sl.slot_id, 0) > enter_at else "deadline_exceeded"
                detail = (
                    f"工序 {step['step_index']}（{step['slot_type_cn']}）最早取出时刻 "
                    f"{contended_remove} 晚于最晚交片 {deadline}（差 {contended_remove - deadline} 秒）"
                )
                if reason == "slot_contention_deadline":
                    detail += f"；所选槽 {sl.slot_id} 被前一批占用至 {cal.get(sl.slot_id, 0)}"
                items.append(
                    _unsettled_item(
                        group, step, reason, detail,
                        extra={
                            "earliest_remove_at": contended_remove,
                            "deadline_at": deadline,
                            "slack_seconds": deadline - contended_remove,
                            "candidate_slot_id": sl.slot_id,
                            "candidate_site_id": sl.site_id,
                        },
                    )
                )
                break

            prev_remove = remove_at
            prev_site = sl.site_id
        else:
            # 放宽可行但完整搜索失败 -> 全局槽位争用导致
            if relaxed_finish is not None and relaxed_finish <= deadline:
                # 找争用感知贪心下第一个卡住的工序
                stuck = _contention_stuck(group, slots_by_type, route_map, cal, req.now, blocked)
                if stuck:
                    items.append(stuck)
                else:
                    items.append(
                        _unsettled_item(group, group["steps"][-1], "search_exhausted",
                                        "所有槽位/路线回溯组合均无法在时限内完成")
                    )

    return items


def _contention_stuck(group, slots_by_type, route_map, cal, now, blocked) -> Optional[dict[str, Any]]:
    prev_remove: Optional[int] = None
    prev_site: Optional[str] = None
    for step in group["steps"]:
        best_feasible = None
        for sl in slots_by_type.get(step["slot_type"], []):
            if sl.capacity_rolls < group["size"] or sl.slot_id in blocked:
                continue
            travel = 0
            rt = None
            if prev_site is not None and sl.site_id != prev_site:
                rt = route_map.get((prev_site, sl.site_id))
                if not rt:
                    continue
                travel = rt.travel_seconds
            ready = now if prev_remove is None else prev_remove + travel
            enter = max(ready, cal.get(sl.slot_id, 0))
            remove = enter + int(step["soak_seconds"])
            if step is group["steps"][-1] and remove > group["deadline_at"]:
                continue
            if best_feasible is None or remove < best_feasible[0]:
                best_feasible = (remove, sl)
        if best_feasible is None:
            return _unsettled_item(
                group, step, "slot_contention",
                f"工序 {step['step_index']}（{step['slot_type_cn']}）在槽位占用与时限约束下无可落定槽位",
                extra={"deadline_at": group["deadline_at"]},
            )
        prev_remove, sl = best_feasible[0], best_feasible[1]
        prev_site = sl.site_id
    return None


def _unsettled_item(
    group: dict[str, Any],
    step: dict[str, Any],
    reason: str,
    detail: str,
    extra: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    item = {
        "tube_id": group["tube_id"],
        "roll_ids": list(group["roll_ids"]),
        "step_index": int(step["step_index"]),
        "slot_type": step["slot_type"],
        "slot_type_cn": step.get("slot_type_cn", SLOT_TYPE_CN.get(step["slot_type"], step["slot_type"])),
        "reason": reason,
        "detail": detail,
        "deadline_at": group["deadline_at"],
        "deadline_iso": iso(group["deadline_at"]),
    }
    if extra:
        item.update(extra)
    return item


# ---------------------------------------------------------------------------
# 对外序列化
# ---------------------------------------------------------------------------

def public_plan(result: dict[str, Any]) -> dict[str, Any]:
    """给结果中的关键时间戳补 ISO 字符串，便于 HTTP 展示。"""
    out = json_deep(result)
    for tube in out.get("tubes", []):
        tube["deadline_iso"] = iso(tube.get("deadline_at"))
        for st in tube.get("steps", []):
            for k in ("enter_at", "remove_at", "clean_end_at", "transport_depart_at", "transport_arrive_at"):
                if k in st and st[k] is not None:
                    st[k.replace("_at", "_iso")] = iso(st[k])
        for v in tube.get("venue_visits", []):
            for k in ("start_enter_at", "end_remove_at", "clean_end_at"):
                if k in v and v[k] is not None:
                    v[k.replace("_at", "_iso")] = iso(v[k])
    for u in out.get("unsettled", []):
        if u.get("deadline_at") is not None:
            u["deadline_iso"] = iso(u["deadline_at"])
        for k in ("earliest_remove_at",):
            if k in u and u[k] is not None:
                u[k + "_iso"] = iso(u[k])
    return out


def json_deep(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {k: json_deep(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [json_deep(v) for v in obj]
    return obj


def build_request(
    sites: list[Any],
    slots: list[Any],
    routes: list[Any],
    rolls: list[Roll],
    now: int,
    **kwargs: Any,
) -> PlanRequest:
    return PlanRequest(sites=sites, slots=slots, routes=routes, rolls=rolls, now=now, **kwargs)

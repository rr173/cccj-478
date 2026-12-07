"""排程核心与续排分析的单元测试（纯内存，不启 HTTP）。"""
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from filmflow.domain import DEMO_BASE_TS, Roll, Site, Slot, Route, StepSpec
from filmflow.planner import solve, public_plan
from filmflow.replan import replan_from_actuals
from filmflow.seed import demo_scenario, scenario_as_request_kwargs


def scenario_request(now=None, **kw):
    kwargs = scenario_as_request_kwargs(demo_scenario(), now=now or DEMO_BASE_TS)
    kwargs.update(kw)
    from filmflow.domain import PlanRequest
    return PlanRequest(**kwargs)


class PlannerTests(unittest.TestCase):
    def test_grouping_merges_six_rolls_into_two_tubes(self):
        req = scenario_request()
        result = solve(req)
        self.assertTrue(result["feasible"], result.get("unsettled"))
        self.assertEqual(result["tube_count"], 2)
        ids = {t["tube_id"]: t["roll_ids"] for t in result["tubes"]}
        self.assertEqual(ids["T01"], ["R01", "R02", "R03", "R04"])
        self.assertEqual(ids["T02"], ["R05", "R06"])
        for t in result["tubes"]:
            self.assertLessEqual(t["size"], 4)

    def test_capacity_forces_cross_site_route_for_large_tube(self):
        result = public_plan(solve(scenario_request()))
        t1 = next(t for t in result["tubes"] if t["tube_id"] == "T01")
        by_step = {s["step_index"]: s for s in t1["steps"]}
        # 4 卷管在 D1 只能用显影/停显（容量4），定影/清洗必须到 D2（容量4）
        self.assertEqual(by_step[0]["site_id"], "D1")
        self.assertEqual(by_step[1]["site_id"], "D1")
        self.assertEqual(by_step[2]["site_id"], "D2")
        self.assertEqual(by_step[3]["site_id"], "D2")
        self.assertEqual(by_step[2]["route_id"], "RT-D1-D2")
        self.assertEqual(by_step[2]["transport_arrive_at"] - by_step[2]["transport_depart_at"], 600)
        # 时序单调且满足时限
        self.assertLessEqual(by_step[3]["remove_at"], DEMO_BASE_TS + 4 * 3600)
        self.assertLess(by_step[1]["remove_at"], by_step[2]["enter_at"])

    def test_second_tube_picks_early_route_via_d1_fix(self):
        result = public_plan(solve(scenario_request()))
        t2 = next(t for t in result["tubes"] if t["tube_id"] == "T02")
        by_step = {s["step_index"]: s for s in t2["steps"]}
        self.assertEqual(by_step[0]["site_id"], "D2")
        self.assertEqual(by_step[1]["site_id"], "D2")
        self.assertEqual(by_step[2]["site_id"], "D1")  # D1 定影更早
        self.assertEqual(by_step[3]["site_id"], "D1")

    def test_tight_deadline_reports_unsettled_wash(self):
        req = scenario_request()
        # 只保留 R01，并把时限压到 900 秒（其工序最短合计 1130 秒）
        r01 = [r for r in req.rolls if r.roll_id == "R01"]
        tight = [Roll(roll_id=r.roll_id, label=r.label, recipe=r.recipe,
                      deadline_at=DEMO_BASE_TS + 900) for r in r01]
        req.rolls = tight
        result = solve(req)
        self.assertFalse(result["feasible"])
        self.assertTrue(result["unsettled"])
        item = result["unsettled"][0]
        self.assertEqual(item["step_index"], 3)
        self.assertEqual(item["slot_type"], "wash")
        self.assertIn(item["reason"], ("deadline_exceeded", "slot_contention_deadline"))

    def test_missing_slot_type_reports_process(self):
        req = scenario_request()
        req.slots = [s for s in req.slots if s.slot_type != "wash"]
        result = solve(req)
        self.assertFalse(result["feasible"])
        types = {(u["step_index"], u["slot_type"], u["reason"]) for u in result["unsettled"]}
        self.assertTrue(any(st == "wash" and reason == "no_slot_capacity" for _, st, reason in types))

    def test_slot_cleaning_blocks_next_batch(self):
        # 两个 4 卷管争抢同一大容量槽时，第二批必须等第一批清洗完成
        slots = [
            Slot("S-DEV", "D1", "develop", 8, 0),
            Slot("S-STOP", "D1", "stop", 8, 0),
            Slot("S-FIX", "D1", "fix", 8, 1000),
            Slot("S-WASH", "D1", "wash", 8, 1000),
        ]
        rolls = []
        for i in range(8):
            rolls.append(Roll(
                roll_id=f"X{i:02d}", label=f"X{i}",
                recipe=[StepSpec(0, "develop", 100, 200),
                        StepSpec(1, "stop", 10, 30),
                        StepSpec(2, "fix", 100, 200),
                        StepSpec(3, "wash", 100, 200)],
                deadline_at=DEMO_BASE_TS + 100000,
            ))
        req = PlanRequestLike(slots, rolls)
        result = solve(req)
        self.assertTrue(result["feasible"], result["unsettled"])
        tubes = result["tubes"]
        self.assertEqual({t["size"] for t in tubes}, {4, 4})
        fix_ops = sorted(
            (s for t in tubes for s in t["steps"] if s["slot_id"] == "S-FIX"),
            key=lambda s: s["enter_at"],
        )
        self.assertGreaterEqual(fix_ops[1]["enter_at"], fix_ops[0]["clean_end_at"])


def PlanRequestLike(slots, rolls):
    from filmflow.domain import PlanRequest
    return PlanRequest(sites=[Site("D1", "场地")], slots=slots, routes=[], rolls=rolls,
                       now=DEMO_BASE_TS, tube_capacity=4)


class ReplanTests(unittest.TestCase):
    def test_replan_excludes_breached_rolls_and_reschedules_wash(self):
        plan = public_plan(solve(scenario_request()))
        base = DEMO_BASE_TS
        # 构造 T01 定影实绩：R01/R02 正常，R03 晚取 445s（上界440），R04 早取 270s（下界280）
        fix = next(s for t in plan["tubes"] if t["tube_id"] == "T01" for s in t["steps"]
                   if s["step_index"] == 2)
        enter = fix["enter_at"]
        events = [
            {"event_id": "e-enter-fix", "order_id": "ORD-T01-D2", "tube_id": "T01", "site_id": "D2",
             "step_index": 2, "kind": "enter", "occurred_at": enter, "reported_at": enter,
             "slot_id": "SL-D2-FIX", "roll_actuals": []},
            {"event_id": "e-remove-fix", "order_id": "ORD-T01-D2", "tube_id": "T01", "site_id": "D2",
             "step_index": 2, "kind": "remove", "occurred_at": enter + 445, "reported_at": enter + 450,
             "slot_id": "SL-D2-FIX",
             "roll_actuals": [
                 {"roll_id": "R01", "at": enter + 345, "soak_seconds": 345, "verdict": "within",
                  "bound_min": 300, "bound_max": 420},
                 {"roll_id": "R02", "at": enter + 342, "soak_seconds": 342, "verdict": "within",
                  "bound_min": 320, "bound_max": 400},
                 {"roll_id": "R03", "at": enter + 445, "soak_seconds": 445, "verdict": "late",
                  "bound_min": 340, "bound_max": 440},
                 {"roll_id": "R04", "at": enter + 270, "soak_seconds": 270, "verdict": "early",
                  "bound_min": 280, "bound_max": 380},
             ]},
            {"event_id": "e-clean-fix", "order_id": "ORD-T01-D2", "tube_id": "T01", "site_id": "D2",
             "step_index": 2, "kind": "clean", "occurred_at": enter + 535, "reported_at": enter + 535,
             "slot_id": "SL-D2-FIX", "roll_actuals": []},
        ]
        scenario = demo_scenario()
        kwargs = scenario_as_request_kwargs(scenario)
        result = replan_from_actuals(
            kwargs["rolls"], plan, events, as_of=enter + 550,
            sites=kwargs["sites"], slots=kwargs["slots"], routes=kwargs["routes"],
        )
        self.assertTrue(result["feasible"], result["unsettled"])
        excluded = {e["roll_id"]: e["verdict"] for e in result["excluded_rolls"]}
        self.assertEqual(excluded, {"R03": "late", "R04": "early"})
        cont = result["continued_tubes"][0]
        self.assertEqual(cont["roll_ids"], ["R01", "R02"])
        self.assertEqual(cont["remaining_step_indices"], [3])
        new_tube = result["plan"]["tubes"][0]
        self.assertEqual(new_tube["roll_ids"], ["R01", "R02"])
        wash = new_tube["steps"][0]
        self.assertEqual(wash["step_index"], 3)
        self.assertEqual(wash["site_id"], "D2")
        self.assertEqual(wash["enter_at"], enter + 550)  # 以续排时刻为最早
        self.assertEqual(wash["soak_seconds"], 650)      # R01/R02 清洗交集下界
        # 原计划未被改写
        old_wash = next(s for t in plan["tubes"] if t["tube_id"] == "T01" for s in t["steps"]
                        if s["step_index"] == 3)
        self.assertEqual(old_wash["enter_at"], fix["remove_at"])


if __name__ == "__main__":
    unittest.main(verbosity=2)

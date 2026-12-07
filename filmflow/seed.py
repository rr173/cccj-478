"""演示数据：摄影学校两个暗房、共享转运管、槽型/容量/路线与 6 卷胶片。

时间均以 DEMO_BASE_TS（2026-12-08 09:00 +08:00）为零点，用秒偏移描述。
所有数据均为模拟，不接任何真实暗房设备。
"""
from __future__ import annotations

import os

from .domain import DEMO_BASE_TS

DEFAULT_SECRET = "filmflow-demo-seal-secret"


def field_base_url(site_id: str, default_port: int) -> str:
    env = os.environ.get(f"FILMFLOW_{site_id}_URL")
    return env.rstrip("/") if env else f"http://127.0.0.1:{default_port}"


def demo_scenario() -> dict:
    base = DEMO_BASE_TS
    d1_url = field_base_url("D1", 8101)
    d2_url = field_base_url("D2", 8102)

    sites = [
        {"site_id": "D1", "name": "文华暗房（一号现场台）"},
        {"site_id": "D2", "name": "晨光暗房（二号现场台）"},
    ]

    # 槽位：capacity_rolls = 单批可容纳卷数；clean_seconds = 该槽批次后的
    # 槽体清洗复位耗时（清洗完成前不得办理下一批）。
    slots = [
        # D1：显影/停显容量大，定影/清洗容量小
        {"slot_id": "SL-D1-DEV", "site_id": "D1", "slot_type": "develop", "capacity_rolls": 4, "clean_seconds": 60},
        {"slot_id": "SL-D1-STOP", "site_id": "D1", "slot_type": "stop", "capacity_rolls": 4, "clean_seconds": 30},
        {"slot_id": "SL-D1-FIX", "site_id": "D1", "slot_type": "fix", "capacity_rolls": 2, "clean_seconds": 90},
        {"slot_id": "SL-D1-WASH", "site_id": "D1", "slot_type": "wash", "capacity_rolls": 2, "clean_seconds": 120},
        # D2：显影/停显容量小，定影/清洗容量大
        {"slot_id": "SL-D2-DEV", "site_id": "D2", "slot_type": "develop", "capacity_rolls": 2, "clean_seconds": 60},
        {"slot_id": "SL-D2-STOP", "site_id": "D2", "slot_type": "stop", "capacity_rolls": 2, "clean_seconds": 30},
        {"slot_id": "SL-D2-FIX", "site_id": "D2", "slot_type": "fix", "capacity_rolls": 4, "clean_seconds": 90},
        {"slot_id": "SL-D2-WASH", "site_id": "D2", "slot_type": "wash", "capacity_rolls": 4, "clean_seconds": 120},
    ]

    routes = [
        {"route_id": "RT-D1-D2", "from_site_id": "D1", "to_site_id": "D2", "travel_seconds": 600},
        {"route_id": "RT-D2-D1", "from_site_id": "D2", "to_site_id": "D1", "travel_seconds": 600},
    ]

    stations = [
        {"site_id": "D1", "base_url": d1_url, "name": "文华暗房现场台"},
        {"site_id": "D2", "base_url": d2_url, "name": "晨光暗房现场台"},
    ]

    # 6 卷同一槽型序列（显影→停显→定影→清洗），各卷浸泡上下界刻意错开，
    # 使交集仍然非空：排程台可把 R01-R04 合为 T01（4 卷）、R05-R06 合为 T02（2 卷）。
    # R03 定影上界 440、R04 定影下界 280，供演示时注入晚取/早取超窗。
    def recipe(dev, stop, fix, wash):
        return [
            {"step_index": 0, "slot_type": "develop", "min_seconds": dev[0], "max_seconds": dev[1]},
            {"step_index": 1, "slot_type": "stop", "min_seconds": stop[0], "max_seconds": stop[1]},
            {"step_index": 2, "slot_type": "fix", "min_seconds": fix[0], "max_seconds": fix[1]},
            {"step_index": 3, "slot_type": "wash", "min_seconds": wash[0], "max_seconds": wash[1]},
        ]

    rolls = [
        {"roll_id": "R01", "label": "外景卷 R01", "deadline_offset_seconds": 4 * 3600,
         "recipe": recipe((200, 260), (30, 60), (300, 420), (600, 900))},
        {"roll_id": "R02", "label": "外景卷 R02", "deadline_offset_seconds": 4 * 3600,
         "recipe": recipe((190, 250), (35, 70), (320, 400), (650, 850))},
        {"roll_id": "R03", "label": "人像卷 R03", "deadline_offset_seconds": 4 * 3600,
         "recipe": recipe((210, 280), (40, 80), (340, 440), (700, 950))},
        {"roll_id": "R04", "label": "人像卷 R04", "deadline_offset_seconds": 4 * 3600,
         "recipe": recipe((180, 240), (25, 55), (280, 380), (550, 800))},
        {"roll_id": "R05", "label": "静物卷 R05", "deadline_offset_seconds": 4 * 3600,
         "recipe": recipe((200, 260), (30, 60), (300, 420), (600, 900))},
        {"roll_id": "R06", "label": "静物卷 R06", "deadline_offset_seconds": 4 * 3600,
         "recipe": recipe((190, 250), (35, 65), (320, 400), (650, 850))},
    ]

    return {
        "scenario_id": "photo-school-demo-v1",
        "base_ts": base,
        "base_iso": "2026-12-08T09:00:00+08:00",
        "tube_capacity": 4,
        "seal_secret": os.environ.get("FILMFLOW_SEAL_SECRET", DEFAULT_SECRET),
        "sites": sites,
        "slots": slots,
        "routes": routes,
        "stations": stations,
        "rolls": rolls,
    }


def scenario_as_request_kwargs(scenario: dict, now: int | None = None) -> dict:
    """把场景转成 planner.build_request 所需的原始对象构造参数。"""
    from .domain import Roll, Site, Slot, Route

    return {
        "sites": [Site(**s) for s in scenario["sites"]],
        "slots": [Slot(**s) for s in scenario["slots"]],
        "routes": [Route(**r) for r in scenario["routes"]],
        "rolls": [
            Roll(
                roll_id=r["roll_id"],
                label=r["label"],
                recipe=[
                    # StepSpec 在 Roll.from_dict 里处理；这里直接构造
                    _step(i, st)
                    for i, st in enumerate(r["recipe"])
                ],
                deadline_at=scenario["base_ts"] + int(r.get("deadline_offset_seconds", 4 * 3600)),
            )
            for r in scenario["rolls"]
        ],
        "now": int(now if now is not None else scenario["base_ts"]),
        "tube_capacity": int(scenario.get("tube_capacity", 4)),
    }


def _step(i: int, st: dict):
    from .domain import StepSpec

    return StepSpec(
        index=int(st.get("step_index", i)),
        slot_type=st["slot_type"],
        min_seconds=int(st["min_seconds"]),
        max_seconds=int(st["max_seconds"]),
    )

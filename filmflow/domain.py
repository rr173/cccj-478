"""胶片处理管协同系统 —— 领域模型与时间工具。

全部时间在内部以「Unix 秒（整数）」表示；HTTP/JSON 层负责与 ISO-8601
字符串互转。演示用固定模拟时钟（2026-12-08 09:00 +08:00），不依赖真实等待。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone, timedelta
from typing import Any, Optional

CST = timezone(timedelta(hours=8))

SLOT_TYPE_CN = {
    "develop": "显影",
    "stop": "停显",
    "fix": "定影",
    "wash": "清洗",
}

# 演示场景的模拟时钟零点：2026-12-08 09:00:00 +08:00
DEMO_BASE_TS = int(datetime(2026, 12, 8, 9, 0, 0, tzinfo=CST).timestamp())


def parse_ts(value: Any) -> Optional[int]:
    """把 epoch 秒（int/float/数字字符串）或 ISO-8601 字符串解析为整数秒。"""
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError(f"非法时间: {value!r}")
    if isinstance(value, (int, float)):
        return int(value)
    s = str(value).strip()
    if s == "":
        return None
    if s.lstrip("-").isdigit():
        return int(s)
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
    except ValueError:
        return int(float(s))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=CST)
    return int(dt.timestamp())


def iso(ts: Optional[int]) -> Optional[str]:
    if ts is None:
        return None
    return datetime.fromtimestamp(int(ts), CST).isoformat(timespec="seconds")


def clock_label(ts: Optional[int], base: int = DEMO_BASE_TS) -> str:
    """把时间显示为相对模拟零点的 +MM:SS / +H:MM:SS。"""
    if ts is None:
        return "--:--"
    delta = int(ts) - int(base)
    sign = "+" if delta >= 0 else "-"
    delta = abs(delta)
    h, rem = divmod(delta, 3600)
    m, s = divmod(rem, 60)
    if h:
        return f"{sign}{h}:{m:02d}:{s:02d}"
    return f"{sign}{m:02d}:{s:02d}"


@dataclass(frozen=True)
class StepSpec:
    index: int
    slot_type: str
    min_seconds: int
    max_seconds: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "step_index": self.index,
            "slot_type": self.slot_type,
            "slot_type_cn": SLOT_TYPE_CN.get(self.slot_type, self.slot_type),
            "min_seconds": self.min_seconds,
            "max_seconds": self.max_seconds,
        }


@dataclass(frozen=True)
class Roll:
    roll_id: str
    label: str
    recipe: list[StepSpec]
    deadline_at: int
    release_at: int = 0

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "Roll":
        recipe = [
            StepSpec(
                index=int(s["step_index"] if "step_index" in s else s["index"]),
                slot_type=s["slot_type"],
                min_seconds=int(s["min_seconds"]),
                max_seconds=int(s["max_seconds"]),
            )
            for s in d["recipe"]
        ]
        return cls(
            roll_id=d["roll_id"],
            label=d.get("label", d["roll_id"]),
            recipe=recipe,
            deadline_at=parse_ts(d["deadline_at"]) if not isinstance(d["deadline_at"], int) else d["deadline_at"],
            release_at=int(d.get("release_at", 0) or 0),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "roll_id": self.roll_id,
            "label": self.label,
            "deadline_at": self.deadline_at,
            "deadline_iso": iso(self.deadline_at),
            "release_at": self.release_at,
            "recipe": [s.to_dict() for s in self.recipe],
        }


@dataclass(frozen=True)
class Site:
    site_id: str
    name: str

    def to_dict(self) -> dict[str, Any]:
        return {"site_id": self.site_id, "name": self.name}


@dataclass(frozen=True)
class Slot:
    slot_id: str
    site_id: str
    slot_type: str
    capacity_rolls: int
    clean_seconds: int = 0
    active: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "slot_id": self.slot_id,
            "site_id": self.site_id,
            "slot_type": self.slot_type,
            "slot_type_cn": SLOT_TYPE_CN.get(self.slot_type, self.slot_type),
            "capacity_rolls": self.capacity_rolls,
            "clean_seconds": self.clean_seconds,
            "active": self.active,
        }


@dataclass(frozen=True)
class Route:
    route_id: str
    from_site_id: str
    to_site_id: str
    travel_seconds: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "route_id": self.route_id,
            "from_site_id": self.from_site_id,
            "to_site_id": self.to_site_id,
            "travel_seconds": self.travel_seconds,
        }


@dataclass
class PlanRequest:
    sites: list[Site]
    slots: list[Slot]
    routes: list[Route]
    rolls: list[Roll]
    now: int
    tube_capacity: int = 4
    search_budget: int = 300_000
    # 续排时由实绩播种的槽位占用（slot_id -> 该槽已确认清洗完成的时刻）
    initial_cal: dict[str, int] = field(default_factory=dict)
    # 续排时仍有未闭合实绩（入槽未取出 / 取出未清洗）的槽，本次不得再派新批
    blocked_slots: set[str] = field(default_factory=set)
    # 续排时保留的管内卷成员（tube_id -> roll_ids）；缺省按全新排程分组
    tube_membership: Optional[dict[str, list[str]]] = None
    # 续排时每个续排管的当前所在场地（最后一个已完成工序的场地）
    tube_current_site: Optional[dict[str, str]] = None
    # 续排时每个续排管在当前场地可重新开工的时刻（默认取 now）
    tube_ready: Optional[dict[str, int]] = None

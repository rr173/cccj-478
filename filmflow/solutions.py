"""药液批次追溯与停借判定：台账、用液实绩、停借通知与判定逻辑。

本模块只依赖标准库与 SQLite 连接，全部函数接收 ``sqlite3.Connection``，
由 :class:`filmflow.archive_store.ArchiveStore` 在单个 ``BEGIN IMMEDIATE``
事务内调用——因此更正/通知/导入/领取之间的竞争天然具有完整的业务先后
顺序（SQLite 库级写锁串行化）。

模型要点：

* **药液台账**：管理员登记「加入」（原液批号+正整数毫升）、「转移」
  （容器间，按比例同时扣减来源/增加目标，余额不足整笔拒绝）、「弃置」。
  容器内液体均匀混合，移出与留下的各批比例相同；成分用
  :class:`fractions.Fraction` 精确表示，停借下限「等于也命中」不含糊。
* **药液编号**：每次变动后，非空内容物获得一个确定性的版本编号
  ``SOL-<容器>-<序号>``，供现场台在实际入槽记录中引用；容器排空后
  不发编号，可重新加注复用。
* **批号更正**：只改某笔加入登记的认定批号，体积与操作顺序不变；
  更正后整体重放操作日志，重算该笔加入影响的每一份药液版本——包括
  早已用过或倒空的（版本行永久保留）。
* **用液实绩**：档案台从配置的现场台导入入槽（含药液编号）与对应取出
  实绩；只把药液关联到实际取出记录所列的卷；允许迟报与重复导入
  （按 现场台+事件号 去重）。编号未知的实绩判定为「缺证」，不按未受
  影响办理；不带编号的实绩仍按旧流程收档。
* **停借通知**：质检登记问题批号与最低体积分数（大于 0、至多 100%），
  一卷只要有一次实绩达到任一生效通知的下限即受影响；通知可解除，
  判定永远按当前证据即时计算。
"""
from __future__ import annotations

import json
import sqlite3
from fractions import Fraction
from typing import Any, Optional

SOLUTION_SCHEMA = """
CREATE TABLE IF NOT EXISTS solution_ops (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL,              -- add 加入 / transfer 转移 / discard 弃置
    ref_id TEXT NOT NULL UNIQUE,     -- 操作编号（加入登记号/转移号/弃置号）
    container_id TEXT NOT NULL,      -- 主容器（加入目标/转移来源/弃置来源）
    to_container_id TEXT,            -- 转移目标容器
    batch_id TEXT,                   -- add：当前认定的原液批号（更正即改此列）
    volume_ml INTEGER NOT NULL,      -- 输入体积（正整数毫升）
    at INTEGER NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS solution_corrections (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    add_ref TEXT NOT NULL,           -- 被更正的加入登记号
    old_batch_id TEXT NOT NULL,
    new_batch_id TEXT NOT NULL,
    at INTEGER NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS solution_versions (
    solution_id TEXT PRIMARY KEY,    -- SOL-<容器>-<序号，3位>
    container_id TEXT NOT NULL,
    version_seq INTEGER NOT NULL,
    total_ml TEXT NOT NULL,          -- 精确分数串（分母为 1 时只写分子）
    composition_json TEXT NOT NULL,  -- {批号: 分数串毫升}
    source_op_seq INTEGER NOT NULL,  -- 由哪一笔台账操作产生
    created_at INTEGER NOT NULL,
    UNIQUE(container_id, version_seq)
);
CREATE TABLE IF NOT EXISTS solution_containers (
    container_id TEXT PRIMARY KEY,
    total_ml TEXT NOT NULL,              -- 当前总量（"0" 表示已排空）
    composition_json TEXT NOT NULL,      -- 当前成分
    current_solution_id TEXT,            -- 当前非空版本编号（排空为 NULL）
    updated_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS field_usage_events (
    site_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    kind TEXT NOT NULL,              -- enter 入槽 / remove 取出
    order_id TEXT NOT NULL,
    tube_id TEXT,
    step_index INTEGER NOT NULL,
    occurred_at INTEGER NOT NULL,
    reported_at INTEGER NOT NULL,
    solution_id TEXT,                -- enter 上登记的药液编号（可空）
    import_id TEXT NOT NULL,
    imported_at INTEGER NOT NULL,
    payload_json TEXT NOT NULL,
    PRIMARY KEY (site_id, event_id)
);
CREATE TABLE IF NOT EXISTS field_remove_actuals (
    site_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    roll_id TEXT NOT NULL,
    removed_at INTEGER NOT NULL,
    soak_seconds INTEGER,
    verdict TEXT,
    bound_min INTEGER,
    bound_max INTEGER,
    PRIMARY KEY (site_id, event_id, roll_id)
);
CREATE INDEX IF NOT EXISTS idx_usage_events_order
    ON field_usage_events(site_id, order_id, step_index, kind);
CREATE INDEX IF NOT EXISTS idx_remove_actuals_roll ON field_remove_actuals(roll_id);
CREATE TABLE IF NOT EXISTS stop_notices (
    notice_id TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL,
    min_fraction_percent TEXT NOT NULL,  -- 最低体积分数（精确串，如 "60" / "33.3"）
    status TEXT NOT NULL DEFAULT 'active',  -- active 生效 / lifted 已解除
    created_at INTEGER NOT NULL,
    lifted_at INTEGER
);
"""


# ---------------------------------------------------------------------------
# 精确分数工具（体积/比例一律用 Fraction，阈值比较不含浮点误差）
# ---------------------------------------------------------------------------

def frac_str(value: Fraction) -> str:
    """Fraction → 精确串；分母为 1 时只写分子，便于阅读。"""
    if value.denominator == 1:
        return str(value.numerator)
    return f"{value.numerator}/{value.denominator}"


def parse_frac(text: Any) -> Fraction:
    return Fraction(str(text))


def percent_float(fr: Fraction) -> float:
    return round(float(fr * 100), 6)


def parse_percent(value: Any) -> Fraction:
    """解析最低体积分数（百分数），要求 0 < p ≤ 100。"""
    from .archive_store import ArchiveError  # 延迟导入避免环
    if isinstance(value, bool):
        raise ArchiveError(400, "bad_threshold", "最低体积分数必须是 (0, 100] 内的数")
    try:
        pct = Fraction(str(value))
    except (ValueError, ZeroDivisionError):
        raise ArchiveError(400, "bad_threshold",
                           f"最低体积分数不是合法数值: {value!r}")
    if pct <= 0 or pct > 100:
        raise ArchiveError(
            400, "bad_threshold",
            f"最低体积分数必须大于 0 且至多为 100%，收到 {value!r}",
            {"min_fraction_percent": str(value)})
    return pct


def require_positive_int_ml(value: Any) -> int:
    """输入体积必须为正整数毫升。"""
    from .archive_store import ArchiveError
    if isinstance(value, bool) or not isinstance(value, int):
        raise ArchiveError(400, "bad_volume",
                           f"体积必须为正整数毫升: {value!r}",
                           {"volume_ml": value})
    if value <= 0:
        raise ArchiveError(400, "bad_volume",
                           f"体积必须为正整数毫升: {value!r}",
                           {"volume_ml": value})
    return int(value)


def require_label(value: Any, field: str) -> str:
    from .archive_store import ArchiveError
    if not isinstance(value, str) or not value.strip():
        raise ArchiveError(400, "bad_label", f"{field} 必须是非空字符串: {value!r}")
    return value.strip()


# ---------------------------------------------------------------------------
# 台账：操作日志 + 版本重算
# ---------------------------------------------------------------------------

def _composition_from_json(text: str) -> dict[str, Fraction]:
    raw = json.loads(text or "{}")
    return {batch: parse_frac(v) for batch, v in raw.items()}


def _composition_to_json(comp: dict[str, Fraction]) -> str:
    clean = {b: frac_str(v) for b, v in sorted(comp.items()) if v > 0}
    return json.dumps(clean, ensure_ascii=False, sort_keys=True)


def _solution_public(row: sqlite3.Row, current_id: Optional[str]) -> dict[str, Any]:
    comp = _composition_from_json(row["composition_json"])
    total = parse_frac(row["total_ml"])
    return {
        "solution_id": row["solution_id"],
        "container_id": row["container_id"],
        "version_seq": int(row["version_seq"]),
        "total_ml": frac_str(total),
        "total_ml_float": float(total),
        "composition": {b: frac_str(v) for b, v in sorted(comp.items())},
        "composition_percent": {b: percent_float(v / total) for b, v in sorted(comp.items())}
        if total > 0 else {},
        "source_op_seq": int(row["source_op_seq"]),
        "created_at": int(row["created_at"]),
        "is_current": row["solution_id"] == current_id,
    }


def recompute_all(conn: sqlite3.Connection) -> None:
    """按操作日志整体重放，重算全部药液版本与容器现状。

    更正批号只改日志中的认定来源，体积与操作顺序不变；重放因此会重算
    该笔加入影响的每一份药液（含早已用过或倒空的版本），编号保持不变。
    """
    ops = conn.execute("SELECT * FROM solution_ops ORDER BY seq").fetchall()
    conn.execute("DELETE FROM solution_versions")
    conn.execute("DELETE FROM solution_containers")

    state: dict[str, dict[str, Fraction]] = {}
    next_seq: dict[str, int] = {}

    def issue(container_id: str, op_seq: int, at: int) -> None:
        comp = state.get(container_id, {})
        total = sum(comp.values(), Fraction(0))
        if total > 0:
            # 只有非空药液才发放编号；排空不发号，容器可重新加注复用
            vseq = next_seq.get(container_id, 0) + 1
            next_seq[container_id] = vseq
            solution_id = f"SOL-{container_id}-{vseq:03d}"
            conn.execute(
                "INSERT INTO solution_versions(solution_id,container_id,version_seq,total_ml,"
                "composition_json,source_op_seq,created_at) VALUES(?,?,?,?,?,?,?)",
                (solution_id, container_id, vseq, frac_str(total),
                 _composition_to_json(comp), op_seq, at),
            )
            current_id: Optional[str] = solution_id
        else:
            current_id = None
        conn.execute(
            "INSERT INTO solution_containers(container_id,total_ml,composition_json,"
            "current_solution_id,updated_at) VALUES(?,?,?,?,?)"
            " ON CONFLICT(container_id) DO UPDATE SET total_ml=excluded.total_ml,"
            " composition_json=excluded.composition_json,"
            " current_solution_id=excluded.current_solution_id, updated_at=excluded.updated_at",
            (container_id, frac_str(total), _composition_to_json(comp), current_id, at),
        )

    for op in ops:
        kind = op["kind"]
        cid = op["container_id"]
        volume = Fraction(int(op["volume_ml"]))
        at = int(op["at"])
        if kind == "add":
            batch = op["batch_id"]
            bucket = state.setdefault(cid, {})
            bucket[batch] = bucket.get(batch, Fraction(0)) + volume
            issue(cid, int(op["seq"]), at)
        elif kind in ("transfer", "discard"):
            src = state.setdefault(cid, {})
            total = sum(src.values(), Fraction(0))
            # 插入前已校验余额；重放时按同一比例扣减（均匀混合）
            ratio = volume / total if total > 0 else Fraction(0)
            moved = {b: x * ratio for b, x in src.items()}
            for b, x in moved.items():
                src[b] = src.get(b, Fraction(0)) - x
                if src[b] <= 0:
                    del src[b]
            if kind == "transfer":
                dst = state.setdefault(op["to_container_id"], {})
                for b, x in moved.items():
                    if x > 0:
                        dst[b] = dst.get(b, Fraction(0)) + x
            issue(cid, int(op["seq"]), at)
            if kind == "transfer":
                issue(op["to_container_id"], int(op["seq"]), at)


def _container_row(conn: sqlite3.Connection, container_id: str) -> Optional[sqlite3.Row]:
    return conn.execute(
        "SELECT * FROM solution_containers WHERE container_id=?", (container_id,)
    ).fetchone()


def container_public(row: sqlite3.Row) -> dict[str, Any]:
    comp = _composition_from_json(row["composition_json"])
    total = parse_frac(row["total_ml"])
    return {
        "container_id": row["container_id"],
        "total_ml": frac_str(total),
        "total_ml_float": float(total),
        "empty": total <= 0,
        "composition": {b: frac_str(v) for b, v in sorted(comp.items())},
        "composition_percent": {b: percent_float(v / total) for b, v in sorted(comp.items())}
        if total > 0 else {},
        "current_solution_id": row["current_solution_id"],
        "updated_at": int(row["updated_at"]),
    }


def get_container(conn: sqlite3.Connection, container_id: str) -> dict[str, Any]:
    row = _container_row(conn, container_id)
    if row is None:
        return {
            "container_id": container_id, "total_ml": "0", "total_ml_float": 0.0,
            "empty": True, "composition": {}, "composition_percent": {},
            "current_solution_id": None, "updated_at": None,
        }
    return container_public(row)


def list_containers(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT * FROM solution_containers ORDER BY container_id"
    ).fetchall()
    return [container_public(r) for r in rows]


def get_solution(conn: sqlite3.Connection, solution_id: str) -> Optional[dict[str, Any]]:
    row = conn.execute(
        "SELECT * FROM solution_versions WHERE solution_id=?", (solution_id,)
    ).fetchone()
    if row is None:
        return None
    cur = _container_row(conn, row["container_id"])
    current_id = cur["current_solution_id"] if cur else None
    return _solution_public(row, current_id)


def list_solutions(conn: sqlite3.Connection, container_id: Optional[str] = None,
                   current_only: bool = False) -> list[dict[str, Any]]:
    sql = "SELECT * FROM solution_versions"
    args: list[Any] = []
    if container_id:
        sql += " WHERE container_id=?"
        args.append(container_id)
    sql += " ORDER BY container_id, version_seq"
    rows = conn.execute(sql, args).fetchall()
    out = []
    for r in rows:
        cur = _container_row(conn, r["container_id"])
        current_id = cur["current_solution_id"] if cur else None
        if current_only and r["solution_id"] != current_id:
            continue
        out.append(_solution_public(r, current_id))
    return out


def _versions_of_op(conn: sqlite3.Connection, op_seq: int) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT * FROM solution_versions WHERE source_op_seq=? ORDER BY container_id, version_seq",
        (op_seq,),
    ).fetchall()
    out = []
    for r in rows:
        cur = _container_row(conn, r["container_id"])
        out.append(_solution_public(r, cur["current_solution_id"] if cur else None))
    return out


def _op_public(conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
    d = {
        "seq": int(row["seq"]),
        "kind": row["kind"],
        "ref_id": row["ref_id"],
        "container_id": row["container_id"],
        "to_container_id": row["to_container_id"],
        "batch_id": row["batch_id"],
        "volume_ml": int(row["volume_ml"]),
        "at": int(row["at"]),
        "issued_solution_ids": [s["solution_id"] for s in _versions_of_op(conn, int(row["seq"]))],
    }
    return d


def list_ops(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = conn.execute("SELECT * FROM solution_ops ORDER BY seq").fetchall()
    return [_op_public(conn, r) for r in rows]


def list_corrections(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = conn.execute("SELECT * FROM solution_corrections ORDER BY id").fetchall()
    return [dict(r) for r in rows]


def _snapshot_compositions(conn: sqlite3.Connection) -> dict[str, str]:
    return {
        r["solution_id"]: r["composition_json"]
        for r in conn.execute("SELECT solution_id, composition_json FROM solution_versions")
    }


def apply_add(conn: sqlite3.Connection, ref_id: str, container_id: str,
              batch_id: str, volume_ml: int, at: int) -> dict[str, Any]:
    conn.execute(
        "INSERT INTO solution_ops(kind,ref_id,container_id,to_container_id,batch_id,"
        "volume_ml,at,created_at) VALUES('add',?,?,NULL,?,?,?,?)",
        (ref_id, container_id, batch_id, volume_ml, at, at),
    )
    seq = int(conn.execute("SELECT seq FROM solution_ops WHERE ref_id=?", (ref_id,)).fetchone()["seq"])
    recompute_all(conn)
    return {
        "op": _op_public(conn, conn.execute(
            "SELECT * FROM solution_ops WHERE seq=?", (seq,)).fetchone()),
        "solutions": _versions_of_op(conn, seq),
        "container": get_container(conn, container_id),
    }


def apply_transfer(conn: sqlite3.Connection, ref_id: str, from_container: str,
                   to_container: str, volume_ml: int, at: int) -> dict[str, Any]:
    from .archive_store import ArchiveError
    src = get_container(conn, from_container)
    available = parse_frac(src["total_ml"])
    if Fraction(volume_ml) > available:
        raise ArchiveError(
            409, "insufficient_volume",
            f"容器 {from_container} 余额不足：现有 {src['total_ml']} ml，"
            f"本次转移 {volume_ml} ml 整笔拒绝",
            {"container_id": from_container, "requested_ml": volume_ml,
             "available_ml": src["total_ml"]})
    conn.execute(
        "INSERT INTO solution_ops(kind,ref_id,container_id,to_container_id,batch_id,"
        "volume_ml,at,created_at) VALUES('transfer',?,?,?,NULL,?,?,?)",
        (ref_id, from_container, to_container, volume_ml, at, at),
    )
    seq = int(conn.execute("SELECT seq FROM solution_ops WHERE ref_id=?", (ref_id,)).fetchone()["seq"])
    recompute_all(conn)
    return {
        "op": _op_public(conn, conn.execute(
            "SELECT * FROM solution_ops WHERE seq=?", (seq,)).fetchone()),
        "solutions": _versions_of_op(conn, seq),
        "source_container": get_container(conn, from_container),
        "target_container": get_container(conn, to_container),
    }


def apply_discard(conn: sqlite3.Connection, ref_id: str, container_id: str,
                  volume_ml: int, at: int) -> dict[str, Any]:
    from .archive_store import ArchiveError
    src = get_container(conn, container_id)
    available = parse_frac(src["total_ml"])
    if Fraction(volume_ml) > available:
        raise ArchiveError(
            409, "insufficient_volume",
            f"容器 {container_id} 余额不足：现有 {src['total_ml']} ml，"
            f"本次弃置 {volume_ml} ml 整笔拒绝",
            {"container_id": container_id, "requested_ml": volume_ml,
             "available_ml": src["total_ml"]})
    conn.execute(
        "INSERT INTO solution_ops(kind,ref_id,container_id,to_container_id,batch_id,"
        "volume_ml,at,created_at) VALUES('discard',?,?,NULL,NULL,?,?,?)",
        (ref_id, container_id, volume_ml, at, at),
    )
    seq = int(conn.execute("SELECT seq FROM solution_ops WHERE ref_id=?", (ref_id,)).fetchone()["seq"])
    recompute_all(conn)
    return {
        "op": _op_public(conn, conn.execute(
            "SELECT * FROM solution_ops WHERE seq=?", (seq,)).fetchone()),
        "solutions": _versions_of_op(conn, seq),
        "container": get_container(conn, container_id),
    }


def apply_correction(conn: sqlite3.Connection, add_ref: str, new_batch_id: str,
                     at: int) -> dict[str, Any]:
    from .archive_store import ArchiveError
    row = conn.execute(
        "SELECT * FROM solution_ops WHERE ref_id=? AND kind='add'", (add_ref,)
    ).fetchone()
    if row is None:
        raise ArchiveError(404, "add_not_found", f"加入登记不存在: {add_ref}")
    old_batch = row["batch_id"]
    if old_batch == new_batch_id:
        raise ArchiveError(
            409, "correction_noop",
            f"加入登记 {add_ref} 认定的批号已是 {new_batch_id}，无需更正",
            {"add_id": add_ref, "batch_id": new_batch_id})
    before = _snapshot_compositions(conn)
    conn.execute(
        "UPDATE solution_ops SET batch_id=? WHERE ref_id=? AND kind='add'",
        (new_batch_id, add_ref),
    )
    conn.execute(
        "INSERT INTO solution_corrections(add_ref,old_batch_id,new_batch_id,at,created_at)"
        " VALUES(?,?,?,?,?)",
        (add_ref, old_batch, new_batch_id, at, at),
    )
    recompute_all(conn)
    after = _snapshot_compositions(conn)
    affected = sorted(sid for sid, comp in after.items() if before.get(sid) != comp)
    return {
        "correction": {
            "add_id": add_ref, "old_batch_id": old_batch, "new_batch_id": new_batch_id,
            "at": at,
        },
        "affected_solution_ids": affected,
        "affected_solutions": [get_solution(conn, sid) for sid in affected],
        "message": "已按新认定的来源重算该笔加入影响的每一份药液（含已用过/已倒空的版本）",
    }


# ---------------------------------------------------------------------------
# 用液实绩导入（允许迟报与重复导入）
# ---------------------------------------------------------------------------

def import_site_events(conn: sqlite3.Connection, site_id: str,
                       events: list[dict[str, Any]], import_id: str,
                       at: int) -> dict[str, Any]:
    """把一台现场台的入槽/取出实绩落库；按 (现场台, 事件号) 去重。

    只导入实际发生的事件（enter/remove）；计划、清洗等不入用液台账。
    """
    new_events = 0
    duplicate_events = 0
    new_actuals = 0
    for ev in events:
        kind = ev.get("kind")
        if kind not in ("enter", "remove"):
            continue
        solution_id = ev.get("solution_id") if kind == "enter" else None
        if solution_id is None and kind == "enter":
            solution_id = (ev.get("payload") or {}).get("solution_id")
        cur = conn.execute(
            "INSERT OR IGNORE INTO field_usage_events(site_id,event_id,kind,order_id,"
            "tube_id,step_index,occurred_at,reported_at,solution_id,import_id,"
            "imported_at,payload_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            (site_id, ev.get("event_id"), kind, ev.get("order_id"), ev.get("tube_id"),
             int(ev.get("step_index", 0)), int(ev.get("occurred_at", 0)),
             int(ev.get("reported_at", ev.get("occurred_at", 0))), solution_id,
             import_id, at, json.dumps(ev, ensure_ascii=False)),
        )
        if cur.rowcount == 0:
            duplicate_events += 1
            continue
        new_events += 1
        if kind == "remove":
            for ra in ev.get("roll_actuals", []):
                cur2 = conn.execute(
                    "INSERT OR IGNORE INTO field_remove_actuals(site_id,event_id,roll_id,"
                    "removed_at,soak_seconds,verdict,bound_min,bound_max)"
                    " VALUES(?,?,?,?,?,?,?,?)",
                    (site_id, ev.get("event_id"), ra.get("roll_id"), int(ra.get("at", 0)),
                     ra.get("soak_seconds"), ra.get("verdict"),
                     ra.get("bound_min"), ra.get("bound_max")),
                )
                new_actuals += cur2.rowcount
    return {
        "site_id": site_id,
        "new_events": new_events,
        "duplicate_events": duplicate_events,
        "new_remove_actuals": new_actuals,
        "unknown_solution_ids": unknown_solution_ids(conn, site_id),
        "pending_enter_count": len(pending_enters(conn, site_id)),
    }


def unknown_solution_ids(conn: sqlite3.Connection, site_id: Optional[str] = None) -> list[str]:
    sql = (
        "SELECT DISTINCT e.solution_id AS sid FROM field_usage_events e"
        " WHERE e.kind='enter' AND e.solution_id IS NOT NULL"
        " AND NOT EXISTS (SELECT 1 FROM solution_versions v WHERE v.solution_id=e.solution_id)"
    )
    args: list[Any] = []
    if site_id:
        sql += " AND e.site_id=?"
        args.append(site_id)
    sql += " ORDER BY sid"
    return [r["sid"] for r in conn.execute(sql, args).fetchall()]


def pending_enters(conn: sqlite3.Connection, site_id: Optional[str] = None) -> list[dict[str, Any]]:
    """已导入、带药液编号但尚无对应取出实绩的入槽记录（迟报在途）。"""
    sql = (
        "SELECT e.* FROM field_usage_events e"
        " WHERE e.kind='enter' AND e.solution_id IS NOT NULL"
        " AND NOT EXISTS ("
        "   SELECT 1 FROM field_usage_events rm"
        "   WHERE rm.site_id=e.site_id AND rm.order_id=e.order_id"
        "   AND rm.step_index=e.step_index AND rm.kind='remove')"
    )
    args: list[Any] = []
    if site_id:
        sql += " AND e.site_id=?"
        args.append(site_id)
    sql += " ORDER BY e.occurred_at, e.event_id"
    return [_usage_event_public(dict(r)) for r in conn.execute(sql, args).fetchall()]


def _usage_event_public(row: dict[str, Any]) -> dict[str, Any]:
    payload = row.pop("payload_json", None)
    d = dict(row)
    if payload:
        try:
            d["payload"] = json.loads(payload)
        except json.JSONDecodeError:
            d["payload"] = {}
    return d


def list_usage_events(conn: sqlite3.Connection, site_id: Optional[str] = None,
                      roll_id: Optional[str] = None) -> list[dict[str, Any]]:
    sql = "SELECT * FROM field_usage_events WHERE 1=1"
    args: list[Any] = []
    if site_id:
        sql += " AND site_id=?"
        args.append(site_id)
    if roll_id:
        sql += (
            " AND ((kind='remove' AND EXISTS (SELECT 1 FROM field_remove_actuals r"
            " WHERE r.site_id=field_usage_events.site_id"
            " AND r.event_id=field_usage_events.event_id AND r.roll_id=?))"
            " OR (kind='enter' AND EXISTS ("
            "   SELECT 1 FROM field_usage_events rm JOIN field_remove_actuals r"
            "   ON r.site_id=rm.site_id AND r.event_id=rm.event_id"
            "   WHERE rm.site_id=field_usage_events.site_id"
            "   AND rm.order_id=field_usage_events.order_id"
            "   AND rm.step_index=field_usage_events.step_index AND rm.kind='remove'"
            "   AND r.roll_id=?)))"
        )
        args.extend([roll_id, roll_id])
    sql += " ORDER BY occurred_at, imported_at, event_id"
    rows = conn.execute(sql, args).fetchall()
    out = []
    for r in rows:
        d = _usage_event_public(dict(r))
        if d["kind"] == "remove":
            actuals = conn.execute(
                "SELECT * FROM field_remove_actuals WHERE site_id=? AND event_id=?"
                " ORDER BY roll_id",
                (d["site_id"], d["event_id"]),
            ).fetchall()
            d["roll_actuals"] = [dict(a) for a in actuals]
        out.append(d)
    return out


def list_exposures(conn: sqlite3.Connection, roll_id: Optional[str] = None) -> list[dict[str, Any]]:
    """卷 ↔ 药液 关联：只把药液关联到实际取出记录所列的卷。"""
    sql = (
        "SELECT r.roll_id AS roll_id, e.site_id AS site_id, e.order_id AS order_id,"
        " e.step_index AS step_index, e.event_id AS enter_event_id,"
        " e.occurred_at AS entered_at, rm.event_id AS remove_event_id,"
        " r.removed_at AS removed_at, r.verdict AS verdict, r.soak_seconds AS soak_seconds,"
        " e.solution_id AS solution_id, e.reported_at AS enter_reported_at,"
        " rm.reported_at AS remove_reported_at"
        " FROM field_usage_events e"
        " JOIN field_usage_events rm ON rm.site_id=e.site_id AND rm.order_id=e.order_id"
        "  AND rm.step_index=e.step_index AND rm.kind='remove'"
        " JOIN field_remove_actuals r ON r.site_id=rm.site_id AND r.event_id=rm.event_id"
        " WHERE e.kind='enter' AND e.solution_id IS NOT NULL"
    )
    args: list[Any] = []
    if roll_id:
        sql += " AND r.roll_id=?"
        args.append(roll_id)
    sql += " ORDER BY r.roll_id, r.removed_at, e.event_id"
    return [dict(r) for r in conn.execute(sql, args).fetchall()]


# ---------------------------------------------------------------------------
# 停借通知与判定
# ---------------------------------------------------------------------------

def _notice_public(row: sqlite3.Row) -> dict[str, Any]:
    pct = parse_frac(row["min_fraction_percent"])
    return {
        "notice_id": row["notice_id"],
        "batch_id": row["batch_id"],
        "min_fraction_percent": frac_str(pct),
        "min_fraction_percent_float": float(pct),
        "status": row["status"],
        "created_at": int(row["created_at"]),
        "lifted_at": int(row["lifted_at"]) if row["lifted_at"] is not None else None,
    }


def get_notice(conn: sqlite3.Connection, notice_id: str) -> Optional[dict[str, Any]]:
    row = conn.execute("SELECT * FROM stop_notices WHERE notice_id=?", (notice_id,)).fetchone()
    return _notice_public(row) if row else None


def list_notices(conn: sqlite3.Connection, active_only: bool = False) -> list[dict[str, Any]]:
    sql = "SELECT * FROM stop_notices"
    if active_only:
        sql += " WHERE status='active'"
    sql += " ORDER BY created_at, notice_id"
    return [_notice_public(r) for r in conn.execute(sql).fetchall()]


def _fraction_of(solution: dict[str, Any], batch_id: str) -> Optional[Fraction]:
    comp = solution.get("composition") or {}
    if batch_id not in comp:
        return None
    total = parse_frac(solution["total_ml"])
    if total <= 0:
        return None
    return parse_frac(comp[batch_id]) / total


def determine_roll(conn: sqlite3.Connection, roll_id: str) -> dict[str, Any]:
    """按当前证据判定一卷：clear 未受影响 / affected 受影响 / evidence_missing 缺证。"""
    exposures = list_exposures(conn, roll_id)
    notices = list_notices(conn, active_only=True)
    hits: list[dict[str, Any]] = []
    missing: list[dict[str, Any]] = []
    details: list[dict[str, Any]] = []
    for exp in exposures:
        entry = dict(exp)
        sol = get_solution(conn, exp["solution_id"])
        if sol is None:
            entry["solution_known"] = False
            entry["solution"] = None
            entry["hits"] = []
            missing.append({
                "solution_id": exp["solution_id"],
                "site_id": exp["site_id"],
                "order_id": exp["order_id"],
                "step_index": exp["step_index"],
                "enter_event_id": exp["enter_event_id"],
                "remove_event_id": exp["remove_event_id"],
                "removed_at": exp["removed_at"],
            })
        else:
            entry["solution_known"] = True
            entry["solution"] = sol
            entry_hits = []
            for n in notices:
                fr = _fraction_of(sol, n["batch_id"])
                if fr is None:
                    continue
                threshold = parse_frac(n["min_fraction_percent"]) / 100
                if fr >= threshold:  # 等于下限也命中
                    hit = {
                        "notice_id": n["notice_id"],
                        "batch_id": n["batch_id"],
                        "fraction": frac_str(fr),
                        "fraction_percent": percent_float(fr),
                        "min_fraction_percent": n["min_fraction_percent"],
                        "solution_id": exp["solution_id"],
                        "site_id": exp["site_id"],
                        "order_id": exp["order_id"],
                        "step_index": exp["step_index"],
                        "enter_event_id": exp["enter_event_id"],
                        "remove_event_id": exp["remove_event_id"],
                        "removed_at": exp["removed_at"],
                    }
                    entry_hits.append(hit)
                    hits.append({"roll_id": roll_id, **hit})
            entry["hits"] = entry_hits
        details.append(entry)
    status = "affected" if hits else ("evidence_missing" if missing else "clear")
    return {
        "roll_id": roll_id,
        "status": status,
        "exposures": details,
        "hits": hits,
        "missing_evidence": missing,
        "active_notice_ids": [n["notice_id"] for n in notices],
    }


def suspension_for_rolls(conn: sqlite3.Connection, roll_ids: list[str]) -> list[dict[str, Any]]:
    """领取闸门：任一卷受影响或缺证，整单暂停交付。"""
    suspended = []
    for rid in sorted(set(roll_ids)):
        d = determine_roll(conn, rid)
        if d["status"] == "clear":
            continue
        suspended.append({
            "roll_id": rid,
            "status": d["status"],
            "hits": d["hits"],
            "missing_evidence": d["missing_evidence"],
        })
    return suspended


def notice_impact(conn: sqlite3.Connection, notice: dict[str, Any]) -> dict[str, Any]:
    """按一份通知列出命中的卷、取出记录与对应比例，以及未归还的实际交付。"""
    batch = notice["batch_id"]
    threshold = parse_frac(notice["min_fraction_percent"]) / 100
    hits: list[dict[str, Any]] = []
    for exp in list_exposures(conn):
        sol = get_solution(conn, exp["solution_id"])
        if sol is None:
            continue
        fr = _fraction_of(sol, batch)
        if fr is None or fr < threshold:
            continue
        hits.append({
            "roll_id": exp["roll_id"],
            "batch_id": batch,
            "fraction": frac_str(fr),
            "fraction_percent": percent_float(fr),
            "min_fraction_percent": notice["min_fraction_percent"],
            "solution_id": exp["solution_id"],
            "site_id": exp["site_id"],
            "order_id": exp["order_id"],
            "step_index": exp["step_index"],
            "enter_event_id": exp["enter_event_id"],
            "remove_event_id": exp["remove_event_id"],
            "removed_at": exp["removed_at"],
            "verdict": exp["verdict"],
        })
    hit_rolls = sorted({h["roll_id"] for h in hits})
    open_deliveries: list[dict[str, Any]] = []
    if hit_rolls:
        rows = conn.execute(
            "SELECT * FROM deliveries WHERE returned_at IS NULL ORDER BY picked_at, rowid"
        ).fetchall()
        for d in rows:
            manifest = json.loads(d["manifest_json"])
            rolls_in_delivery = sorted({
                strip["roll_id"] for item in manifest for strip in item.get("ranges", [])
            })
            overlap = sorted(set(rolls_in_delivery) & set(hit_rolls))
            if not overlap:
                continue
            open_deliveries.append({
                "delivery_id": d["delivery_id"],
                "loan_id": d["loan_id"],
                "picked_at": int(d["picked_at"]),
                "hit_roll_ids": overlap,
                "folders": manifest,
            })
    return {
        "notice": notice,
        "active": notice["status"] == "active",
        "hits": hits,
        "hit_roll_ids": hit_rolls,
        "open_deliveries": open_deliveries,
    }

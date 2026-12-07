"""SQLite 持久化层。

排程台与每个现场台各自打开自己的数据库文件、各自建表；
所有状态变更在一个事务内提交（封管凭据必须先落盘才允许后续授权）。
"""
from __future__ import annotations

import json
import os
import sqlite3
import time
import uuid
from contextlib import contextmanager
from typing import Any, Optional


def now_ts() -> int:
    return int(time.time())


def new_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


def connect_db(path: str) -> sqlite3.Connection:
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(path, timeout=15, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA busy_timeout=8000")
    conn.execute("PRAGMA synchronous=FULL")
    return conn


@contextmanager
def transaction(path: str):
    """显式写事务。连接为 autocommit 模式，由这里统一 BEGIN/COMMIT；

    注意：事务体内不要调用 ``conn.executescript``（它会先提交当前事务），
    建表请走 :func:`init_schema`，批量 DELETE 用逐条 execute。
    """
    conn = connect_db(path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        yield conn
        conn.execute("COMMIT")
    except Exception:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


def init_schema(path: str, schema_sql: str) -> None:
    conn = connect_db(path)
    try:
        conn.executescript(schema_sql)
    finally:
        conn.close()


# ===========================================================================
# 排程台数据库
# ===========================================================================

SCHEDULER_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS sites (
    site_id TEXT PRIMARY KEY,
    name TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS slots (
    slot_id TEXT PRIMARY KEY,
    site_id TEXT NOT NULL,
    slot_type TEXT NOT NULL,
    capacity_rolls INTEGER NOT NULL,
    clean_seconds INTEGER NOT NULL DEFAULT 0,
    active INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS routes (
    route_id TEXT PRIMARY KEY,
    from_site_id TEXT NOT NULL,
    to_site_id TEXT NOT NULL,
    travel_seconds INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS stations (
    site_id TEXT PRIMARY KEY,
    base_url TEXT NOT NULL,
    name TEXT
);
CREATE TABLE IF NOT EXISTS rolls (
    roll_id TEXT PRIMARY KEY,
    label TEXT,
    deadline_at INTEGER NOT NULL,
    recipe_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS plans (
    plan_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL DEFAULT 'initial',
    version INTEGER NOT NULL DEFAULT 1,
    based_on TEXT,
    created_at INTEGER NOT NULL,
    as_of INTEGER,
    request_json TEXT NOT NULL,
    result_json TEXT NOT NULL,
    feasible INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS orders (
    order_id TEXT PRIMARY KEY,
    plan_id TEXT NOT NULL,
    tube_id TEXT NOT NULL,
    site_id TEXT NOT NULL,
    visit_seq INTEGER NOT NULL,
    roll_ids_json TEXT NOT NULL,
    route_summary_json TEXT NOT NULL,
    inbound_json TEXT,
    payload_json TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    created_at INTEGER NOT NULL,
    dispatched_at INTEGER
);
CREATE TABLE IF NOT EXISTS dispatch_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id TEXT,
    station_url TEXT,
    ok INTEGER NOT NULL,
    status_code INTEGER,
    error TEXT,
    at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS replan_runs (
    replan_id TEXT PRIMARY KEY,
    created_at INTEGER NOT NULL,
    as_of INTEGER,
    based_plan_id TEXT,
    input_json TEXT NOT NULL,
    result_json TEXT NOT NULL
);
"""


class SchedulerStore:
    def __init__(self, path: str):
        self.path = path
        init_schema(path, SCHEDULER_SCHEMA)

    # -- meta ---------------------------------------------------------------
    def get_meta(self, key: str, default: Optional[str] = None) -> Optional[str]:
        with transaction(self.path) as conn:
            row = conn.execute("SELECT v FROM meta WHERE k=?", (key,)).fetchone()
            return row["v"] if row else default

    def set_meta(self, key: str, value: str) -> None:
        with transaction(self.path) as conn:
            conn.execute(
                "INSERT INTO meta(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (key, value),
            )

    # -- master data --------------------------------------------------------
    def seed_demo(self, scenario: dict[str, Any]) -> dict[str, int]:
        with transaction(self.path) as conn:
            for table in ("dispatch_log", "orders", "replan_runs", "plans",
                          "rolls", "stations", "routes", "slots", "sites"):
                conn.execute(f"DELETE FROM {table}")
            for s in scenario["sites"]:
                conn.execute("INSERT INTO sites(site_id,name) VALUES(?,?)", (s["site_id"], s["name"]))
            for sl in scenario["slots"]:
                conn.execute(
                    "INSERT INTO slots(slot_id,site_id,slot_type,capacity_rolls,clean_seconds,active)"
                    " VALUES(?,?,?,?,?,1)",
                    (
                        sl["slot_id"], sl["site_id"], sl["slot_type"],
                        int(sl["capacity_rolls"]), int(sl.get("clean_seconds", 0)),
                    ),
                )
            for rt in scenario["routes"]:
                conn.execute(
                    "INSERT INTO routes(route_id,from_site_id,to_site_id,travel_seconds) VALUES(?,?,?,?)",
                    (rt["route_id"], rt["from_site_id"], rt["to_site_id"], int(rt["travel_seconds"])),
                )
            for st in scenario["stations"]:
                conn.execute(
                    "INSERT INTO stations(site_id,base_url,name) VALUES(?,?,?)",
                    (st["site_id"], st["base_url"].rstrip("/"), st.get("name")),
                )
            base = int(scenario["base_ts"])
            self._set_meta_conn(conn, "demo_base_ts", str(base))
            self._set_meta_conn(conn, "tube_capacity", str(int(scenario.get("tube_capacity", 4))))
            for r in scenario["rolls"]:
                deadline = base + int(r.get("deadline_offset_seconds", 4 * 3600))
                recipe = []
                for i, step in enumerate(r["recipe"]):
                    recipe.append(
                        {
                            "step_index": step.get("step_index", i),
                            "slot_type": step["slot_type"],
                            "min_seconds": int(step["min_seconds"]),
                            "max_seconds": int(step["max_seconds"]),
                        }
                    )
                conn.execute(
                    "INSERT INTO rolls(roll_id,label,deadline_at,recipe_json) VALUES(?,?,?,?)",
                    (r["roll_id"], r.get("label", r["roll_id"]), deadline, json.dumps(recipe, ensure_ascii=False)),
                )
        return {
            "sites": len(scenario["sites"]),
            "slots": len(scenario["slots"]),
            "routes": len(scenario["routes"]),
            "stations": len(scenario["stations"]),
            "rolls": len(scenario["rolls"]),
        }

    @staticmethod
    def _set_meta_conn(conn: sqlite3.Connection, key: str, value: str) -> None:
        conn.execute(
            "INSERT INTO meta(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
            (key, value),
        )

    def base_ts(self) -> int:
        return int(self.get_meta("demo_base_ts", "0") or 0)

    def list_sites(self) -> list[dict[str, Any]]:
        with transaction(self.path) as conn:
            return [dict(r) for r in conn.execute("SELECT * FROM sites ORDER BY site_id")]

    def list_slots(self) -> list[dict[str, Any]]:
        with transaction(self.path) as conn:
            return [dict(r) for r in conn.execute("SELECT * FROM slots ORDER BY slot_id")]

    def list_routes(self) -> list[dict[str, Any]]:
        with transaction(self.path) as conn:
            return [dict(r) for r in conn.execute("SELECT * FROM routes ORDER BY route_id")]

    def list_stations(self) -> list[dict[str, Any]]:
        with transaction(self.path) as conn:
            return [dict(r) for r in conn.execute("SELECT * FROM stations ORDER BY site_id")]

    def get_station(self, site_id: str) -> Optional[dict[str, Any]]:
        with transaction(self.path) as conn:
            row = conn.execute("SELECT * FROM stations WHERE site_id=?", (site_id,)).fetchone()
            return dict(row) if row else None

    def list_rolls(self, roll_ids: Optional[list[str]] = None) -> list[dict[str, Any]]:
        with transaction(self.path) as conn:
            if roll_ids:
                qmarks = ",".join("?" * len(roll_ids))
                rows = conn.execute(
                    f"SELECT * FROM rolls WHERE roll_id IN ({qmarks}) ORDER BY roll_id", roll_ids
                ).fetchall()
            else:
                rows = conn.execute("SELECT * FROM rolls ORDER BY roll_id").fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d["recipe"] = json.loads(d.pop("recipe_json"))
                out.append(d)
            return out

    # -- plans --------------------------------------------------------------
    def save_plan(
        self,
        result: dict[str, Any],
        request: dict[str, Any],
        kind: str = "initial",
        based_on: Optional[str] = None,
        as_of: Optional[int] = None,
        plan_id: Optional[str] = None,
    ) -> dict[str, Any]:
        plan_id = plan_id or new_id("PLAN")
        with transaction(self.path) as conn:
            row = conn.execute("SELECT COALESCE(MAX(version),0)+1 AS v FROM plans").fetchone()
            version = int(row["v"])
            conn.execute(
                "INSERT INTO plans(plan_id,kind,version,based_on,created_at,as_of,request_json,result_json,feasible)"
                " VALUES(?,?,?,?,?,?,?,?,?)",
                (
                    plan_id, kind, version, based_on, now_ts(), as_of,
                    json.dumps(request, ensure_ascii=False),
                    json.dumps(result, ensure_ascii=False),
                    1 if result.get("feasible") else 0,
                ),
            )
        return self.get_plan(plan_id)  # type: ignore[return-value]

    def get_plan(self, plan_id: str) -> Optional[dict[str, Any]]:
        with transaction(self.path) as conn:
            row = conn.execute("SELECT * FROM plans WHERE plan_id=?", (plan_id,)).fetchone()
            if not row:
                return None
            d = dict(row)
            d["request"] = json.loads(d.pop("request_json"))
            d["result"] = json.loads(d.pop("result_json"))
            d["feasible"] = bool(d["feasible"])
            return d

    def latest_plan(self) -> Optional[dict[str, Any]]:
        with transaction(self.path) as conn:
            row = conn.execute("SELECT plan_id FROM plans ORDER BY rowid DESC LIMIT 1").fetchone()
        return self.get_plan(row["plan_id"]) if row else None

    def list_plans(self) -> list[dict[str, Any]]:
        with transaction(self.path) as conn:
            rows = conn.execute(
                "SELECT plan_id,kind,version,based_on,created_at,as_of,feasible FROM plans ORDER BY rowid"
            ).fetchall()
            return [dict(r) for r in rows]

    def save_replan(self, as_of: int, based_plan_id: Optional[str], request: dict, result: dict) -> dict:
        rid = new_id("REPLAN")
        with transaction(self.path) as conn:
            conn.execute(
                "INSERT INTO replan_runs(replan_id,created_at,as_of,based_plan_id,input_json,result_json)"
                " VALUES(?,?,?,?,?,?)",
                (rid, now_ts(), as_of, based_plan_id, json.dumps(request, ensure_ascii=False),
                 json.dumps(result, ensure_ascii=False)),
            )
        return {"replan_id": rid, "as_of": as_of, "result": result}

    # -- orders / dispatch --------------------------------------------------
    def upsert_orders_for_plan(self, plan: dict[str, Any], order_payloads: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """按 管×场地到访 生成处理单；确定性 order_id，重复调度不重建。"""
        created = []
        with transaction(self.path) as conn:
            for p in order_payloads:
                order_id = p["order_id"]
                existing = conn.execute("SELECT order_id FROM orders WHERE order_id=?", (order_id,)).fetchone()
                if existing:
                    created.append({"order_id": order_id, "replay": True})
                    continue
                conn.execute(
                    "INSERT INTO orders(order_id,plan_id,tube_id,site_id,visit_seq,roll_ids_json,"
                    "route_summary_json,inbound_json,payload_json,status,created_at)"
                    " VALUES(?,?,?,?,?,?,?,?,?,'pending',?)",
                    (
                        order_id, plan["plan_id"], p["tube_id"], p["site_id"], p["visit_seq"],
                        json.dumps(p["roll_ids"]), json.dumps(p["route_summary"], ensure_ascii=False),
                        json.dumps(p.get("inbound"), ensure_ascii=False) if p.get("inbound") else None,
                        json.dumps(p, ensure_ascii=False), now_ts(),
                    ),
                )
                created.append({"order_id": order_id, "replay": False})
        return created

    def list_orders(self, plan_id: Optional[str] = None) -> list[dict[str, Any]]:
        with transaction(self.path) as conn:
            if plan_id:
                rows = conn.execute("SELECT * FROM orders WHERE plan_id=? ORDER BY order_id", (plan_id,)).fetchall()
            else:
                rows = conn.execute("SELECT * FROM orders ORDER BY order_id").fetchall()
            return [dict(r) for r in rows]

    def get_order(self, order_id: str) -> Optional[dict[str, Any]]:
        with transaction(self.path) as conn:
            row = conn.execute("SELECT * FROM orders WHERE order_id=?", (order_id,)).fetchone()
            if not row:
                return None
            d = dict(row)
            for k in ("roll_ids_json", "route_summary_json", "inbound_json", "payload_json"):
                if d.get(k):
                    d[k[:-5] if k.endswith("_json") else k] = json.loads(d[k])
            return d

    def mark_order_dispatched(self, order_id: str, ok: bool) -> None:
        with transaction(self.path) as conn:
            conn.execute(
                "UPDATE orders SET status=?, dispatched_at=? WHERE order_id=?",
                ("dispatched" if ok else "dispatch_failed", now_ts(), order_id),
            )

    def add_dispatch_log(self, order_id: str, url: str, ok: bool, code: Optional[int], error: Optional[str]) -> None:
        with transaction(self.path) as conn:
            conn.execute(
                "INSERT INTO dispatch_log(order_id,station_url,ok,status_code,error,at) VALUES(?,?,?,?,?,?)",
                (order_id, url, 1 if ok else 0, code, error, now_ts()),
            )


# ===========================================================================
# 现场台数据库（每个暗房一份，独立库）
# ===========================================================================

FIELD_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS site (
    site_id TEXT PRIMARY KEY,
    name TEXT
);
CREATE TABLE IF NOT EXISTS peers (
    site_id TEXT PRIMARY KEY,
    base_url TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS slots (
    slot_id TEXT PRIMARY KEY,
    site_id TEXT,
    slot_type TEXT,
    capacity_rolls INTEGER,
    clean_seconds INTEGER DEFAULT 0
);
CREATE TABLE IF NOT EXISTS orders (
    order_id TEXT PRIMARY KEY,
    plan_id TEXT NOT NULL,
    tube_id TEXT NOT NULL,
    site_id TEXT NOT NULL,
    visit_seq INTEGER,
    roll_ids_json TEXT NOT NULL,
    route_summary_json TEXT,
    inbound_json TEXT,
    status TEXT NOT NULL DEFAULT 'received',
    created_at INTEGER NOT NULL,
    received_at INTEGER NOT NULL,
    payload_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS order_steps (
    order_id TEXT NOT NULL,
    step_index INTEGER NOT NULL,
    slot_type TEXT NOT NULL,
    slot_id TEXT NOT NULL,
    soak_seconds INTEGER NOT NULL,
    soak_min INTEGER NOT NULL,
    soak_max INTEGER NOT NULL,
    enter_at INTEGER,
    remove_at INTEGER,
    clean_end_at INTEGER,
    PRIMARY KEY (order_id, step_index)
);
CREATE TABLE IF NOT EXISTS plan_revisions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id TEXT NOT NULL,
    step_index INTEGER NOT NULL,
    enter_at INTEGER,
    remove_at INTEGER,
    clean_end_at INTEGER,
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
    event_id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    tube_id TEXT NOT NULL,
    site_id TEXT,
    step_index INTEGER NOT NULL,
    kind TEXT NOT NULL,
    occurred_at INTEGER NOT NULL,
    reported_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    solution_id TEXT,
    payload_json TEXT
);
CREATE TABLE IF NOT EXISTS roll_actuals (
    event_id TEXT NOT NULL,
    roll_id TEXT NOT NULL,
    at INTEGER NOT NULL,
    soak_seconds INTEGER NOT NULL,
    verdict TEXT NOT NULL,
    bound_min INTEGER NOT NULL,
    bound_max INTEGER NOT NULL,
    PRIMARY KEY (event_id, roll_id)
);
CREATE TABLE IF NOT EXISTS seals (
    seal_id TEXT PRIMARY KEY,
    tube_id TEXT NOT NULL,
    order_id TEXT,
    site_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    credential TEXT UNIQUE NOT NULL,
    sealed_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    payload_json TEXT
);
CREATE TABLE IF NOT EXISTS handoffs (
    handoff_id TEXT PRIMARY KEY,
    direction TEXT NOT NULL,
    tube_id TEXT NOT NULL,
    from_site_id TEXT NOT NULL,
    to_site_id TEXT NOT NULL,
    route_id TEXT,
    seal_credential TEXT,
    credential_verified INTEGER DEFAULT 0,
    status TEXT NOT NULL,
    receipt_id TEXT,
    receipt_token TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    payload_json TEXT
);
CREATE TABLE IF NOT EXISTS handoff_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    handoff_id TEXT NOT NULL,
    at INTEGER NOT NULL,
    action TEXT NOT NULL,
    detail TEXT
);
CREATE INDEX IF NOT EXISTS idx_events_order ON events(order_id, step_index);
CREATE INDEX IF NOT EXISTS idx_handoffs_tube ON handoffs(tube_id);
CREATE INDEX IF NOT EXISTS idx_seals_tube ON seals(tube_id);
"""


class FieldStore:
    def __init__(self, path: str):
        self.path = path
        init_schema(path, FIELD_SCHEMA)
        self._migrate()

    def _migrate(self) -> None:
        """旧库就地升级：events 增加 solution_id（药液编号）列。"""
        conn = connect_db(self.path)
        try:
            cols = {r["name"] for r in conn.execute("PRAGMA table_info(events)").fetchall()}
            if "solution_id" not in cols:
                conn.execute("ALTER TABLE events ADD COLUMN solution_id TEXT")
        finally:
            conn.close()

    # -- 基础配置 -----------------------------------------------------------
    def configure_site(self, site_id: str, name: Optional[str], peers: dict[str, str]) -> None:
        with transaction(self.path) as conn:
            conn.execute(
                "INSERT INTO site(site_id,name) VALUES(?,?) ON CONFLICT(site_id) DO UPDATE SET"
                " name=COALESCE(excluded.name, site.name)",
                (site_id, name),
            )
            self._meta(conn, "site_id", site_id)
            if name:
                self._meta(conn, "site_name", name)
            for peer_id, url in peers.items():
                conn.execute(
                    "INSERT INTO peers(site_id,base_url) VALUES(?,?) ON CONFLICT(site_id)"
                    " DO UPDATE SET base_url=excluded.base_url",
                    (peer_id, url.rstrip("/")),
                )

    @staticmethod
    def _meta(conn: sqlite3.Connection, k: str, v: str) -> None:
        conn.execute(
            "INSERT INTO meta(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
            (k, v),
        )

    def meta(self, key: str) -> Optional[str]:
        with transaction(self.path) as conn:
            row = conn.execute("SELECT v FROM meta WHERE k=?", (key,)).fetchone()
            return row["v"] if row else None

    def site_id(self) -> str:
        return self.meta("site_id") or "UNKNOWN"

    def site_name(self) -> Optional[str]:
        return self.meta("site_name")

    def peer_url(self, site_id: str) -> Optional[str]:
        with transaction(self.path) as conn:
            row = conn.execute("SELECT base_url FROM peers WHERE site_id=?", (site_id,)).fetchone()
            return row["base_url"] if row else None

    def list_peers(self) -> list[dict[str, str]]:
        with transaction(self.path) as conn:
            return [dict(r) for r in conn.execute("SELECT * FROM peers ORDER BY site_id")]

    # -- 处理单摄入 ---------------------------------------------------------
    def ingest_order(self, p: dict[str, Any]) -> dict[str, Any]:
        order_id = p["order_id"]
        with transaction(self.path) as conn:
            existing = conn.execute("SELECT order_id FROM orders WHERE order_id=?", (order_id,)).fetchone()
            replay = existing is not None
            if not replay:
                conn.execute(
                    "INSERT INTO orders(order_id,plan_id,tube_id,site_id,visit_seq,roll_ids_json,"
                    "route_summary_json,inbound_json,status,created_at,received_at,payload_json)"
                    " VALUES(?,?,?,?,?,?,?,?, 'received',?,?,?)",
                    (
                        order_id, p["plan_id"], p["tube_id"], p["site_id"], int(p.get("visit_seq", 0)),
                        json.dumps(p["roll_ids"]), json.dumps(p.get("route_summary", []), ensure_ascii=False),
                        json.dumps(p.get("inbound"), ensure_ascii=False) if p.get("inbound") else None,
                        now_ts(), now_ts(), json.dumps(p, ensure_ascii=False),
                    ),
                )
            # 槽目录（含本场地全部槽，便于占用状态查询）
            for sl in p.get("site_slots", []):
                conn.execute(
                    "INSERT INTO slots(slot_id,site_id,slot_type,capacity_rolls,clean_seconds)"
                    " VALUES(?,?,?,?,?) ON CONFLICT(slot_id) DO UPDATE SET"
                    " site_id=excluded.site_id, slot_type=excluded.slot_type,"
                    " capacity_rolls=excluded.capacity_rolls, clean_seconds=excluded.clean_seconds",
                    (sl["slot_id"], sl["site_id"], sl["slot_type"], int(sl["capacity_rolls"]),
                     int(sl.get("clean_seconds", 0))),
                )
            # 工序计划时段（只写计划列；实绩事件永远独立，不被计划改写）
            for st in p.get("steps", []):
                conn.execute(
                    "INSERT INTO order_steps(order_id,step_index,slot_type,slot_id,soak_seconds,"
                    "soak_min,soak_max,enter_at,remove_at,clean_end_at)"
                    " VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(order_id,step_index) DO UPDATE SET"
                    " slot_type=excluded.slot_type, slot_id=excluded.slot_id,"
                    " soak_seconds=excluded.soak_seconds, soak_min=excluded.soak_min,"
                    " soak_max=excluded.soak_max, enter_at=excluded.enter_at,"
                    " remove_at=excluded.remove_at, clean_end_at=excluded.clean_end_at",
                    (
                        order_id, int(st["step_index"]), st["slot_type"], st["slot_id"],
                        int(st["soak_seconds"]), int(st["soak_min"]), int(st["soak_max"]),
                        st.get("enter_at"), st.get("remove_at"), st.get("clean_end_at"),
                    ),
                )
        return {"order_id": order_id, "replay": replay}

    def revise_order_steps(self, order_id: str, revisions: list[dict[str, Any]]) -> dict[str, Any]:
        with transaction(self.path) as conn:
            order = conn.execute("SELECT order_id FROM orders WHERE order_id=?", (order_id,)).fetchone()
            if not order:
                raise KeyError(order_id)
            for rev in revisions:
                conn.execute(
                    "UPDATE order_steps SET enter_at=?, remove_at=?, clean_end_at=?"
                    " WHERE order_id=? AND step_index=?",
                    (rev.get("enter_at"), rev.get("remove_at"), rev.get("clean_end_at"),
                     order_id, int(rev["step_index"])),
                )
                conn.execute(
                    "INSERT INTO plan_revisions(order_id,step_index,enter_at,remove_at,clean_end_at,created_at)"
                    " VALUES(?,?,?,?,?,?)",
                    (order_id, int(rev["step_index"]), rev.get("enter_at"), rev.get("remove_at"),
                     rev.get("clean_end_at"), now_ts()),
                )
        return {"order_id": order_id, "revised": len(revisions)}

    def list_orders(self) -> list[dict[str, Any]]:
        with transaction(self.path) as conn:
            rows = conn.execute("SELECT * FROM orders ORDER BY received_at, order_id").fetchall()
            return [self._order_dict(conn, r) for r in rows]

    def get_order(self, order_id: str) -> Optional[dict[str, Any]]:
        with transaction(self.path) as conn:
            row = conn.execute("SELECT * FROM orders WHERE order_id=?", (order_id,)).fetchone()
            return self._order_dict(conn, row) if row else None

    @staticmethod
    def _order_dict(conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["roll_ids"] = json.loads(d.pop("roll_ids_json"))
        d["route_summary"] = json.loads(d.pop("route_summary_json") or "[]")
        d["inbound"] = json.loads(d["inbound_json"]) if d.get("inbound_json") else None
        d.pop("inbound_json", None)
        d["payload"] = json.loads(d.pop("payload_json"))
        steps = conn.execute(
            "SELECT * FROM order_steps WHERE order_id=? ORDER BY step_index", (d["order_id"],)
        ).fetchall()
        d["steps"] = [dict(s) for s in steps]
        return d

    # -- 实绩事件 -----------------------------------------------------------
    def has_event(self, order_id: str, step_index: int, kind: str) -> bool:
        with transaction(self.path) as conn:
            row = conn.execute(
                "SELECT event_id FROM events WHERE order_id=? AND step_index=? AND kind=?",
                (order_id, step_index, kind),
            ).fetchone()
            return row is not None

    def get_lifecycle_event(self, order_id: str, step_index: int, kind: str) -> Optional[dict[str, Any]]:
        with transaction(self.path) as conn:
            row = conn.execute(
                "SELECT * FROM events WHERE order_id=? AND step_index=? AND kind=?",
                (order_id, step_index, kind),
            ).fetchone()
            return self._event_dict(conn, row) if row else None

    def get_step(self, order_id: str, step_index: int) -> Optional[dict[str, Any]]:
        with transaction(self.path) as conn:
            row = conn.execute(
                "SELECT * FROM order_steps WHERE order_id=? AND step_index=?",
                (order_id, step_index),
            ).fetchone()
            return dict(row) if row else None

    def add_event(
        self,
        event_id: str,
        order: dict[str, Any],
        step_index: int,
        kind: str,
        occurred_at: int,
        reported_at: int,
        roll_actuals: Optional[list[dict[str, Any]]] = None,
        payload: Optional[dict[str, Any]] = None,
        solution_id: Optional[str] = None,
    ) -> dict[str, Any]:
        with transaction(self.path) as conn:
            step = conn.execute(
                "SELECT slot_id FROM order_steps WHERE order_id=? AND step_index=?",
                (order["order_id"], step_index),
            ).fetchone()
            slot_id = step["slot_id"] if step else (payload or {}).get("slot_id")
            conn.execute(
                "INSERT INTO events(event_id,order_id,tube_id,site_id,step_index,kind,occurred_at,"
                "reported_at,created_at,solution_id,payload_json) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (
                    event_id, order["order_id"], order["tube_id"], order["site_id"], step_index, kind,
                    occurred_at, reported_at, now_ts(), solution_id,
                    json.dumps(payload or {}, ensure_ascii=False),
                ),
            )
            for ra in roll_actuals or []:
                conn.execute(
                    "INSERT INTO roll_actuals(event_id,roll_id,at,soak_seconds,verdict,bound_min,bound_max)"
                    " VALUES(?,?,?,?,?,?,?)",
                    (
                        event_id, ra["roll_id"], int(ra["at"]), int(ra["soak_seconds"]),
                        ra["verdict"], int(ra["bound_min"]), int(ra["bound_max"]),
                    ),
                )
            if kind == "enter":
                conn.execute("UPDATE orders SET status='in_progress' WHERE order_id=?", (order["order_id"],))
            if kind == "clean":
                self._maybe_complete_order(conn, order["order_id"])
        return self.get_event(event_id)  # type: ignore[return-value]

    def _maybe_complete_order(self, conn: sqlite3.Connection, order_id: str) -> None:
        rows = conn.execute("SELECT step_index FROM order_steps WHERE order_id=?", (order_id,)).fetchall()
        for r in rows:
            ok = conn.execute(
                "SELECT 1 FROM events WHERE order_id=? AND step_index=? AND kind='clean'",
                (order_id, r["step_index"]),
            ).fetchone()
            if not ok:
                return
        conn.execute("UPDATE orders SET status='completed' WHERE order_id=?", (order_id,))

    def get_event(self, event_id: str) -> Optional[dict[str, Any]]:
        with transaction(self.path) as conn:
            row = conn.execute("SELECT * FROM events WHERE event_id=?", (event_id,)).fetchone()
            return self._event_dict(conn, row) if row else None

    def list_events(self, order_id: Optional[str] = None, tube_id: Optional[str] = None) -> list[dict[str, Any]]:
        with transaction(self.path) as conn:
            sql = (
                "SELECT e.*, os.slot_id AS slot_id FROM events e"
                " LEFT JOIN order_steps os ON os.order_id=e.order_id AND os.step_index=e.step_index WHERE 1=1"
            )
            args: list[Any] = []
            if order_id:
                sql += " AND e.order_id=?"; args.append(order_id)
            if tube_id:
                sql += " AND e.tube_id=?"; args.append(tube_id)
            sql += " ORDER BY e.occurred_at, e.created_at"
            rows = conn.execute(sql, args).fetchall()
            return [self._event_dict(conn, r) for r in rows]

    @staticmethod
    def _event_dict(conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["payload"] = json.loads(d.pop("payload_json") or "{}")
        ra_rows = conn.execute("SELECT * FROM roll_actuals WHERE event_id=?", (d["event_id"],)).fetchall()
        d["roll_actuals"] = [dict(r) for r in ra_rows]
        return d

    # -- 槽位占用状态 -------------------------------------------------------
    def list_slots(self) -> list[dict[str, Any]]:
        with transaction(self.path) as conn:
            return [dict(r) for r in conn.execute("SELECT * FROM slots ORDER BY slot_id")]

    def slot_status(self, slot_id: str) -> Optional[dict[str, Any]]:
        with transaction(self.path) as conn:
            sl = conn.execute("SELECT * FROM slots WHERE slot_id=?", (slot_id,)).fetchone()
            if not sl:
                return None
            usages = []
            steps = conn.execute(
                "SELECT os.*, o.tube_id, o.order_id, o.site_id, o.status AS order_status"
                " FROM order_steps os JOIN orders o ON o.order_id=os.order_id"
                " WHERE os.slot_id=? ORDER BY os.step_index",
                (slot_id,),
            ).fetchall()
            occupied = False
            for st in steps:
                enter = conn.execute(
                    "SELECT * FROM events WHERE order_id=? AND step_index=? AND kind='enter'",
                    (st["order_id"], st["step_index"]),
                ).fetchone()
                remove = conn.execute(
                    "SELECT * FROM events WHERE order_id=? AND step_index=? AND kind='remove'",
                    (st["order_id"], st["step_index"]),
                ).fetchone()
                clean = conn.execute(
                    "SELECT * FROM events WHERE order_id=? AND step_index=? AND kind='clean'",
                    (st["order_id"], st["step_index"]),
                ).fetchone()
                if not enter:
                    state = "planned"
                elif not clean:
                    state = "occupied"
                    occupied = True
                else:
                    state = "released"
                usages.append(
                    {
                        "order_id": st["order_id"],
                        "tube_id": st["tube_id"],
                        "step_index": st["step_index"],
                        "slot_type": st["slot_type"],
                        "state": state,
                        "planned_enter_at": st["enter_at"],
                        "planned_remove_at": st["remove_at"],
                        "entered_at": enter["occurred_at"] if enter else None,
                        "enter_reported_at": enter["reported_at"] if enter else None,
                        "removed_at": remove["occurred_at"] if remove else None,
                        "remove_reported_at": remove["reported_at"] if remove else None,
                        "cleaned_at": clean["occurred_at"] if clean else None,
                        "clean_reported_at": clean["reported_at"] if clean else None,
                        "report_lag_seconds": (
                            int(remove["reported_at"] - remove["occurred_at"]) if remove else None
                        ),
                    }
                )
            return {
                "slot_id": sl["slot_id"],
                "site_id": sl["site_id"],
                "slot_type": sl["slot_type"],
                "capacity_rolls": sl["capacity_rolls"],
                "clean_seconds": sl["clean_seconds"],
                "occupied": occupied,
                "usages": usages,
            }

    # -- 封管 ---------------------------------------------------------------
    def seal_tube(self, tube_id: str, order_id: Optional[str], site_id: str, at: int, credential: str) -> dict[str, Any]:
        seal_id = new_id("SEAL")
        with transaction(self.path) as conn:
            row = conn.execute("SELECT COALESCE(MAX(seq),0)+1 AS s FROM seals WHERE tube_id=?", (tube_id,)).fetchone()
            seq = int(row["s"])
            conn.execute(
                "INSERT INTO seals(seal_id,tube_id,order_id,site_id,seq,credential,sealed_at,created_at,payload_json)"
                " VALUES(?,?,?,?,?,?,?,?,?)",
                (seal_id, tube_id, order_id, site_id, seq, credential, at, now_ts(),
                 json.dumps({"at": at}, ensure_ascii=False)),
            )
        return self.get_seal_by_credential(credential)  # type: ignore[return-value]

    def get_seal_by_credential(self, credential: str) -> Optional[dict[str, Any]]:
        with transaction(self.path) as conn:
            row = conn.execute("SELECT * FROM seals WHERE credential=?", (credential,)).fetchone()
            return dict(row) if row else None

    def latest_seal(self, tube_id: str) -> Optional[dict[str, Any]]:
        with transaction(self.path) as conn:
            row = conn.execute(
                "SELECT * FROM seals WHERE tube_id=? ORDER BY seq DESC LIMIT 1", (tube_id,)
            ).fetchone()
            return dict(row) if row else None

    def list_seals(self, tube_id: Optional[str] = None) -> list[dict[str, Any]]:
        with transaction(self.path) as conn:
            if tube_id:
                rows = conn.execute("SELECT * FROM seals WHERE tube_id=? ORDER BY seq", (tube_id,)).fetchall()
            else:
                rows = conn.execute("SELECT * FROM seals ORDER BY created_at").fetchall()
            return [dict(r) for r in rows]

    # -- 移交 / 回执 ---------------------------------------------------------
    def create_out_handoff(
        self,
        handoff_id: str,
        tube_id: str,
        from_site_id: str,
        to_site_id: str,
        route_id: Optional[str],
        seal_credential: str,
        at: int,
    ) -> dict[str, Any]:
        with transaction(self.path) as conn:
            conn.execute(
                "INSERT INTO handoffs(handoff_id,direction,tube_id,from_site_id,to_site_id,route_id,"
                "seal_credential,credential_verified,status,attempts,created_at,updated_at,payload_json)"
                " VALUES(?, 'out',?,?,?,?,?,1,'created',0,?,?,?)",
                (handoff_id, tube_id, from_site_id, to_site_id, route_id, seal_credential, at, at,
                 json.dumps({"created_at_sim": at})),
            )
            self._log_conn(conn, handoff_id, at, "created", "原台持久封管后创建移交授权")
        return self.get_handoff(handoff_id)  # type: ignore[return-value]

    def find_out_handoff(self, tube_id: str, to_site_id: str) -> Optional[dict[str, Any]]:
        with transaction(self.path) as conn:
            row = conn.execute(
                "SELECT * FROM handoffs WHERE direction='out' AND tube_id=? AND to_site_id=?"
                " ORDER BY rowid DESC LIMIT 1",
                (tube_id, to_site_id),
            ).fetchone()
            return dict(row) if row else None

    def get_handoff(self, handoff_id: str) -> Optional[dict[str, Any]]:
        with transaction(self.path) as conn:
            row = conn.execute("SELECT * FROM handoffs WHERE handoff_id=?", (handoff_id,)).fetchone()
            if not row:
                return None
            d = dict(row)
            d["logs"] = [dict(r) for r in conn.execute(
                "SELECT at,action,detail FROM handoff_log WHERE handoff_id=? ORDER BY id", (handoff_id,))]
            return d

    def list_handoffs(self, direction: Optional[str] = None, tube_id: Optional[str] = None) -> list[dict[str, Any]]:
        with transaction(self.path) as conn:
            sql = "SELECT * FROM handoffs WHERE 1=1"
            args: list[Any] = []
            if direction:
                sql += " AND direction=?"; args.append(direction)
            if tube_id:
                sql += " AND tube_id=?"; args.append(tube_id)
            sql += " ORDER BY rowid"
            return [dict(r) for r in conn.execute(sql, args).fetchall()]

    def update_handoff_delivery(
        self,
        handoff_id: str,
        status: str,
        at: int,
        receipt: Optional[dict[str, str]] = None,
        error: Optional[str] = None,
        log_action: Optional[str] = None,
        log_detail: Optional[str] = None,
    ) -> Optional[dict[str, Any]]:
        with transaction(self.path) as conn:
            conn.execute(
                "UPDATE handoffs SET status=?, attempts=attempts+1, updated_at=?,"
                " receipt_id=COALESCE(?, receipt_id), receipt_token=COALESCE(?, receipt_token),"
                " last_error=? WHERE handoff_id=?",
                (
                    status, at,
                    receipt.get("receipt_id") if receipt else None,
                    receipt.get("receipt_token") if receipt else None,
                    error, handoff_id,
                ),
            )
            if log_action:
                self._log_conn(conn, handoff_id, at, log_action, log_detail or error or "")
        return self.get_handoff(handoff_id)

    def receive_inbound(
        self,
        envelope: dict[str, Any],
        verified: bool,
        receipt: dict[str, str],
        at: int,
    ) -> tuple[dict[str, Any], bool]:
        """目标台登记收到的管+封管凭据；handoff_id 幂等，重送返回原记录。"""
        hid = envelope["handoff_id"]
        with transaction(self.path) as conn:
            existing = conn.execute(
                "SELECT handoff_id FROM handoffs WHERE handoff_id=? AND direction='in'", (hid,)
            ).fetchone()
            if existing:
                self._log_conn(conn, hid, at, "duplicate_delivery", "回执/移交重送，保留原结果")
                replayed = True
            else:
                conn.execute(
                    "INSERT INTO handoffs(handoff_id,direction,tube_id,from_site_id,to_site_id,route_id,"
                    "seal_credential,credential_verified,status,receipt_id,receipt_token,attempts,"
                    "created_at,updated_at,payload_json)"
                    " VALUES(?, 'in',?,?,?,?,?,?, 'received',?,?,1,?,?,?)",
                    (
                        hid, envelope["tube_id"], envelope["from_site_id"], envelope["to_site_id"],
                        envelope.get("route_id"), envelope.get("seal_credential"), 1 if verified else 0,
                        receipt["receipt_id"], receipt["receipt_token"], at, at,
                        json.dumps(envelope, ensure_ascii=False),
                    ),
                )
                self._log_conn(conn, hid, at, "received", "目标收到对应管及封管凭据，回执已生成")
                replayed = False
        h = self.get_handoff(hid)
        assert h is not None
        h["replayed"] = replayed
        return h, replayed

    @staticmethod
    def _log_conn(conn: sqlite3.Connection, handoff_id: str, at: int, action: str, detail: str) -> None:
        conn.execute(
            "INSERT INTO handoff_log(handoff_id,at,action,detail) VALUES(?,?,?,?)",
            (handoff_id, at, action, detail),
        )

    # -- 导出（供排程台续排拉取） ------------------------------------------
    def export_state(self) -> dict[str, Any]:
        return {
            "site_id": self.site_id(),
            "site_name": self.site_name(),
            "exported_at": now_ts(),
            "orders": self.list_orders(),
            "events": self.list_events(),
            "seals": self.list_seals(),
            "handoffs": self.list_handoffs(),
            "slots": self.list_slots(),
        }

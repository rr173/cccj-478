"""相纸现场台（暗房放大台）本地持久化与离线作业逻辑。

每个现场台进程持有自己的 SQLite 库（``paper_field.db``）与固定 ``site_id``。
额度从管理台拉取后按 ``quota_id``  upsert 到本地——反复拉取同一笔额度只是
刷新快照，绝不会新增张数。

额度账（全部由 ``pf_allocations`` 派生，事务内重算）：

* ``reserved(q)`` = 状态为 reserved 的作业在该额度上的预留合计；
* ``used(q)``     = 已完成作业在该额度上的实际扣用合计（含废片）；
* ``available(q)`` = ``sheets - reserved - used``。

作业创建可显式指定 ``allocations``（一笔作业跨多笔同课程/同学生/本站额度），
缺省时按额度号贪心自动分配。完成时每笔实际不得超过该笔预留，未用部分因
作业转为 completed 而自动回到 ``available``；取消 reserved 作业则整笔预留
释放。所有写操作在单个 ``BEGIN IMMEDIATE`` 事务内完成，并发创建/完成/取消/
停用必有完整先后顺序。

停用令随拉取到达时在本地执行闸门：该额度仍有 reserved 作业的预留则停用
不生效（返回 blocked 与占用作业）；预留清空后再次拉取即落 ``pf_deactivations``
（记录号确定性为 ``DEACT-<quota_id>``，重复执行返回同一条），此后不能再
在该额度上新建预留。
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
from typing import Any, Callable, Optional

from .security import canonical_json
from .storage import connect_db, init_schema, now_ts, transaction
from .domain import parse_ts
from .paper_store import PaperError, require_label, require_positive_int

PAPER_FIELD_SCHEMA = """
CREATE TABLE IF NOT EXISTS pf_meta (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS pf_quotas (
    quota_id TEXT PRIMARY KEY,
    course_id TEXT NOT NULL,
    student_id TEXT NOT NULL,
    site_id TEXT NOT NULL,
    sheets INTEGER NOT NULL,
    admin_status TEXT NOT NULL,
    deactivate_requested INTEGER NOT NULL DEFAULT 0,
    deactivated_at INTEGER,
    deactivation_record_id TEXT,
    deactivation_blocked_at INTEGER,
    deactivation_blocked_json TEXT,
    fetched_at INTEGER NOT NULL,
    payload_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_pfq_owner ON pf_quotas(course_id, student_id);
CREATE TABLE IF NOT EXISTS pf_jobs (
    job_id TEXT PRIMARY KEY,
    course_id TEXT NOT NULL,
    student_id TEXT NOT NULL,
    site_id TEXT NOT NULL,
    status TEXT NOT NULL,              -- reserved / completed / cancelled
    estimated_sheets INTEGER NOT NULL,
    actual_total INTEGER NOT NULL DEFAULT 0,
    waste_sheets INTEGER NOT NULL DEFAULT 0,
    note TEXT,
    created_at INTEGER NOT NULL,
    completed_at INTEGER,
    canceled_at INTEGER,
    request_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_pfj_status ON pf_jobs(status);
CREATE TABLE IF NOT EXISTS pf_allocations (
    job_id TEXT NOT NULL,
    quota_id TEXT NOT NULL,
    reserved_sheets INTEGER NOT NULL,
    actual_sheets INTEGER,
    PRIMARY KEY (job_id, quota_id)
);
CREATE INDEX IF NOT EXISTS idx_pfa_quota ON pf_allocations(quota_id);
CREATE TABLE IF NOT EXISTS pf_deactivations (
    record_id TEXT PRIMARY KEY,
    quota_id TEXT NOT NULL UNIQUE,
    site_id TEXT NOT NULL,
    deactivated_at INTEGER NOT NULL,
    job_ids_json TEXT NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS pf_operations (
    op_id TEXT PRIMARY KEY,
    op_type TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    response_json TEXT NOT NULL,
    created_at INTEGER NOT NULL
);
"""


class PaperFieldStore:
    def __init__(self, path: str, site_id: str, site_name: str = ""):
        self.path = path
        self.site_id = site_id
        self.site_name = site_name
        init_schema(path, PAPER_FIELD_SCHEMA)
        conn = connect_db(path)
        try:
            conn.execute("INSERT INTO pf_meta(k,v) VALUES('site_id',?) "
                         "ON CONFLICT(k) DO UPDATE SET v=excluded.v", (site_id,))
            conn.execute("INSERT INTO pf_meta(k,v) VALUES('site_name',?) "
                         "ON CONFLICT(k) DO UPDATE SET v=excluded.v", (site_name,))
            conn.commit()
        finally:
            conn.close()

    # -- 幂等基建 -----------------------------------------------------------
    def _write(
        self,
        op_id: Optional[str],
        op_type: str,
        request_obj: dict[str, Any],
        worker: Callable[[sqlite3.Connection], dict[str, Any]],
    ) -> tuple[dict[str, Any], bool]:
        if not op_id:
            raise PaperError(400, "op_id_required", "写操作必须携带客户端幂等号 op_id")
        digest = hashlib.sha256(canonical_json(request_obj).encode("utf-8")).hexdigest()
        with transaction(self.path) as conn:
            row = conn.execute(
                "SELECT * FROM pf_operations WHERE op_id=?", (op_id,)
            ).fetchone()
            if row is not None:
                if row["request_hash"] != digest:
                    raise PaperError(
                        409, "idempotency_conflict",
                        f"幂等号 {op_id} 已用于 {row['op_type']}，同号改内容拒绝",
                        {"op_id": op_id, "existing_op_type": row["op_type"]},
                    )
                return json.loads(row["response_json"]), True
            try:
                result = worker(conn)
                conn.execute(
                    "INSERT INTO pf_operations(op_id,op_type,request_hash,response_json,"
                    "created_at) VALUES(?,?,?,?,?)",
                    (op_id, op_type, digest,
                     json.dumps(result, ensure_ascii=False), now_ts()),
                )
            except sqlite3.IntegrityError as exc:
                raise PaperError(
                    409, "serialization_conflict",
                    f"与并发写操作冲突（{exc}），该操作未生效，请按最新状态重试",
                    {"op_id": op_id, "op_type": op_type},
                ) from exc
            return result, False

    # -- 额度账目 -----------------------------------------------------------
    @staticmethod
    def _quota_row(conn: sqlite3.Connection, quota_id: str) -> Optional[sqlite3.Row]:
        return conn.execute("SELECT * FROM pf_quotas WHERE quota_id=?",
                            (quota_id,)).fetchone()

    @staticmethod
    def _reserved_sum(conn: sqlite3.Connection, quota_id: str) -> int:
        return int(conn.execute(
            "SELECT COALESCE(SUM(a.reserved_sheets),0) AS s FROM pf_allocations a"
            " JOIN pf_jobs j ON j.job_id=a.job_id"
            " WHERE a.quota_id=? AND j.status='reserved'", (quota_id,)).fetchone()["s"])

    @staticmethod
    def _used_sum(conn: sqlite3.Connection, quota_id: str) -> int:
        return int(conn.execute(
            "SELECT COALESCE(SUM(a.actual_sheets),0) AS s FROM pf_allocations a"
            " JOIN pf_jobs j ON j.job_id=a.job_id"
            " WHERE a.quota_id=? AND j.status='completed'", (quota_id,)).fetchone()["s"])

    def quota_dict_conn(self, conn: sqlite3.Connection, q: sqlite3.Row) -> dict[str, Any]:
        sheets = int(q["sheets"])
        reserved = self._reserved_sum(conn, q["quota_id"])
        used = self._used_sum(conn, q["quota_id"])
        if q["deactivated_at"] is not None:
            deact_state = "deactivated"
        elif q["deactivation_blocked_at"] is not None:
            deact_state = "deactivation_blocked"
        elif q["deactivate_requested"]:
            deact_state = "deactivation_requested"
        else:
            deact_state = "active"
        blocked = json.loads(q["deactivation_blocked_json"]) if q["deactivation_blocked_json"] else None
        return {
            "quota_id": q["quota_id"],
            "course_id": q["course_id"],
            "student_id": q["student_id"],
            "site_id": q["site_id"],
            "sheets": sheets,
            "reserved_sheets": reserved,
            "used_sheets": used,
            "available_sheets": sheets - reserved - used,
            "admin_status": q["admin_status"],
            "deactivation_state": deact_state,
            "deactivate_requested": bool(q["deactivate_requested"]),
            "deactivated_at": q["deactivated_at"],
            "deactivation_record_id": q["deactivation_record_id"],
            "deactivation_blocked": blocked,
            "fetched_at": q["fetched_at"],
        }

    def job_dict_conn(self, conn: sqlite3.Connection, job_id: str) -> dict[str, Any]:
        j = conn.execute("SELECT * FROM pf_jobs WHERE job_id=?", (job_id,)).fetchone()
        if j is None:
            raise PaperError(404, "job_not_found", f"作业不存在: {job_id}")
        allocs = []
        for a in conn.execute("SELECT * FROM pf_allocations WHERE job_id=?"
                              " ORDER BY quota_id", (job_id,)).fetchall():
            q = self._quota_row(conn, a["quota_id"])
            qd = self.quota_dict_conn(conn, q) if q else None
            reserved = int(a["reserved_sheets"])
            actual = a["actual_sheets"]
            allocs.append({
                "quota_id": a["quota_id"],
                "reserved_sheets": reserved,
                "actual_sheets": actual,
                "returned_sheets": (reserved - int(actual)) if actual is not None else None,
                "quota": qd,
            })
        return {
            "job_id": j["job_id"],
            "site_id": j["site_id"],
            "course_id": j["course_id"],
            "student_id": j["student_id"],
            "status": j["status"],
            "estimated_sheets": int(j["estimated_sheets"]),
            "actual_total": int(j["actual_total"]),
            "waste_sheets": int(j["waste_sheets"]),
            "note": j["note"],
            "created_at": j["created_at"],
            "completed_at": j["completed_at"],
            "canceled_at": j["canceled_at"],
            "allocations": allocs,
        }

    # -- 拉取额度 + 执行停用闸门 ----------------------------------------------
    def pull_quotas(self, remote_quotas: list[dict[str, Any]],
                    at: Optional[int] = None) -> dict[str, Any]:
        at = at or now_ts()

        def worker(conn: sqlite3.Connection) -> dict[str, Any]:
            upserted: list[str] = []
            for rq in remote_quotas:
                qid = require_label(rq.get("quota_id"), "quota_id")
                course_id = require_label(rq.get("course_id"), "course_id")
                student_id = require_label(rq.get("student_id"), "student_id")
                site_id = require_label(rq.get("site_id"), "site_id")
                if site_id != self.site_id:
                    raise PaperError(400, "pull_site_mismatch",
                                     f"额度 {qid} 属于 {site_id}，不能拉到本站 {self.site_id}")
                sheets = require_positive_int(rq.get("sheets"), "sheets")
                exists = self._quota_row(conn, qid)
                payload = json.dumps(rq, ensure_ascii=False)
                if exists is None:
                    conn.execute(
                        "INSERT INTO pf_quotas(quota_id,course_id,student_id,site_id,"
                        "sheets,admin_status,deactivate_requested,deactivated_at,"
                        "deactivation_record_id,deactivation_blocked_at,"
                        "deactivation_blocked_json,fetched_at,payload_json)"
                        " VALUES(?,?,?,?,?,?,?,NULL,NULL,NULL,NULL,?,?)",
                        (qid, course_id, student_id, site_id, sheets,
                         rq.get("admin_status", "issued"),
                         1 if rq.get("deactivate_requested") else 0, at, payload))
                else:
                    # 只刷新管理台快照与张数（张数以管理台发放为准，不可变）；
                    # 本地停用状态/记录由本站闸门维护，绝不被拉取覆盖。
                    conn.execute(
                        "UPDATE pf_quotas SET course_id=?,student_id=?,site_id=?,"
                        "sheets=?,admin_status=?,deactivate_requested=?,"
                        "fetched_at=?,payload_json=? WHERE quota_id=?",
                        (course_id, student_id, site_id, sheets,
                         rq.get("admin_status", exists["admin_status"]),
                         1 if rq.get("deactivate_requested") else int(
                             exists["deactivate_requested"]),
                         at, payload, qid))
                upserted.append(qid)

            deact_results: list[dict[str, Any]] = []
            for qid in upserted:
                q = self._quota_row(conn, qid)
                if q["deactivated_at"] is not None:
                    deact_results.append({"quota_id": qid, "applied": True,
                                         "already_deactivated": True,
                                         "record_id": q["deactivation_record_id"]})
                    continue
                if not q["deactivate_requested"]:
                    continue
                open_jobs = [
                    {"job_id": r["job_id"], "reserved_sheets": int(r["reserved_sheets"])}
                    for r in conn.execute(
                        "SELECT a.job_id AS job_id, SUM(a.reserved_sheets) AS reserved_sheets"
                        " FROM pf_allocations a JOIN pf_jobs j ON j.job_id=a.job_id"
                        " WHERE a.quota_id=? AND j.status='reserved'"
                        " GROUP BY a.job_id ORDER BY a.job_id", (qid,)).fetchall()
                ]
                if open_jobs:
                    # 闸门：已有预留的作业必须先办结（完成或取消），停用不生效
                    blocked = {"at": at, "open_jobs": open_jobs}
                    conn.execute(
                        "UPDATE pf_quotas SET deactivation_blocked_at=?,"
                        "deactivation_blocked_json=? WHERE quota_id=?",
                        (at, json.dumps(blocked, ensure_ascii=False), qid))
                    deact_results.append({"quota_id": qid, "applied": False,
                                           "reason": "open_reservations",
                                           "open_jobs": open_jobs})
                    continue
                job_ids = [r["job_id"] for r in conn.execute(
                    "SELECT DISTINCT job_id FROM pf_allocations WHERE quota_id=?"
                    " ORDER BY job_id", (qid,)).fetchall()]
                record_id = f"DEACT-{qid}"
                conn.execute(
                    "INSERT INTO pf_deactivations(record_id,quota_id,site_id,"
                    "deactivated_at,job_ids_json,created_at)"
                    " VALUES(?,?,?,?,?,?) ON CONFLICT(quota_id) DO NOTHING",
                    (record_id, qid, self.site_id, at,
                     json.dumps(job_ids, ensure_ascii=False), now_ts()))
                conn.execute(
                    "UPDATE pf_quotas SET deactivated_at=?,"
                    "deactivation_record_id=?,deactivation_blocked_at=NULL,"
                    "deactivation_blocked_json=NULL WHERE quota_id=?",
                    (at, record_id, qid))
                deact_results.append({"quota_id": qid, "applied": True,
                                      "record_id": record_id,
                                      "deactivated_at": at, "job_ids": job_ids})

            return {
                "site_id": self.site_id,
                "pulled_at": at,
                "quota_count": len(upserted),
                "quota_ids": upserted,
                "deactivations": deact_results,
                "quotas": [self.quota_dict_conn(conn, self._quota_row(conn, qid))
                           for qid in upserted],
            }

        # pull 本身是自然键 upsert 同步，不强制 op_id；仍走显式事务保证原子。
        with transaction(self.path) as conn:
            return worker(conn)

    # -- 开办作业（预留） ------------------------------------------------------
    def create_job(self, request: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        op_id = request.get("op_id")
        at = parse_ts(request.get("at")) or now_ts()

        def worker(conn: sqlite3.Connection) -> dict[str, Any]:
            job_id = require_label(request.get("job_id"), "job_id")
            course_id = require_label(request.get("course_id"), "course_id")
            student_id = require_label(request.get("student_id"), "student_id")
            if conn.execute("SELECT 1 FROM pf_jobs WHERE job_id=?", (job_id,)).fetchone():
                raise PaperError(409, "job_exists", f"作业号已存在: {job_id}",
                                 {"job_id": job_id})

            raw_allocs = request.get("allocations")
            alloc_specs: list[dict[str, Any]] = []
            if raw_allocs is not None:
                if not isinstance(raw_allocs, list) or not raw_allocs:
                    raise PaperError(400, "bad_job", "allocations 必须是非空数组")
                seen: set[str] = set()
                for a in raw_allocs:
                    qid = require_label(a.get("quota_id"), "allocation.quota_id")
                    if qid in seen:
                        raise PaperError(400, "duplicate_allocation",
                                         f"同一额度 {qid} 在一笔作业中出现多次")
                    seen.add(qid)
                    sheets = require_positive_int(a.get("sheets"), "allocation.sheets")
                    alloc_specs.append({"quota_id": qid, "sheets": sheets})
                total = sum(a["sheets"] for a in alloc_specs)
                estimated = request.get("estimated_sheets")
                if estimated is not None and int(estimated) != total:
                    raise PaperError(400, "estimated_mismatch",
                                     f"estimated_sheets={estimated} 与分配合计 {total} 不一致")
                estimated_total = total
            else:
                estimated_total = require_positive_int(
                    request.get("estimated_sheets"), "estimated_sheets")
                # 自动分配：该学生在本站同课程、未停用额度，按额度号贪心填满
                candidates = conn.execute(
                    "SELECT * FROM pf_quotas WHERE course_id=? AND student_id=?"
                    " AND site_id=? AND deactivated_at IS NULL ORDER BY quota_id",
                    (course_id, student_id, self.site_id)).fetchall()
                remaining = estimated_total
                for q in candidates:
                    if remaining <= 0:
                        break
                    avail = self.quota_dict_conn(conn, q)["available_sheets"]
                    take = min(avail, remaining)
                    if take > 0:
                        alloc_specs.append({"quota_id": q["quota_id"], "sheets": take})
                        remaining -= take
                if remaining > 0:
                    raise PaperError(
                        409, "insufficient_available",
                        f"学生 {student_id} 在本站课程 {course_id} 的可用额度合计不足："
                        f"需 {estimated_total}，缺 {remaining}",
                        {"requested_sheets": estimated_total, "shortage": remaining})

            # 逐笔校验额度归属/停用态/可用量（事务内最新值，竞争在此串行裁决）
            for spec in alloc_specs:
                q = self._quota_row(conn, spec["quota_id"])
                if q is None:
                    raise PaperError(404, "quota_not_fetched",
                                     f"额度 {spec['quota_id']} 尚未从管理台拉取到本站",
                                     {"quota_id": spec["quota_id"]})
                if q["site_id"] != self.site_id:
                    raise PaperError(409, "quota_site_mismatch",
                                     f"额度 {q['quota_id']} 不属于本站 {self.site_id}")
                if q["course_id"] != course_id or q["student_id"] != student_id:
                    raise PaperError(409, "quota_owner_mismatch",
                                     f"额度 {q['quota_id']} 不属于课程 {course_id}/学生 {student_id}")
                if q["deactivated_at"] is not None:
                    raise PaperError(409, "quota_deactivated",
                                     f"额度 {q['quota_id']} 已停用，不能再预留",
                                     {"quota_id": q["quota_id"],
                                      "deactivated_at": q["deactivated_at"]})
                qd = self.quota_dict_conn(conn, q)
                if spec["sheets"] > qd["available_sheets"]:
                    raise PaperError(
                        409, "insufficient_available",
                        f"额度 {q['quota_id']} 可用 {qd['available_sheets']} 张，"
                        f"本作业申请预留 {spec['sheets']} 张",
                        {"quota_id": q["quota_id"],
                         "available_sheets": qd["available_sheets"],
                         "requested_sheets": spec["sheets"]})

            conn.execute(
                "INSERT INTO pf_jobs(job_id,course_id,student_id,site_id,status,"
                "estimated_sheets,actual_total,waste_sheets,note,created_at,request_json)"
                " VALUES(?,?,?,?,'reserved',?,0,0,?,?,?)",
                (job_id, course_id, student_id, self.site_id, estimated_total,
                 request.get("note"), at,
                 json.dumps(request, ensure_ascii=False)))
            for spec in alloc_specs:
                conn.execute(
                    "INSERT INTO pf_allocations(job_id,quota_id,reserved_sheets,"
                    "actual_sheets) VALUES(?,?,?,NULL)",
                    (job_id, spec["quota_id"], spec["sheets"]))
            return {"job": self.job_dict_conn(conn, job_id),
                    "message": f"作业 {job_id} 已预留 {estimated_total} 张，"
                               f"占用 {len(alloc_specs)} 笔额度"}

        return self._write(op_id, "create_job", request, worker)

    # -- 完成作业（登记实际用纸） ---------------------------------------------
    def complete_job(self, job_id: str, request: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        op_id = request.get("op_id")
        at = parse_ts(request.get("at")) or now_ts()

        def worker(conn: sqlite3.Connection) -> dict[str, Any]:
            j = conn.execute("SELECT * FROM pf_jobs WHERE job_id=?", (job_id,)).fetchone()
            if j is None:
                raise PaperError(404, "job_not_found", f"作业不存在: {job_id}")
            if j["status"] != "reserved":
                raise PaperError(409, "invalid_job_state",
                                 f"作业 {job_id} 当前状态 {j['status']}，只有预留中作业可办结",
                                 {"job_id": job_id, "status": j["status"]})
            allocs = conn.execute("SELECT * FROM pf_allocations WHERE job_id=?"
                                  " ORDER BY quota_id", (job_id,)).fetchall()
            reserved_map = {a["quota_id"]: int(a["reserved_sheets"]) for a in allocs}

            actual_map: dict[str, int] = {}
            raw_actuals = request.get("actual_allocations")
            if raw_actuals is None:
                # 缺省：按预留如数使用（无退回）
                actual_map = dict(reserved_map)
            else:
                if not isinstance(raw_actuals, list):
                    raise PaperError(400, "bad_actual", "actual_allocations 必须是数组")
                for a in raw_actuals:
                    qid = require_label(a.get("quota_id"), "actual_allocations.quota_id")
                    if qid not in reserved_map:
                        raise PaperError(400, "actual_allocation_unknown",
                                         f"实际扣用引用了作业未预留的额度 {qid}")
                    if qid in actual_map:
                        raise PaperError(400, "duplicate_actual_allocation",
                                         f"额度 {qid} 的实际扣用重复登记")
                    raw_n = a.get("actual")
                    if isinstance(raw_n, bool) or not isinstance(raw_n, int):
                        try:
                            raw_n = int(raw_n)
                        except (TypeError, ValueError):
                            raise PaperError(400, "bad_actual",
                                             f"额度 {qid} 实际张数必须是整数")
                    if raw_n < 0:
                        raise PaperError(400, "bad_actual", f"额度 {qid} 实际张数不能为负")
                    if raw_n > reserved_map[qid]:
                        raise PaperError(
                            409, "actual_exceeds_reserved",
                            f"作业 {job_id} 在额度 {qid} 实际 {raw_n}（含废片）"
                            f"超过预留 {reserved_map[qid]}",
                            {"job_id": job_id, "quota_id": qid,
                             "reserved_sheets": reserved_map[qid], "actual_sheets": raw_n})
                    actual_map[qid] = raw_n
                # 允许只报部分额度？不允许：每笔预留都要有实际结算数（可为 0）
                missing = set(reserved_map) - set(actual_map)
                if missing:
                    raise PaperError(400, "actual_allocations_incomplete",
                                     f"缺少额度 {sorted(missing)} 的实际扣用登记")

            actual_total = sum(actual_map.values())
            if request.get("actual_total") is not None:
                given = int(request["actual_total"])
                if given != actual_total:
                    raise PaperError(400, "actual_total_mismatch",
                                     f"actual_total={given} 与各额度实际合计 {actual_total} 不一致")
            waste = int(request.get("waste_sheets") or 0)
            if waste < 0 or waste > actual_total:
                raise PaperError(400, "bad_waste",
                                 f"废片数 {waste} 非法（实际用纸 {actual_total} 含废片）")

            for qid, actual in actual_map.items():
                conn.execute("UPDATE pf_allocations SET actual_sheets=? "
                             "WHERE job_id=? AND quota_id=?", (actual, job_id, qid))
            conn.execute(
                "UPDATE pf_jobs SET status='completed',actual_total=?,waste_sheets=?,"
                "completed_at=?,note=COALESCE(?,note) WHERE job_id=?",
                (actual_total, waste, at, request.get("note"), job_id))
            return {"job": self.job_dict_conn(conn, job_id),
                    "released_sheets": sum(reserved_map[q] - actual_map[q]
                                          for q in reserved_map),
                    "message": f"作业 {job_id} 已办结：实际用纸 {actual_total} 张"
                               f"（含废片 {waste}），未用部分已退回各额度可用量"}

        return self._write(op_id, "complete_job", request, worker)

    # -- 取消作业 -------------------------------------------------------------
    def cancel_job(self, job_id: str, request: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        op_id = request.get("op_id")
        at = parse_ts(request.get("at")) or now_ts()

        def worker(conn: sqlite3.Connection) -> dict[str, Any]:
            j = conn.execute("SELECT * FROM pf_jobs WHERE job_id=?", (job_id,)).fetchone()
            if j is None:
                raise PaperError(404, "job_not_found", f"作业不存在: {job_id}")
            if j["status"] != "reserved":
                raise PaperError(409, "invalid_job_state",
                                 f"作业 {job_id} 当前状态 {j['status']}，"
                                 "只有未办结的预留作业可以取消",
                                 {"job_id": job_id, "status": j["status"]})
            total_reserved = int(conn.execute(
                "SELECT COALESCE(SUM(reserved_sheets),0) AS s FROM pf_allocations"
                " WHERE job_id=?", (job_id,)).fetchone()["s"])
            conn.execute(
                "UPDATE pf_jobs SET status='cancelled',canceled_at=?,"
                "note=COALESCE(?,note) WHERE job_id=?",
                (at, request.get("reason") or request.get("note"), job_id))
            return {"job": self.job_dict_conn(conn, job_id),
                    "released_sheets": total_reserved,
                    "message": f"作业 {job_id} 已取消，预留的 {total_reserved} 张全部恢复"
                               "为原额度可用量"}

        return self._write(op_id, "cancel_job", request, worker)

    # -- 查询与导出 -----------------------------------------------------------
    def list_quotas(self) -> list[dict[str, Any]]:
        conn = connect_db(self.path)
        try:
            return [self.quota_dict_conn(conn, r)
                    for r in conn.execute("SELECT * FROM pf_quotas ORDER BY quota_id").fetchall()]
        finally:
            conn.close()

    def get_quota(self, quota_id: str) -> Optional[dict[str, Any]]:
        conn = connect_db(self.path)
        try:
            q = self._quota_row(conn, quota_id)
            if q is None:
                return None
            d = self.quota_dict_conn(conn, q)
            d["jobs"] = [self.job_dict_conn(conn, r["job_id"])
                         for r in conn.execute(
                             "SELECT DISTINCT job_id FROM pf_allocations WHERE quota_id=?"
                             " ORDER BY job_id", (quota_id,)).fetchall()]
            return d
        finally:
            conn.close()

    def list_jobs(self, status: Optional[str] = None) -> list[dict[str, Any]]:
        conn = connect_db(self.path)
        try:
            if status:
                rows = conn.execute("SELECT job_id FROM pf_jobs WHERE status=?"
                                    " ORDER BY created_at,rowid", (status,)).fetchall()
            else:
                rows = conn.execute("SELECT job_id FROM pf_jobs"
                                    " ORDER BY created_at,rowid").fetchall()
            return [self.job_dict_conn(conn, r["job_id"]) for r in rows]
        finally:
            conn.close()

    def get_job(self, job_id: str) -> Optional[dict[str, Any]]:
        conn = connect_db(self.path)
        try:
            if conn.execute("SELECT 1 FROM pf_jobs WHERE job_id=?", (job_id,)).fetchone() is None:
                return None
            return self.job_dict_conn(conn, job_id)
        finally:
            conn.close()

    def list_deactivations(self) -> list[dict[str, Any]]:
        conn = connect_db(self.path)
        try:
            return [dict(r) for r in conn.execute(
                "SELECT * FROM pf_deactivations ORDER BY deactivated_at,record_id").fetchall()]
        finally:
            conn.close()

    def export_bundle(self) -> dict[str, Any]:
        """供管理台分批接收的全量本地状态（作业终态/预留、停用记录、额度账）。"""
        conn = connect_db(self.path)
        try:
            quotas = [self.quota_dict_conn(conn, r) for r in conn.execute(
                "SELECT * FROM pf_quotas ORDER BY quota_id").fetchall()]
            jobs = []
            for r in conn.execute("SELECT job_id FROM pf_jobs ORDER BY created_at,rowid"):
                jd = self.job_dict_conn(conn, r["job_id"])
                # 导出协议只带结算所需的原始字段
                jobs.append({
                    "job_id": jd["job_id"],
                    "site_id": jd["site_id"],
                    "course_id": jd["course_id"],
                    "student_id": jd["student_id"],
                    "status": jd["status"],
                    "estimated_sheets": jd["estimated_sheets"],
                    "actual_total": jd["actual_total"],
                    "waste_sheets": jd["waste_sheets"],
                    "created_at": jd["created_at"],
                    "completed_at": jd["completed_at"],
                    "canceled_at": jd["canceled_at"],
                    "note": jd["note"],
                    "allocations": [
                        {"quota_id": a["quota_id"],
                         "reserved_sheets": a["reserved_sheets"],
                         "actual_sheets": a["actual_sheets"]}
                        for a in jd["allocations"]],
                })
            deactivations = [dict(r) for r in conn.execute(
                "SELECT record_id,quota_id,site_id,deactivated_at,job_ids_json"
                " FROM pf_deactivations ORDER BY deactivated_at,record_id").fetchall()]
            for d in deactivations:
                d["job_ids"] = json.loads(d.pop("job_ids_json"))
            return {"site_id": self.site_id, "exported_at": now_ts(),
                    "quotas": quotas, "jobs": jobs, "deactivations": deactivations}
        finally:
            conn.close()

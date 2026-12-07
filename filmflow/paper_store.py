"""相纸额度管理台（学校控制台）持久化与结算领域逻辑。

业务模型（课程相纸额度）：

* 一门课程登记总张数 ``paper_courses.total_sheets``；每个（课程, 学生）登记
  个人上限 ``paper_students.cap_sheets``。
* 管理员为「课程 + 学生 + 暗房现场台」发放一笔额度 ``paper_quotas``（N 张）。
  发放即在一个 ``BEGIN IMMEDIATE`` 事务内按保守口径占用课程总盘与个人上限：
  未关闭额度按**整笔张数**计入在途，已关闭额度按**实际结算用量**计入消耗；
  因此课程与个人的可发放余额都不可能超发。
* 现场台拉取额度后在自己的库中持久化；作业按「作业 × 额度」登记预留/实际
  扣用。现场把作业实绩与额度停用记录分批上报，管理台按 ``job_id`` /
  ``quota_id`` 自然键去重结算，允许晚报、乱序与重复传输。
* 一笔额度只有在 (a) 停用记录已到、且 (b) 停用记录所列全部作业都有终态
  实绩/取消报告时才关闭；关闭时 ``未用 = sheets - used_total`` 一次性释放
  回课程与学生的可发放盘。停用先到、末笔实绩迟到、回执丢失重试都不会
  提前释放，也不会重复计费/退款（关闭只发生一次，幂等重放返回原结果）。

所有写操作带客户端幂等号 ``op_id``：同号同内容重送返回原结果
（``replayed=true``），同号改内容 409 ``idempotency_conflict``。
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
from typing import Any, Callable, Optional

from .security import canonical_json
from .storage import connect_db, init_schema, new_id, now_ts, transaction
from .domain import parse_ts

PAPER_ADMIN_SCHEMA = """
CREATE TABLE IF NOT EXISTS paper_meta (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS paper_courses (
    course_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    total_sheets INTEGER NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS paper_students (
    course_id TEXT NOT NULL,
    student_id TEXT NOT NULL,
    name TEXT NOT NULL,
    cap_sheets INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (course_id, student_id)
);
CREATE TABLE IF NOT EXISTS paper_quotas (
    quota_id TEXT PRIMARY KEY,
    course_id TEXT NOT NULL,
    student_id TEXT NOT NULL,
    site_id TEXT NOT NULL,
    sheets INTEGER NOT NULL,
    status TEXT NOT NULL,
        -- issued 已发放 / deactivation_requested 已下停用令 /
        -- deactivation_recorded 现场停用记录已到（待实绩齐套）/
        -- closed 已结算关闭并释放未用张数
    issued_at INTEGER NOT NULL,
    issued_op_id TEXT NOT NULL,
    note TEXT,
    deactivate_requested_at INTEGER,
    deactivate_op_id TEXT,
    deactivated_at INTEGER,
    deactivation_record_id TEXT,
    deactivation_job_ids_json TEXT,
    closed_at INTEGER,
    used_total INTEGER NOT NULL DEFAULT 0,
    released_sheets INTEGER NOT NULL DEFAULT 0,
    request_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_pq_course_student ON paper_quotas(course_id, student_id);
CREATE INDEX IF NOT EXISTS idx_pq_site ON paper_quotas(site_id);
CREATE INDEX IF NOT EXISTS idx_pq_status ON paper_quotas(status);
CREATE TABLE IF NOT EXISTS paper_sync_jobs (
    job_id TEXT PRIMARY KEY,
    site_id TEXT NOT NULL,
    course_id TEXT NOT NULL,
    student_id TEXT NOT NULL,
    status TEXT NOT NULL,              -- reserved / completed / cancelled
    estimated_sheets INTEGER NOT NULL DEFAULT 0,
    actual_total INTEGER NOT NULL DEFAULT 0,
    waste_sheets INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER,
    completed_at INTEGER,
    canceled_at INTEGER,
    content_hash TEXT NOT NULL,
    source_batch_op_id TEXT,
    ingested_at INTEGER NOT NULL,
    record_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_psj_course_student ON paper_sync_jobs(course_id, student_id);
CREATE TABLE IF NOT EXISTS paper_job_allocations (
    job_id TEXT NOT NULL,
    quota_id TEXT NOT NULL,
    reserved_sheets INTEGER NOT NULL,
    actual_sheets INTEGER,
    PRIMARY KEY (job_id, quota_id)
);
CREATE INDEX IF NOT EXISTS idx_pja_quota ON paper_job_allocations(quota_id);
CREATE TABLE IF NOT EXISTS paper_deactivations (
    record_id TEXT PRIMARY KEY,
    quota_id TEXT NOT NULL UNIQUE,
    site_id TEXT NOT NULL,
    deactivated_at INTEGER NOT NULL,
    job_ids_json TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    source_batch_op_id TEXT,
    ingested_at INTEGER NOT NULL,
    record_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS paper_releases (
    release_id TEXT PRIMARY KEY,
    quota_id TEXT NOT NULL,
    course_id TEXT NOT NULL,
    student_id TEXT NOT NULL,
    site_id TEXT NOT NULL,
    sheets INTEGER NOT NULL,
    used_total INTEGER NOT NULL,
    at INTEGER NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_prel_course_student ON paper_releases(course_id, student_id);
CREATE TABLE IF NOT EXISTS paper_batch_audit (
    batch_op_id TEXT PRIMARY KEY,
    site_id TEXT NOT NULL,
    received_at INTEGER NOT NULL,
    job_records INTEGER NOT NULL DEFAULT 0,
    duplicate_jobs INTEGER NOT NULL DEFAULT 0,
    deactivation_records INTEGER NOT NULL DEFAULT 0,
    duplicate_deactivations INTEGER NOT NULL DEFAULT 0,
    closed_quotas_json TEXT NOT NULL DEFAULT '[]',
    pending_quotas_json TEXT NOT NULL DEFAULT '[]'
);
CREATE TABLE IF NOT EXISTS paper_operations (
    op_id TEXT PRIMARY KEY,
    op_type TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    response_json TEXT NOT NULL,
    created_at INTEGER NOT NULL
);
"""


class PaperError(Exception):
    """相纸领域/持久化异常，HTTP 层按 status/code 翻译为响应。"""

    def __init__(self, status: int, code: str, message: str, extra: Optional[dict] = None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.extra = extra or {}


def require_label(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise PaperError(400, "bad_request", f"缺少或非法的字符串字段: {field}")
    return value.strip()


def require_positive_int(value: Any, field: str) -> int:
    if isinstance(value, bool):
        raise PaperError(400, "bad_request", f"{field} 必须是正整数")
    try:
        n = int(value)
    except (TypeError, ValueError):
        raise PaperError(400, "bad_request", f"{field} 必须是正整数: {value!r}")
    if n <= 0:
        raise PaperError(400, "bad_request", f"{field} 必须是正整数: {n}")
    return n


def normalize_job_record(job: dict[str, Any], batch_site: str) -> dict[str, Any]:
    """把现场作业记录归一为可哈希/可校验的规范结构（分配按 quota_id 排序）。"""
    job_id = require_label(job.get("job_id"), "job_id")
    site_id = require_label(job.get("site_id"), "site_id")
    if site_id != batch_site:
        raise PaperError(400, "batch_site_mismatch",
                          f"作业 {job_id} 的 site_id={site_id} 与批次站点 {batch_site} 不一致")
    course_id = require_label(job.get("course_id"), "course_id")
    student_id = require_label(job.get("student_id"), "student_id")
    status = job.get("status")
    if status not in ("reserved", "completed", "cancelled"):
        raise PaperError(400, "bad_job_status", f"作业 {job_id} 状态非法: {status!r}")
    raw_allocs = job.get("allocations") or []
    if not isinstance(raw_allocs, list) or not raw_allocs:
        raise PaperError(400, "bad_job_record", f"作业 {job_id} 必须含非空 allocations")
    allocs: list[dict[str, Any]] = []
    seen: set[str] = set()
    for a in raw_allocs:
        qid = require_label(a.get("quota_id"), "allocation.quota_id")
        if qid in seen:
            raise PaperError(400, "duplicate_allocation",
                             f"作业 {job_id} 在额度 {qid} 上有重复分配行")
        seen.add(qid)
        reserved = require_positive_int(a.get("reserved_sheets"), "reserved_sheets")
        actual = a.get("actual_sheets")
        if actual is None:
            actual_n: Optional[int] = None
        else:
            if isinstance(actual, bool):
                raise PaperError(400, "bad_actual", f"作业 {job_id} 实际张数非法")
            actual_n = int(actual)
            if actual_n < 0:
                raise PaperError(400, "bad_actual", f"作业 {job_id} 实际张数不能为负")
            if status == "completed" and actual_n > reserved:
                raise PaperError(409, "actual_exceeds_reserved",
                                 f"作业 {job_id} 在额度 {qid} 实际 {actual_n} 超过预留 {reserved}",
                                 {"job_id": job_id, "quota_id": qid,
                                  "reserved_sheets": reserved, "actual_sheets": actual_n})
            if status != "completed" and actual_n is not None:
                # 非完成态不应携带实际扣用；宽容地忽略但不允许伪造结算
                actual_n = None
        allocs.append({"quota_id": qid, "reserved_sheets": reserved,
                       "actual_sheets": actual_n})
    allocs.sort(key=lambda x: x["quota_id"])
    estimated = int(job.get("estimated_sheets") or sum(a["reserved_sheets"] for a in allocs))
    if estimated != sum(a["reserved_sheets"] for a in allocs):
        raise PaperError(400, "estimated_mismatch",
                         f"作业 {job_id} estimated_sheets={estimated} 与分配预留合计不一致")
    actual_total = int(job.get("actual_total") or 0)
    if status == "completed":
        sum_actual = sum(a["actual_sheets"] or 0 for a in allocs)
        if actual_total != sum_actual:
            raise PaperError(400, "actual_total_mismatch",
                             f"作业 {job_id} actual_total={actual_total} 与各额度实际合计 "
                             f"{sum_actual} 不一致")
        if actual_total <= 0:
            # 完成但 0 张用纸应走取消；这里允许 0 实际（全额退回）也按完成结算。
            pass
    else:
        actual_total = 0
    waste = int(job.get("waste_sheets") or 0)
    if waste < 0 or (status == "completed" and waste > actual_total):
        raise PaperError(400, "bad_waste",
                         f"作业 {job_id} 废片数 {waste} 非法（须 0≤waste≤实际 {actual_total}）")
    return {
        "job_id": job_id, "site_id": site_id, "course_id": course_id,
        "student_id": student_id, "status": status,
        "estimated_sheets": estimated, "actual_total": actual_total,
        "waste_sheets": waste if status == "completed" else 0,
        "created_at": job.get("created_at"), "completed_at": job.get("completed_at"),
        "canceled_at": job.get("canceled_at"),
        "note": job.get("note"), "allocations": allocs,
    }


def normalize_deactivation(rec: dict[str, Any], batch_site: str) -> dict[str, Any]:
    record_id = require_label(rec.get("record_id"), "record_id")
    quota_id = require_label(rec.get("quota_id"), "quota_id")
    site_id = require_label(rec.get("site_id"), "site_id")
    if site_id != batch_site:
        raise PaperError(400, "batch_site_mismatch",
                         f"停用记录 {record_id} 的 site_id 与批次站点不一致")
    job_ids = rec.get("job_ids") or []
    if not isinstance(job_ids, list) or not all(isinstance(j, str) and j for j in job_ids):
        raise PaperError(400, "bad_deactivation", f"停用记录 {record_id} 的 job_ids 非法")
    deactivated_at = parse_ts(rec.get("deactivated_at")) or now_ts()
    return {"record_id": record_id, "quota_id": quota_id, "site_id": site_id,
            "deactivated_at": deactivated_at, "job_ids": sorted(set(job_ids))}


# ---------------------------------------------------------------------------
# 管理台库
# ---------------------------------------------------------------------------

class PaperAdminStore:
    def __init__(self, path: str):
        self.path = path
        init_schema(path, PAPER_ADMIN_SCHEMA)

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
                "SELECT * FROM paper_operations WHERE op_id=?", (op_id,)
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
                    "INSERT INTO paper_operations(op_id,op_type,request_hash,response_json,"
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

    # -- 聚合计算（调用方须持有事务或只读连接） -------------------------------
    @staticmethod
    def _course_row(conn: sqlite3.Connection, course_id: str) -> Optional[sqlite3.Row]:
        return conn.execute("SELECT * FROM paper_courses WHERE course_id=?",
                            (course_id,)).fetchone()

    @staticmethod
    def _student_row(conn: sqlite3.Connection, course_id: str,
                     student_id: str) -> Optional[sqlite3.Row]:
        return conn.execute(
            "SELECT * FROM paper_students WHERE course_id=? AND student_id=?",
            (course_id, student_id)).fetchone()

    @staticmethod
    def _quota_row(conn: sqlite3.Connection, quota_id: str) -> Optional[sqlite3.Row]:
        return conn.execute("SELECT * FROM paper_quotas WHERE quota_id=?",
                            (quota_id,)).fetchone()

    @staticmethod
    def _open_escrow(conn: sqlite3.Connection, course_id: str,
                     student_id: Optional[str] = None) -> int:
        """未关闭额度整笔占用的张数（发放即独占）。"""
        if student_id is None:
            row = conn.execute(
                "SELECT COALESCE(SUM(sheets),0) AS s FROM paper_quotas"
                " WHERE course_id=? AND status!='closed'", (course_id,)).fetchone()
        else:
            row = conn.execute(
                "SELECT COALESCE(SUM(sheets),0) AS s FROM paper_quotas"
                " WHERE course_id=? AND student_id=? AND status!='closed'",
                (course_id, student_id)).fetchone()
        return int(row["s"])

    @staticmethod
    def _closed_consumed(conn: sqlite3.Connection, course_id: str,
                         student_id: Optional[str] = None) -> int:
        """已关闭额度按最终实际结算计入消耗的张数。"""
        if student_id is None:
            row = conn.execute(
                "SELECT COALESCE(SUM(used_total),0) AS s FROM paper_quotas"
                " WHERE course_id=? AND status='closed'", (course_id,)).fetchone()
        else:
            row = conn.execute(
                "SELECT COALESCE(SUM(used_total),0) AS s FROM paper_quotas"
                " WHERE course_id=? AND student_id=? AND status='closed'",
                (course_id, student_id)).fetchone()
        return int(row["s"])

    @staticmethod
    def _reported_used(conn: sqlite3.Connection, course_id: str,
                       student_id: Optional[str] = None) -> int:
        """已收到终态作业实绩的实际扣用合计（含尚未关闭额度上的快报）。"""
        sql = ("SELECT COALESCE(SUM(a.actual_sheets),0) AS s"
               " FROM paper_job_allocations a"
               " JOIN paper_sync_jobs j ON j.job_id=a.job_id"
               " WHERE j.status='completed' AND j.course_id=?")
        params: list[Any] = [course_id]
        if student_id is not None:
            sql += " AND j.student_id=?"
            params.append(student_id)
        return int(conn.execute(sql, params).fetchone()["s"])

    def course_balance_conn(self, conn: sqlite3.Connection, course: sqlite3.Row) -> dict[str, int]:
        total = int(course["total_sheets"])
        escrow = self._open_escrow(conn, course["course_id"])
        consumed = self._closed_consumed(conn, course["course_id"])
        return {
            "total_sheets": total,
            "open_quota_sheets": escrow,
            "closed_consumed_sheets": consumed,
            "available_to_issue": total - escrow - consumed,
            "reported_settled_used": self._reported_used(conn, course["course_id"]),
        }

    def student_balance_conn(self, conn: sqlite3.Connection,
                             student: sqlite3.Row) -> dict[str, int]:
        cap = int(student["cap_sheets"])
        escrow = self._open_escrow(conn, student["course_id"], student["student_id"])
        consumed = self._closed_consumed(conn, student["course_id"], student["student_id"])
        return {
            "cap_sheets": cap,
            "open_quota_sheets": escrow,
            "closed_consumed_sheets": consumed,
            "available_to_issue": cap - escrow - consumed,
            "reported_settled_used": self._reported_used(
                conn, student["course_id"], student["student_id"]),
        }

    # -- 登记课程 / 学生 ------------------------------------------------------
    def register_course(self, request: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        op_id = request.get("op_id")
        at = parse_ts(request.get("at")) or now_ts()

        def worker(conn: sqlite3.Connection) -> dict[str, Any]:
            course_id = require_label(request.get("course_id"), "course_id")
            name = require_label(request.get("name"), "name")
            total = require_positive_int(request.get("total_sheets"), "total_sheets")
            if self._course_row(conn, course_id) is not None:
                raise PaperError(409, "course_exists",
                                 f"课程 {course_id} 已登记，总张数不可重复登记",
                                 {"course_id": course_id})
            conn.execute(
                "INSERT INTO paper_courses(course_id,name,total_sheets,created_at)"
                " VALUES(?,?,?,?)", (course_id, name, total, at))
            course = self._course_row(conn, course_id)
            return {"course": self.course_dict_conn(conn, course)}

        return self._write(op_id, "register_course", request, worker)

    def register_student(self, request: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        op_id = request.get("op_id")
        at = parse_ts(request.get("at")) or now_ts()

        def worker(conn: sqlite3.Connection) -> dict[str, Any]:
            course_id = require_label(request.get("course_id"), "course_id")
            student_id = require_label(request.get("student_id"), "student_id")
            name = require_label(request.get("name"), "name")
            cap = require_positive_int(request.get("cap_sheets"), "cap_sheets")
            if self._course_row(conn, course_id) is None:
                raise PaperError(404, "course_not_found", f"课程不存在: {course_id}")
            if self._student_row(conn, course_id, student_id) is not None:
                raise PaperError(409, "student_exists",
                                 f"学生 {student_id} 在课程 {course_id} 已登记个人上限",
                                 {"course_id": course_id, "student_id": student_id})
            conn.execute(
                "INSERT INTO paper_students(course_id,student_id,name,cap_sheets,created_at)"
                " VALUES(?,?,?,?,?)", (course_id, student_id, name, cap, at))
            student = self._student_row(conn, course_id, student_id)
            return {"student": self.student_dict_conn(conn, student)}

        return self._write(op_id, "register_student", request, worker)

    # -- 发放额度 -------------------------------------------------------------
    def issue_quota(self, request: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        op_id = request.get("op_id")
        at = parse_ts(request.get("at")) or now_ts()

        def worker(conn: sqlite3.Connection) -> dict[str, Any]:
            course_id = require_label(request.get("course_id"), "course_id")
            student_id = require_label(request.get("student_id"), "student_id")
            site_id = require_label(request.get("site_id"), "site_id")
            sheets = require_positive_int(request.get("sheets"), "sheets")
            quota_id = request.get("quota_id") or new_id("Q")
            if not isinstance(quota_id, str) or not quota_id.strip():
                raise PaperError(400, "bad_request", "quota_id 必须是字符串")
            quota_id = quota_id.strip()
            course = self._course_row(conn, course_id)
            if course is None:
                raise PaperError(404, "course_not_found", f"课程不存在: {course_id}")
            student = self._student_row(conn, course_id, student_id)
            if student is None:
                raise PaperError(404, "student_not_registered",
                                 f"学生 {student_id} 尚未在课程 {course_id} 登记个人上限")
            if self._quota_row(conn, quota_id) is not None:
                raise PaperError(409, "quota_exists", f"额度编号已存在: {quota_id}")

            cb = self.course_balance_conn(conn, course)
            sb = self.student_balance_conn(conn, student)
            if sheets > cb["available_to_issue"]:
                raise PaperError(
                    409, "course_quota_exceeded",
                    f"课程 {course_id} 可发放 {cb['available_to_issue']} 张，"
                    f"本次申请 {sheets} 张，整门课程总量不得超发",
                    {"course_id": course_id, **cb, "requested_sheets": sheets})
            if sheets > sb["available_to_issue"]:
                raise PaperError(
                    409, "student_cap_exceeded",
                    f"学生 {student_id} 个人上限内可发放 {sb['available_to_issue']} 张，"
                    f"本次申请 {sheets} 张，个人总量不得超发",
                    {"course_id": course_id, "student_id": student_id,
                     **sb, "requested_sheets": sheets})

            conn.execute(
                "INSERT INTO paper_quotas(quota_id,course_id,student_id,site_id,sheets,"
                "status,issued_at,issued_op_id,note,request_json) VALUES(?,?,?,?,?,"
                "'issued',?,?,?,?)",
                (quota_id, course_id, student_id, site_id, sheets, at, op_id,
                 request.get("note"), json.dumps(request, ensure_ascii=False)))
            q = self._quota_row(conn, quota_id)
            return {
                "quota": self.quota_dict_conn(conn, q),
                "course_balance": self.course_balance_conn(conn, course),
                "student_balance": self.student_balance_conn(conn, student),
                "message": (f"额度 {quota_id} 已发放 {sheets} 张，由现场台 {site_id} 独占；"
                            "课程与个人剩余额度已同步扣减"),
            }

        return self._write(op_id, "issue_quota", request, worker)

    # -- 管理员下发停用令 ------------------------------------------------------
    def request_deactivation(self, quota_id: str,
                             request: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        op_id = request.get("op_id")
        at = parse_ts(request.get("at")) or now_ts()

        def worker(conn: sqlite3.Connection) -> dict[str, Any]:
            q = self._quota_row(conn, quota_id)
            if q is None:
                raise PaperError(404, "quota_not_found", f"额度不存在: {quota_id}")
            if q["status"] == "closed":
                raise PaperError(409, "quota_closed",
                                 f"额度 {quota_id} 已结算关闭并释放，不能再停用",
                                 {"quota_id": quota_id})
            already = q["status"] != "issued"
            if q["status"] == "issued":
                conn.execute(
                    "UPDATE paper_quotas SET status='deactivation_requested',"
                    "deactivate_requested_at=?,deactivate_op_id=? WHERE quota_id=?",
                    (at, op_id, quota_id))
                q = self._quota_row(conn, quota_id)
            return {
                "quota_id": quota_id,
                "status": q["status"],
                "deactivate_requested_at": q["deactivate_requested_at"],
                "already_requested": already,
                "message": ("停用令已登记，现场台下次拉取额度时执行；"
                            "若仍有作业预留该额度，现场会先要求办结"),
            }

        return self._write(op_id, "deactivate_quota", request, worker)

    # -- 批次同步（作业实绩 + 停用记录） --------------------------------------
    def ingest_batch(self, request: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        op_id = request.get("op_id")
        at = parse_ts(request.get("at")) or now_ts()

        def worker(conn: sqlite3.Connection) -> dict[str, Any]:
            site_id = require_label(request.get("site_id"), "site_id")
            raw_jobs = request.get("jobs") or []
            raw_deacts = request.get("deactivations") or []
            if not isinstance(raw_jobs, list) or not isinstance(raw_deacts, list):
                raise PaperError(400, "bad_batch", "jobs/deactivations 必须是数组")

            job_summaries: list[dict[str, Any]] = []
            duplicate_jobs = 0
            affected_quotas: set[str] = set()

            for raw in raw_jobs:
                job = normalize_job_record(raw, site_id)
                jid = job["job_id"]
                # 引用完整性：分配的每笔额度必须属于同课程/同学生/同现场台
                job_quotas: dict[str, sqlite3.Row] = {}
                for a in job["allocations"]:
                    q = self._quota_row(conn, a["quota_id"])
                    if q is None:
                        raise PaperError(404, "quota_unknown",
                                         f"作业 {jid} 引用了管理台不存在的额度 {a['quota_id']}")
                    if (q["course_id"] != job["course_id"]
                            or q["student_id"] != job["student_id"]
                            or q["site_id"] != job["site_id"]):
                        raise PaperError(409, "quota_owner_mismatch",
                                         f"作业 {jid} 与额度 {q['quota_id']} 的课程/学生/暗房不一致",
                                         {"job_id": jid, "quota_id": q["quota_id"]})
                    job_quotas[q["quota_id"]] = q
                    affected_quotas.add(q["quota_id"])

                digest = hashlib.sha256(canonical_json(job).encode("utf-8")).hexdigest()
                existing = conn.execute(
                    "SELECT * FROM paper_sync_jobs WHERE job_id=?", (jid,)).fetchone()
                if existing is not None:
                    if existing["content_hash"] == digest:
                        duplicate_jobs += 1
                        job_summaries.append({"job_id": jid, "status": job["status"],
                                              "duplicate": True})
                        continue
                    # 允许 reserved -> completed/cancelled 的生命周期推进；
                    # 同号不同终态内容一律拒绝（同号异内容）。
                    old_allocs = {r["quota_id"]: dict(r) for r in conn.execute(
                        "SELECT * FROM paper_job_allocations WHERE job_id=?", (jid,))}
                    if not (existing["status"] == "reserved"
                            and job["status"] in ("completed", "cancelled")):
                        raise PaperError(
                            409, "job_report_conflict",
                            f"作业 {jid} 已上报为 {existing['status']}，"
                            "同一作业号的实绩内容不一致，拒绝覆盖（同号异内容）",
                            {"job_id": jid, "existing_status": existing["status"],
                             "incoming_status": job["status"]})
                    if set(old_allocs) != {a["quota_id"] for a in job["allocations"]} or any(
                            int(old_allocs[a["quota_id"]]["reserved_sheets"])
                            != a["reserved_sheets"] for a in job["allocations"]):
                        raise PaperError(
                            409, "job_report_conflict",
                            f"作业 {jid} 推进到 {job['status']} 时预留分配与首次上报不一致",
                            {"job_id": jid})
                    conn.execute(
                        "UPDATE paper_sync_jobs SET status=?,estimated_sheets=?,"
                        "actual_total=?,waste_sheets=?,completed_at=?,canceled_at=?,"
                        "content_hash=?,source_batch_op_id=?,ingested_at=?,"
                        "record_json=? WHERE job_id=?",
                        (job["status"], job["estimated_sheets"], job["actual_total"],
                         job["waste_sheets"], job["completed_at"], job["canceled_at"],
                         digest, op_id, at,
                         json.dumps(job, ensure_ascii=False), jid))
                    for a in job["allocations"]:
                        conn.execute(
                            "UPDATE paper_job_allocations SET actual_sheets=? "
                            "WHERE job_id=? AND quota_id=?",
                            (a["actual_sheets"], jid, a["quota_id"]))
                    job_summaries.append({"job_id": jid, "status": job["status"],
                                          "advanced": True})
                else:
                    # 额度已结算关闭后，不接受新的作业扣用（同内容重传在上面的
                    # 重复分支去重；这里拦截的是真正的新作业号）。
                    closed_q = next((qid for qid, q in job_quotas.items()
                                     if q["status"] == "closed"), None)
                    if closed_q is not None:
                        raise PaperError(
                            409, "quota_closed",
                            f"作业 {jid} 引用的额度 {closed_q} 已停用结算并释放，"
                            "不能再上报新的用纸扣用",
                            {"job_id": jid, "quota_id": closed_q})
                    conn.execute(
                        "INSERT INTO paper_sync_jobs(job_id,site_id,course_id,student_id,"
                        "status,estimated_sheets,actual_total,waste_sheets,created_at,"
                        "completed_at,canceled_at,content_hash,source_batch_op_id,"
                        "ingested_at,record_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (jid, job["site_id"], job["course_id"], job["student_id"],
                         job["status"], job["estimated_sheets"], job["actual_total"],
                         job["waste_sheets"], job["created_at"], job["completed_at"],
                         job["canceled_at"], digest, op_id, at,
                         json.dumps(job, ensure_ascii=False)))
                    for a in job["allocations"]:
                        conn.execute(
                            "INSERT INTO paper_job_allocations(job_id,quota_id,"
                            "reserved_sheets,actual_sheets) VALUES(?,?,?,?)",
                            (jid, a["quota_id"], a["reserved_sheets"], a["actual_sheets"]))
                    job_summaries.append({"job_id": jid, "status": job["status"],
                                          "ingested": True})

            duplicate_deacts = 0
            deact_summaries: list[dict[str, Any]] = []
            for raw_d in raw_deacts:
                d = normalize_deactivation(raw_d, site_id)
                q = self._quota_row(conn, d["quota_id"])
                if q is None:
                    raise PaperError(404, "quota_unknown",
                                     f"停用记录引用了不存在的额度 {d['quota_id']}")
                if q["site_id"] != d["site_id"]:
                    raise PaperError(409, "quota_owner_mismatch",
                                     f"停用记录 {d['record_id']} 的站点与额度归属不一致")
                digest = hashlib.sha256(canonical_json(d).encode("utf-8")).hexdigest()
                existing_d = conn.execute(
                    "SELECT * FROM paper_deactivations WHERE quota_id=?",
                    (d["quota_id"],)).fetchone()
                if existing_d is not None:
                    if existing_d["content_hash"] != digest:
                        raise PaperError(
                            409, "deactivation_conflict",
                            f"额度 {d['quota_id']} 的停用记录已到且内容不同，拒绝覆盖",
                            {"quota_id": d["quota_id"]})
                    duplicate_deacts += 1
                    deact_summaries.append({"quota_id": d["quota_id"], "duplicate": True})
                else:
                    if conn.execute("SELECT 1 FROM paper_deactivations WHERE record_id=?",
                                     (d["record_id"],)).fetchone():
                        raise PaperError(409, "deactivation_record_exists",
                                         f"停用记录号 {d['record_id']} 已被其他额度使用")
                    conn.execute(
                        "INSERT INTO paper_deactivations(record_id,quota_id,site_id,"
                        "deactivated_at,job_ids_json,content_hash,source_batch_op_id,"
                        "ingested_at,record_json) VALUES(?,?,?,?,?,?,?,?,?)",
                        (d["record_id"], d["quota_id"], d["site_id"], d["deactivated_at"],
                         json.dumps(d["job_ids"], ensure_ascii=False), digest, op_id, at,
                         json.dumps(d, ensure_ascii=False)))
                    if q["status"] != "closed":
                        conn.execute(
                            "UPDATE paper_quotas SET status='deactivation_recorded',"
                            "deactivated_at=COALESCE(deactivated_at,?),"
                            "deactivation_record_id=?,"
                            "deactivation_job_ids_json=? WHERE quota_id=?",
                            (d["deactivated_at"], d["record_id"],
                             json.dumps(d["job_ids"], ensure_ascii=False), d["quota_id"]))
                    affected_quotas.add(d["quota_id"])
                    deact_summaries.append({"quota_id": d["quota_id"],
                                            "record_id": d["record_id"], "ingested": True})
                affected_quotas.add(d["quota_id"])

            # 3) 尝试关闭受影响额度（停用已到 + 全部作业终态齐套才释放）
            closed: list[dict[str, Any]] = []
            pending: list[dict[str, Any]] = []
            for qid in sorted(affected_quotas):
                outcome = self._evaluate_quota_close(conn, qid, at)
                if outcome is not None:
                    if outcome.get("closed"):
                        closed.append(outcome)
                    else:
                        pending.append(outcome)

            conn.execute(
                "INSERT INTO paper_batch_audit(batch_op_id,site_id,received_at,job_records,"
                "duplicate_jobs,deactivation_records,duplicate_deactivations,"
                "closed_quotas_json,pending_quotas_json) VALUES(?,?,?,?,?,?,?,?,?)",
                (op_id, site_id, at, len(raw_jobs), duplicate_jobs, len(raw_deacts),
                 duplicate_deacts, json.dumps(closed, ensure_ascii=False),
                 json.dumps(pending, ensure_ascii=False)))

            return {
                "batch_op_id": op_id,
                "site_id": site_id,
                "received_at": at,
                "jobs": job_summaries,
                "deactivations": deact_summaries,
                "duplicate_jobs": duplicate_jobs,
                "duplicate_deactivations": duplicate_deacts,
                "closed_quotas": closed,
                "pending_quotas": pending,
                "message": ("批次已入账：作业实绩按原作业与各额度扣用结算；"
                            "只有停用且实绩齐套的额度才释放未用张数"),
            }

        return self._write(op_id, "sync_batch", request, worker)

    def _evaluate_quota_close(self, conn: sqlite3.Connection, quota_id: str,
                             at: int) -> Optional[dict[str, Any]]:
        """检查并（条件满足时）关闭额度、释放未用张数。幂等：已关闭返回 None。"""
        q = self._quota_row(conn, quota_id)
        if q is None or q["status"] == "closed":
            return None
        deact = conn.execute(
            "SELECT * FROM paper_deactivations WHERE quota_id=?", (quota_id,)).fetchone()
        if deact is None:
            return None  # 停用记录未到，绝不释放
        expected = json.loads(deact["job_ids_json"])
        missing: list[str] = []
        for jid in expected:
            row = conn.execute(
                "SELECT status FROM paper_sync_jobs WHERE job_id=?", (jid,)).fetchone()
            if row is None or row["status"] not in ("completed", "cancelled"):
                missing.append(jid)
        if missing:
            return {"quota_id": quota_id, "closed": False,
                    "reason": "waiting_final_actuals", "missing_jobs": sorted(missing)}

        used_row = conn.execute(
            "SELECT COALESCE(SUM(a.actual_sheets),0) AS u"
            " FROM paper_job_allocations a JOIN paper_sync_jobs j ON j.job_id=a.job_id"
            " WHERE a.quota_id=? AND j.status='completed'", (quota_id,)).fetchone()
        used_total = int(used_row["u"])
        sheets = int(q["sheets"])
        if used_total > sheets:
            raise PaperError(
                409, "settlement_exceeds_quota",
                f"额度 {quota_id} 结算实际用量 {used_total} 超过发放 {sheets}，"
                "账目异常，拒绝释放",
                {"quota_id": quota_id, "sheets": sheets, "used_total": used_total})
        released = sheets - used_total
        release_id = new_id("REL")
        conn.execute(
            "UPDATE paper_quotas SET status='closed',closed_at=?,used_total=?,"
            "released_sheets=? WHERE quota_id=?",
            (at, used_total, released, quota_id))
        conn.execute(
            "INSERT INTO paper_releases(release_id,quota_id,course_id,student_id,site_id,"
            "sheets,used_total,at,created_at) VALUES(?,?,?,?,?,?,?,?,?)",
            (release_id, quota_id, q["course_id"], q["student_id"], q["site_id"],
             released, used_total, at, now_ts()))
        return {"quota_id": quota_id, "closed": True, "release_id": release_id,
                "sheets": sheets, "used_total": used_total, "released_sheets": released,
                "job_ids": expected}

    # -- 序列化查询 -----------------------------------------------------------
    def quota_dict_conn(self, conn: sqlite3.Connection, q: sqlite3.Row) -> dict[str, Any]:
        d = dict(q)
        d["deactivation_job_ids"] = (
            json.loads(q["deactivation_job_ids_json"])
            if q["deactivation_job_ids_json"] else None)
        d.pop("request_json", None)
        used = int(conn.execute(
            "SELECT COALESCE(SUM(a.actual_sheets),0) AS u FROM paper_job_allocations a"
            " JOIN paper_sync_jobs j ON j.job_id=a.job_id"
            " WHERE a.quota_id=? AND j.status='completed'", (q["quota_id"],)).fetchone()["u"])
        reserved_reported = int(conn.execute(
            "SELECT COALESCE(SUM(a.reserved_sheets),0) AS r FROM paper_job_allocations a"
            " JOIN paper_sync_jobs j ON j.job_id=a.job_id"
            " WHERE a.quota_id=? AND j.status='reserved'", (q["quota_id"],)).fetchone()["r"])
        d["settled_used"] = used
        d["reported_reserved"] = reserved_reported
        d["outstanding_sheets"] = int(q["sheets"]) - (
            int(q["used_total"]) if q["status"] == "closed" else used)
        if q["status"] == "deactivation_recorded":
            deact = conn.execute("SELECT job_ids_json FROM paper_deactivations"
                                 " WHERE quota_id=?", (q["quota_id"],)).fetchone()
            expected = json.loads(deact["job_ids_json"]) if deact else []
            missing = []
            for jid in expected:
                row = conn.execute("SELECT status FROM paper_sync_jobs WHERE job_id=?",
                                    (jid,)).fetchone()
                if row is None or row["status"] not in ("completed", "cancelled"):
                    missing.append(jid)
            d["gate"] = {"deactivation_recorded": True,
                         "all_jobs_terminal": not missing, "missing_jobs": sorted(missing)}
        else:
            d["gate"] = None
        if q["status"] == "closed":
            d["category"] = "closed_released"
        elif q["status"] == "deactivation_recorded":
            d["category"] = "pending_settlement"
        elif q["status"] == "deactivation_requested":
            d["category"] = "deactivation_commanded"
        else:
            d["category"] = "held_by_site"
        return d

    def student_dict_conn(self, conn: sqlite3.Connection, s: sqlite3.Row) -> dict[str, Any]:
        d = dict(s)
        d["balance"] = self.student_balance_conn(conn, s)
        d["quotas"] = [
            self.quota_dict_conn(conn, r)
            for r in conn.execute(
                "SELECT * FROM paper_quotas WHERE course_id=? AND student_id=?"
                " ORDER BY issued_at,quota_id", (s["course_id"], s["student_id"])).fetchall()
        ]
        d.pop("cap_sheets", None)
        d["cap_sheets"] = int(s["cap_sheets"])
        return d

    def course_dict_conn(self, conn: sqlite3.Connection, c: sqlite3.Row) -> dict[str, Any]:
        d = dict(c)
        d["balance"] = self.course_balance_conn(conn, c)
        d["students"] = [
            self.student_dict_conn(conn, s)
            for s in conn.execute(
                "SELECT * FROM paper_students WHERE course_id=? ORDER BY student_id",
                (c["course_id"],)).fetchall()
        ]
        d["quotas"] = [
            self.quota_dict_conn(conn, q)
            for q in conn.execute(
                "SELECT * FROM paper_quotas WHERE course_id=?"
                " ORDER BY issued_at,quota_id", (c["course_id"],)).fetchall()
        ]
        return d

    def list_courses(self) -> list[dict[str, Any]]:
        conn = connect_db(self.path)
        try:
            return [self.course_dict_conn(conn, r)
                    for r in conn.execute(
                        "SELECT * FROM paper_courses ORDER BY course_id").fetchall()]
        finally:
            conn.close()

    def get_course(self, course_id: str) -> Optional[dict[str, Any]]:
        conn = connect_db(self.path)
        try:
            c = self._course_row(conn, course_id)
            return self.course_dict_conn(conn, c) if c else None
        finally:
            conn.close()

    def list_students(self, course_id: Optional[str] = None) -> list[dict[str, Any]]:
        conn = connect_db(self.path)
        try:
            if course_id:
                rows = conn.execute("SELECT * FROM paper_students WHERE course_id=?"
                                    " ORDER BY student_id", (course_id,)).fetchall()
            else:
                rows = conn.execute("SELECT * FROM paper_students ORDER BY course_id,"
                                    " student_id").fetchall()
            return [self.student_dict_conn(conn, r) for r in rows]
        finally:
            conn.close()

    def list_quotas(self, course_id: Optional[str] = None,
                    student_id: Optional[str] = None, site_id: Optional[str] = None,
                    status: Optional[str] = None) -> list[dict[str, Any]]:
        conn = connect_db(self.path)
        try:
            sql = "SELECT * FROM paper_quotas WHERE 1=1"
            params: list[Any] = []
            for col, val in (("course_id", course_id), ("student_id", student_id),
                             ("site_id", site_id), ("status", status)):
                if val:
                    sql += f" AND {col}=?"
                    params.append(val)
            sql += " ORDER BY issued_at,quota_id"
            return [self.quota_dict_conn(conn, r)
                    for r in conn.execute(sql, params).fetchall()]
        finally:
            conn.close()

    def get_quota(self, quota_id: str) -> Optional[dict[str, Any]]:
        conn = connect_db(self.path)
        try:
            q = self._quota_row(conn, quota_id)
            if q is None:
                return None
            d = self.quota_dict_conn(conn, q)
            d["allocations"] = self.settlement_rows_conn(conn, quota_id=quota_id)
            rel = conn.execute("SELECT * FROM paper_releases WHERE quota_id=?",
                               (quota_id,)).fetchone()
            d["release"] = dict(rel) if rel else None
            deact = conn.execute("SELECT * FROM paper_deactivations WHERE quota_id=?",
                                 (quota_id,)).fetchone()
            d["deactivation"] = dict(deact) if deact else None
            return d
        finally:
            conn.close()

    def field_quotas(self, site_id: str) -> list[dict[str, Any]]:
        """供现场台拉取：该暗房的全部额度与停用令标志（含已关闭快照）。"""
        conn = connect_db(self.path)
        try:
            rows = conn.execute(
                "SELECT * FROM paper_quotas WHERE site_id=? ORDER BY issued_at,quota_id",
                (site_id,)).fetchall()
            out = []
            for q in rows:
                out.append({
                    "quota_id": q["quota_id"],
                    "course_id": q["course_id"],
                    "student_id": q["student_id"],
                    "site_id": q["site_id"],
                    "sheets": int(q["sheets"]),
                    "admin_status": q["status"],
                    "deactivate_requested": q["status"] in
                                            ("deactivation_requested",
                                             "deactivation_recorded"),
                    "deactivate_requested_at": q["deactivate_requested_at"],
                    "deactivated_at": q["deactivated_at"],
                    "updated_at": now_ts(),
                })
            return out
        finally:
            conn.close()

    def settlement_rows(self, quota_id: Optional[str] = None,
                        job_id: Optional[str] = None,
                        course_id: Optional[str] = None,
                        student_id: Optional[str] = None) -> list[dict[str, Any]]:
        conn = connect_db(self.path)
        try:
            return self.settlement_rows_conn(
                conn, quota_id=quota_id, job_id=job_id,
                course_id=course_id, student_id=student_id)
        finally:
            conn.close()

    @staticmethod
    def settlement_rows_conn(conn: sqlite3.Connection, quota_id: Optional[str] = None,
                             job_id: Optional[str] = None,
                             course_id: Optional[str] = None,
                             student_id: Optional[str] = None) -> list[dict[str, Any]]:
        sql = (
            "SELECT a.job_id AS job_id, a.quota_id AS quota_id,"
            " a.reserved_sheets AS reserved_sheets, a.actual_sheets AS actual_sheets,"
            " j.site_id AS site_id, j.course_id AS course_id,"
            " j.student_id AS student_id, j.status AS job_status,"
            " j.actual_total AS job_actual_total, j.completed_at AS completed_at,"
            " q.sheets AS quota_sheets, q.status AS quota_status"
            " FROM paper_job_allocations a"
            " JOIN paper_sync_jobs j ON j.job_id=a.job_id"
            " JOIN paper_quotas q ON q.quota_id=a.quota_id"
            " WHERE 1=1")
        params: list[Any] = []
        for col, val in (("a.quota_id", quota_id), ("a.job_id", job_id),
                         ("j.course_id", course_id), ("j.student_id", student_id)):
            if val:
                sql += f" AND {col}=?"
                params.append(val)
        sql += " ORDER BY j.course_id,j.student_id,a.quota_id,a.job_id"
        return [dict(r) for r in conn.execute(sql, params).fetchall()]

    def list_batch_audit(self) -> list[dict[str, Any]]:
        conn = connect_db(self.path)
        try:
            rows = conn.execute(
                "SELECT * FROM paper_batch_audit ORDER BY received_at,rowid").fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d["closed_quotas"] = json.loads(d.pop("closed_quotas_json"))
                d["pending_quotas"] = json.loads(d.pop("pending_quotas_json"))
                out.append(d)
            return out
        finally:
            conn.close()

    def overview(self, course_id: Optional[str] = None,
                 student_id: Optional[str] = None) -> dict[str, Any]:
        """按课程及学生汇总：已结算用量、现场持有/待结算额度、可发放张数。"""
        conn = connect_db(self.path)
        try:
            courses = []
            crows = conn.execute("SELECT * FROM paper_courses ORDER BY course_id").fetchall()
            for c in crows:
                if course_id and c["course_id"] != course_id:
                    continue
                cb = self.course_balance_conn(conn, c)
                held = int(conn.execute(
                    "SELECT COALESCE(SUM(sheets),0) AS s FROM paper_quotas"
                    " WHERE course_id=? AND status='issued'", (c["course_id"],)
                ).fetchone()["s"]) + int(conn.execute(
                    "SELECT COALESCE(SUM(sheets),0) AS s FROM paper_quotas"
                    " WHERE course_id=? AND status='deactivation_requested'",
                    (c["course_id"],)).fetchone()["s"])
                pending = int(conn.execute(
                    "SELECT COALESCE(SUM(sheets),0) AS s FROM paper_quotas"
                    " WHERE course_id=? AND status='deactivation_recorded'",
                    (c["course_id"],)).fetchone()["s"])
                released = int(conn.execute(
                    "SELECT COALESCE(SUM(released_sheets),0) AS s FROM paper_quotas"
                    " WHERE course_id=? AND status='closed'", (c["course_id"],)
                ).fetchone()["s"])
                students = []
                for s in conn.execute(
                        "SELECT * FROM paper_students WHERE course_id=? ORDER BY student_id",
                        (c["course_id"],)).fetchall():
                    if student_id and s["student_id"] != student_id:
                        continue
                    sb = self.student_balance_conn(conn, s)
                    s_held = int(conn.execute(
                        "SELECT COALESCE(SUM(sheets),0) AS s FROM paper_quotas"
                        " WHERE course_id=? AND student_id=? AND status IN"
                        " ('issued','deactivation_requested')",
                        (c["course_id"], s["student_id"])).fetchone()["s"])
                    s_pending = int(conn.execute(
                        "SELECT COALESCE(SUM(sheets),0) AS s FROM paper_quotas"
                        " WHERE course_id=? AND student_id=? AND status="
                        "'deactivation_recorded'",
                        (c["course_id"], s["student_id"])).fetchone()["s"])
                    s_released = int(conn.execute(
                        "SELECT COALESCE(SUM(released_sheets),0) AS s FROM paper_quotas"
                        " WHERE course_id=? AND student_id=? AND status='closed'",
                        (c["course_id"], s["student_id"])).fetchone()["s"])
                    students.append({
                        "course_id": c["course_id"],
                        "student_id": s["student_id"],
                        "student_name": s["name"],
                        "cap_sheets": sb["cap_sheets"],
                        "settled_used": sb["reported_settled_used"],
                        "closed_consumed_sheets": sb["closed_consumed_sheets"],
                        "held_by_site_sheets": s_held,
                        "pending_settlement_sheets": s_pending,
                        "released_sheets": s_released,
                        "open_quota_sheets": sb["open_quota_sheets"],
                        "issuable_sheets": sb["available_to_issue"],
                    })
                courses.append({
                    "course_id": c["course_id"],
                    "course_name": c["name"],
                    "total_sheets": cb["total_sheets"],
                    "settled_used": cb["reported_settled_used"],
                    "closed_consumed_sheets": cb["closed_consumed_sheets"],
                    "held_by_site_sheets": held,
                    "pending_settlement_sheets": pending,
                    "released_sheets": released,
                    "open_quota_sheets": cb["open_quota_sheets"],
                    "issuable_sheets": cb["available_to_issue"],
                    "students": students,
                })
            return {"courses": courses}
        finally:
            conn.close()

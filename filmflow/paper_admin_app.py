"""相纸额度管理台（学校控制台）HTTP 后端。

独立进程、独立 SQLite 库（``paper_admin.db``），是课程总盘/学生个人上限/
额度发放与结算释放的权威端；两个暗房现场台（``paper_field_app``）从这里
拉取额度、分批上报作业实绩与停用记录。

用法:
    python -m filmflow.paper_admin_app --db runtime/paper_demo/paper_admin.db \
        --host 127.0.0.1 --port 8130
"""
from __future__ import annotations

import argparse
from typing import Any, Optional

from .httpkit import FaultBoard, HttpError, Request, Router, make_server
from .paper_store import PaperAdminStore, PaperError
from .storage import now_ts


def _raise(err: PaperError) -> None:
    raise HttpError(err.status, err.code, err.message, err.extra)


def build_router(store: PaperAdminStore, faults: Optional[FaultBoard] = None) -> Router:
    router = Router()
    faults = faults or FaultBoard()

    @router.get("/api/paper/health")
    def health(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "service": "paper-admin", "db": store.path,
                     "time": now_ts()}

    @router.post("/api/paper/sim/faults")
    def add_fault(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "rule": faults.add(req.body or {})}

    @router.get("/api/paper/sim/faults")
    def list_faults(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "rules": faults.list()}

    @router.delete("/api/paper/sim/faults/{rule_id}")
    def clear_fault(req: Request, rule_id: str) -> tuple[int, dict]:
        faults.clear(rule_id)
        return 200, {"ok": True}

    # -- 课程与学生上限（管理台登记） -----------------------------------------
    @router.post("/api/paper/courses")
    def register_course(req: Request) -> tuple[int, dict]:
        try:
            result, is_replay = store.register_course(req.body or {})
        except PaperError as err:
            _raise(err)
        return 200, {"ok": True, "replayed": is_replay, **result}

    @router.get("/api/paper/courses")
    def list_courses(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "courses": store.list_courses()}

    @router.get("/api/paper/courses/{course_id}")
    def get_course(req: Request, course_id: str) -> tuple[int, dict]:
        course = store.get_course(course_id)
        if course is None:
            raise HttpError(404, "course_not_found", f"课程不存在: {course_id}")
        return 200, {"ok": True, "course": course}

    @router.post("/api/paper/students")
    def register_student(req: Request) -> tuple[int, dict]:
        try:
            result, is_replay = store.register_student(req.body or {})
        except PaperError as err:
            _raise(err)
        return 200, {"ok": True, "replayed": is_replay, **result}

    @router.get("/api/paper/students")
    def list_students(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True,
                     "students": store.list_students(course_id=req.q("course_id"))}

    # -- 额度发放 -------------------------------------------------------------
    @router.post("/api/paper/quotas")
    def issue_quota(req: Request) -> tuple[int, dict]:
        try:
            result, is_replay = store.issue_quota(req.body or {})
        except PaperError as err:
            _raise(err)
        return 200, {"ok": True, "replayed": is_replay, **result}

    @router.get("/api/paper/quotas")
    def list_quotas(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "quotas": store.list_quotas(
            course_id=req.q("course_id"), student_id=req.q("student_id"),
            site_id=req.q("site_id"), status=req.q("status"))}

    @router.get("/api/paper/quotas/{quota_id}")
    def get_quota(req: Request, quota_id: str) -> tuple[int, dict]:
        quota = store.get_quota(quota_id)
        if quota is None:
            raise HttpError(404, "quota_not_found", f"额度不存在: {quota_id}")
        return 200, {"ok": True, "quota": quota}

    @router.post("/api/paper/admin/quotas/{quota_id}/deactivate")
    def deactivate_quota(req: Request, quota_id: str) -> tuple[int, dict]:
        try:
            result, is_replay = store.request_deactivation(quota_id, req.body or {})
        except PaperError as err:
            _raise(err)
        return 200, {"ok": True, "replayed": is_replay, **result}

    # -- 现场台拉取额度（只读快照 + 停用令标志） ------------------------------
    @router.get("/api/paper/field/quotas")
    def field_quotas(req: Request) -> tuple[int, dict]:
        site_id = req.q("site_id")
        if not site_id:
            raise HttpError(400, "bad_request", "必须指定 site_id")
        return 200, {"ok": True, "site_id": site_id,
                     "quotas": store.field_quotas(site_id)}

    # -- 现场分批上报：作业实绩 + 额度停用记录 --------------------------------
    @router.post("/api/paper/sync/batches")
    def sync_batch(req: Request) -> tuple[int, dict]:
        body = req.body or {}
        if not body.get("op_id"):
            raise HttpError(400, "op_id_required", "批次上报必须携带幂等号 op_id")
        try:
            result, is_replay = store.ingest_batch(body)
        except PaperError as err:
            _raise(err)
        return 200, {"ok": True, "replayed": is_replay, **result}

    @router.get("/api/paper/sync/batches")
    def list_batches(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "batches": store.list_batch_audit()}

    # -- 结算明细与总览 -------------------------------------------------------
    @router.get("/api/paper/settlements")
    def settlements(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "settlements": store.settlement_rows(
            quota_id=req.q("quota_id"), job_id=req.q("job_id"),
            course_id=req.q("course_id"), student_id=req.q("student_id"))}

    @router.get("/api/paper/admin/overview")
    def overview(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, **store.overview(
            course_id=req.q("course_id"), student_id=req.q("student_id"))}

    return router


def create_server(db_path: str, host: str = "127.0.0.1", port: int = 8130,
                  faults: Optional[FaultBoard] = None) -> Any:
    faults = faults or FaultBoard()
    store = PaperAdminStore(db_path)
    router = build_router(store, faults=faults)
    server = make_server(router, host, port, faults)
    server.store = store  # type: ignore[attr-defined]
    return server


def main(argv: Optional[list[str]] = None) -> None:
    parser = argparse.ArgumentParser(description="摄影学校相纸额度管理台")
    parser.add_argument("--db", required=True, help="管理台独立 SQLite 库路径")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8130)
    args = parser.parse_args(argv)
    server = create_server(args.db, args.host, args.port)
    print(f"[paper-admin] 相纸额度管理台启动: http://{args.host}:{args.port} "
          f"db={args.db}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()

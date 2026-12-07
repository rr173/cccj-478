"""相纸现场台（暗房放大台）HTTP 后端。

每个暗房一台独立进程、独立 SQLite 库、固定 ``--site-id``（D1/D2）。
额度拉取由本进程服务端调用管理台 ``GET /api/paper/field/quotas`` 并在一个
本地事务内 upsert + 执行停用闸门；拉取之后的开办/预留/办结/取消/查询全部
只读写本地库，管理台断网或重启都不影响现场作业，进程重启后状态延续。

用法:
    python -m filmflow.paper_field_app --db runtime/paper_demo/field_d1.db \
        --site-id D1 --site-name 文华暗房 --host 127.0.0.1 --port 8131 \
        --admin http://127.0.0.1:8130
"""
from __future__ import annotations

import argparse
from typing import Any, Optional

from .httpkit import (FaultBoard, HttpError, Request, Router, make_server,
                      request_json, TransportError)
from .domain import parse_ts
from .paper_field import PaperFieldStore
from .paper_store import PaperError
from .storage import now_ts


def _raise(err: PaperError) -> None:
    raise HttpError(err.status, err.code, err.message, err.extra)


def build_router(store: PaperFieldStore, admin_url: Optional[str] = None,
                 faults: Optional[FaultBoard] = None) -> Router:
    router = Router()
    faults = faults or FaultBoard()

    @router.get("/api/paper/health")
    def health(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "service": "paper-field", "site_id": store.site_id,
                     "site_name": store.site_name, "db": store.path,
                     "admin_url": admin_url, "time": now_ts()}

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

    # -- 从管理台领取额度（持久化；重复拉取不增加张数）+ 执行停用闸门 ----------
    @router.post("/api/paper/quotas/pull")
    def pull_quotas(req: Request) -> tuple[int, dict]:
        if not admin_url:
            raise HttpError(500, "admin_not_configured",
                            "未配置管理台地址 --admin，无法拉取额度")
        body = req.body or {}
        url = admin_url.rstrip("/") + "/api/paper/field/quotas?site_id=" + store.site_id
        try:
            status, data = request_json("GET", url, timeout=10.0)
        except TransportError as exc:
            raise HttpError(409, "admin_unreachable",
                            f"管理台暂时不可达，本次拉取未改变本地额度: {exc}",
                            {"admin_url": admin_url}) from exc
        if status != 200 or not isinstance(data, dict) or not data.get("ok"):
            raise HttpError(502, "admin_bad_response",
                            f"管理台额度接口返回异常 HTTP {status}: "
                            f"{str(data)[:300]}")
        at = parse_ts(body.get("at"))
        try:
            result = store.pull_quotas(data.get("quotas") or [], at=at)
        except PaperError as err:
            _raise(err)
        return 200, {"ok": True, "message": "额度已拉取并持久化；重复拉取按额度号幂等合并",
                      **result}

    @router.get("/api/paper/quotas")
    def list_quotas(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "site_id": store.site_id,
                     "quotas": store.list_quotas()}

    @router.get("/api/paper/quotas/{quota_id}")
    def quota_detail(req: Request, quota_id: str) -> tuple[int, dict]:
        quota = store.get_quota(quota_id)
        if quota is None:
            raise HttpError(404, "quota_not_found",
                            f"本台尚未持有额度 {quota_id}（请先从管理台拉取）")
        return 200, {"ok": True, "quota": quota}

    @router.get("/api/paper/deactivations")
    def list_deactivations(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "deactivations": store.list_deactivations()}

    # -- 放大作业：开办预留 / 办结登记实际 / 取消 ------------------------------
    @router.post("/api/paper/jobs")
    def create_job(req: Request) -> tuple[int, dict]:
        try:
            result, is_replay = store.create_job(req.body or {})
        except PaperError as err:
            _raise(err)
        return 200, {"ok": True, "replayed": is_replay, **result}

    @router.get("/api/paper/jobs")
    def list_jobs(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, "jobs": store.list_jobs(status=req.q("status"))}

    @router.get("/api/paper/jobs/{job_id}")
    def job_detail(req: Request, job_id: str) -> tuple[int, dict]:
        job = store.get_job(job_id)
        if job is None:
            raise HttpError(404, "job_not_found", f"作业不存在: {job_id}")
        return 200, {"ok": True, "job": job}

    @router.post("/api/paper/jobs/{job_id}/complete")
    def complete_job(req: Request, job_id: str) -> tuple[int, dict]:
        try:
            result, is_replay = store.complete_job(job_id, req.body or {})
        except PaperError as err:
            _raise(err)
        return 200, {"ok": True, "replayed": is_replay, **result}

    @router.post("/api/paper/jobs/{job_id}/cancel")
    def cancel_job(req: Request, job_id: str) -> tuple[int, dict]:
        try:
            result, is_replay = store.cancel_job(job_id, req.body or {})
        except PaperError as err:
            _raise(err)
        return 200, {"ok": True, "replayed": is_replay, **result}

    # -- 供管理台分批接收的全量导出 ------------------------------------------
    @router.get("/api/paper/export/bundle")
    def export_bundle(req: Request) -> tuple[int, dict]:
        return 200, {"ok": True, **store.export_bundle()}

    return router


def create_server(db_path: str, site_id: str, site_name: str = "",
                  admin_url: Optional[str] = None, host: str = "127.0.0.1",
                  port: int = 8131, faults: Optional[FaultBoard] = None) -> Any:
    faults = faults or FaultBoard()
    store = PaperFieldStore(db_path, site_id, site_name)
    router = build_router(store, admin_url=admin_url, faults=faults)
    server = make_server(router, host, port, faults)
    server.store = store  # type: ignore[attr-defined]
    return server


def main(argv: Optional[list[str]] = None) -> None:
    parser = argparse.ArgumentParser(description="摄影学校相纸现场台（暗房放大台）")
    parser.add_argument("--db", required=True, help="本现场台独立 SQLite 库路径")
    parser.add_argument("--site-id", required=True, help="暗房站点编号，如 D1")
    parser.add_argument("--site-name", default="", help="暗房名称（仅展示）")
    parser.add_argument("--admin", default=None, help="相纸管理台 URL，如 http://127.0.0.1:8130")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8131)
    args = parser.parse_args(argv)
    server = create_server(args.db, args.site_id, args.site_name, args.admin,
                           args.host, args.port)
    print(f"[paper-field:{args.site_id}] 相纸现场台启动: http://{args.host}:{args.port} "
          f"db={args.db} admin={args.admin}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()

"""相纸领用与作业结算 HTTP/领域集成测试。

线程内启动真实 HTTP 服务（管理台 + 一个或两个现场台，各自临时 SQLite 库），
覆盖：课程/个人双控发放、现场拉取幂等与重启延续、多额度预留与并发竞争、
办结退回/取消释放、停用闸门、停用先到+末笔实绩迟到的释放条件、批次幂等/
同号异内容拒绝、回执丢失重放、释放后再发放、并发发放不超发。
"""
import os
import shutil
import sys
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from filmflow.httpkit import FaultBoard, request_json, TransportError  # noqa: E402
from filmflow.paper_admin_app import create_server as create_admin  # noqa: E402
from filmflow.paper_field_app import create_server as create_field  # noqa: E402
from filmflow.paper_store import PaperAdminStore, PaperError  # noqa: E402
from filmflow.paper_field import PaperFieldStore  # noqa: E402


class ThreadServer:
    def __init__(self, server):
        self.server = server
        self.thread = threading.Thread(target=server.serve_forever, daemon=True)
        self.thread.start()

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.server.server_address[1]}"

    def stop(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)


def post(url, path, body, timeout=8.0):
    return request_json("POST", url.rstrip("/") + path, body=body, timeout=timeout)


def get(url, path, timeout=8.0):
    return request_json("GET", url.rstrip("/") + path, timeout=timeout)


def must_post(tc, url, path, body, expected=200):
    st, data = post(url, path, body)
    assert st == expected, f"POST {path} 期望 {expected} 实得 {st}: {data}"
    return data


class PaperStoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="paper-test-")
        self.admin = PaperAdminStore(os.path.join(self.tmp, "admin.db"))
        self.d1 = PaperFieldStore(os.path.join(self.tmp, "d1.db"), "D1", "文华")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _setup_course(self, total=100, cap_s1=60, cap_s2=40):
        self.admin.register_course({"op_id": "C1", "course_id": "C",
                                    "name": "课", "total_sheets": total})
        self.admin.register_student({"op_id": "S1R", "course_id": "C",
                                      "student_id": "S1", "name": "林",
                                      "cap_sheets": cap_s1})
        self.admin.register_student({"op_id": "S2R", "course_id": "C",
                                      "student_id": "S2", "name": "陈",
                                      "cap_sheets": cap_s2})

    def test_issue_respects_course_and_student_caps(self):
        self._setup_course(total=10, cap_s1=6)
        r, _ = self.admin.issue_quota({"op_id": "Q1", "quota_id": "Q1",
                                        "course_id": "C", "student_id": "S1",
                                        "site_id": "D1", "sheets": 6})
        self.assertEqual(r["student_balance"]["available_to_issue"], 0)
        self.assertEqual(r["course_balance"]["available_to_issue"], 4)
        # 个人上限已满
        with self.assertRaises(PaperError) as cm:
            self.admin.issue_quota({"op_id": "Q2", "quota_id": "Q2",
                                     "course_id": "C", "student_id": "S1",
                                     "site_id": "D1", "sheets": 1})
        self.assertEqual(cm.exception.code, "student_cap_exceeded")
        # 课程总量剩余 4，申请 5 → 课程超发
        with self.assertRaises(PaperError) as cm2:
            self.admin.issue_quota({"op_id": "Q3", "quota_id": "Q3",
                                     "course_id": "C", "student_id": "S2",
                                     "site_id": "D2", "sheets": 5})
        self.assertEqual(cm2.exception.code, "course_quota_exceeded")
        # 同号重放不新增
        r2, replay = self.admin.issue_quota({"op_id": "Q1", "quota_id": "Q1",
                                              "course_id": "C", "student_id": "S1",
                                              "site_id": "D1", "sheets": 6})
        self.assertTrue(replay)
        self.assertEqual(len(self.admin.list_quotas()), 1)
        # 同号异内容拒绝
        with self.assertRaises(PaperError) as cm3:
            self.admin.issue_quota({"op_id": "Q1", "quota_id": "Q1",
                                     "course_id": "C", "student_id": "S1",
                                     "site_id": "D1", "sheets": 5})
        self.assertEqual(cm3.exception.code, "idempotency_conflict")

    def test_late_actual_gate_release_and_reissue_at_store_level(self):
        self._setup_course(total=30, cap_s1=30)
        self.admin.issue_quota({"op_id": "Q1I", "quota_id": "Q1", "course_id": "C",
                                 "student_id": "S1", "site_id": "D1", "sheets": 30})
        remote = self.admin.field_quotas("D1")
        self.d1.pull_quotas(remote, at=1)
        # 两笔作业共用 Q1：J1 预留 12 实 10；J2 预留 10 实 9（末笔迟到）
        self.d1.create_job({"op_id": "J1C", "job_id": "J1", "course_id": "C",
                             "student_id": "S1",
                             "allocations": [{"quota_id": "Q1", "sheets": 12}], "at": 10})
        self.d1.complete_job("J1", {"op_id": "J1D",
                                      "actual_allocations": [{"quota_id": "Q1", "actual": 10}]})
        self.d1.create_job({"op_id": "J2C", "job_id": "J2", "course_id": "C",
                             "student_id": "S1",
                             "allocations": [{"quota_id": "Q1", "sheets": 10}], "at": 11})
        # 停用令被 J2 挡住
        self.admin.request_deactivation("Q1", {"op_id": "DCMD"})
        pr = self.d1.pull_quotas(self.admin.field_quotas("D1"), at=12)
        self.assertFalse(pr["deactivations"][0]["applied"])
        # J2 本地办结但不上报，再次拉取停用成功
        self.d1.complete_job("J2", {"op_id": "J2D",
                                     "actual_allocations": [{"quota_id": "Q1", "actual": 9}]})
        pa = self.d1.pull_quotas(self.admin.field_quotas("D1"), at=13)
        self.assertTrue(pa["deactivations"][0]["applied"])
        bundle = self.d1.export_bundle()
        deact = next(d for d in bundle["deactivations"] if d["quota_id"] == "Q1")
        # B1：停用记录 + J1，缺 J2
        r1, _ = self.admin.ingest_batch({"op_id": "B1", "site_id": "D1",
                                           "jobs": [j for j in bundle["jobs"]
                                                    if j["job_id"] == "J1"],
                                           "deactivations": [deact]})
        self.assertEqual(r1["pending_quotas"][0]["missing_jobs"], ["J2"])
        q = self.admin.get_quota("Q1")
        self.assertEqual(q["status"], "deactivation_recorded")
        self.assertEqual(q["released_sheets"], 0)
        # B2：J2 迟到 → 关闭释放 11（30-19）
        r2, _ = self.admin.ingest_batch({"op_id": "B2", "site_id": "D1",
                                          "jobs": [j for j in bundle["jobs"]
                                                   if j["job_id"] == "J2"],
                                          "deactivations": []})
        self.assertEqual(r2["closed_quotas"][0]["released_sheets"], 11)
        q = self.admin.get_quota("Q1")
        self.assertEqual(q["status"], "closed")
        self.assertEqual(q["used_total"], 19)
        # 释放后可再发放 11
        r3, _ = self.admin.issue_quota({"op_id": "Q2I", "quota_id": "Q2",
                                         "course_id": "C", "student_id": "S1",
                                         "site_id": "D1", "sheets": 11})
        self.assertEqual(r3["course_balance"]["available_to_issue"], 0)
        self.assertEqual(r3["student_balance"]["available_to_issue"], 0)
        # 重复批次不重复释放
        dup, _ = self.admin.ingest_batch({"op_id": "B2DUP", "site_id": "D1",
                                           "jobs": [j for j in bundle["jobs"]
                                                    if j["job_id"] == "J2"],
                                           "deactivations": []})
        self.assertEqual(dup["duplicate_jobs"], 1)
        self.assertEqual(dup["closed_quotas"], [])
        self.assertEqual(self.admin.get_quota("Q1")["release"]["sheets"], 11)


class PaperHttpTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="paper-http-")
        self.faults = FaultBoard()
        self.admin_srv = ThreadServer(create_admin(
            os.path.join(self.tmp, "admin.db"), port=0, faults=self.faults))
        self.d1_srv = ThreadServer(create_field(
            os.path.join(self.tmp, "d1.db"), "D1", "文华暗房",
            admin_url=self.admin_srv.url, port=0, faults=self.faults))
        self.admin = self.admin_srv.url
        self.d1 = self.d1_srv.url
        must_post(self, self.admin, "/api/paper/courses",
                  {"op_id": "C", "course_id": "C", "name": "课", "total_sheets": 20})
        must_post(self, self.admin, "/api/paper/students",
                  {"op_id": "S", "course_id": "C", "student_id": "S1",
                   "name": "林", "cap_sheets": 20})

    def tearDown(self):
        self.d1_srv.stop()
        self.admin_srv.stop()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _issue_pull(self, qid="Q1", sheets=10, site="D1", stu="S1"):
        must_post(self, self.admin, "/api/paper/quotas",
                  {"op_id": f"ISS-{qid}", "quota_id": qid, "course_id": "C",
                   "student_id": stu, "site_id": site, "sheets": sheets})
        st, data = post(self.d1, "/api/paper/quotas/pull", {"at": 100})
        assert st == 200, data
        return data

    def test_http_pull_idempotent_and_job_lifecycle(self):
        pull = self._issue_pull("Q1", 10)
        self.assertEqual(pull["quota_count"], 1)
        # 再拉一次不增量
        st, p2 = post(self.d1, "/api/paper/quotas/pull", {})
        self.assertEqual(st, 200)
        self.assertEqual(p2["quota_count"], 1)
        q = get(self.d1, "/api/paper/quotas/Q1")[1]["quota"]
        self.assertEqual((q["sheets"], q["available_sheets"]), (10, 10))

        # 跨额度自动分配：再发一笔 Q2=4，开办 12 张（Q1 10 + Q2 2 自动？
        # 显式指定以确定拆分）
        must_post(self, self.admin, "/api/paper/quotas",
                  {"op_id": "ISS-Q2", "quota_id": "Q2", "course_id": "C",
                   "student_id": "S1", "site_id": "D1", "sheets": 4})
        post(self.d1, "/api/paper/quotas/pull", {})
        job = must_post(self, self.d1, "/api/paper/jobs", {
            "op_id": "J1", "job_id": "J1", "course_id": "C", "student_id": "S1",
            "allocations": [{"quota_id": "Q1", "sheets": 6},
                            {"quota_id": "Q2", "sheets": 4}]})["job"]
        self.assertEqual(job["estimated_sheets"], 10)
        q1 = get(self.d1, "/api/paper/quotas/Q1")[1]["quota"]
        q2 = get(self.d1, "/api/paper/quotas/Q2")[1]["quota"]
        self.assertEqual((q1["reserved_sheets"], q1["available_sheets"]), (6, 4))
        self.assertEqual((q2["reserved_sheets"], q2["available_sheets"]), (4, 0))
        # 同号同内容重送
        replay = must_post(self, self.d1, "/api/paper/jobs", {
            "op_id": "J1", "job_id": "J1", "course_id": "C", "student_id": "S1",
            "allocations": [{"quota_id": "Q1", "sheets": 6},
                            {"quota_id": "Q2", "sheets": 4}]})
        self.assertTrue(replay["replayed"])
        # 同号异内容
        st, data = post(self.d1, "/api/paper/jobs", {
            "op_id": "J1", "job_id": "J1", "course_id": "C", "student_id": "S1",
            "allocations": [{"quota_id": "Q1", "sheets": 7},
                            {"quota_id": "Q2", "sheets": 4}]})
        self.assertEqual(st, 409)
        self.assertEqual(data["error"]["code"], "idempotency_conflict")
        # 办结：Q1 实 5（退1），Q2 实 4（满）
        done = must_post(self, self.d1, "/api/paper/jobs/J1/complete", {
            "op_id": "D1", "actual_allocations": [
                {"quota_id": "Q1", "actual": 5},
                {"quota_id": "Q2", "actual": 4}], "waste_sheets": 1})
        self.assertEqual(done["job"]["actual_total"], 9)
        q1 = get(self.d1, "/api/paper/quotas/Q1")[1]["quota"]
        q2 = get(self.d1, "/api/paper/quotas/Q2")[1]["quota"]
        self.assertEqual((q1["used_sheets"], q1["available_sheets"]), (5, 5))
        self.assertEqual((q2["used_sheets"], q2["available_sheets"]), (4, 0))
        # 重复办结被状态机拒绝（用新 op）
        st, data = post(self.d1, "/api/paper/jobs/J1/complete",
                        {"op_id": "D1B", "actual_allocations": [
                            {"quota_id": "Q1", "actual": 5},
                            {"quota_id": "Q2", "actual": 4}]})
        self.assertEqual(st, 409)
        self.assertEqual(data["error"]["code"], "invalid_job_state")

    def test_concurrent_job_race_exactly_available_wins(self):
        self._issue_pull("Q1", 3)

        def create(i):
            return request_json("POST", self.d1 + "/api/paper/jobs", body={
                "op_id": f"OP-{i}", "job_id": f"J{i}", "course_id": "C",
                "student_id": "S1",
                "allocations": [{"quota_id": "Q1", "sheets": 1}]}, timeout=15)

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(create, range(8)))
        wins = [i for i, (st, _) in enumerate(results) if st == 200]
        rejects = [(st, d["error"]["code"]) for st, d in results if st != 200]
        self.assertEqual(len(wins), 3, results)
        self.assertTrue(all(code == "insufficient_available" for _, code in rejects))
        q = get(self.d1, "/api/paper/quotas/Q1")[1]["quota"]
        self.assertEqual(q["reserved_sheets"], 3)
        self.assertEqual(q["available_sheets"], 0)

    def test_concurrent_issuance_never_overbooks_course(self):
        # 课程总 20、S1 上限 20；已有 Q1=3（本测试类 setUp 已建课程/学生，
        # 这里直接并发发放 10 笔各 2 张 → 课程剩 20，恰好 10 笔全成；
        # 再并发 5 笔各 1 张 → 0 张余额，全拒）
        def issue(i):
            return request_json("POST", self.admin + "/api/paper/quotas", body={
                "op_id": f"IO-{i}", "quota_id": f"Q{i}", "course_id": "C",
                "student_id": "S1", "site_id": "D1", "sheets": 2}, timeout=15)

        with ThreadPoolExecutor(max_workers=10) as pool:
            r1 = list(pool.map(issue, range(10)))
        self.assertEqual(sum(1 for st, _ in r1 if st == 200), 10, r1)
        ov = get(self.admin, "/api/paper/admin/overview?course_id=C")[1]["courses"][0]
        self.assertEqual(ov["issuable_sheets"], 0)

        def issue_more(i):
            return request_json("POST", self.admin + "/api/paper/quotas", body={
                "op_id": f"IM-{i}", "quota_id": f"QM{i}", "course_id": "C",
                "student_id": "S1", "site_id": "D1", "sheets": 1}, timeout=15)

        with ThreadPoolExecutor(max_workers=5) as pool:
            r2 = list(pool.map(issue_more, range(5)))
        self.assertTrue(all(st == 409 for st, _ in r2), r2)
        self.assertEqual(len(get(self.admin, "/api/paper/quotas")[1]["quotas"]), 10)

    def test_field_restart_keeps_state_and_idempotency(self):
        self._issue_pull("Q1", 7)
        must_post(self, self.d1, "/api/paper/jobs", {
            "op_id": "J1", "job_id": "J1", "course_id": "C", "student_id": "S1",
            "allocations": [{"quota_id": "Q1", "sheets": 4}]})
        # 模拟现场台进程重启：关闭 HTTP 服务，用同一 db/站点/管理台重新起
        self.d1_srv.stop()
        self.d1_srv = ThreadServer(create_field(
            os.path.join(self.tmp, "d1.db"), "D1", "文华暗房",
            admin_url=self.admin, port=0, faults=self.faults))
        self.d1 = self.d1_srv.url
        job = get(self.d1, "/api/paper/jobs/J1")[1]["job"]
        self.assertEqual(job["status"], "reserved")
        self.assertEqual(job["allocations"][0]["reserved_sheets"], 4)
        q = get(self.d1, "/api/paper/quotas/Q1")[1]["quota"]
        self.assertEqual((q["sheets"], q["reserved_sheets"], q["available_sheets"]),
                         (7, 4, 3))
        # 重启后同 op 重送仍返回原结果
        replay = must_post(self, self.d1, "/api/paper/jobs", {
            "op_id": "J1", "job_id": "J1", "course_id": "C", "student_id": "S1",
            "allocations": [{"quota_id": "Q1", "sheets": 4}]})
        self.assertTrue(replay["replayed"])
        # 重启后可继续办结
        done = must_post(self, self.d1, "/api/paper/jobs/J1/complete", {
            "op_id": "D1", "actual_allocations": [{"quota_id": "Q1", "actual": 3}]})
        self.assertEqual(done["job"]["status"], "completed")

    def test_deactivation_gate_late_actual_receipt_loss_and_reissue_http(self):
        self._issue_pull("Q1", 20)
        # 两单：J1 先办结上报（预留 8 实 6）；J2 预留 8 后一直挂着（实 7，末笔迟到）
        must_post(self, self.d1, "/api/paper/jobs", {
            "op_id": "J1C", "job_id": "J1", "course_id": "C", "student_id": "S1",
            "allocations": [{"quota_id": "Q1", "sheets": 8}]})
        must_post(self, self.d1, "/api/paper/jobs/J1/complete", {
            "op_id": "J1D", "actual_allocations": [{"quota_id": "Q1", "actual": 6}]})
        must_post(self, self.d1, "/api/paper/jobs", {
            "op_id": "J2C", "job_id": "J2", "course_id": "C", "student_id": "S1",
            "allocations": [{"quota_id": "Q1", "sheets": 8}]})
        # 管理台停用令 → 现场拉取被 J2 挡住
        must_post(self, self.admin, "/api/paper/admin/quotas/Q1/deactivate",
                  {"op_id": "DC"})
        pr = must_post(self, self.d1, "/api/paper/quotas/pull", {})
        da = next(d for d in pr["deactivations"] if d["quota_id"] == "Q1")
        self.assertFalse(da["applied"])
        self.assertEqual(da["open_jobs"][0]["job_id"], "J2")
        # J2 办结（末笔实绩迟到），再次拉取停用生效
        must_post(self, self.d1, "/api/paper/jobs/J2/complete", {
            "op_id": "J2D", "actual_allocations": [{"quota_id": "Q1", "actual": 7}]})
        pr2 = must_post(self, self.d1, "/api/paper/quotas/pull", {})
        da2 = next(d for d in pr2["deactivations"] if d["quota_id"] == "Q1")
        self.assertTrue(da2["applied"])
        bundle = get(self.d1, "/api/paper/export/bundle")[1]
        deact = next(d for d in bundle["deactivations"] if d["quota_id"] == "Q1")
        j1 = next(j for j in bundle["jobs"] if j["job_id"] == "J1")
        j2 = next(j for j in bundle["jobs"] if j["job_id"] == "J2")

        b1 = {"op_id": "B1", "site_id": "D1", "jobs": [j1],
              "deactivations": [deact]}
        # 回执丢失：共享故障板丢弃一次响应（业务已提交）
        self.faults.add({"id": "drop1", "method": "POST",
                          "path": "/api/paper/sync/batches",
                          "mode": "drop_response", "once": True})
        with self.assertRaises(TransportError):
            request_json("POST", self.admin + "/api/paper/sync/batches", body=b1, timeout=8)
        # 同批同号重送 → replay，且闸门仍因缺 J2 不释放
        r1 = must_post(self, self.admin, "/api/paper/sync/batches", b1)
        self.assertTrue(r1["replayed"])
        q = get(self.admin, "/api/paper/quotas/Q1")[1]["quota"]
        self.assertEqual(q["status"], "deactivation_recorded")
        self.assertEqual(q["gate"]["missing_jobs"], ["J2"])
        self.assertEqual(q["released_sheets"], 0)
        # 同号改内容（批次 op）拒绝
        st, data = post(self.admin, "/api/paper/sync/batches", {**b1, "at": 999})
        self.assertEqual(st, 409)
        self.assertEqual(data["error"]["code"], "idempotency_conflict")
        # B2 末笔到齐 → 关闭：used=6+7=13，释放 20-13=7
        r2 = must_post(self, self.admin, "/api/paper/sync/batches",
                       {"op_id": "B2", "site_id": "D1", "jobs": [j2],
                        "deactivations": []})
        self.assertEqual(r2["closed_quotas"][0]["released_sheets"], 7)
        q = get(self.admin, "/api/paper/quotas/Q1")[1]["quota"]
        self.assertEqual(q["status"], "closed")
        self.assertEqual(q["used_total"], 13)
        # 新批次重复 J2 不重复结算/释放；同号作业异内容拒绝
        dup = must_post(self, self.admin, "/api/paper/sync/batches",
                        {"op_id": "B2DUP", "site_id": "D1", "jobs": [j2],
                         "deactivations": []})
        self.assertEqual(dup["duplicate_jobs"], 1)
        bad = dict(j2)
        bad["allocations"] = [dict(j2["allocations"][0], actual_sheets=6)]
        bad["actual_total"] = 6
        st, data = post(self.admin, "/api/paper/sync/batches",
                        {"op_id": "BCONF", "site_id": "D1", "jobs": [bad],
                         "deactivations": []})
        self.assertEqual(st, 409)
        self.assertEqual(data["error"]["code"], "job_report_conflict")
        q = get(self.admin, "/api/paper/quotas/Q1")[1]["quota"]
        self.assertEqual(q["released_sheets"], 7)
        # 释放后再发放 7 成功，课程/个人盘恰好占满
        r3 = must_post(self, self.admin, "/api/paper/quotas",
                       {"op_id": "Q2I", "quota_id": "Q2", "course_id": "C",
                        "student_id": "S1", "site_id": "D1", "sheets": 7})
        self.assertEqual(r3["student_balance"]["available_to_issue"], 0)
        self.assertEqual(r3["course_balance"]["available_to_issue"], 0)
        ov = get(self.admin, "/api/paper/admin/overview?course_id=C&student_id=S1")[1]
        s = ov["courses"][0]["students"][0]
        self.assertEqual(s["issuable_sheets"], 0)
        self.assertEqual(s["closed_consumed_sheets"], 13)
        self.assertEqual(s["released_sheets"], 7)


class PaperRaceTests(unittest.TestCase):
    """作业取消 与 额度停用 并发竞争：每种交错都必须收敛到某个完整先后顺序。"""

    def test_cancel_vs_deactivation_total_order(self):
        rounds = 12
        for r in range(rounds):
            tmp = tempfile.mkdtemp(prefix="paper-race-")
            try:
                store = PaperFieldStore(os.path.join(tmp, "d.db"), "D1")
                qid, jid = f"Q{r}", f"J{r}"
                remote = {"quota_id": qid, "course_id": "C", "student_id": "S1",
                          "site_id": "D1", "sheets": 1, "admin_status": "issued",
                          "deactivate_requested": False}
                store.pull_quotas([remote], at=1)
                store.create_job({"op_id": f"C{r}", "job_id": jid, "course_id": "C",
                                   "student_id": "S1",
                                   "allocations": [{"quota_id": qid, "sheets": 1}], "at": 2})
                deact_remote = dict(remote, admin_status="deactivation_requested",
                                    deactivate_requested=True)
                barrier = threading.Barrier(2)

                def cancel():
                    barrier.wait()
                    return store.cancel_job(jid, {"op_id": f"CN{r}", "at": 3})

                def deactivate_pull():
                    barrier.wait()
                    return store.pull_quotas([deact_remote], at=3)

                with ThreadPoolExecutor(max_workers=2) as pool:
                    f_cancel = pool.submit(cancel)
                    f_pull = pool.submit(deactivate_pull)
                    cancel_res = f_cancel.result(timeout=15)
                    pull_res = f_pull.result(timeout=15)

                da = next(d for d in pull_res["deactivations"] if d["quota_id"] == qid)
                # 两种合法顺序之一：
                #  A) 取消先提交 → 拉取闸门看到无预留 → 当场停用成功；
                #  B) 拉取闸门先跑 → 看到 J 仍预留 → blocked，取消随后成功。
                if da["applied"]:
                    self.assertEqual(da["record_id"], f"DEACT-{qid}", f"round {r}")
                else:
                    self.assertEqual(da["reason"], "open_reservations", f"round {r}")
                    self.assertEqual([j["job_id"] for j in da["open_jobs"]], [jid],
                                     f"round {r}")
                self.assertEqual(cancel_res[0]["job"]["status"], "cancelled", f"round {r}")

                # 收敛：再拉一次停用令，必为已停用；作业取消释放后额度无预留。
                final_pull = store.pull_quotas([deact_remote], at=4)
                fda = next(d for d in final_pull["deactivations"] if d["quota_id"] == qid)
                self.assertTrue(fda["applied"], f"round {r}")
                q = store.get_quota(qid)
                self.assertEqual(q["deactivation_state"], "deactivated", f"round {r}")
                self.assertEqual(q["reserved_sheets"], 0, f"round {r}")
                self.assertEqual(q["available_sheets"], 1, f"round {r}")
                job = store.get_job(jid)
                self.assertEqual(job["status"], "cancelled", f"round {r}")
                # 停用后不能再预留
                with self.assertRaises(PaperError) as cm:
                    store.create_job({"op_id": f"AFTER{r}", "job_id": f"JA{r}",
                                       "course_id": "C", "student_id": "S1",
                                       "allocations": [{"quota_id": qid, "sheets": 1}]})
                self.assertEqual(cm.exception.code, "quota_deactivated", f"round {r}")
            finally:
                shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)

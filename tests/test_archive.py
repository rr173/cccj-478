"""底片档案借阅台 HTTP 集成测试。

线程内启动「现场台（证据来源）+ 档案借阅台」，覆盖：
收档证据门槛、换夹分区不变量与待领取单条件重检、预约锁/夹逃逸/占用互斥、
领取快照、取消、按原清单归还、幂等同号改内容拒绝、并发可串行化、重启持久化。
"""
import os
import shutil
import sys
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from filmflow.archive_app import create_server as create_archive_server  # noqa: E402
from filmflow.domain import DEMO_BASE_TS  # noqa: E402
from filmflow.field_app import build_router  # noqa: E402
from filmflow.httpkit import FaultBoard, make_server, request_json  # noqa: E402
from filmflow.archive_store import ArchiveStore  # noqa: E402

SECRET = "test-secret"
B = DEMO_BASE_TS


class ThreadServer:
    def __init__(self, router, faults=None):
        self.server = make_server(router, "127.0.0.1", 0, faults)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    @property
    def url(self):
        return f"http://127.0.0.1:{self.server.server_address[1]}"

    def stop(self):
        self.server.shutdown()
        self.server.server_close()


def post(url, path, body):
    return request_json("POST", url.rstrip("/") + path, body=body, timeout=8)


def get(url, path):
    return request_json("GET", url.rstrip("/") + path, timeout=8)


def ingest_roll_with_evidence(field_url, order_id, roll_id, recipe, removes):
    """在现场台摄入含配方的处理单，并登记每步 入槽→合格（或指定判定）取出。"""
    steps = []
    for i, step in enumerate(recipe):
        steps.append({
            "step_index": step["step_index"], "slot_type": step["slot_type"],
            "slot_id": f"SL-{roll_id}-{step['step_index']}",
            "soak_seconds": (step["min_seconds"] + step["max_seconds"]) // 2,
            "soak_min": step["min_seconds"], "soak_max": step["max_seconds"],
        })
    order = {
        "order_id": order_id, "plan_id": "PLAN-A", "tube_id": f"T-{roll_id}",
        "site_id": "D1", "visit_seq": 0, "roll_ids": [roll_id],
        "rolls": [{"roll_id": roll_id, "label": roll_id,
                   "deadline_at": B + 100000, "recipe": recipe}],
        "steps": steps, "site_slots": [], "route_summary": [],
    }
    st, data = post(field_url, "/api/orders/ingest", order)
    assert st == 200, data
    t0 = B + 100
    for step in recipe:
        idx = step["step_index"]
        enter_at = t0 + idx * 1000
        st, _ = post(field_url, "/api/events/enter",
                     {"order_id": order_id, "step_index": idx, "at": enter_at})
        assert st == 200
        verdict, soak = removes[idx]
        st, data = post(field_url, "/api/events/remove",
                        {"order_id": order_id, "step_index": idx, "at": enter_at + soak,
                         "rolls": [{"roll_id": roll_id, "at": enter_at + soak}]})
        assert st == 200
        assert data["verdict_counts"].get(verdict) == 1, data["verdict_counts"]


RECIPE_2STEP = [
    {"step_index": 0, "slot_type": "develop", "min_seconds": 100, "max_seconds": 200},
    {"step_index": 1, "slot_type": "fix", "min_seconds": 300, "max_seconds": 400},
]


class ArchiveHttpTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="ff-arc-")
        self.db = os.path.join(self.tmp, "archive.db")
        # 现场台
        self.faults = FaultBoard()
        from filmflow.storage import FieldStore
        self.field_store = FieldStore(os.path.join(self.tmp, "field.db"))
        self.field_store.configure_site("D1", "文华暗房", {})
        self.field = ThreadServer(build_router(self.field_store, SECRET, self.faults), self.faults)
        # 档案台
        self.server = create_archive_server(
            self.db, "127.0.0.1", 0,
            stations={"D1": self.field.url})
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.field.stop()
        shutil.rmtree(self.tmp, ignore_errors=True)

    # -- 收档 ---------------------------------------------------------------
    def test_intake_requires_qualified_evidence_for_every_step(self):
        # 现场台没有任何记录 → 拒绝收档（拿不到配方/合格证据）
        st, data = post(self.url, "/api/rolls/intake",
                        {"op_id": "OP-INT-0", "roll_id": "R01", "total_frames": 12,
                         "initial_folder_id": "F01", "at": B})
        self.assertEqual(st, 409)
        self.assertIn(data["error"]["code"],
                      ("qualified_evidence_missing", "recipe_missing"))

        # 补录证据：step0 合格、step1 晚取（超上界）→ 仍拒绝
        ingest_roll_with_evidence(
            self.field.url, "ORD-R01", "R01", RECIPE_2STEP,
            removes={0: ("within", 150), 1: ("late", 450)})
        st, data = post(self.url, "/api/rolls/intake",
                        {"op_id": "OP-INT-1", "roll_id": "R01", "total_frames": 12,
                         "initial_folder_id": "F01", "at": B})
        self.assertEqual(st, 409)
        self.assertEqual(data["error"]["missing_step_indices"], [1])

        # 重新在现场台无法改写实绩（事件不可重复）；改收另一卷两步全合格
        ingest_roll_with_evidence(
            self.field.url, "ORD-R02", "R02", RECIPE_2STEP,
            removes={0: ("within", 150), 1: ("within", 350)})
        st, data = post(self.url, "/api/rolls/intake",
                        {"op_id": "OP-INT-2", "roll_id": "R02", "total_frames": 8,
                         "initial_folder_id": "F02", "at": B})
        self.assertEqual(st, 200, data)
        self.assertEqual(data["folder"]["ranges"], [{"roll_id": "R02", "start_frame": 1, "end_frame": 8}])
        self.assertEqual(data["qualified_step_indices"], [0, 1])

        # 同卷只收一次；总帧数必须正整数
        st, data = post(self.url, "/api/rolls/intake",
                        {"op_id": "OP-INT-3", "roll_id": "R02", "total_frames": 8,
                         "initial_folder_id": "F09", "at": B})
        self.assertEqual(st, 409)
        self.assertEqual(data["error"]["code"], "roll_already_archived")
        # 未收档卷号 + 无现场证据：即使 total_frames 非法，也先被证据门槛拒绝
        st, data = post(self.url, "/api/rolls/intake",
                        {"op_id": "OP-INT-4", "roll_id": "R77", "total_frames": 0,
                         "initial_folder_id": "F77", "at": B})
        self.assertEqual(st, 409)
        self.assertIn(data["error"]["code"],
                      ("qualified_evidence_missing", "recipe_missing"))

    def test_intake_idempotent_replay_returns_original_without_field(self):
        ingest_roll_with_evidence(
            self.field.url, "ORD-R10", "R10", RECIPE_2STEP,
            removes={0: ("within", 150), 1: ("within", 350)})
        req = {"op_id": "OP-R10", "roll_id": "R10", "total_frames": 6,
               "initial_folder_id": "F10", "at": B}
        st, first = post(self.url, "/api/rolls/intake", req)
        self.assertEqual(st, 200)
        # 同号同内容重送：原结果
        st, replay = post(self.url, "/api/rolls/intake", dict(req))
        self.assertEqual(st, 200)
        self.assertTrue(replay["replayed"])
        self.assertEqual(replay["folder"]["folder_id"], "F10")
        # 同号改内容：拒绝
        bad = dict(req)
        bad["total_frames"] = 9
        st, data = post(self.url, "/api/rolls/intake", bad)
        self.assertEqual(st, 409)
        self.assertEqual(data["error"]["code"], "idempotency_conflict")

    def _intake_r02(self):
        ingest_roll_with_evidence(
            self.field.url, "ORD-R02", "R02", RECIPE_2STEP,
            removes={0: ("within", 150), 1: ("within", 350)})
        st, data = post(self.url, "/api/rolls/intake",
                        {"op_id": "OP-INT-R02", "roll_id": "R02", "total_frames": 8,
                         "initial_folder_id": "F02", "at": B})
        self.assertEqual(st, 200, data)

    # -- 预约 ---------------------------------------------------------------
    def test_loan_locks_covering_folders_and_escape_rule(self):
        self._intake_r02()
        # 申请帧 1-4，许可帧 1-4：F02 含帧 1-8，夹内 5-8 不在许可内 → 拒绝
        st, data = post(self.url, "/api/loans", {
            "op_id": "OP-L1", "loan_id": "L1",
            "requested": [{"roll_id": "R02", "start_frame": 1, "end_frame": 4}],
            "permitted": [{"roll_id": "R02", "start_frame": 1, "end_frame": 4}],
            "at": B})
        self.assertEqual(st, 409)
        self.assertEqual(data["error"]["code"], "folder_escape")

        # 许可覆盖整夹 → 接受并锁定 F02
        st, data = post(self.url, "/api/loans", {
            "op_id": "OP-L1", "loan_id": "L1",
            "requested": [{"roll_id": "R02", "start_frame": 1, "end_frame": 4}],
            "permitted": [{"roll_id": "R02", "start_frame": 1, "end_frame": 8}],
            "at": B})
        self.assertEqual(st, 200, data)
        self.assertEqual(data["loan"]["locked_folder_ids"], ["F02"])
        self.assertEqual(data["loan"]["status"], "pending")

        # 第二张单也要 F02 → 占用互斥
        st, data = post(self.url, "/api/loans", {
            "op_id": "OP-L2", "loan_id": "L2",
            "requested": [{"roll_id": "R02", "frames": [7]}],
            "permitted": [{"roll_id": "R02", "start_frame": 1, "end_frame": 8}],
            "at": B})
        self.assertEqual(st, 409)
        self.assertEqual(data["error"]["code"], "folder_busy")

        # 取消后释放，L2 可再约
        st, _ = post(self.url, "/api/loans/L1/cancel", {"op_id": "OP-C1", "at": B})
        self.assertEqual(st, 200)
        st, data = post(self.url, "/api/loans", {
            "op_id": "OP-L2B", "loan_id": "L2",
            "requested": [{"roll_id": "R02", "frames": [7]}],
            "permitted": [{"roll_id": "R02", "start_frame": 1, "end_frame": 8}],
            "at": B})
        self.assertEqual(st, 200, data)
        self.assertEqual(data["loan"]["locked_folder_ids"], ["F02"])

    def test_remount_partition_and_pending_recheck_then_pickup_new_folders(self):
        self._intake_r02()
        # 预约帧 1-4，许可 1-8
        st, data = post(self.url, "/api/loans", {
            "op_id": "OP-L1", "loan_id": "L1",
            "requested": [{"roll_id": "R02", "start_frame": 1, "end_frame": 4}],
            "permitted": [{"roll_id": "R02", "start_frame": 1, "end_frame": 8}],
            "at": B})
        self.assertEqual(st, 200, data)

        # 失败重装：分区不匹配（漏帧 8）→ 整批失败，原夹不变
        st, data = post(self.url, "/api/remounts", {
            "op_id": "OP-RM-BAD",
            "source_folder_ids": ["F02"],
            "new_folders": [
                {"folder_id": "F03", "strips": [{"roll_id": "R02", "start_frame": 1, "end_frame": 4}]},
                {"folder_id": "F04", "strips": [{"roll_id": "R02", "start_frame": 5, "end_frame": 7}]}],
            "at": B + 10})
        self.assertEqual(st, 409)
        self.assertEqual(data["error"]["code"], "partition_mismatch")
        st, data = get(self.url, "/api/folders/F02")
        self.assertEqual(data["folder"]["status"], "in_stock")

        # 失败重装：新布局使 L1 需领取的 F03 含许可外帧（许可只到 8 不会违规，
        # 改用更窄许可的另一张单演示）—— 先取消 L1，建 L3 许可仅 1-2 与 5-8 之外…
        # 直接构造：L1 许可 1-8，任何分区都满足；这里验证「同夹两单冲突」：
        # 再约一张覆盖帧 5-8 的单（F02 被 L1 占，会被拒），所以改为先验证退役号复用
        st, data = post(self.url, "/api/remounts", {
            "op_id": "OP-RM-REUSE",
            "source_folder_ids": ["F02"],
            "new_folders": [
                {"folder_id": "F02", "strips": [{"roll_id": "R02", "start_frame": 1, "end_frame": 8}]}],
            "at": B + 11})
        self.assertEqual(st, 409)
        self.assertEqual(data["error"]["code"], "folder_id_reused")

        # 成功重装：F02 拆为 F03(1-4)/F04(5-8)，L1 锁迁移到 F03
        st, data = post(self.url, "/api/remounts", {
            "op_id": "OP-RM-1",
            "source_folder_ids": ["F02"],
            "new_folders": [
                {"folder_id": "F03", "strips": [{"roll_id": "R02", "start_frame": 1, "end_frame": 4}]},
                {"folder_id": "F04", "strips": [{"roll_id": "R02", "start_frame": 5, "end_frame": 8}]}],
            "at": B + 20})
        self.assertEqual(st, 200, data)
        self.assertEqual(sorted(data["retired_folder_ids"]), ["F02"])
        self.assertEqual(data["lock_migration"], {"L1": ["F03"]})

        # 预约当前该交哪些夹：已随换夹变为 F03
        st, plan = get(self.url, "/api/loans/L1/delivery-plan")
        self.assertEqual(st, 200)
        self.assertEqual([f["folder_id"] for f in plan["folders"]], ["F03"])
        self.assertEqual(plan["folders"][0]["ranges"],
                         [{"roll_id": "R02", "start_frame": 1, "end_frame": 4}])

        # 已退役编号不能再复用
        st, data = post(self.url, "/api/remounts", {
            "op_id": "OP-RM-2",
            "source_folder_ids": ["F04"],
            "new_folders": [
                {"folder_id": "F02", "strips": [{"roll_id": "R02", "start_frame": 5, "end_frame": 8}]}],
            "at": B + 30})
        self.assertEqual(st, 409)
        self.assertEqual(data["error"]["code"], "folder_id_reused")

        # 领取：整单出库，交付快照为当时 F03 的实际帧范围
        st, data = post(self.url, "/api/loans/L1/pickup", {"op_id": "OP-PK1", "at": B + 40})
        self.assertEqual(st, 200, data)
        self.assertEqual(data["manifest"][0]["folder_id"], "F03")
        self.assertEqual(data["manifest"][0]["ranges"],
                         [{"roll_id": "R02", "start_frame": 1, "end_frame": 4}])

        # 已出借夹不能参与重装
        st, data = post(self.url, "/api/remounts", {
            "op_id": "OP-RM-3",
            "source_folder_ids": ["F03"],
            "new_folders": [
                {"folder_id": "F05", "strips": [{"roll_id": "R02", "start_frame": 1, "end_frame": 4}]}],
            "at": B + 50})
        self.assertEqual(st, 409)
        self.assertEqual(data["error"]["code"], "folder_lent")

        # 已出库不能取消
        st, data = post(self.url, "/api/loans/L1/cancel", {"op_id": "OP-CX1", "at": B + 51})
        self.assertEqual(st, 409)
        self.assertEqual(data["error"]["code"], "invalid_loan_state")

        # 换夹 F04（在库）不影响已出库的历史交付
        st, data = post(self.url, "/api/remounts", {
            "op_id": "OP-RM-4",
            "source_folder_ids": ["F04"],
            "new_folders": [
                {"folder_id": "F06", "strips": [{"roll_id": "R02", "start_frame": 5, "end_frame": 6}]},
                {"folder_id": "F07", "strips": [{"roll_id": "R02", "start_frame": 7, "end_frame": 8}]}],
            "at": B + 60})
        self.assertEqual(st, 200, data)

        # 按原交付清单整单归还（即使 F03 之外的夹已变化）
        st, data = post(self.url, "/api/loans/L1/return", {
            "op_id": "OP-RT1", "at": B + 70,
            "returned": [{"folder_id": "F03",
                          "ranges": [{"roll_id": "R02", "start_frame": 1, "end_frame": 4}]}]})
        self.assertEqual(st, 200, data)
        # 错误清单归还被拒
        st2, data2 = post(self.url, "/api/loans/L2/return", {"op_id": "OP-RT-NOPE"})
        self.assertEqual(st2, 404)

        # 历史交付可查且不可变
        st, data = get(self.url, "/api/deliveries?loan_id=L1")
        self.assertEqual(st, 200)
        self.assertEqual(len(data["deliveries"]), 1)
        self.assertIsNotNone(data["deliveries"][0]["returned_at"])
        st, plan = get(self.url, "/api/loans/L1/delivery-plan")
        self.assertEqual(plan["status"], "returned")
        self.assertEqual(plan["deliveries"][0]["manifest"][0]["folder_id"], "F03")

    def test_remount_rejects_when_pending_order_permit_violated(self):
        self._intake_r02()
        # 预约只申请帧 1-2，许可也只给 1-2 —— F02 整夹含 3-8 → 预约即被夹逃逸拒绝；
        # 因此先以全夹许可预约，再用第二次换夹制造「待领取单条件被破坏」：
        st, data = post(self.url, "/api/loans", {
            "op_id": "OP-L1", "loan_id": "L1",
            "requested": [{"roll_id": "R02", "start_frame": 1, "end_frame": 2}],
            "permitted": [{"roll_id": "R02", "start_frame": 1, "end_frame": 8}],
            "at": B})
        self.assertEqual(st, 200, data)
        # 换夹把帧 1-2 与帧 3 混到同一新夹 F03；L1 许可含 3，仍满足。
        # 要触发违规：把 L1 的申请帧与许可外帧同夹 —— 用第二卷制造跨卷混夹。
        ingest_roll_with_evidence(
            self.field.url, "ORD-R03", "R03", RECIPE_2STEP,
            removes={0: ("within", 150), 1: ("within", 350)})
        st, data = post(self.url, "/api/rolls/intake",
                        {"op_id": "OP-INT-R03", "roll_id": "R03", "total_frames": 4,
                         "initial_folder_id": "F20", "at": B})
        self.assertEqual(st, 200, data)
        # 把 F02 与 F20 一起重装，新夹 F30 混装 R02帧1 与 R03帧1，
        # L1 许可不含 R03 → 待领取单重检失败，整个重装失败
        st, data = post(self.url, "/api/remounts", {
            "op_id": "OP-RM-MIX",
            "source_folder_ids": ["F02", "F20"],
            "new_folders": [
                {"folder_id": "F30", "strips": [
                    {"roll_id": "R02", "start_frame": 1, "end_frame": 2},
                    {"roll_id": "R03", "start_frame": 1, "end_frame": 1}]},
                {"folder_id": "F31", "strips": [
                    {"roll_id": "R02", "start_frame": 3, "end_frame": 8},
                    {"roll_id": "R03", "start_frame": 2, "end_frame": 4}]}],
            "at": B + 5})
        self.assertEqual(st, 409)
        self.assertEqual(data["error"]["code"], "remount_permit_violation")
        # 整批失败：F02/F20 仍在库，F30/F31 不存在
        st, data = get(self.url, "/api/folders/F02")
        self.assertEqual(data["folder"]["status"], "in_stock")
        st, data = get(self.url, "/api/folders/F30")
        self.assertEqual(st, 404)

    # -- 幂等 / 并发 / 持久化 -----------------------------------------------
    def test_write_idempotency_and_cross_roll_locks(self):
        self._intake_r02()
        ingest_roll_with_evidence(
            self.field.url, "ORD-R03", "R03", RECIPE_2STEP,
            removes={0: ("within", 150), 1: ("within", 350)})
        st, _ = post(self.url, "/api/rolls/intake",
                     {"op_id": "OP-INT-R03", "roll_id": "R03", "total_frames": 4,
                      "initial_folder_id": "F20", "at": B})
        self.assertEqual(st, 200)
        # 跨卷预约：申请 R02帧1 + R03帧2，许可各自整卷
        body = {
            "op_id": "OP-LX", "loan_id": "LX",
            "requested": [{"roll_id": "R02", "frames": [1]},
                          {"roll_id": "R03", "frames": [2]}],
            "permitted": [{"roll_id": "R02", "start_frame": 1, "end_frame": 8},
                          {"roll_id": "R03", "start_frame": 1, "end_frame": 4}],
            "at": B}
        st, first = post(self.url, "/api/loans", body)
        self.assertEqual(st, 200)
        st, replay = post(self.url, "/api/loans", dict(body))
        self.assertEqual(st, 200)
        self.assertTrue(replay["replayed"])
        self.assertEqual(sorted(replay["loan"]["locked_folder_ids"]), ["F02", "F20"])
        # 同号改内容
        bad = dict(body)
        bad["loan_id"] = "LX2"
        st, data = post(self.url, "/api/loans", bad)
        self.assertEqual(st, 409)
        self.assertEqual(data["error"]["code"], "idempotency_conflict")

    def test_concurrent_loans_for_same_folder_serialize_one_winner(self):
        self._intake_r02()

        def make_loan(i):
            return post(self.url, "/api/loans", {
                "op_id": f"OP-CONC-{i}", "loan_id": f"LC{i}",
                "requested": [{"roll_id": "R02", "frames": [1]}],
                "permitted": [{"roll_id": "R02", "start_frame": 1, "end_frame": 8}],
                "at": B + i})

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(make_loan, range(8)))
        wins = [1 for st, _ in results if st == 200]
        rejects = [1 for st, data in results if st == 409 and data["error"]["code"] == "folder_busy"]
        self.assertEqual(len(wins), 1)
        self.assertEqual(len(rejects), 7)

    def test_concurrent_remount_and_loan_are_serializable(self):
        self._intake_r02()

        def remount():
            return post(self.url, "/api/remounts", {
                "op_id": "OP-CONC-RM",
                "source_folder_ids": ["F02"],
                "new_folders": [
                    {"folder_id": "F40", "strips": [{"roll_id": "R02", "start_frame": 1, "end_frame": 4}]},
                    {"folder_id": "F41", "strips": [{"roll_id": "R02", "start_frame": 5, "end_frame": 8}]}],
                "at": B + 1})

        def loan():
            return post(self.url, "/api/loans", {
                "op_id": "OP-CONC-LN", "loan_id": "LC",
                "requested": [{"roll_id": "R02", "frames": [1]}],
                "permitted": [{"roll_id": "R02", "start_frame": 1, "end_frame": 8}],
                "at": B + 2})

        with ThreadPoolExecutor(max_workers=2) as pool:
            r_rm, r_ln = list(pool.map(lambda f: f(), [remount, loan]))
        # 两种合法串行顺序：
        #  A) 重装先提交 → 预约事务看到新布局，直接锁 F40；
        #  B) 预约先提交（响应快照为旧夹 F02）→ 重装随后成功，把待领取单的锁迁移到 F40。
        # 待领取单不会让夹变成 lent，所以重装不会因 pending 单被拒；两种顺序下
        # 操作全部成功，且最终该预约当前该交的夹必然是 F40，旧夹 F02 已退役。
        self.assertEqual(r_rm[0], 200, r_rm)
        self.assertEqual(r_ln[0], 200, r_ln)
        self.assertIn(r_ln[1]["loan"]["locked_folder_ids"], (["F40"], ["F02"]))
        st, plan = get(self.url, "/api/loans/LC/delivery-plan")
        self.assertEqual(st, 200)
        self.assertEqual([f["folder_id"] for f in plan["folders"]], ["F40"])
        st, data = get(self.url, "/api/folders/F02")
        self.assertEqual(data["folder"]["status"], "retired")
        st, data = get(self.url, "/api/folders/F40")
        self.assertEqual(data["folder"]["status"], "in_stock")

    def test_state_survives_restart_with_same_db(self):
        self._intake_r02()
        st, _ = post(self.url, "/api/loans", {
            "op_id": "OP-L1", "loan_id": "L1",
            "requested": [{"roll_id": "R02", "start_frame": 1, "end_frame": 4}],
            "permitted": [{"roll_id": "R02", "start_frame": 1, "end_frame": 8}],
            "at": B})
        self.assertEqual(st, 200)
        st, _ = post(self.url, "/api/remounts", {
            "op_id": "OP-RM-1",
            "source_folder_ids": ["F02"],
            "new_folders": [
                {"folder_id": "F03", "strips": [{"roll_id": "R02", "start_frame": 1, "end_frame": 4}]},
                {"folder_id": "F04", "strips": [{"roll_id": "R02", "start_frame": 5, "end_frame": 8}]}],
            "at": B + 20})
        self.assertEqual(st, 200)
        # 关闭后用同库新建实例（模拟重启）
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)
        reopened_store = ArchiveStore(self.db)
        loan = reopened_store.get_loan("L1")
        self.assertEqual(loan["status"], "pending")
        self.assertEqual(loan["locked_folder_ids"], ["F03"])
        self.assertEqual({f["folder_id"] for f in reopened_store.list_folders()},
                         {"F03", "F04", "F02"})
        # 幂等记录仍在：重送原预约返回原结果
        replay = reopened_store.replay_or_none("OP-L1", {
            "op_id": "OP-L1", "loan_id": "L1",
            "requested": [{"roll_id": "R02", "start_frame": 1, "end_frame": 4}],
            "permitted": [{"roll_id": "R02", "start_frame": 1, "end_frame": 8}],
            "at": B})
        self.assertIsNotNone(replay)
        self.assertEqual(replay["loan_id"], "L1")


if __name__ == "__main__":
    unittest.main(verbosity=2)

"""药液批次追溯与停借判定 HTTP 集成测试。

线程内启动「现场台（用液实绩来源）+ 档案借阅台」，覆盖：
台账加入/转移/弃置比例与余额、批号更正重算（含已倒空药液）、现场入槽记编号、
用液导入（迟报/重复/未知编号缺证）、停借通知阈值与命中清单/未归还交付、
领取整夹暂停与恢复、并发可串行化、重启持久化、op_id 幂等。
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
from filmflow.storage import FieldStore  # noqa: E402

SECRET = "test-secret"
B = DEMO_BASE_TS

RECIPE = [
    {"step_index": 0, "slot_type": "develop", "min_seconds": 100, "max_seconds": 200},
    {"step_index": 1, "slot_type": "fix", "min_seconds": 300, "max_seconds": 400},
]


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


def ingest_order(field_url, order_id, roll_id):
    steps = [{
        "step_index": s["step_index"], "slot_type": s["slot_type"],
        "slot_id": f"SL-{roll_id}-{s['step_index']}",
        "soak_seconds": (s["min_seconds"] + s["max_seconds"]) // 2,
        "soak_min": s["min_seconds"], "soak_max": s["max_seconds"],
    } for s in RECIPE]
    st, data = post(field_url, "/api/orders/ingest", {
        "order_id": order_id, "plan_id": "PLAN-A", "tube_id": f"T-{roll_id}",
        "site_id": "D1", "visit_seq": 0, "roll_ids": [roll_id],
        "rolls": [{"roll_id": roll_id, "label": roll_id,
                   "deadline_at": B + 100000, "recipe": RECIPE}],
        "steps": steps, "site_slots": [], "route_summary": []})
    assert st == 200, data


def field_enter(field_url, order_id, step_index, at, solution_id=None):
    body = {"order_id": order_id, "step_index": step_index, "at": at}
    if solution_id is not None:
        body["solution_id"] = solution_id
    st, data = post(field_url, "/api/events/enter", body)
    assert st == 200, data
    return data["event"]


def field_remove(field_url, order_id, step_index, at, roll_id, reported_at=None):
    body = {"order_id": order_id, "step_index": step_index, "at": at,
            "rolls": [{"roll_id": roll_id, "at": at}]}
    if reported_at is not None:
        body["reported_at"] = reported_at
    st, data = post(field_url, "/api/events/remove", body)
    assert st == 200, data
    assert data["verdict_counts"]["within"] == 1, data
    return data["event"]


def record_full_roll(field_url, roll_id, solution_id=None, t0=None):
    """完整记录一卷两步合格实绩；step0 入槽可带药液编号。"""
    t0 = B + 100 if t0 is None else t0
    ingest_order(field_url, f"ORD-{roll_id}", roll_id)
    field_enter(field_url, f"ORD-{roll_id}", 0, t0, solution_id=solution_id)
    field_remove(field_url, f"ORD-{roll_id}", 0, t0 + 150, roll_id)
    field_enter(field_url, f"ORD-{roll_id}", 1, t0 + 1000)
    field_remove(field_url, f"ORD-{roll_id}", 1, t0 + 1350, roll_id)


class SolutionHttpTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="ff-sol-")
        self.db = os.path.join(self.tmp, "archive.db")
        self.field_store = FieldStore(os.path.join(self.tmp, "field.db"))
        self.field_store.configure_site("D1", "文华暗房", {})
        self.faults = FaultBoard()
        self.field = ThreadServer(build_router(self.field_store, SECRET, self.faults), self.faults)
        self.server = create_archive_server(
            self.db, "127.0.0.1", 0, stations={"D1": self.field.url})
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.field.stop()
        shutil.rmtree(self.tmp, ignore_errors=True)

    # -- 台账辅助 -------------------------------------------------------------
    def add(self, op_id, add_id, container, batch, volume, at=B):
        return post(self.url, "/api/solutions/adds", {
            "op_id": op_id, "add_id": add_id, "container_id": container,
            "batch_id": batch, "volume_ml": volume, "at": at})

    def transfer(self, op_id, tr_id, src, dst, volume, at=B):
        return post(self.url, "/api/solutions/transfers", {
            "op_id": op_id, "transfer_id": tr_id, "from_container_id": src,
            "to_container_id": dst, "volume_ml": volume, "at": at})

    def discard(self, op_id, dis_id, container, volume, at=B):
        return post(self.url, "/api/solutions/discards", {
            "op_id": op_id, "discard_id": dis_id, "container_id": container,
            "volume_ml": volume, "at": at})

    def _build_c1_c2(self):
        """C1: 1000 B-OLD → 转 400 到 C2 → C1 补配 600 B-NEW → C2 弃 200。"""
        st, d = self.add("OP-A1", "ADD-1", "C1", "B-OLD", 1000)
        assert st == 200, d
        st, d = self.transfer("OP-T1", "TR-1", "C1", "C2", 400)
        assert st == 200, d
        st, d = self.add("OP-A2", "ADD-2", "C1", "B-NEW", 600)
        assert st == 200, d
        st, d = self.discard("OP-D1", "DIS-1", "C2", 200)
        assert st == 200, d

    # -- 台账 -----------------------------------------------------------------
    def test_ledger_proportions_balance_and_reuse(self):
        st, d = self.add("OP-A1", "ADD-1", "C1", "B-OLD", 1000)
        self.assertEqual(st, 200, d)
        self.assertEqual(d["solutions"][0]["solution_id"], "SOL-C1-001")
        self.assertEqual(d["container"]["composition"], {"B-OLD": "1000"})

        st, d = self.transfer("OP-T1", "TR-1", "C1", "C2", 400)
        self.assertEqual(st, 200, d)
        self.assertEqual([s["solution_id"] for s in d["solutions"]],
                         ["SOL-C1-002", "SOL-C2-001"])
        self.assertEqual(d["source_container"]["total_ml"], "600")
        self.assertEqual(d["target_container"]["composition"], {"B-OLD": "400"})

        # 补配：C1 加入 600 B-NEW → 50/50
        st, d = self.add("OP-A2", "ADD-2", "C1", "B-NEW", 600)
        self.assertEqual(st, 200, d)
        self.assertEqual(d["container"]["composition"], {"B-NEW": "600", "B-OLD": "600"})
        self.assertEqual(d["container"]["composition_percent"],
                         {"B-NEW": 50.0, "B-OLD": 50.0})

        # 弃置 200：C2 剩 200 B-OLD
        st, d = self.discard("OP-D1", "DIS-1", "C2", 200)
        self.assertEqual(st, 200, d)
        self.assertEqual(d["container"]["total_ml"], "200")

        # 余额不足整笔拒绝，双方不变
        st, d = self.transfer("OP-T2", "TR-2", "C2", "C1", 500)
        self.assertEqual(st, 409)
        self.assertEqual(d["error"]["code"], "insufficient_volume")
        self.assertEqual(d["error"]["available_ml"], "200")
        st, d = get(self.url, "/api/containers/C2")
        self.assertEqual(d["container"]["total_ml"], "200")

        # 体积必须为正整数毫升
        for bad in (0, -5, 2.5, "abc", True):
            st, d = self.add(f"OP-BAD-{bad}", f"ADD-BAD-{bad}", "C9", "B-X", bad)
            self.assertEqual(st, 400, (bad, d))
            self.assertEqual(d["error"]["code"], "bad_volume")

        # 来源与目标相同 → 400
        st, d = self.transfer("OP-TS", "TR-S", "C1", "C1", 10)
        self.assertEqual(st, 400)
        self.assertEqual(d["error"]["code"], "same_container")

        # 精确分数：C6 = 1 B-X + 2 B-Y，转 1 → 三分之一比例
        self.add("OP-A3", "ADD-3", "C6", "B-X", 1)
        self.add("OP-A4", "ADD-4", "C6", "B-Y", 2)
        st, d = self.transfer("OP-T3", "TR-3", "C6", "C7", 1)
        self.assertEqual(st, 200, d)
        self.assertEqual(d["source_container"]["composition"], {"B-X": "2/3", "B-Y": "4/3"})
        self.assertEqual(d["target_container"]["composition"], {"B-X": "1/3", "B-Y": "2/3"})

        # 排空后重新使用：C2 弃 200 → 空；再加 300 B-STOP → 新编号
        st, d = self.discard("OP-D2", "DIS-2", "C2", 200)
        self.assertEqual(st, 200, d)
        self.assertTrue(d["container"]["empty"])
        self.assertIsNone(d["container"]["current_solution_id"])
        st, d = self.add("OP-A5", "ADD-5", "C2", "B-STOP", 300)
        self.assertEqual(st, 200, d)
        self.assertEqual(d["solutions"][0]["solution_id"], "SOL-C2-003")
        self.assertEqual(d["container"]["composition"], {"B-STOP": "300"})

        # 幂等：同号同内容重送返回原结果；同号改内容 409；台账编号不复用
        st, d = self.add("OP-A1", "ADD-1", "C1", "B-OLD", 1000)
        self.assertEqual(st, 200)
        self.assertTrue(d["replayed"])
        st, d = self.add("OP-A1", "ADD-1", "C1", "B-OLD", 999)
        self.assertEqual(st, 409)
        self.assertEqual(d["error"]["code"], "idempotency_conflict")
        st, d = self.add("OP-A9", "ADD-1", "C1", "B-OLD", 5)
        self.assertEqual(st, 409)
        self.assertEqual(d["error"]["code"], "duplicate_ref")

    def test_correction_recomputes_used_and_emptied_solutions(self):
        # C1: 100 B-OLD；转 50 → C2；C2 倒空；C1 补 100 B-NEW
        self.add("OP-A1", "ADD-1", "C1", "B-OLD", 100)
        self.transfer("OP-T1", "TR-1", "C1", "C2", 50)
        self.discard("OP-D1", "DIS-1", "C2", 50)  # C2 排空（SOL-C2-001 成为历史）
        self.add("OP-A2", "ADD-2", "C1", "B-NEW", 100)

        # 更正 ADD-1 的认定批号 B-OLD → B-NEW：体积与顺序不变，全部重算
        st, d = post(self.url, "/api/solutions/adds/ADD-1/correct",
                     {"op_id": "OP-C1", "new_batch_id": "B-NEW", "at": B + 10})
        self.assertEqual(st, 200, d)
        affected = d["affected_solution_ids"]
        # 早已倒空的 SOL-C2-001 也被重算
        self.assertIn("SOL-C2-001", affected)
        self.assertIn("SOL-C1-001", affected)
        st, d = get(self.url, "/api/solutions/SOL-C2-001")
        self.assertEqual(d["solution"]["composition"], {"B-NEW": "50"})
        st, d = get(self.url, "/api/containers/C1")
        self.assertEqual(d["container"]["composition"], {"B-NEW": "150"})

        # 不存在的加入登记 404；无需更正 409；重送幂等
        st, d = post(self.url, "/api/solutions/adds/ADD-99/correct",
                     {"op_id": "OP-C2", "new_batch_id": "B-X"})
        self.assertEqual(st, 404)
        st, d = post(self.url, "/api/solutions/adds/ADD-1/correct",
                     {"op_id": "OP-C3", "new_batch_id": "B-NEW"})
        self.assertEqual(st, 409)
        self.assertEqual(d["error"]["code"], "correction_noop")
        st, d = post(self.url, "/api/solutions/adds/ADD-1/correct",
                     {"op_id": "OP-C1", "new_batch_id": "B-NEW", "at": B + 10})
        self.assertEqual(st, 200)
        self.assertTrue(d["replayed"])

        # 台账审计可查
        st, d = get(self.url, "/api/solution-ops")
        self.assertEqual(len(d["corrections"]), 1)
        self.assertEqual(d["corrections"][0]["add_ref"], "ADD-1")
        self.assertEqual(d["corrections"][0]["old_batch_id"], "B-OLD")

    # -- 现场台记编号 -----------------------------------------------------------
    def test_field_enter_records_solution_id(self):
        ingest_order(self.field.url, "ORD-R01", "R01")
        ev = field_enter(self.field.url, "ORD-R01", 0, B + 100, solution_id="SOL-C1-001")
        self.assertEqual(ev["solution_id"], "SOL-C1-001")
        st, d = get(self.field.url, "/api/events?order_id=ORD-R01")
        enters = [e for e in d["events"] if e["kind"] == "enter"]
        self.assertEqual(enters[0]["solution_id"], "SOL-C1-001")
        st, d = get(self.field.url, "/api/export/state")
        self.assertEqual(d["events"][0]["solution_id"], "SOL-C1-001")
        # 非法编号写法
        st, d = post(self.field.url, "/api/events/enter",
                     {"order_id": "ORD-R01", "step_index": 1, "at": B + 200,
                      "solution_id": "  "})
        self.assertEqual(st, 400)
        self.assertEqual(d["error"]["code"], "bad_solution_id")

    # -- 用液导入 ---------------------------------------------------------------
    def _import(self, op_id, **kw):
        body = {"op_id": op_id}
        body.update(kw)
        return post(self.url, "/api/imports/field-usage", body)

    def test_import_late_duplicate_and_unknown_solution(self):
        self._build_c1_c2()  # SOL-C2-002 = 200ml 100% B-OLD
        # R01 用已知药液；R02 用未知编号；R03 入槽带编号但取出迟报
        record_full_roll(self.field.url, "R01", solution_id="SOL-C2-002")
        record_full_roll(self.field.url, "R02", solution_id="SOL-GHOST-1")
        ingest_order(self.field.url, "ORD-R03", "R03")
        field_enter(self.field.url, "ORD-R03", 0, B + 100, solution_id="SOL-C2-002")

        st, d = self._import("OP-IMP-1")
        self.assertEqual(st, 200, d)
        self.assertEqual(d["unknown_solution_ids"], ["SOL-GHOST-1"])
        self.assertEqual(len(d["pending_enters"]), 1)  # R03 的入槽等待取出实绩
        self.assertEqual(d["pending_enters"][0]["solution_id"], "SOL-C2-002")

        # 只把药液关联到实际取出记录所列的卷：R03 尚无关联
        st, d = get(self.url, "/api/usage/exposures")
        self.assertEqual(sorted({e["roll_id"] for e in d["exposures"]}), ["R01", "R02"])
        st, d = get(self.url, "/api/rolls/R01/exposure")
        self.assertEqual(d["status"], "clear")  # 没有通知时不算受影响
        self.assertEqual(len(d["exposures"]), 1)
        st, d = get(self.url, "/api/rolls/R02/exposure")
        self.assertEqual(d["status"], "evidence_missing")  # 编号未知 → 缺证
        self.assertEqual(d["missing_evidence"][0]["solution_id"], "SOL-GHOST-1")

        # 重复导入：同批事件再去重，不产生重复关联
        st, d = self._import("OP-IMP-2")
        self.assertEqual(st, 200)
        self.assertGreater(d["sites"][0]["duplicate_events"], 0)
        st, d = get(self.url, "/api/usage/exposures")
        self.assertEqual(len(d["exposures"]), 2)

        # 同 op_id 重送：返回原结果（无需现场台）
        st, d = self._import("OP-IMP-1")
        self.assertEqual(st, 200)
        self.assertTrue(d["replayed"])

        # 迟报到达：R03 取出实绩补录（reported_at 晚 1 小时）后再导入即关联
        field_remove(self.field.url, "ORD-R03", 0, B + 250, "R03", reported_at=B + 250 + 3600)
        field_enter(self.field.url, "ORD-R03", 1, B + 1000)
        field_remove(self.field.url, "ORD-R03", 1, B + 1350, "R03")
        st, d = self._import("OP-IMP-3")
        self.assertEqual(st, 200)
        self.assertEqual(d["pending_enters"], [])
        st, d = get(self.url, "/api/rolls/R03/exposure")
        self.assertEqual(len(d["exposures"]), 1)
        self.assertEqual(d["exposures"][0]["solution_id"], "SOL-C2-002")

        # 未配置的现场台 / 不可达的现场台
        st, d = self._import("OP-IMP-4", site_id="D9")
        self.assertEqual(st, 404)
        self.assertEqual(d["error"]["code"], "station_unknown")

    def test_import_unreachable_target_station_409(self):
        # 指定一台不可达的现场台 → 409，本次导入未生效（op 可重试）
        server = create_archive_server(
            os.path.join(self.tmp, "a2.db"), "127.0.0.1", 0,
            stations={"D1": "http://127.0.0.1:9"})
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        url = f"http://127.0.0.1:{server.server_address[1]}"
        try:
            st, d = post(url, "/api/imports/field-usage",
                         {"op_id": "OP-X", "site_id": "D1"})
            self.assertEqual(st, 409)
            self.assertEqual(d["error"]["code"], "station_unreachable")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

    # -- 通知与领取 -------------------------------------------------------------
    def _archive_roll(self, roll_id, folder_id, frames):
        st, d = post(self.url, "/api/rolls/intake", {
            "op_id": f"OP-INT-{roll_id}", "roll_id": roll_id,
            "total_frames": frames, "initial_folder_id": folder_id, "at": B})
        assert st == 200, d
        return d

    def _loan(self, loan_id, requested, permitted):
        return post(self.url, "/api/loans", {
            "op_id": f"OP-LN-{loan_id}", "loan_id": loan_id,
            "requested": requested, "permitted": permitted, "at": B})

    def test_notice_threshold_impact_and_open_deliveries(self):
        self._build_c1_c2()
        record_full_roll(self.field.url, "R01", solution_id="SOL-C2-002")  # 100% B-OLD
        record_full_roll(self.field.url, "R02", solution_id="SOL-C1-003")  # 50% B-OLD
        st, d = self._import("OP-IMP-1")
        self.assertEqual(st, 200)
        self._archive_roll("R01", "F01", 12)
        self._archive_roll("R02", "F02", 8)

        # 阈值合法性：大于 0 且 ≤ 100
        for bad in (0, -1, 100.5, "abc"):
            st, d = post(self.url, "/api/notices", {
                "op_id": f"OP-N-BAD-{bad}", "notice_id": f"NB{bad}",
                "batch_id": "B-OLD", "min_fraction_percent": bad, "at": B})
            self.assertEqual(st, 400, (bad, d))
            self.assertEqual(d["error"]["code"], "bad_threshold")

        # N1: B-OLD ≥ 60% → 只命中 R01（100%），R02（50%）不命中
        st, d = post(self.url, "/api/notices", {
            "op_id": "OP-N1", "notice_id": "N1", "batch_id": "B-OLD",
            "min_fraction_percent": 60, "at": B})
        self.assertEqual(st, 200, d)
        self.assertEqual(d["impact"]["hit_roll_ids"], ["R01"])
        self.assertEqual(d["impact"]["hits"][0]["fraction_percent"], 100.0)

        # N2: B-OLD ≥ 50% → 等于下限也命中，R01/R02 都命中
        st, d = post(self.url, "/api/notices", {
            "op_id": "OP-N2", "notice_id": "N2", "batch_id": "B-OLD",
            "min_fraction_percent": 50, "at": B})
        self.assertEqual(st, 200, d)
        self.assertEqual(d["impact"]["hit_roll_ids"], ["R01", "R02"])

        # 解除 N2 → R02 重新可领；领取后未归还 → 出现在 N2 类通知的未归还清单
        st, d = post(self.url, "/api/notices/N2/lift", {"op_id": "OP-N2-L", "at": B})
        self.assertEqual(st, 200, d)
        st, d = self._loan("L2", [{"roll_id": "R02", "start_frame": 1, "end_frame": 4}],
                           [{"roll_id": "R02", "start_frame": 1, "end_frame": 8}])
        self.assertEqual(st, 200, d)
        st, d = post(self.url, "/api/loans/L2/pickup", {"op_id": "OP-PK-L2", "at": B})
        self.assertEqual(st, 200, d)
        # 再登记同阈值通知：未归还交付清单列出 L2
        st, d = post(self.url, "/api/notices", {
            "op_id": "OP-N3", "notice_id": "N3", "batch_id": "B-OLD",
            "min_fraction_percent": 50, "at": B})
        self.assertEqual(st, 200)
        st, d = get(self.url, "/api/notices/N3/impact")
        self.assertEqual(d["hit_roll_ids"], ["R01", "R02"])
        self.assertEqual(len(d["open_deliveries"]), 1)
        self.assertEqual(d["open_deliveries"][0]["loan_id"], "L2")
        self.assertEqual(d["open_deliveries"][0]["hit_roll_ids"], ["R02"])
        # 重复解除 → 409
        st, d = post(self.url, "/api/notices/N2/lift", {"op_id": "OP-N2-L2", "at": B})
        self.assertEqual(st, 409)
        self.assertEqual(d["error"]["code"], "notice_already_lifted")

    def test_pickup_suspended_folder_level_and_resume_after_lift(self):
        self._build_c1_c2()
        record_full_roll(self.field.url, "R01", solution_id="SOL-C2-002")  # 100% B-OLD
        record_full_roll(self.field.url, "R02", solution_id="SOL-C3-001")  # 容器不存在 → 缺证
        record_full_roll(self.field.url, "R03")                            # 不带编号 → 旧流程
        st, d = self._import("OP-IMP-1")
        self.assertEqual(st, 200)
        self._archive_roll("R01", "F01", 12)
        self._archive_roll("R02", "F02", 8)
        self._archive_roll("R03", "F03", 6)
        # 换夹：R01(受影响) 与 R03(干净) 装进同一夹 F13
        st, d = post(self.url, "/api/remounts", {
            "op_id": "OP-RM-1", "source_folder_ids": ["F01", "F03"],
            "new_folders": [{"folder_id": "F13", "strips": [
                {"roll_id": "R01", "start_frame": 1, "end_frame": 12},
                {"roll_id": "R03", "start_frame": 1, "end_frame": 6}]}], "at": B + 1})
        self.assertEqual(st, 200, d)

        st, d = post(self.url, "/api/notices", {
            "op_id": "OP-N1", "notice_id": "N1", "batch_id": "B-OLD",
            "min_fraction_percent": 60, "at": B})
        self.assertEqual(st, 200)

        # 只申请同夹的 R03，整夹含受影响的 R01 → 整单暂停
        st, d = self._loan("L1",
                           [{"roll_id": "R03", "start_frame": 1, "end_frame": 3}],
                           [{"roll_id": "R01", "start_frame": 1, "end_frame": 12},
                            {"roll_id": "R03", "start_frame": 1, "end_frame": 6}])
        self.assertEqual(st, 200, d)
        self.assertEqual(d["loan"]["locked_folder_ids"], ["F13"])
        st, d = post(self.url, "/api/loans/L1/pickup", {"op_id": "OP-PK-L1", "at": B})
        self.assertEqual(st, 409)
        self.assertEqual(d["error"]["code"], "delivery_suspended")
        self.assertEqual(d["error"]["folders_checked"], ["F13"])
        self.assertEqual([r["roll_id"] for r in d["error"]["suspended_rolls"]], ["R01"])
        # 暂停保留预约；delivery-plan 预告暂停；取消照常
        st, d = get(self.url, "/api/loans/L1")
        self.assertEqual(d["loan"]["status"], "pending")
        st, d = get(self.url, "/api/loans/L1/delivery-plan")
        self.assertEqual(d["suspension"]["suspended_rolls"][0]["roll_id"], "R01")
        st, d = post(self.url, "/api/loans/L1/cancel", {"op_id": "OP-CN-L1", "at": B})
        self.assertEqual(st, 200)

        # 缺证卷也不能按未受影响办理
        st, d = self._loan("L2", [{"roll_id": "R02", "start_frame": 1, "end_frame": 4}],
                           [{"roll_id": "R02", "start_frame": 1, "end_frame": 8}])
        self.assertEqual(st, 200)
        st, d = post(self.url, "/api/loans/L2/pickup", {"op_id": "OP-PK-L2", "at": B})
        self.assertEqual(st, 409)
        self.assertEqual(d["error"]["code"], "delivery_suspended")
        self.assertEqual(d["error"]["suspended_rolls"][0]["status"], "evidence_missing")

        # 解除通知后，受影响卷立即恢复可交付（缺证与通知无关，L2 仍暂停）
        st, d = self._loan("L3",
                           [{"roll_id": "R03", "start_frame": 1, "end_frame": 3}],
                           [{"roll_id": "R01", "start_frame": 1, "end_frame": 12},
                            {"roll_id": "R03", "start_frame": 1, "end_frame": 6}])
        self.assertEqual(st, 200)
        st, d = post(self.url, "/api/notices/N1/lift", {"op_id": "OP-N1-L", "at": B})
        self.assertEqual(st, 200)
        st, d = post(self.url, "/api/loans/L3/pickup", {"op_id": "OP-PK-L3", "at": B})
        self.assertEqual(st, 200, d)
        st, d = post(self.url, "/api/loans/L2/pickup", {"op_id": "OP-PK-L2B", "at": B})
        self.assertEqual(st, 409)
        self.assertEqual(d["error"]["suspended_rolls"][0]["status"], "evidence_missing")

    def test_second_active_notice_still_blocks(self):
        self._build_c1_c2()
        record_full_roll(self.field.url, "R01", solution_id="SOL-C2-002")  # 100% B-OLD
        st, _ = self._import("OP-IMP-1")
        self.assertEqual(st, 200)
        self._archive_roll("R01", "F01", 12)
        for nid, pct in (("N1", 60), ("N2", 90)):
            st, d = post(self.url, "/api/notices", {
                "op_id": f"OP-{nid}", "notice_id": nid, "batch_id": "B-OLD",
                "min_fraction_percent": pct, "at": B})
            self.assertEqual(st, 200)
        st, d = self._loan("L1", [{"roll_id": "R01", "start_frame": 1, "end_frame": 4}],
                           [{"roll_id": "R01", "start_frame": 1, "end_frame": 12}])
        self.assertEqual(st, 200)
        st, d = post(self.url, "/api/loans/L1/pickup", {"op_id": "OP-PK1", "at": B})
        self.assertEqual(st, 409)
        # 解除一份，另一份仍生效 → 继续阻止
        st, d = post(self.url, "/api/notices/N1/lift", {"op_id": "OP-N1-L", "at": B})
        self.assertEqual(st, 200)
        st, d = post(self.url, "/api/loans/L1/pickup", {"op_id": "OP-PK2", "at": B})
        self.assertEqual(st, 409)
        self.assertEqual(d["error"]["suspended_rolls"][0]["hits"][0]["notice_id"], "N2")
        st, d = post(self.url, "/api/notices/N2/lift", {"op_id": "OP-N2-L", "at": B})
        self.assertEqual(st, 200)
        st, d = post(self.url, "/api/loans/L1/pickup", {"op_id": "OP-PK3", "at": B})
        self.assertEqual(st, 200, d)

    def test_correction_changes_pickup_outcome_immediately(self):
        self._build_c1_c2()
        record_full_roll(self.field.url, "R02", solution_id="SOL-C1-003")  # 50% B-OLD
        st, _ = self._import("OP-IMP-1")
        self.assertEqual(st, 200)
        self._archive_roll("R02", "F02", 8)
        st, d = post(self.url, "/api/notices", {
            "op_id": "OP-N1", "notice_id": "N1", "batch_id": "B-OLD",
            "min_fraction_percent": 60, "at": B})
        self.assertEqual(st, 200)
        st, d = self._loan("L1", [{"roll_id": "R02", "start_frame": 1, "end_frame": 4}],
                           [{"roll_id": "R02", "start_frame": 1, "end_frame": 8}])
        self.assertEqual(st, 200)
        # 更正前：50% < 60% → 可领
        st, d = post(self.url, "/api/loans/L1/pickup", {"op_id": "OP-PK1", "at": B})
        self.assertEqual(st, 200, d)
        st, d = post(self.url, "/api/loans/L1/return", {"op_id": "OP-RT1", "at": B})
        self.assertEqual(st, 200)
        # 更正补配来源 B-NEW → B-OLD：SOL-C1-003 变成 100% B-OLD
        st, d = post(self.url, "/api/solutions/adds/ADD-2/correct",
                     {"op_id": "OP-C1", "new_batch_id": "B-OLD", "at": B + 10})
        self.assertEqual(st, 200)
        self.assertEqual(d["affected_solution_ids"], ["SOL-C1-003"])
        # 后续领取立即按当前证据判定
        st, d = self._loan("L2", [{"roll_id": "R02", "start_frame": 1, "end_frame": 4}],
                           [{"roll_id": "R02", "start_frame": 1, "end_frame": 8}])
        self.assertEqual(st, 200)
        st, d = post(self.url, "/api/loans/L2/pickup", {"op_id": "OP-PK2", "at": B})
        self.assertEqual(st, 409)
        self.assertEqual(d["error"]["suspended_rolls"][0]["hits"][0]["notice_id"], "N1")
        # 已发生的交付不被改写
        st, d = get(self.url, "/api/deliveries?loan_id=L1")
        self.assertEqual(len(d["deliveries"]), 1)
        self.assertIsNotNone(d["deliveries"][0]["returned_at"])

    def test_pickup_and_notice_race_serialize(self):
        self._build_c1_c2()
        record_full_roll(self.field.url, "R01", solution_id="SOL-C2-002")
        st, _ = self._import("OP-IMP-1")
        self.assertEqual(st, 200)
        self._archive_roll("R01", "F01", 12)
        st, d = self._loan("L1", [{"roll_id": "R01", "start_frame": 1, "end_frame": 4}],
                           [{"roll_id": "R01", "start_frame": 1, "end_frame": 12}])
        self.assertEqual(st, 200)

        def pickup():
            return post(self.url, "/api/loans/L1/pickup", {"op_id": "OP-PK-C", "at": B})

        def notice():
            return post(self.url, "/api/notices", {
                "op_id": "OP-N-C", "notice_id": "N1", "batch_id": "B-OLD",
                "min_fraction_percent": 60, "at": B})

        with ThreadPoolExecutor(max_workers=2) as pool:
            r_pickup, r_notice = list(pool.map(lambda f: f(), [pickup, notice]))
        self.assertEqual(r_notice[0], 200, r_notice)
        st, loan = get(self.url, "/api/loans/L1")
        if r_pickup[0] == 200:
            # 领取先提交：交付成立；通知随后生效，未归还交付进入清单
            self.assertEqual(loan["loan"]["status"], "lent")
            st, d = get(self.url, "/api/notices/N1/impact")
            self.assertEqual(len(d["open_deliveries"]), 1)
        else:
            # 通知先提交：领取被暂停，预约保留
            self.assertEqual(r_pickup[0], 409)
            self.assertEqual(r_pickup[1]["error"]["code"], "delivery_suspended")
            self.assertEqual(loan["loan"]["status"], "pending")

    def test_state_survives_restart_with_same_db(self):
        self._build_c1_c2()
        record_full_roll(self.field.url, "R01", solution_id="SOL-C2-002")
        st, _ = self._import("OP-IMP-1")
        self.assertEqual(st, 200)
        self._archive_roll("R01", "F01", 12)
        post(self.url, "/api/notices", {
            "op_id": "OP-N1", "notice_id": "N1", "batch_id": "B-OLD",
            "min_fraction_percent": 60, "at": B})
        st, d = self._loan("L1", [{"roll_id": "R01", "start_frame": 1, "end_frame": 4}],
                           [{"roll_id": "R01", "start_frame": 1, "end_frame": 12}])
        self.assertEqual(st, 200)
        st, d = post(self.url, "/api/loans/L1/pickup", {"op_id": "OP-PK1", "at": B})
        self.assertEqual(st, 409)

        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)
        reopened = ArchiveStore(self.db)
        # 台账/通知/导入实绩/暂停判定全部持久
        self.assertEqual(reopened.get_container("C1")["composition"],
                         {"B-NEW": "600", "B-OLD": "600"})
        self.assertEqual(reopened.get_solution("SOL-C2-002")["composition"], {"B-OLD": "200"})
        notices = reopened.list_notices(active_only=True)
        self.assertEqual([n["notice_id"] for n in notices], ["N1"])
        exposure = reopened.roll_exposure("R01")
        self.assertEqual(exposure["status"], "affected")
        loan = reopened.get_loan("L1")
        self.assertEqual(loan["status"], "pending")
        # 幂等记录仍在
        replay = reopened.replay_or_none("OP-PK1", {"op_id": "OP-PK1", "at": B})
        self.assertIsNone(replay)  # 409 不落幂等记录，重试按当前证据重新判定
        replay = reopened.replay_or_none("OP-IMP-1", {"op_id": "OP-IMP-1"})
        self.assertIsNotNone(replay)


if __name__ == "__main__":
    unittest.main(verbosity=2)

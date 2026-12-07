"""HTTP 层集成测试：两台现场台线程内启动，验证封管/闸门/回执丢失/幂等重送。

进程级重启与完整故事线由 examples/run_demo.py 以独立子进程演示；
这里用同库新建 Store 实例模拟重启后的持久化读取。
"""
import os
import shutil
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from filmflow.field_app import build_router  # noqa: E402
from filmflow.httpkit import FaultBoard, make_server, request_json  # noqa: E402
from filmflow.scheduler_app import create_server as create_scheduler_server  # noqa: E402
from filmflow.storage import FieldStore  # noqa: E402
from filmflow.domain import DEMO_BASE_TS  # noqa: E402

SECRET = "test-secret"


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
    status, data = request_json("POST", url.rstrip("/") + path, body=body, timeout=8)
    return status, data


def get(url, path):
    status, data = request_json("GET", url.rstrip("/") + path, timeout=8)
    return status, data


class HandoffHttpTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="ff-http-")
        self.path_d1 = os.path.join(self.tmp, "d1.db")
        self.path_d2 = os.path.join(self.tmp, "d2.db")

        self.store_d2 = FieldStore(self.path_d2)
        self.store_d2.configure_site("D2", "晨光暗房", {})
        self.faults_d2 = FaultBoard()
        self.router_d2 = build_router(self.store_d2, secret=SECRET, faults=self.faults_d2)
        self.srv_d2 = ThreadServer(self.router_d2, self.faults_d2)

        # D1 需要知道 D2 地址后再装配
        self.store_d1 = FieldStore(self.path_d1)
        self.store_d1.configure_site("D1", "文华暗房", {"D2": self.srv_d2.url})
        self.faults_d1 = FaultBoard()
        self.router_d1 = build_router(self.store_d1, secret=SECRET, faults=self.faults_d1)
        self.srv_d1 = ThreadServer(self.router_d1, self.faults_d1)

        self._seed_d2_order()

    def tearDown(self):
        self.srv_d1.stop()
        self.srv_d2.stop()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _seed_d2_order(self):
        order = {
            "order_id": "ORD-T01-D2", "plan_id": "PLAN-T", "tube_id": "T01", "site_id": "D2",
            "visit_seq": 1, "roll_ids": ["R01", "R02"],
            "rolls": [{
                "roll_id": "R01", "label": "R01", "deadline_at": DEMO_BASE_TS + 100000,
                "recipe": [{"step_index": 2, "slot_type": "fix", "min_seconds": 100, "max_seconds": 200}],
            }, {
                "roll_id": "R02", "label": "R02", "deadline_at": DEMO_BASE_TS + 100000,
                "recipe": [{"step_index": 2, "slot_type": "fix", "min_seconds": 100, "max_seconds": 200}],
            }],
            "steps": [{
                "step_index": 2, "slot_type": "fix", "slot_id": "SL-D2-FIX",
                "soak_seconds": 100, "soak_min": 100, "soak_max": 200,
                "enter_at": DEMO_BASE_TS + 850, "remove_at": DEMO_BASE_TS + 950,
                "clean_end_at": DEMO_BASE_TS + 1040,
            }],
            "site_slots": [{
                "slot_id": "SL-D2-FIX", "site_id": "D2", "slot_type": "fix",
                "capacity_rolls": 4, "clean_seconds": 90,
            }],
            "route_summary": [{"site_id": "D1", "order_id": "ORD-T01-D1", "step_indices": [0, 1]}],
            "inbound": {"from_site_id": "D1", "route_id": "RT-D1-D2", "requires_receipt": True},
        }
        status, data = post(self.srv_d2.url, "/api/orders/ingest", order)
        self.assertEqual(status, 200, data)
        self.assertTrue(data["ok"])

    def test_full_handoff_with_lost_receipt_and_idempotent_resend(self):
        # 1) 无回执时目标台禁止入槽
        status, data = post(self.srv_d2.url, "/api/events/enter",
                            {"order_id": "ORD-T01-D2", "step_index": 2, "at": DEMO_BASE_TS + 850})
        self.assertEqual(status, 409)
        self.assertEqual(data["error"]["code"], "handoff_required")

        # 2) 原台先持久封管
        status, data = post(self.srv_d1.url, "/api/tubes/T01/seal",
                            {"order_id": None, "at": DEMO_BASE_TS + 285})
        self.assertEqual(status, 200, data)
        cred = data["seal"]["credential"]

        # 3) 创建授权（重复创建复用同一 handoff）
        status, data = post(self.srv_d1.url, "/api/handoffs",
                            {"tube_id": "T01", "to_site_id": "D2", "route_id": "RT-D1-D2",
                             "at": DEMO_BASE_TS + 290})
        self.assertEqual(status, 200, data)
        self.assertFalse(data["reused"])
        hid = data["handoff"]["handoff_id"]
        status, data2 = post(self.srv_d1.url, "/api/handoffs",
                             {"tube_id": "T01", "to_site_id": "D2", "route_id": "RT-D1-D2"})
        self.assertTrue(data2["reused"])
        self.assertEqual(data2["handoff"]["handoff_id"], hid)

        # 4) 目标台注入丢响应故障；首次送达结果不明
        status, _ = post(self.srv_d2.url, "/api/sim/faults",
                         {"id": "drop1", "method": "POST", "path": "/api/handoffs/inbound",
                          "mode": "drop_response", "once": True})
        self.assertEqual(status, 200)
        status, data = post(self.srv_d1.url, f"/api/handoffs/{hid}/send", {})
        self.assertEqual(status, 200, data)
        self.assertEqual(data["delivery"], "uncertain")
        self.assertEqual(data["handoff"]["status"], "receipt_unknown")

        # 5) 目标端业务已提交，回执已落库
        status, data = get(self.srv_d2.url, "/api/handoffs?direction=in&tube_id=T01")
        self.assertEqual(status, 200)
        inbound = data["handoffs"]
        self.assertEqual(len(inbound), 1)
        self.assertEqual(inbound[0]["status"], "received")
        self.assertEqual(inbound[0]["seal_credential"], cred)
        rid, tok = inbound[0]["receipt_id"], inbound[0]["receipt_token"]

        # 6) 用新 Store 实例打开同一库，模拟现场台重启后的持久读取
        reopened = FieldStore(self.path_d2)
        rows = reopened.list_handoffs(direction="in", tube_id="T01")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["receipt_id"], rid)

        # 7) 重送：幂等返回原回执
        status, data = post(self.srv_d1.url, f"/api/handoffs/{hid}/resend", {})
        self.assertEqual(status, 200, data)
        self.assertEqual(data["delivery"], "delivered")
        self.assertTrue(data["target_response"]["replayed"])
        self.assertEqual(data["target_response"]["receipt"]["receipt_id"], rid)
        self.assertEqual(data["target_response"]["receipt"]["receipt_token"], tok)

        # 8) 目标端仍只有一条 inbound；原台状态闭环
        status, data = get(self.srv_d2.url, "/api/handoffs?direction=in&tube_id=T01")
        self.assertEqual(len(data["handoffs"]), 1)
        status, data = get(self.srv_d1.url, f"/api/handoffs/{hid}")
        self.assertEqual(data["handoff"]["status"], "received")

        # 9) 回执到位后目标台允许入槽
        status, data = post(self.srv_d2.url, "/api/events/enter",
                            {"order_id": "ORD-T01-D2", "step_index": 2, "at": DEMO_BASE_TS + 850})
        self.assertEqual(status, 200, data)
        self.assertTrue(data["ok"])

    def test_bad_seal_credential_rejected(self):
        # 伪造凭据直接送目标台
        envelope = {
            "handoff_id": "HO-FAKE-1", "tube_id": "T01", "from_site_id": "D1",
            "to_site_id": "D2", "route_id": "RT-D1-D2",
            "seal_credential": "SF1.aW52YWxpZA.deadbeef",
        }
        status, data = post(self.srv_d2.url, "/api/handoffs/inbound", envelope)
        self.assertEqual(status, 401)
        self.assertEqual(data["error"]["code"], "bad_seal_credential")


class SchedulerApiTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="ff-sched-")
        self.server = create_scheduler_server(os.path.join(self.tmp, "s.db"), "127.0.0.1", 0)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_seed_plan_evaluate_flow(self):
        status, data = post(self.url, "/api/demo/seed", {})
        self.assertEqual(status, 200, data)
        self.assertEqual(data["counts"]["rolls"], 6)
        status, data = post(self.url, "/api/plans", {"now": DEMO_BASE_TS})
        self.assertEqual(status, 200, data)
        self.assertTrue(data["feasible"])
        self.assertEqual(data["plan"]["tube_count"], 2)
        status, data = post(self.url, "/api/plans/evaluate",
                            {"now": DEMO_BASE_TS, "roll_ids": ["R01"],
                             "deadline_offset_seconds": 900})
        self.assertEqual(status, 200)
        self.assertFalse(data["feasible"])
        self.assertEqual(data["unsettled"][0]["slot_type"], "wash")


if __name__ == "__main__":
    unittest.main(verbosity=2)

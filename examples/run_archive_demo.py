#!/usr/bin/env python3
"""可复跑示例：底片收档 → 预约 → 换夹 → 换夹后仍按新夹领取 → 归还。

一条命令跑完底片借阅故事线（纯数据模拟，不接任何真实设备/传感器）：
  1. 启动两个暗房现场台（8111/8112）与一个独立的底片档案借阅台（8113），
     三进程各持自己的 SQLite 库；
  2. 现场台录入两卷胶片的完整处理实绩（配方每步都有合格实际取出），
     档案台从现场台核实证据后收档（演示证据缺失/同卷重复被拒）；
  3. 学生按「卷+帧号」预约，系统一次锁定覆盖申请帧的现存夹；
     演示夹逃逸拒绝、同夹占用互斥、待领取单取消；
  4. 管理员整批换夹：在库夹沿帧间裁开/跨卷重装到新夹，
     演示分区不匹配、退役编号复用、待领取单许可被破坏时整批失败；
  5. 换夹成功后，待领取单对应夹已迁移——查询「当前该交哪些夹」并领取，
     交付清单按当时实际帧范围快照；演示已出借夹不能再换夹；
  6. 重启档案台（同库/同端口）证明状态与幂等记录持久；
  7. 按原交付清单整单归还（期间其他夹又换过，历史交付不变），
     并演示同号同内容重送返回原结果、同号改内容拒绝。

用法:
    python3 examples/run_archive_demo.py
    python3 examples/run_archive_demo.py --keep     # 跑完保留服务
"""
from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from filmflow.domain import DEMO_BASE_TS, clock_label  # noqa: E402
from filmflow.httpkit import TransportError, request_json  # noqa: E402

RUNTIME = ROOT / "runtime" / "archive_demo"
LOGDIR = RUNTIME / "logs"
PIDD = RUNTIME / "pids"

PORTS = {"D1": 8111, "D2": 8112, "ARC": 8113}
URLS = {k: f"http://127.0.0.1:{p}" for k, p in PORTS.items()}
SECRET = "filmflow-demo-seal-secret"
B = DEMO_BASE_TS

FAILURES: list[str] = []


def banner(title: str) -> None:
    print("\n" + "=" * 94)
    print(f"  {title}")
    print("=" * 94, flush=True)


def step(msg: str) -> None:
    print(f"  ▸ {msg}", flush=True)


def say(msg: str = "") -> None:
    print(msg, flush=True)


def check(cond: bool, msg: str) -> bool:
    print(f"  [{'PASS' if cond else 'FAIL'}] {msg}", flush=True)
    if not cond:
        FAILURES.append(msg)
    return cond


def t(ts: int) -> str:
    return clock_label(int(ts), B)


def req(base: str, method: str, path: str, body=None, timeout: float = 10.0):
    try:
        return request_json(method, base.rstrip("/") + path, body=body, timeout=timeout)
    except TransportError as exc:
        raise RuntimeError(f"调用 {method} {base.rstrip() + path} 传输失败: {exc}") from exc


def must(base: str, method: str, path: str, body=None, expected: int = 200):
    status, data = req(base, method, path, body)
    if status != expected:
        raise AssertionError(
            f"{method} {path} 期望 {expected} 实得 {status}: "
            f"{json.dumps(data, ensure_ascii=False)[:900]}")
    if isinstance(data, dict) and data.get("ok") is False:
        raise AssertionError(f"{method} {path} 业务失败: {json.dumps(data, ensure_ascii=False)[:900]}")
    return data


# ---------------------------------------------------------------------------
# 进程管理
# ---------------------------------------------------------------------------
PROCS: dict[str, subprocess.Popen] = {}
LOG_HANDLES: dict[str, object] = {}
CMDS: dict[str, list[str]] = {}


def _pid_alive(pid: int) -> bool:
    try:
        return os.path.exists(f"/proc/{pid}")
    except Exception:
        return False


def cleanup_previous() -> None:
    if PIDD.exists():
        for pf in PIDD.glob("*.pid"):
            try:
                pid = int(pf.read_text().strip())
                cmdline = Path(f"/proc/{pid}/cmdline").read_bytes().replace(b"\0", b" ").decode(errors="replace")
                if "filmflow" in cmdline and _pid_alive(pid):
                    os.kill(pid, signal.SIGTERM)
                    time.sleep(0.3)
                    if _pid_alive(pid):
                        os.kill(pid, signal.SIGKILL)
            except (ProcessLookupError, FileNotFoundError, ValueError, PermissionError):
                pass
    import shutil
    if RUNTIME.exists():
        shutil.rmtree(RUNTIME, ignore_errors=True)
    LOGDIR.mkdir(parents=True, exist_ok=True)
    PIDD.mkdir(parents=True, exist_ok=True)


def build_commands() -> None:
    py = sys.executable
    os.environ["PYTHONPATH"] = str(ROOT) + (
        os.pathsep + os.environ["PYTHONPATH"] if os.environ.get("PYTHONPATH") else "")
    os.environ["FILMFLOW_SEAL_SECRET"] = SECRET
    CMDS["D1"] = [py, "-m", "filmflow.field_app",
                  "--db", str(RUNTIME / "field_d1.db"), "--site-id", "D1",
                  "--site-name", "文华暗房", "--host", "127.0.0.1",
                  "--port", str(PORTS["D1"]), "--peer", f"D2={URLS['D2']}"]
    CMDS["D2"] = [py, "-m", "filmflow.field_app",
                  "--db", str(RUNTIME / "field_d2.db"), "--site-id", "D2",
                  "--site-name", "晨光暗房", "--host", "127.0.0.1",
                  "--port", str(PORTS["D2"]), "--peer", f"D1={URLS['D1']}"]
    CMDS["ARC"] = [py, "-m", "filmflow.archive_app",
                   "--db", str(RUNTIME / "archive.db"), "--host", "127.0.0.1",
                   "--port", str(PORTS["ARC"]),
                   "--station", f"D1={URLS['D1']}", "--station", f"D2={URLS['D2']}"]


def start_proc(name: str) -> None:
    log_path = LOGDIR / f"{name}.log"
    lf = open(log_path, "ab", buffering=0)
    LOG_HANDLES[name] = lf
    p = subprocess.Popen(CMDS[name], cwd=str(ROOT), stdout=lf, stderr=subprocess.STDOUT,
                         stdin=subprocess.DEVNULL, env=os.environ.copy(), start_new_session=True)
    PROCS[name] = p
    (PIDD / f"{name}.pid").write_text(str(p.pid))
    deadline = time.time() + 25
    while time.time() < deadline:
        if p.poll() is not None:
            raise RuntimeError(f"{name} 提前退出，见 {log_path}\n{log_path.read_text(errors='replace')[-2000:]}")
        try:
            status, data = request_json("GET", URLS[name] + "/api/health", timeout=2)
            if status == 200 and data.get("ok"):
                return
        except TransportError:
            pass
        time.sleep(0.25)
    raise RuntimeError(f"{name} 健康检查超时")


def stop_proc(name: str) -> None:
    p = PROCS.get(name)
    if not p:
        return
    try:
        os.killpg(os.getpgid(p.pid), signal.SIGTERM)
    except (ProcessLookupError, PermissionError):
        p.terminate()
    try:
        p.wait(timeout=8)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(os.getpgid(p.pid), signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            p.kill()
        p.wait(timeout=5)
    PROCS.pop(name, None)
    lf = LOG_HANDLES.pop(name, None)
    if lf:
        lf.close()


def restart_proc(name: str) -> None:
    stop_proc(name)
    time.sleep(0.5)
    start_proc(name)


def stop_all() -> None:
    for name in list(PROCS):
        stop_proc(name)


# ---------------------------------------------------------------------------
# 现场实绩准备
# ---------------------------------------------------------------------------
RECIPE = [
    {"step_index": 0, "slot_type": "develop", "min_seconds": 200, "max_seconds": 260},
    {"step_index": 1, "slot_type": "stop", "min_seconds": 30, "max_seconds": 60},
    {"step_index": 2, "slot_type": "fix", "min_seconds": 300, "max_seconds": 420},
    {"step_index": 3, "slot_type": "wash", "min_seconds": 600, "max_seconds": 900},
]


def record_qualified_roll(base: str, order_id: str, roll_id: str) -> None:
    """摄入处理单（载荷含该卷配方），并登记四步全部合格的入槽/取出实绩。"""
    steps = [{
        "step_index": s["step_index"], "slot_type": s["slot_type"],
        "slot_id": f"SL-{roll_id}-{s['step_index']}",
        "soak_seconds": (s["min_seconds"] + s["max_seconds"]) // 2,
        "soak_min": s["min_seconds"], "soak_max": s["max_seconds"],
    } for s in RECIPE]
    must(base, "POST", "/api/orders/ingest", {
        "order_id": order_id, "plan_id": "PLAN-A", "tube_id": f"T-{roll_id}",
        "site_id": "D1" if base == URLS["D1"] else "D2", "visit_seq": 0,
        "roll_ids": [roll_id],
        "rolls": [{"roll_id": roll_id, "label": roll_id,
                   "deadline_at": B + 20000, "recipe": RECIPE}],
        "steps": steps, "site_slots": [], "route_summary": []})
    soak = {0: 230, 1: 45, 2: 360, 3: 720}
    for idx, seconds in soak.items():
        enter_at = B + idx * 1200
        must(base, "POST", "/api/events/enter",
             {"order_id": order_id, "step_index": idx, "at": enter_at})
        r = must(base, "POST", "/api/events/remove",
                 {"order_id": order_id, "step_index": idx, "at": enter_at + seconds,
                  "rolls": [{"roll_id": roll_id, "at": enter_at + seconds}]})
        assert r["verdict_counts"]["within"] == 1, r["verdict_counts"]


# ---------------------------------------------------------------------------
# 演示主线
# ---------------------------------------------------------------------------
def run() -> None:
    cleanup_previous()
    build_commands()

    banner("阶段 0  启动三个独立后端：两个现场台 + 一个底片档案借阅台（各持自己的 SQLite 库）")
    for name in ("D1", "D2", "ARC"):
        start_proc(name)
        h = must(URLS[name], "GET", "/api/health")
        step(f"{name:4s} 就绪 service={h['service']} db={Path(h['db']).name}")

    banner("阶段 1  现场台录入两卷冲洗实绩（配方四步均有合格实际取出）")
    record_qualified_roll(URLS["D1"], "ORD-R01-D1", "R01")
    record_qualified_roll(URLS["D2"], "ORD-R02-D2", "R02")
    step("R01（D1，共 12 帧）、R02（D2，共 8 帧）每步取出 verdict 均为 within")

    # 反例：无证据收档
    st, data = req(URLS["ARC"], "POST", "/api/rolls/intake",
                   {"op_id": "INT-NOPE", "roll_id": "R99", "total_frames": 6,
                    "initial_folder_id": "F99", "at": B})
    check(st == 409 and data["error"]["code"] in ("qualified_evidence_missing", "recipe_missing"),
          f"无现场证据的卷不能收档: HTTP {st} {data.get('error', {}).get('code')}")

    banner("阶段 2  收档：档案台从对应现场台核实每步合格取出，登记卷号/总帧数/初始夹")
    i1 = must(URLS["ARC"], "POST", "/api/rolls/intake",
              {"op_id": "INT-R01", "roll_id": "R01", "total_frames": 12,
               "initial_folder_id": "F01", "at": B})
    check(i1["qualified_step_indices"] == [0, 1, 2, 3],
          f"R01 收档，四步证据齐全: {i1['qualified_step_indices']}，初始夹 F01 含帧 1-12")
    i2 = must(URLS["ARC"], "POST", "/api/rolls/intake",
              {"op_id": "INT-R02", "roll_id": "R02", "total_frames": 8,
               "initial_folder_id": "F02", "at": B})
    check(i2["folder"]["ranges"] == [{"roll_id": "R02", "start_frame": 1, "end_frame": 8}],
          "R02 收档，初始夹 F02 含帧 1-8（帧号从 1 起）")
    # 同卷只收一次
    st, data = req(URLS["ARC"], "POST", "/api/rolls/intake",
                   {"op_id": "INT-R01-AGAIN", "roll_id": "R01", "total_frames": 12,
                    "initial_folder_id": "F01X", "at": B})
    check(st == 409 and data["error"]["code"] == "roll_already_archived",
          "同一卷只收一次，重复收档 409")
    # 幂等重送（此时不再需要现场台在线也能返回原结果）
    replay = must(URLS["ARC"], "POST", "/api/rolls/intake",
                  {"op_id": "INT-R01", "roll_id": "R01", "total_frames": 12,
                   "initial_folder_id": "F01", "at": B})
    check(replay.get("replayed") is True, "同号同内容重送收档请求，返回原结果（replayed=true）")

    banner("阶段 3  学生按卷+帧号预约；系统一次锁定覆盖申请帧的现存夹")
    # 夹逃逸：申请 R01 帧1-4 但许可不含夹内其他帧
    st, data = req(URLS["ARC"], "POST", "/api/loans", {
        "op_id": "LN-BAD", "loan_id": "L-BAD",
        "requested": [{"roll_id": "R01", "start_frame": 1, "end_frame": 4}],
        "permitted": [{"roll_id": "R01", "start_frame": 1, "end_frame": 4}], "at": B})
    check(st == 409 and data["error"]["code"] == "folder_escape",
          f"夹内其他帧不在许可内 → 拒绝（folder_escape）: HTTP {st}")

    # 合法预约 L1：申请 R01 帧 1-6，许可 R01 全卷 → 锁 F01
    l1 = must(URLS["ARC"], "POST", "/api/loans", {
        "op_id": "LN-L1", "loan_id": "L1",
        "requested": [{"roll_id": "R01", "start_frame": 1, "end_frame": 6}],
        "permitted": [{"roll_id": "R01", "start_frame": 1, "end_frame": 12}], "at": B})
    check(l1["loan"]["locked_folder_ids"] == ["F01"],
          f"L1 预约接受，一次锁定现存夹 {l1['loan']['locked_folder_ids']}")

    # 同夹占用互斥：L2 也要 F01
    st, data = req(URLS["ARC"], "POST", "/api/loans", {
        "op_id": "LN-L2", "loan_id": "L2",
        "requested": [{"roll_id": "R01", "frames": [10]}],
        "permitted": [{"roll_id": "R01", "start_frame": 1, "end_frame": 12}], "at": B})
    check(st == 409 and data["error"]["code"] == "folder_busy",
          "同一夹不能同时供两张有效借阅单占用 → L2 被拒（folder_busy）")

    # 跨卷预约 L3：R01帧12 + R02帧3 → 锁 F01、F02（F01 被 L1 占，故先演示取消一张临时单）
    ltmp = must(URLS["ARC"], "POST", "/api/loans", {
        "op_id": "LN-LT", "loan_id": "LT",
        "requested": [{"roll_id": "R02", "frames": [8]}],
        "permitted": [{"roll_id": "R02", "start_frame": 1, "end_frame": 8}], "at": B})
    check(ltmp["loan"]["locked_folder_ids"] == ["F02"], "LT 预约 R02帧8，锁定 F02")
    must(URLS["ARC"], "POST", "/api/loans/LT/cancel", {"op_id": "CN-LT", "at": B})
    plan_lt = must(URLS["ARC"], "GET", "/api/loans/LT/delivery-plan")
    check(plan_lt["status"] == "cancelled", "待领取单 LT 可取消，锁释放")

    banner("阶段 4  管理员整批换夹：在库夹沿帧间裁开/跨卷重装到新夹（含失败回滚演示）")
    # 4.1 分区不匹配：漏帧 → 整批失败
    st, data = req(URLS["ARC"], "POST", "/api/remounts", {
        "op_id": "RM-BAD", "source_folder_ids": ["F02"],
        "new_folders": [
            {"folder_id": "F21", "strips": [{"roll_id": "R02", "start_frame": 1, "end_frame": 4}]},
            {"folder_id": "F22", "strips": [{"roll_id": "R02", "start_frame": 5, "end_frame": 7}]}],
        "at": B + 10})
    check(st == 409 and data["error"]["code"] == "partition_mismatch"
          and data["error"]["missing_frames"] == [{"roll_id": "R02", "frame": 8}],
          "原夹每帧必须恰好进入一个新夹：漏帧 8 → 整批失败，F02 保持在库")
    f02 = must(URLS["ARC"], "GET", "/api/folders/F02")["folder"]
    check(f02["status"] == "in_stock", "失败的重装没有留下中间态，F02 仍在库")

    # 4.2 待领取单条件被破坏：把 L1 申请帧与许可外的 R02 混到同一夹 → 整批失败
    st, data = req(URLS["ARC"], "POST", "/api/remounts", {
        "op_id": "RM-MIX", "source_folder_ids": ["F01", "F02"],
        "new_folders": [
            {"folder_id": "F31", "strips": [
                {"roll_id": "R01", "start_frame": 1, "end_frame": 6},
                {"roll_id": "R02", "start_frame": 1, "end_frame": 2}]},
            {"folder_id": "F32", "strips": [
                {"roll_id": "R01", "start_frame": 7, "end_frame": 12},
                {"roll_id": "R02", "start_frame": 3, "end_frame": 8}]}],
        "at": B + 20})
    check(st == 409 and data["error"]["code"] == "remount_permit_violation",
          f"换夹后 L1 需领取的夹混入许可外帧 → 整批失败: HTTP {st}")

    # 4.3 成功换夹：F01 裁成 F11(R01:1-6)/F12(R01:7-12)；F02 裁成 F21/F22
    rm = must(URLS["ARC"], "POST", "/api/remounts", {
        "op_id": "RM-1", "source_folder_ids": ["F01", "F02"],
        "new_folders": [
            {"folder_id": "F11", "strips": [{"roll_id": "R01", "start_frame": 1, "end_frame": 6}]},
            {"folder_id": "F12", "strips": [{"roll_id": "R01", "start_frame": 7, "end_frame": 12}]},
            {"folder_id": "F21", "strips": [{"roll_id": "R02", "start_frame": 1, "end_frame": 4}]},
            {"folder_id": "F22", "strips": [{"roll_id": "R02", "start_frame": 5, "end_frame": 8}]}],
        "at": B + 30})
    check(sorted(rm["retired_folder_ids"]) == ["F01", "F02"], "F01/F02 整批退役")
    check(rm["lock_migration"] == {"L1": ["F11"]},
          f"待领取单 L1 的锁随换夹迁移到新夹: {rm['lock_migration']}")

    # 退役编号不能复用
    st, data = req(URLS["ARC"], "POST", "/api/remounts", {
        "op_id": "RM-REUSE", "source_folder_ids": ["F12"],
        "new_folders": [
            {"folder_id": "F01", "strips": [{"roll_id": "R01", "start_frame": 7, "end_frame": 12}]}],
        "at": B + 40})
    check(st == 409 and data["error"]["code"] == "folder_id_reused",
          "退役编号 F01 不能复用 → 409")

    banner("阶段 5  换夹后领取：查询预约当前该交哪些夹，按新夹实际帧范围整单出库")
    plan = must(URLS["ARC"], "GET", "/api/loans/L1/delivery-plan")
    check(plan["status"] == "pending" and [f["folder_id"] for f in plan["folders"]] == ["F11"],
          f"L1 当前该交的夹已变为 F11（不再是退役的 F01）: {[f['folder_id'] for f in plan['folders']]}")
    check(plan["folders"][0]["ranges"] == [{"roll_id": "R01", "start_frame": 1, "end_frame": 6}],
          "交付预览给出 F11 的实际帧范围 R01:1-6")

    pk = must(URLS["ARC"], "POST", "/api/loans/L1/pickup", {"op_id": "PK-L1", "at": B + 50})
    check(pk["manifest"] == [{
        "folder_id": "F11",
        "ranges": [{"roll_id": "R01", "start_frame": 1, "end_frame": 6}],
        "frame_count": 6}], "整单出库，交付清单按当时实际帧范围快照: " + json.dumps(pk["manifest"], ensure_ascii=False))
    lent = must(URLS["ARC"], "GET", "/api/folders/lent")["folders"]
    check([f["folder_id"] for f in lent] == ["F11"], f"已借出夹查询: {[f['folder_id'] for f in lent]}")

    # 已出借夹不能参与重装
    st, data = req(URLS["ARC"], "POST", "/api/remounts", {
        "op_id": "RM-LENT", "source_folder_ids": ["F11"],
        "new_folders": [
            {"folder_id": "F91", "strips": [{"roll_id": "R01", "start_frame": 1, "end_frame": 6}]}],
        "at": B + 60})
    check(st == 409 and data["error"]["code"] == "folder_lent",
          "已出借的 F11 不能参与换夹 → 409")
    st, data = req(URLS["ARC"], "POST", "/api/loans/L1/cancel", {"op_id": "CN-L1", "at": B + 61})
    check(st == 409 and data["error"]["code"] == "invalid_loan_state",
          "出库后不能通过取消改掉历史交付 → 409")

    banner("阶段 6  重启档案借阅台（同 db/同端口/同参数）：状态与幂等记录全部持久")
    restart_proc("ARC")
    loan = must(URLS["ARC"], "GET", "/api/loans/L1")["loan"]
    check(loan["status"] == "lent" and loan["locked_folder_ids"] == ["F11"],
          "重启后 L1 仍为已出库、锁夹 F11")
    pk_replay = must(URLS["ARC"], "POST", "/api/loans/L1/pickup", {"op_id": "PK-L1", "at": B + 50})
    check(pk_replay.get("replayed") is True and pk_replay["delivery_id"] == pk["delivery_id"],
          "重送领取请求返回原交付结果（同一 delivery_id，replayed=true）")
    st, data = req(URLS["ARC"], "POST", "/api/loans/L1/pickup",
                   {"op_id": "PK-L1", "at": B + 999})
    check(st == 409 and data["error"]["code"] == "idempotency_conflict",
          "同号改内容重送被拒绝（idempotency_conflict）")

    banner("阶段 7  其他夹继续换夹；L1 按原交付清单整单归还，历史交付不被重装改写")
    rm2 = must(URLS["ARC"], "POST", "/api/remounts", {
        "op_id": "RM-2", "source_folder_ids": ["F12"],
        "new_folders": [
            {"folder_id": "F13", "strips": [{"roll_id": "R01", "start_frame": 7, "end_frame": 9}]},
            {"folder_id": "F14", "strips": [{"roll_id": "R01", "start_frame": 10, "end_frame": 12}]}],
        "at": B + 70})
    check(sorted(nf["folder_id"] for nf in rm2["new_folders"]) == ["F13", "F14"],
          "在库夹 F12 可继续裁成 F13/F14（出借中的 F11 不受影响）")

    # 错误清单归还被拒
    st, data = req(URLS["ARC"], "POST", "/api/loans/L1/return", {
        "op_id": "RT-BAD", "at": B + 80,
        "returned": [{"folder_id": "F11",
                      "ranges": [{"roll_id": "R01", "start_frame": 1, "end_frame": 5}]}]})
    check(st == 409 and data["error"]["code"] == "manifest_mismatch",
          "归还清单与原交付不一致 → 拒绝（manifest_mismatch）")

    ret = must(URLS["ARC"], "POST", "/api/loans/L1/return", {"op_id": "RT-L1", "at": B + 90})
    check(ret["status"] == "returned"
          and ret["returned_manifest"][0]["folder_id"] == "F11"
          and ret["returned_manifest"][0]["ranges"]
          == [{"roll_id": "R01", "start_frame": 1, "end_frame": 6}],
          "按原交付清单整单归还成功（即使期间 F12 已换夹，F11 历史交付不变）")
    folders = {f["folder_id"]: f["status"] for f in must(URLS["ARC"], "GET", "/api/folders")["folders"]}
    check(folders["F11"] == "in_stock" and folders["F01"] == "retired",
          f"归还后 F11 回到在库；F01 保持退役: {folders}")

    banner("阶段 8  审计查询：借阅单、历次实际交付、换夹历史")
    deliveries = must(URLS["ARC"], "GET", "/api/deliveries")["deliveries"]
    check(len(deliveries) == 1 and deliveries[0]["delivery_id"] == pk["delivery_id"]
          and deliveries[0]["returned_at"] is not None,
          "历次实际交付可查，含领取/归还时刻与不可变清单快照")
    remounts = must(URLS["ARC"], "GET", "/api/remounts")["remounts"]
    check(len(remounts) == 2,
          f"成功换夹共 {len(remounts)} 批（失败批次不留痕），锁迁移记录可审计: "
          + json.dumps([r["lock_migration"] for r in remounts], ensure_ascii=False))
    rolls = must(URLS["ARC"], "GET", "/api/rolls")["rolls"]
    check({r["roll_id"] for r in rolls} == {"R01", "R02"},
          "收档卷清单含证据快照（recipe/evidence/fetch_log 随库持久）")

    banner("演示结论")
    say("  已验证：收档须每步合格现场证据、同卷只收一次；预约整夹锁定/许可边界/占用互斥；")
    say("          换夹分区不变量与待领取单条件重检（失败整批回滚、退役号不复用）；")
    say("          换夹后待领取单按新夹领取并快照实际帧范围；出库夹锁定不可换夹/不可取消；")
    say("          按原交付清单整单归还；写操作 op_id 幂等、同号改内容拒绝；重启后状态延续。")
    say("          借阅期间现场台无需在线——证据在收档时已核实并快照。全部为数据模拟。")


def main() -> int:
    keep = "--keep" in sys.argv
    try:
        run()
    except Exception as exc:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        print(f"\n[DEMO ERROR] {exc}", file=sys.stderr)
        FAILURES.append(f"演示脚本异常: {exc}")
    finally:
        if keep:
            print("\n[keep] 服务保持运行：")
            for name, url in URLS.items():
                print(f"   {name:4s} {url}   日志: {LOGDIR / (name + '.log')}")
        else:
            stop_all()
            print(f"\n服务已停止。数据库与日志保留在: {RUNTIME}")
    if FAILURES:
        print(f"\n===== 演示存在 {len(FAILURES)} 个失败断言 =====")
        for f in FAILURES:
            print("  - " + f)
        return 1
    print("\n===== ARCHIVE DEMO PASSED：所有断言通过 =====")
    return 0


if __name__ == "__main__":
    sys.exit(main())

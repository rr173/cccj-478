#!/usr/bin/env python3
"""可复跑示例：药液批次追溯与停借判定——旧液经转移和补配后，
迟报或来源更正怎样改变可交付结果。

纯数据模拟（不接任何真实设备）：启动一个暗房现场台（8121）与一个独立的
底片档案借阅台（8123），各持自己的 SQLite 库。故事线：

  1. 药液台账：登记加入（原液批号+正整数毫升）、容器间转移（均匀混合、
     按比例同时扣减/增加、余额不足整笔拒绝）、弃置、补配；每份变动后的
     非空药液获得可供现场台引用的编号；容器排空后重新加注复用。
  2. 现场台把药液编号记进实际入槽记录（断开档案台也能登记）；档案台按
     配置的现场台导入入槽及对应取出实绩——只把药液关联到实际取出记录
     所列的卷，允许迟报与重复导入；编号未知 → 缺证。
  3. 质检登记停借通知（问题批号 + 最低体积分数，等于下限也命中）；
     领取时检查本次实交的整个档案夹，夹内任一卷受影响/缺证即暂停整单，
     预约保留；解除通知/另一份仍生效通知的行为。
  4. 来源更正：补配登记的批号改认后，该笔加入影响的每一份药液（含早已
     用过/倒空的）按新来源重算——已发生的交付不改写，但未归还交付进入
     召回清单，后续领取立即按当前证据判定。
  5. 迟报改变可交付结果：取出实绩迟报导入前，整夹可交付；迟报导入后，
     同夹另一卷被关联到问题药液，整单暂停——哪怕只申请了同夹的其他底片。
  6. 现场台离线后判定照常（已导入记录无需在线）；档案台重启状态延续；
     全部写操作 op_id 幂等，同号改内容拒绝。

用法:
    python3 examples/run_solution_demo.py
    python3 examples/run_solution_demo.py --keep     # 跑完保留服务便于 curl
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

RUNTIME = ROOT / "runtime" / "solution_demo"
LOGDIR = RUNTIME / "logs"
PIDD = RUNTIME / "pids"

PORTS = {"D1": 8121, "ARC": 8123}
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


def req(base, method, path, body=None, timeout=10.0):
    try:
        return request_json(method, base.rstrip("/") + path, body=body, timeout=timeout)
    except TransportError as exc:
        raise RuntimeError(f"调用 {method} {base}{path} 传输失败: {exc}") from exc


def must(base, method, path, body=None, expected=200):
    status, data = req(base, method, path, body)
    if status != expected:
        raise AssertionError(
            f"{method} {path} 期望 {expected} 实得 {status}: "
            f"{json.dumps(data, ensure_ascii=False)[:900]}")
    if isinstance(data, dict) and data.get("ok") is False:
        raise AssertionError(f"{method} {path} 业务失败: {json.dumps(data, ensure_ascii=False)[:900]}")
    return data


def j(obj) -> str:
    return json.dumps(obj, ensure_ascii=False)


# ---------------------------------------------------------------------------
# 进程管理（与 run_archive_demo.py 同款）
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
                  "--port", str(PORTS["D1"])]
    CMDS["ARC"] = [py, "-m", "filmflow.archive_app",
                   "--db", str(RUNTIME / "archive.db"), "--host", "127.0.0.1",
                   "--port", str(PORTS["ARC"]),
                   "--station", f"D1={URLS['D1']}"]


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
    {"step_index": 0, "slot_type": "develop", "min_seconds": 100, "max_seconds": 200},
    {"step_index": 1, "slot_type": "fix", "min_seconds": 300, "max_seconds": 400},
]


def ingest_order(roll_id: str) -> None:
    steps = [{
        "step_index": s["step_index"], "slot_type": s["slot_type"],
        "slot_id": f"SL-{roll_id}-{s['step_index']}",
        "soak_seconds": (s["min_seconds"] + s["max_seconds"]) // 2,
        "soak_min": s["min_seconds"], "soak_max": s["max_seconds"],
    } for s in RECIPE]
    must(URLS["D1"], "POST", "/api/orders/ingest", {
        "order_id": f"ORD-{roll_id}", "plan_id": "PLAN-A", "tube_id": f"T-{roll_id}",
        "site_id": "D1", "visit_seq": 0, "roll_ids": [roll_id],
        "rolls": [{"roll_id": roll_id, "label": roll_id,
                   "deadline_at": B + 20000, "recipe": RECIPE}],
        "steps": steps, "site_slots": [], "route_summary": []})


def enter(roll_id: str, step_index: int, at: int, solution_id: str | None = None) -> None:
    body = {"order_id": f"ORD-{roll_id}", "step_index": step_index, "at": at}
    if solution_id:
        body["solution_id"] = solution_id
    must(URLS["D1"], "POST", "/api/events/enter", body)


def remove(roll_id: str, step_index: int, at: int, reported_at: int | None = None) -> None:
    body = {"order_id": f"ORD-{roll_id}", "step_index": step_index, "at": at,
            "rolls": [{"roll_id": roll_id, "at": at}]}
    if reported_at is not None:
        body["reported_at"] = reported_at
    r = must(URLS["D1"], "POST", "/api/events/remove", body)
    assert r["verdict_counts"]["within"] == 1, r["verdict_counts"]


def record_roll(roll_id: str, solution_id: str | None) -> None:
    """两步配方全部合格；step0 入槽可带药液编号（断开档案台也能登记）。"""
    ingest_order(roll_id)
    enter(roll_id, 0, B + 100, solution_id=solution_id)
    remove(roll_id, 0, B + 250)
    enter(roll_id, 1, B + 1000)
    remove(roll_id, 1, B + 1350)


def intake(roll_id: str, folder_id: str, frames: int):
    return must(URLS["ARC"], "POST", "/api/rolls/intake", {
        "op_id": f"INT-{roll_id}", "roll_id": roll_id,
        "total_frames": frames, "initial_folder_id": folder_id, "at": B + 10})


def loan(loan_id: str, requested, permitted):
    return must(URLS["ARC"], "POST", "/api/loans", {
        "op_id": f"LN-{loan_id}", "loan_id": loan_id,
        "requested": requested, "permitted": permitted, "at": B + 20})


# ---------------------------------------------------------------------------
# 演示主线
# ---------------------------------------------------------------------------
def run() -> None:
    cleanup_previous()
    build_commands()

    banner("阶段 0  启动两个独立后端：现场台 D1（8121）+ 底片档案借阅台（8123），各持自己的 SQLite 库")
    for name in ("D1", "ARC"):
        start_proc(name)
        h = must(URLS[name], "GET", "/api/health")
        step(f"{name:4s} 就绪 service={h['service']} db={Path(h['db']).name}")

    banner("阶段 1  药液台账：加入/转移/补配/弃置；非空药液发编号；余额不足整笔拒绝")
    r = must(URLS["ARC"], "POST", "/api/solutions/adds", {
        "op_id": "ADD-OP-1", "add_id": "ADD-1", "container_id": "C1",
        "batch_id": "B-OLD", "volume_ml": 1000, "at": B + 1})
    check(r["solutions"][0]["solution_id"] == "SOL-C1-001"
          and r["container"]["composition"] == {"B-OLD": "1000"},
          f"加入 1000ml 旧液 B-OLD → C1，发编号 {r['solutions'][0]['solution_id']}（100% B-OLD）")

    r = must(URLS["ARC"], "POST", "/api/solutions/transfers", {
        "op_id": "TR-OP-1", "transfer_id": "TR-1", "from_container_id": "C1",
        "to_container_id": "C2", "volume_ml": 400, "at": B + 2})
    check([s["solution_id"] for s in r["solutions"]] == ["SOL-C1-002", "SOL-C2-001"]
          and r["source_container"]["total_ml"] == "600"
          and r["target_container"]["total_ml"] == "400",
          "转移 400ml C1→C2：同一事务同时扣减来源/增加目标，"
          f"双方各得新编号 {j([s['solution_id'] for s in r['solutions']])}")

    r = must(URLS["ARC"], "POST", "/api/solutions/adds", {
        "op_id": "ADD-OP-2", "add_id": "ADD-2", "container_id": "C1",
        "batch_id": "B-NEW", "volume_ml": 600, "at": B + 3})
    check(r["container"]["composition"] == {"B-NEW": "600", "B-OLD": "600"}
          and r["container"]["composition_percent"] == {"B-NEW": 50.0, "B-OLD": 50.0},
          "补配 600ml 新液 B-NEW → C1：均匀混合后 SOL-C1-003 = 50% B-OLD / 50% B-NEW")

    r = must(URLS["ARC"], "POST", "/api/solutions/discards", {
        "op_id": "DIS-OP-1", "discard_id": "DIS-1", "container_id": "C2",
        "volume_ml": 200, "at": B + 4})
    check(r["container"]["total_ml"] == "200"
          and r["solutions"][0]["solution_id"] == "SOL-C2-002",
          "弃置 200ml：C2 剩 200ml 100% B-OLD（SOL-C2-002），移出与留下比例相同")

    st, d = req(URLS["ARC"], "POST", "/api/solutions/transfers", {
        "op_id": "TR-OP-X", "transfer_id": "TR-X", "from_container_id": "C2",
        "to_container_id": "C1", "volume_ml": 500, "at": B + 5})
    check(st == 409 and d["error"]["code"] == "insufficient_volume"
          and d["error"]["available_ml"] == "200",
          f"余额不足整笔拒绝：C2 只有 200ml，转 500ml → HTTP {st} insufficient_volume")
    st, d = req(URLS["ARC"], "POST", "/api/solutions/adds", {
        "op_id": "ADD-OP-BAD", "add_id": "ADD-BAD", "container_id": "C9",
        "batch_id": "B-X", "volume_ml": 2.5, "at": B + 5})
    check(st == 400 and d["error"]["code"] == "bad_volume",
          "体积必须为正整数毫升：2.5 → 400 bad_volume")

    r = must(URLS["ARC"], "POST", "/api/solutions/adds", {
        "op_id": "ADD-OP-3", "add_id": "ADD-3", "container_id": "C3",
        "batch_id": "B-NEW", "volume_ml": 500, "at": B + 6})
    check(r["solutions"][0]["solution_id"] == "SOL-C3-001",
          "C3 加注 500ml B-NEW → SOL-C3-001（干净对照组）")

    # 同号同内容重送：返回原结果
    replay = must(URLS["ARC"], "POST", "/api/solutions/adds", {
        "op_id": "ADD-OP-1", "add_id": "ADD-1", "container_id": "C1",
        "batch_id": "B-OLD", "volume_ml": 1000, "at": B + 1})
    check(replay.get("replayed") is True, "台账写操作 op_id 幂等：同号同内容重送返回原结果")

    banner("阶段 2  现场台把药液编号记进实际入槽记录（断开档案台也能登记）；R04 取出迟报")
    record_roll("R01", "SOL-C2-002")   # 100% B-OLD
    record_roll("R02", "SOL-C1-003")   # 50% B-OLD / 50% B-NEW
    record_roll("R03", "SOL-C3-001")   # 100% B-NEW
    record_roll("R05", "SOL-GHOST-1")  # 档案台不知道的编号 → 缺证
    ingest_order("R04")
    enter("R04", 0, B + 100, solution_id="SOL-C2-002")  # 入槽已记编号，取出迟报在途
    step("R01←SOL-C2-002(100%旧液)  R02←SOL-C1-003(50/50)  R03←SOL-C3-001(干净)  "
         "R05←SOL-GHOST-1(未知编号)  R04 已入槽←SOL-C2-002，取出实绩迟报")

    banner("阶段 3  档案台导入用液实绩（允许迟报/重复导入）；编号未知 → 缺证；收档")
    imp1 = must(URLS["ARC"], "POST", "/api/imports/field-usage",
                {"op_id": "IMP-1", "at": B + 2000})
    check(imp1["unknown_solution_ids"] == ["SOL-GHOST-1"],
          f"导入 #1：未知编号被点名 {j(imp1['unknown_solution_ids'])}（不按未受影响办理）")
    check(len(imp1["pending_enters"]) == 1
          and imp1["pending_enters"][0]["solution_id"] == "SOL-C2-002",
          "R04 的入槽已导入但取出实绩未报 → 挂起等待，不做卷关联")
    exp = must(URLS["ARC"], "GET", "/api/usage/exposures")["exposures"]
    check(sorted({e["roll_id"] for e in exp}) == ["R01", "R02", "R03", "R05"],
          "只把药液关联到实际取出记录所列的卷：R01/R02/R03/R05 已关联，R04 尚未")

    st, d = req(URLS["ARC"], "POST", "/api/rolls/intake", {
        "op_id": "INT-R04", "roll_id": "R04", "total_frames": 6,
        "initial_folder_id": "F04", "at": B + 10})
    check(st == 409 and d["error"]["code"] == "qualified_evidence_missing",
          "R04 取出迟报期间收档被拒（每步合格取出证据不齐）")

    i1 = intake("R01", "F01", 12)
    check(i1["exposure"]["status"] == "clear",
          "R01 收档（F01，12 帧）；收档响应附带当前接触判定：尚无生效通知 → clear")
    intake("R02", "F02", 8)
    intake("R03", "F03", 6)
    i5 = intake("R05", "F05", 6)
    check(i5["exposure"]["status"] == "evidence_missing"
          and i5["exposure"]["missing_solution_ids"] == ["SOL-GHOST-1"],
          "R05 收档仍按旧流程办理，但带编号实绩纳入同一判定：报告缺证 SOL-GHOST-1")

    banner("阶段 4  停借通知：阈值命中（含等于）；领取整夹暂停、预约保留；另一份通知继续阻止")
    n1 = must(URLS["ARC"], "POST", "/api/notices", {
        "op_id": "NTC-1", "notice_id": "N1", "batch_id": "B-OLD",
        "min_fraction_percent": 60, "at": B + 2020})
    check(n1["impact"]["hit_roll_ids"] == ["R01"],
          f"N1 生效（B-OLD≥60%）：命中 {j(n1['impact']['hit_roll_ids'])}，"
          f"R01 比例 {n1['impact']['hits'][0]['fraction_percent']}%")
    must(URLS["ARC"], "POST", "/api/notices", {
        "op_id": "NTC-2", "notice_id": "N2", "batch_id": "B-NEW",
        "min_fraction_percent": 40, "at": B + 2020})
    must(URLS["ARC"], "POST", "/api/notices", {
        "op_id": "NTC-5", "notice_id": "N5", "batch_id": "B-NEW",
        "min_fraction_percent": 90, "at": B + 2020})
    step("N2（B-NEW≥40%）命中 R02/R03；N5（B-NEW≥90%）命中 R03（100%≥90%，等于下限也命中）")

    loan("L1", [{"roll_id": "R01", "start_frame": 1, "end_frame": 6}],
         [{"roll_id": "R01", "start_frame": 1, "end_frame": 12}])
    st, d = req(URLS["ARC"], "POST", "/api/loans/L1/pickup", {"op_id": "PK-L1", "at": B + 2030})
    check(st == 409 and d["error"]["code"] == "delivery_suspended"
          and d["error"]["suspended_rolls"][0]["roll_id"] == "R01",
          "L1（R01）领取被暂停：整单 409 delivery_suspended")
    st, d = req(URLS["ARC"], "GET", "/api/loans/L1")
    check(d["loan"]["status"] == "pending", "暂停时保留预约：L1 仍为待领取")
    st, d = req(URLS["ARC"], "POST", "/api/loans/L1/cancel", {"op_id": "CN-L1", "at": B + 2031})
    check(st == 200, "取消照常办理：L1 已取消")

    loan("L2", [{"roll_id": "R02", "start_frame": 1, "end_frame": 4}],
         [{"roll_id": "R02", "start_frame": 1, "end_frame": 8}])
    st, d = req(URLS["ARC"], "POST", "/api/loans/L2/pickup", {"op_id": "PK-L2", "at": B + 2032})
    check(st == 409 and d["error"]["suspended_rolls"][0]["hits"][0]["notice_id"] == "N2",
          "L2（R02，50% B-NEW）被 N2（≥40%）暂停")
    must(URLS["ARC"], "POST", "/api/notices/N2/lift", {"op_id": "NTC-2-L", "at": B + 2033})
    pk2 = must(URLS["ARC"], "POST", "/api/loans/L2/pickup", {"op_id": "PK-L2B", "at": B + 2034})
    check(pk2["manifest"][0]["folder_id"] == "F02",
          "解除 N2 后 L2 立即按当前证据判定 → 整单出库（暂未归还）")

    loan("L3", [{"roll_id": "R03", "start_frame": 1, "end_frame": 3}],
         [{"roll_id": "R03", "start_frame": 1, "end_frame": 6}])
    st, d = req(URLS["ARC"], "POST", "/api/loans/L3/pickup", {"op_id": "PK-L3", "at": B + 2035})
    check(st == 409 and d["error"]["suspended_rolls"][0]["hits"][0]["notice_id"] == "N5",
          "N2 虽解除，另一份仍生效的 N5（B-NEW≥90%）继续阻止 L3（R03）")
    must(URLS["ARC"], "POST", "/api/notices/N5/lift", {"op_id": "NTC-5-L", "at": B + 2036})
    st, d = req(URLS["ARC"], "POST", "/api/loans/L3/cancel", {"op_id": "CN-L3", "at": B + 2037})
    check(st == 200, "解除 N5 后取消照常办理（L3 取消）")

    banner("阶段 5  来源更正：补配批号改认 B-NEW→B-OLD，全部药液按新来源重算；交付历史不改写")
    corr = must(URLS["ARC"], "POST", "/api/solutions/adds/ADD-2/correct",
                {"op_id": "CORR-1", "new_batch_id": "B-OLD", "at": B + 2040})
    check(corr["affected_solution_ids"] == ["SOL-C1-003"],
          f"更正 ADD-2（补配）认定批号 → B-OLD；体积与操作顺序不变，"
          f"重算影响 {j(corr['affected_solution_ids'])}")
    sol = must(URLS["ARC"], "GET", "/api/solutions/SOL-C1-003")["solution"]
    check(sol["composition"] == {"B-OLD": "1200"} and sol["composition_percent"] == {"B-OLD": 100.0},
          "SOL-C1-003 现为 100% B-OLD（600 旧液 + 600 改认旧液）")

    imp_n1 = must(URLS["ARC"], "GET", "/api/notices/N1/impact")
    check(imp_n1["hit_roll_ids"] == ["R01", "R02"],
          f"N1 命中清单立即更新：{j(imp_n1['hit_roll_ids'])}（R02 因更正变为 100%）")
    check(len(imp_n1["open_deliveries"]) == 1
          and imp_n1["open_deliveries"][0]["loan_id"] == "L2"
          and imp_n1["open_deliveries"][0]["hit_roll_ids"] == ["R02"],
          "实际交付过命中卷且未归还的清单：L2（R02）在列 → 可召回")
    dl = must(URLS["ARC"], "GET", "/api/deliveries?loan_id=L2")["deliveries"]
    check(len(dl) == 1 and dl[0]["returned_at"] is None,
          "更不改写已发生的交付：L2 的交付快照保持原样")
    ret = must(URLS["ARC"], "POST", "/api/loans/L2/return", {"op_id": "RT-L2", "at": B + 2041})
    check(ret["status"] == "returned", "归还照常办理：L2 按原交付清单整单归还")

    loan("L4", [{"roll_id": "R02", "start_frame": 1, "end_frame": 4}],
         [{"roll_id": "R02", "start_frame": 1, "end_frame": 8}])
    st, d = req(URLS["ARC"], "POST", "/api/loans/L4/pickup", {"op_id": "PK-L4", "at": B + 2042})
    check(st == 409 and d["error"]["suspended_rolls"][0]["hits"][0]["notice_id"] == "N1",
          "后续领取立即按当前证据判定：L4（R02）被 N1 暂停")
    must(URLS["ARC"], "POST", "/api/loans/L4/cancel", {"op_id": "CN-L4", "at": B + 2043})

    # 容器排空复用 + 已倒空药液仍可追溯
    dis = must(URLS["ARC"], "POST", "/api/solutions/discards", {
        "op_id": "DIS-OP-2", "discard_id": "DIS-2", "container_id": "C2",
        "volume_ml": 200, "at": B + 2044})
    check(dis["container"]["empty"] is True and dis["container"]["current_solution_id"] is None,
          "C2 倒空（不发新编号）")
    reuse = must(URLS["ARC"], "POST", "/api/solutions/adds", {
        "op_id": "ADD-OP-4", "add_id": "ADD-4", "container_id": "C2",
        "batch_id": "B-STOP", "volume_ml": 300, "at": B + 2045})
    check(reuse["solutions"][0]["solution_id"] == "SOL-C2-003",
          "容器排空后重新使用：C2 加注 300ml B-STOP → SOL-C2-003")
    old = must(URLS["ARC"], "GET", "/api/solutions/SOL-C2-002")["solution"]
    check(old["composition"] == {"B-OLD": "200"} and old["is_current"] is False,
          "早已用过并倒空的 SOL-C2-002 仍可追溯（R01/R04 当时接触的药液成分）")

    banner("阶段 6  迟报改变可交付结果：同夹另一卷迟报关联后，整单暂停")
    remove("R04", 0, B + 250, reported_at=B + 250 + 3600)   # 迟报 1 小时
    enter("R04", 1, B + 1000)
    remove("R04", 1, B + 1350)
    i4 = intake("R04", "F04", 6)
    check(i4["qualified_step_indices"] == [0, 1], "R04 取出实绩迟报到达后收档成功（F04，6 帧）")

    rm = must(URLS["ARC"], "POST", "/api/remounts", {
        "op_id": "RM-1", "source_folder_ids": ["F03", "F04"],
        "new_folders": [{"folder_id": "F34", "strips": [
            {"roll_id": "R03", "start_frame": 1, "end_frame": 6},
            {"roll_id": "R04", "start_frame": 1, "end_frame": 6}]}], "at": B + 2050})
    check(rm["new_folders"][0]["folder_id"] == "F34", "换夹：R03 与 R04 装进同一档案夹 F34")

    loan("L5", [{"roll_id": "R03", "start_frame": 1, "end_frame": 3}],
         [{"roll_id": "R03", "start_frame": 1, "end_frame": 6},
          {"roll_id": "R04", "start_frame": 1, "end_frame": 6}])
    pk5 = must(URLS["ARC"], "POST", "/api/loans/L5/pickup", {"op_id": "PK-L5", "at": B + 2051})
    check(pk5["manifest"][0]["folder_id"] == "F34",
          "迟报的取出实绩尚未导入：R04 无关联记录，L5（只申请 R03）整夹交付成功")
    must(URLS["ARC"], "POST", "/api/loans/L5/return", {"op_id": "RT-L5", "at": B + 2052})

    imp2 = must(URLS["ARC"], "POST", "/api/imports/field-usage",
                {"op_id": "IMP-2", "at": B + 2060})
    check(imp2["sites"][0]["duplicate_events"] > 0 and imp2["pending_enters"] == [],
          f"导入 #2：重复事件去重（{imp2['sites'][0]['duplicate_events']} 条），"
          "R04 迟报的取出实绩补入并完成关联")
    exp4 = must(URLS["ARC"], "GET", "/api/rolls/R04/exposure")
    check(exp4["status"] == "affected"
          and exp4["hits"][0]["notice_id"] == "N1"
          and exp4["exposures"][0]["solution_id"] == "SOL-C2-002",
          "R04 现被关联到 SOL-C2-002（100% B-OLD）→ 命中 N1，受影响")

    loan("L6", [{"roll_id": "R03", "start_frame": 1, "end_frame": 3}],
         [{"roll_id": "R03", "start_frame": 1, "end_frame": 6},
          {"roll_id": "R04", "start_frame": 1, "end_frame": 6}])
    st, d = req(URLS["ARC"], "POST", "/api/loans/L6/pickup", {"op_id": "PK-L6", "at": B + 2061})
    check(st == 409 and d["error"]["code"] == "delivery_suspended"
          and d["error"]["folders_checked"] == ["F34"]
          and [r["roll_id"] for r in d["error"]["suspended_rolls"]] == ["R04"],
          "同一只档案夹、同样的申请：迟报导入后整单暂停——哪怕只申请了同夹的 R03")
    plan6 = must(URLS["ARC"], "GET", "/api/loans/L6/delivery-plan")
    check(plan6["status"] == "pending" and plan6["suspension"]["suspended_rolls"][0]["roll_id"] == "R04",
          "L6 预约保留，delivery-plan 预告暂停原因")

    banner("阶段 7  缺证卷：编号未知不能按未受影响办理（与通知是否生效无关）")
    loan("L7", [{"roll_id": "R05", "start_frame": 1, "end_frame": 3}],
         [{"roll_id": "R05", "start_frame": 1, "end_frame": 6}])
    st, d = req(URLS["ARC"], "POST", "/api/loans/L7/pickup", {"op_id": "PK-L7", "at": B + 2062})
    check(st == 409 and d["error"]["suspended_rolls"][0]["status"] == "evidence_missing"
          and d["error"]["suspended_rolls"][0]["missing_evidence"][0]["solution_id"] == "SOL-GHOST-1",
          "L7（R05，未知编号 SOL-GHOST-1）→ 缺证，整单暂停")

    banner("阶段 8  现场台离线判定照常；档案台重启状态延续；解除通知后立即恢复")
    stop_proc("D1")
    step("现场台 D1 已停止（模拟断连）")
    imp_off = must(URLS["ARC"], "GET", "/api/notices/N1/impact")
    check(imp_off["hit_roll_ids"] == ["R01", "R02", "R04"],
          f"已导入的记录日后判定无需现场台在线：N1 命中 {j(imp_off['hit_roll_ids'])}")
    st, d = req(URLS["ARC"], "POST", "/api/loans/L6/pickup", {"op_id": "PK-L6B", "at": B + 2070})
    check(st == 409 and d["error"]["code"] == "delivery_suspended",
          "现场台离线期间 L6 领取仍按已导入证据暂停")

    restart_proc("ARC")
    step("档案借阅台已用同一 SQLite 库重启")
    st, d = req(URLS["ARC"], "POST", "/api/loans/L6/pickup", {"op_id": "PK-L6C", "at": B + 2071})
    check(st == 409 and d["error"]["code"] == "delivery_suspended",
          "档案台重启后台账/通知/实绩/暂停判定全部延续")
    replay = must(URLS["ARC"], "POST", "/api/imports/field-usage",
                  {"op_id": "IMP-2", "at": B + 2060})
    check(replay.get("replayed") is True and replay["import_id"] == imp2["import_id"],
          "同号重送导入请求：返回原结果（replayed=true），无需现场台在线")

    must(URLS["ARC"], "POST", "/api/notices/N1/lift", {"op_id": "NTC-1-L", "at": B + 2072})
    pk6 = must(URLS["ARC"], "POST", "/api/loans/L6/pickup", {"op_id": "PK-L6D", "at": B + 2073})
    check(pk6["manifest"][0]["folder_id"] == "F34",
          "解除 N1 后 L6 立即按当前证据判定 → 整单出库")
    st, d = req(URLS["ARC"], "POST", "/api/loans/L7/pickup", {"op_id": "PK-L7B", "at": B + 2074})
    check(st == 409 and d["error"]["suspended_rolls"][0]["status"] == "evidence_missing",
          "缺证与通知无关：N1 已解除，L7（未知编号）仍暂停")

    banner("阶段 9  写入重送规则：领取/更正等同号重送返回原结果，同号改内容拒绝")
    replay = must(URLS["ARC"], "POST", "/api/loans/L2/pickup", {"op_id": "PK-L2B", "at": B + 2034})
    check(replay.get("replayed") is True and replay["delivery_id"] == pk2["delivery_id"],
          "重送 L2 领取请求：返回原交付（同一 delivery_id）")
    st, d = req(URLS["ARC"], "POST", "/api/loans/L2/pickup", {"op_id": "PK-L2B", "at": B + 9999})
    check(st == 409 and d["error"]["code"] == "idempotency_conflict",
          "同号改内容 → 409 idempotency_conflict")
    replay = must(URLS["ARC"], "POST", "/api/solutions/adds/ADD-2/correct",
                  {"op_id": "CORR-1", "new_batch_id": "B-OLD", "at": B + 2040})
    check(replay.get("replayed") is True
          and replay["affected_solution_ids"] == ["SOL-C1-003"],
          "重送批号更正：返回原重算结果")

    banner("演示结论")
    say("  已验证：台账加入/转移/弃置按比例精确混合，余额不足整笔拒绝，非空药液发编号，")
    say("          容器排空复用；批号更正按新来源重算全部药液（含已倒空），不改写交付历史；")
    say("          现场台离线记编号，档案台导入只关联实际取出记录，允许迟报/重复导入；")
    say("          停借通知阈值（含等于）命中，领取按整夹暂停并保留预约，解除/另一份通知")
    say("          行为正确；迟报与更正即时改变可交付结果；缺证不按未受影响办理；")
    say("          判定无需现场台在线，重启延续，全部写操作 op_id 幂等。全部为数据模拟。")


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
    print("\n===== SOLUTION DEMO PASSED：所有断言通过 =====")
    return 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""端到端演示：摄影学校暗房胶片处理管协同系统（纯数据模拟）。

一条命令跑完整故事线：
  1. 分别启动「排程台」「文华暗房现场台 D1」「晨光暗房现场台 D2」三个独立进程，
     各持自己的 SQLite 库；
  2. 写入演示场地/槽位/路线/6 卷配方，排程台给出可合管安排（T01=R01-R04、
     T02=R05-R06）、移交路线与处理时段，并判定可行；
  3. 下发处理单后停掉排程台，两台现场台仍按已领处理单离线记录实绩；
  4. D1 持久封管 T01，重启 D1 验证封管/单据持久；D2 先验证无回执不得入槽；
  5. 注入一次「回执丢失」：D2 已落库回执但响应被丢弃，D1 状态回执未明且
     不重复授权；重启 D2 验证回执持久；重送同一 handoff_id，回执原结果幂等返回；
  6. T02 走 D2→D1 正常移交；执行 T02 全程；
  7. T01 在 D2 定影时注入 R03 晚取（超上界）、R04 早取（低下界）与迟报；
     取出迟报前槽位仍占用，清洗后释放；
  8. 排程台从两台现场台拉取实绩续排：剔除 R03/R04，为 R01/R02 重排清洗时段，
     并把修订推回 D2；随后按续排时段完成清洗；
  9. 评估两个找不到完整安排的案例，打印无法落定的工序。

用法:
    python examples/run_demo.py            # 跑完自动关闭子进程
    python examples/run_demo.py --keep     # 跑完保留三个服务，便于手工查看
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

RUNTIME = ROOT / "runtime" / "demo"
LOGDIR = RUNTIME / "logs"
PIDD = RUNTIME / "pids"

PORTS = {"sched": 8100, "D1": 8101, "D2": 8102}
URLS = {k: f"http://127.0.0.1:{p}" for k, p in PORTS.items()}
SECRET = "filmflow-demo-seal-secret"
B = DEMO_BASE_TS  # 模拟时钟零点 = 2026-12-08 09:00 +08:00

FAILURES: list[str] = []


# ---------------------------------------------------------------------------
# 输出与断言
# ---------------------------------------------------------------------------

def banner(title: str) -> None:
    print("\n" + "=" * 92)
    print(f"  {title}")
    print("=" * 92, flush=True)


def say(msg: str = "") -> None:
    print(msg, flush=True)


def step(msg: str) -> None:
    print(f"  ▸ {msg}", flush=True)


def check(cond: bool, msg: str) -> bool:
    print(f"  [{'PASS' if cond else 'FAIL'}] {msg}", flush=True)
    if not cond:
        FAILURES.append(msg)
    return cond


def t(ts: int) -> str:
    return clock_label(int(ts), B)


def req(base: str, method: str, path: str, body=None, timeout: float = 10.0):
    url = base.rstrip("/") + path
    try:
        return request_json(method, url, body=body, timeout=timeout)
    except TransportError as exc:
        raise RuntimeError(f"调用 {method} {url} 传输失败: {exc}") from exc


def must(base: str, method: str, path: str, body=None, expected: int = 200):
    status, data = req(base, method, path, body)
    if status != expected:
        raise AssertionError(f"{method} {path} 期望 {expected} 实得 {status}: {json.dumps(data, ensure_ascii=False)[:800]}")
    if isinstance(data, dict) and data.get("ok") is False:
        raise AssertionError(f"{method} {path} 业务失败: {json.dumps(data, ensure_ascii=False)[:800]}")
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
    """清理上一次演示残留的、命令行含 filmflow 的本目录进程。"""
    if PIDD.exists():
        for pf in PIDD.glob("*.pid"):
            try:
                pid = int(pf.read_text().strip())
                cmdline = Path(f"/proc/{pid}/cmdline").read_bytes().replace(b"\0", b" ").decode(errors="replace")
                if "filmflow" in cmdline and _pid_alive(pid):
                    os.kill(pid, signal.SIGTERM)
                    time.sleep(0.4)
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
    env_pythonpath = str(ROOT) + (os.pathsep + os.environ["PYTHONPATH"] if os.environ.get("PYTHONPATH") else "")
    os.environ["PYTHONPATH"] = env_pythonpath
    os.environ["FILMFLOW_SEAL_SECRET"] = SECRET
    CMDS["sched"] = [py, "-m", "filmflow.scheduler_app",
                     "--db", str(RUNTIME / "scheduler.db"), "--host", "127.0.0.1",
                     "--port", str(PORTS["sched"])]
    CMDS["D1"] = [py, "-m", "filmflow.field_app",
                  "--db", str(RUNTIME / "field_d1.db"), "--site-id", "D1",
                  "--site-name", "文华暗房（一号现场台）", "--host", "127.0.0.1",
                  "--port", str(PORTS["D1"]), "--peer", f"D2={URLS['D2']}"]
    CMDS["D2"] = [py, "-m", "filmflow.field_app",
                  "--db", str(RUNTIME / "field_d2.db"), "--site-id", "D2",
                  "--site-name", "晨光暗房（二号现场台）", "--host", "127.0.0.1",
                  "--port", str(PORTS["D2"]), "--peer", f"D1={URLS['D1']}"]


def start_proc(name: str) -> subprocess.Popen:
    log_path = LOGDIR / f"{name}.log"
    lf = open(log_path, "ab", buffering=0)
    LOG_HANDLES[name] = lf
    p = subprocess.Popen(
        CMDS[name], cwd=str(ROOT), stdout=lf, stderr=subprocess.STDOUT,
        stdin=subprocess.DEVNULL, env=os.environ.copy(),
        start_new_session=True,
    )
    PROCS[name] = p
    (PIDD / f"{name}.pid").write_text(str(p.pid))
    deadline = time.time() + 25
    while time.time() < deadline:
        if p.poll() is not None:
            raise RuntimeError(f"{name} 进程提前退出，见 {log_path}\n{log_path.read_text(errors='replace')[-2000:]}")
        try:
            status, data = request_json("GET", URLS[name] + "/api/health", timeout=2)
            if status == 200 and data.get("ok"):
                return p
        except TransportError:
            pass
        time.sleep(0.3)
    raise RuntimeError(f"{name} 健康检查超时，见 {LOGDIR / (name + '.log')}")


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
        try:
            lf.close()
        except Exception:
            pass


def restart_proc(name: str) -> None:
    stop_proc(name)
    time.sleep(0.6)
    start_proc(name)


def stop_all() -> None:
    for name in list(PROCS.keys()):
        stop_proc(name)


# ---------------------------------------------------------------------------
# 演示流程
# ---------------------------------------------------------------------------

def run() -> None:
    cleanup_previous()
    build_commands()

    banner("阶段 0  启动三个独立后端：排程台 + 两个可分别重启的现场台（各持自己的 SQLite 库）")
    for name in ("sched", "D1", "D2"):
        start_proc(name)
        h = must(URLS[name], "GET", "/api/health")
        step(f"{name:5s} 已就绪  service={h['service']}  db={h['db']}")
    db_files = {
        "排程台库": RUNTIME / "scheduler.db",
        "D1 现场台库": RUNTIME / "field_d1.db",
        "D2 现场台库": RUNTIME / "field_d2.db",
    }
    for label, path in db_files.items():
        check(path.exists() and path.stat().st_size > 0, f"{label} 独立存在: {path.name} ({path.stat().st_size} bytes)")

    banner("阶段 1  写入模拟场地/槽位/路线/6 卷配方，排程台求解完整同管安排")
    seed = must(URLS["sched"], "POST", "/api/demo/seed", {})
    step(f"场景 {seed['scenario_id']}：{seed['counts']}；模拟零点 {seed['base_iso']}（内部 epoch {B}）")
    plan_resp = must(URLS["sched"], "POST", "/api/plans", {"now": B})
    plan = plan_resp["plan"]
    plan_id = plan_resp["plan_id"]
    check(plan["feasible"] is True, "排程判定：全部 6 卷可在最晚交片 13:00 前完成")
    check(plan["tube_count"] == 2, f"合管结果：6 卷合并为 {plan['tube_count']} 个处理管（每管≤4 卷）")
    tubes = {t["tube_id"]: t for t in plan["tubes"]}
    check(tubes["T01"]["roll_ids"] == ["R01", "R02", "R03", "R04"], "T01 合管 R01-R04（4 卷，展示可合管）")
    check(tubes["T02"]["roll_ids"] == ["R05", "R06"], "T02 合管 R05-R06（2 卷）")
    for tid, tube in tubes.items():
        say(f"\n    管 {tid}  卷={tube['roll_ids']}  最晚交片={tube['deadline_iso']}")
        for s in tube["steps"]:
            route = f"  移交 {s['route_id']} +{s['travel_seconds']}s" if s["route_id"] else ""
            say(f"      步{s['step_index']} {s['slot_type_cn']:<3s} @ {s['slot_id']:<14s} "
                f"浸泡 {s['soak_seconds']:>3d}s  入槽 {t(s['enter_at']):>7s}  取出 {t(s['remove_at']):>7s} "
                f" 清洗完成 {t(s['clean_end_at']):>7s}{route}")
    t1_fix = next(s for s in tubes["T01"]["steps"] if s["step_index"] == 2)
    t2_fix = next(s for s in tubes["T02"]["steps"] if s["step_index"] == 2)
    check(t1_fix["site_id"] == "D2" and t1_fix["route_id"] == "RT-D1-D2",
          "T01 因 D1 定影/清洗槽容量仅 2 卷，被迫 D1(显影/停显) → 路线 RT-D1-D2 → D2(定影/清洗)")
    check(t2_fix["site_id"] == "D1" and t2_fix["route_id"] == "RT-D2-D1",
          "T02 选择更早的 D2(显影/停显) → RT-D2-D1 → D1(定影/清洗)，两个方向移交路线都被使用")

    banner("阶段 2  排程台把处理单下发到各现场台（处理单按 管×场地到访 生成）")
    disp = must(URLS["sched"], "POST", "/api/orders/dispatch", {})
    check(disp["failed_count"] == 0, f"4 张处理单全部送达（失败 {disp['failed_count']}）")
    for r in disp["dispatched"]:
        step(f"{r['order_id']:<14s} -> {r['site_id']} 台 {r['station_url']}  ok={r['ok']}")
    d1_orders = must(URLS["D1"], "GET", "/api/orders")["orders"]
    d2_orders = must(URLS["D2"], "GET", "/api/orders")["orders"]
    check({o["order_id"] for o in d1_orders} == {"ORD-T01-D1", "ORD-T02-D1"},
          f"D1 库中已领处理单: {sorted(o['order_id'] for o in d1_orders)}")
    check({o["order_id"] for o in d2_orders} == {"ORD-T02-D2", "ORD-T01-D2"},
          f"D2 库中已领处理单: {sorted(o['order_id'] for o in d2_orders)}")

    banner("阶段 3  断开排程台：现场台凭已领处理单离线记录实做（实绩只落在各自库）")
    stop_proc("sched")
    step("排程台进程已停止；D1/D2 现场台照常接收操作员实绩")

    def record(base, path, payload, label):
        data = must(base, "POST", path, payload)
        step(f"{label}: {data.get('message', 'ok')}")
        return data

    # T01 在 D1：显影、停显（计划时段，实际时长落在各卷界内）
    record(URLS["D1"], "/api/events/enter",
           {"order_id": "ORD-T01-D1", "step_index": 0, "at": B + 0, "operator": "D1-显影岗"}, "T01/D1 显影入槽")
    r = record(URLS["D1"], "/api/events/remove",
               {"order_id": "ORD-T01-D1", "step_index": 0, "at": B + 210}, "T01/D1 显影取出（四卷同刻）")
    check(r["verdict_counts"] == {"within": 4, "early": 0, "late": 0}, "T01 显影 4 卷实际浸泡均在各自上下界内")
    record(URLS["D1"], "/api/events/clean",
           {"order_id": "ORD-T01-D1", "step_index": 0, "at": B + 270}, "T01/D1 显影槽清洗完成，释放 SL-D1-DEV")
    record(URLS["D1"], "/api/events/enter",
           {"order_id": "ORD-T01-D1", "step_index": 1, "at": B + 210}, "T01/D1 停显入槽")
    r = record(URLS["D1"], "/api/events/remove",
               {"order_id": "ORD-T01-D1", "step_index": 1, "at": B + 250}, "T01/D1 停显取出")
    check(r["verdict_counts"] == {"within": 4, "early": 0, "late": 0}, "T01 停显 4 卷均合格")
    record(URLS["D1"], "/api/events/clean",
           {"order_id": "ORD-T01-D1", "step_index": 1, "at": B + 280}, "T01/D1 停显槽清洗完成")

    # T02 在 D2：显影、停显
    record(URLS["D2"], "/api/events/enter",
           {"order_id": "ORD-T02-D2", "step_index": 0, "at": B + 0, "operator": "D2-显影岗"}, "T02/D2 显影入槽")
    r = record(URLS["D2"], "/api/events/remove",
               {"order_id": "ORD-T02-D2", "step_index": 0, "at": B + 200}, "T02/D2 显影取出")
    check(r["verdict_counts"] == {"within": 2, "early": 0, "late": 0}, "T02 显影 2 卷均合格")
    record(URLS["D2"], "/api/events/clean",
           {"order_id": "ORD-T02-D2", "step_index": 0, "at": B + 260}, "T02/D2 显影槽清洗完成")
    record(URLS["D2"], "/api/events/enter",
           {"order_id": "ORD-T02-D2", "step_index": 1, "at": B + 200}, "T02/D2 停显入槽")
    r = record(URLS["D2"], "/api/events/remove",
               {"order_id": "ORD-T02-D2", "step_index": 1, "at": B + 235}, "T02/D2 停显取出")
    check(r["verdict_counts"] == {"within": 2, "early": 0, "late": 0}, "T02 停显 2 卷均合格")
    record(URLS["D2"], "/api/events/clean",
           {"order_id": "ORD-T02-D2", "step_index": 1, "at": B + 265}, "T02/D2 停显槽清洗完成")

    banner("阶段 4  恢复排程台：原计划与处理单仍在排程台库（重启同一库）")
    start_proc("sched")
    plans = must(URLS["sched"], "GET", "/api/plans")["plans"]
    check(any(p["plan_id"] == plan_id for p in plans), f"排程台重启后计划 {plan_id} 仍在库")
    cat = must(URLS["sched"], "GET", "/api/catalog")
    check(len(cat["rolls"]) == 6 and len(cat["slots"]) == 8, "排程台主数据完整（6 卷 / 8 槽）")

    banner("阶段 5  T01 跨台移交 D1→D2：持久封管 → 重启 D1 → 无回执禁操作 → 回执丢失 → 幂等重送")
    seal = must(URLS["D1"], "POST", "/api/tubes/T01/seal",
                {"order_id": "ORD-T01-D1", "at": B + 285, "operator": "D1-封管岗"})["seal"]
    cred1 = seal["credential"]
    step(f"D1 已持久封管 T01：seal_id={seal['seal_id']} seq={seal['seq']}")
    say(f"      封管凭据: {cred1}")

    step("重启 D1 现场台进程（同一 db、同一端口、同一启动参数）……")
    restart_proc("D1")
    seal_after = must(URLS["D1"], "GET", "/api/tubes/T01/seal")["seal"]
    check(seal_after["credential"] == cred1, "D1 重启后封管凭据仍在（持久封管）")
    check(len(must(URLS["D1"], "GET", "/api/orders")["orders"]) == 2, "D1 重启后已领处理单仍为 2 张")
    ev_d1_t01 = must(URLS["D1"], "GET", "/api/events?order_id=ORD-T01-D1")["events"]
    check(len(ev_d1_t01) == 6, f"D1 重启后 T01/D1 的 6 条实绩事件仍在（实得 {len(ev_d1_t01)}）")

    step("D2 尚未收到 T01 的管与凭据，尝试对 ORD-T01-D2 记录入槽（应被闸门拒绝）")
    st, data = req(URLS["D2"], "POST", "/api/events/enter",
                   {"order_id": "ORD-T01-D2", "step_index": 2, "at": t1_fix["enter_at"]})
    check(st == 409 and data["error"]["code"] == "handoff_required",
          f"无回执入槽被拒: HTTP {st} {data.get('error', {}).get('code')}")

    step("在 D2 注入一次性故障：处理成功但丢弃 /api/handoffs/inbound 的响应（模拟回执丢失）")
    must(URLS["D2"], "POST", "/api/sim/faults",
         {"id": "drop-t01-receipt", "method": "POST", "path": "/api/handoffs/inbound",
          "mode": "drop_response", "once": True})

    h = must(URLS["D1"], "POST", "/api/handoffs",
             {"tube_id": "T01", "to_site_id": "D2", "route_id": "RT-D1-D2", "at": B + 290})["handoff"]
    hid = h["handoff_id"]
    check(hid == "HO-T01-S1" and h["status"] == "created", f"创建移交授权 {hid}（先有封管后授权）")
    h2 = must(URLS["D1"], "POST", "/api/handoffs",
              {"tube_id": "T01", "to_site_id": "D2", "route_id": "RT-D1-D2", "at": B + 291})
    check(h2["reused"] is True and h2["handoff"]["handoff_id"] == hid,
          "回执未明前再次申请授权被幂等复用，不产生重复授权")

    send = must(URLS["D1"], "POST", f"/api/handoffs/{hid}/send", {})
    check(send["delivery"] == "uncertain" and send["handoff"]["status"] == "receipt_unknown",
          f"首次送达结果不明（回执丢失），D1 置为 receipt_unknown：{send.get('error', '')[:80]}")

    inb = must(URLS["D2"], "GET", "/api/handoffs?direction=in&tube_id=T01")["handoffs"]
    check(len(inb) == 1 and inb[0]["status"] == "received",
          "D2 端实际已收到管+凭据并落库 1 条 inbound（响应丢失但业务已提交）")
    check(inb[0]["seal_credential"] == cred1 and inb[0]["credential_verified"] == 1,
          "D2 验签封管凭据通过且与 D1 持久封管凭据一致")
    receipt_id_1 = inb[0]["receipt_id"]
    receipt_token_1 = inb[0]["receipt_token"]
    check(receipt_id_1 == f"RCPT-{hid}", f"回执号确定性派生: {receipt_id_1}")
    out_rows = must(URLS["D1"], "GET", "/api/handoffs?direction=out&tube_id=T01")["handoffs"]
    check(len(out_rows) == 1, "D1 只有 1 条 T01 移出移交（没有重复授权）")
    check(len(must(URLS["D1"], "GET", "/api/tubes/T01/seals")["seals"]) == 1, "D1 对 T01 只有 1 次持久封管")

    step("重启 D2 现场台进程，验证 inbound 回执随库持久……")
    restart_proc("D2")
    lookup = must(URLS["D2"], "GET", f"/api/handoffs/inbound/{hid}")
    check(lookup["receipt"]["receipt_id"] == receipt_id_1
          and lookup["receipt"]["receipt_token"] == receipt_token_1,
          "D2 重启后原回执仍可查出且内容不变")

    step("D1 重送同一 handoff_id（回执重送）……")
    resend = must(URLS["D1"], "POST", f"/api/handoffs/{hid}/resend", {})
    check(resend["delivery"] == "delivered", "重送送达成功")
    check(resend["target_response"]["replayed"] is True, "D2 识别为重复送达，返回原记录（幂等）")
    check(resend["target_response"]["receipt"]["receipt_id"] == receipt_id_1
          and resend["target_response"]["receipt"]["receipt_token"] == receipt_token_1,
          "回执重送保留原结果（receipt_id/token 与首次一致）")
    d1_h = must(URLS["D1"], "GET", f"/api/handoffs/{hid}")["handoff"]
    check(d1_h["status"] == "received" and d1_h["receipt_id"] == receipt_id_1,
          "D1 已把原回执落库，移交闭环")
    inb2 = must(URLS["D2"], "GET", "/api/handoffs?direction=in&tube_id=T01")["handoffs"]
    check(len(inb2) == 1, "D2 inbound 仍只有 1 条（重送未生成第二条）")

    banner("阶段 6  T02 走 D2→D1 正常移交，并在 D1 完成定影/清洗（对照第二条路线）")
    seal2 = must(URLS["D2"], "POST", "/api/tubes/T02/seal",
                 {"order_id": "ORD-T02-D2", "at": B + 270})["seal"]
    step(f"D2 持久封管 T02，凭据 {seal2['credential'][:24]}…")
    h2 = must(URLS["D2"], "POST", "/api/handoffs",
              {"tube_id": "T02", "to_site_id": "D1", "route_id": "RT-D2-D1", "at": B + 275})["handoff"]
    hid2 = h2["handoff_id"]
    send2 = must(URLS["D2"], "POST", f"/api/handoffs/{hid2}/send", {})
    check(send2["delivery"] == "delivered" and send2["target_response"]["replayed"] is False,
          "T02 D2→D1 移交一次成功，D1 生成回执")
    d1_in_t02 = must(URLS["D1"], "GET", "/api/handoffs?direction=in&tube_id=T02")["handoffs"]
    check(len(d1_in_t02) == 1 and d1_in_t02[0]["status"] == "received", "D1 已收到 T02 管及凭据，ORD-T02-D1 解锁")

    record(URLS["D1"], "/api/events/enter",
           {"order_id": "ORD-T02-D1", "step_index": 2, "at": B + 835}, "T02/D1 定影入槽")
    r = record(URLS["D1"], "/api/events/remove",
               {"order_id": "ORD-T02-D1", "step_index": 2, "at": B + 1155}, "T02/D1 定影取出")
    check(r["verdict_counts"] == {"within": 2, "early": 0, "late": 0}, "T02 定影 2 卷合格")
    record(URLS["D1"], "/api/events/clean",
           {"order_id": "ORD-T02-D1", "step_index": 2, "at": B + 1245}, "T02/D1 定影槽清洗完成")
    record(URLS["D1"], "/api/events/enter",
           {"order_id": "ORD-T02-D1", "step_index": 3, "at": B + 1155}, "T02/D1 清洗入槽")
    r = record(URLS["D1"], "/api/events/remove",
               {"order_id": "ORD-T02-D1", "step_index": 3, "at": B + 1805}, "T02/D1 清洗取出")
    check(r["verdict_counts"] == {"within": 2, "early": 0, "late": 0}, "T02 清洗 2 卷合格")
    c = record(URLS["D1"], "/api/events/clean",
               {"order_id": "ORD-T02-D1", "step_index": 3, "at": B + 1925}, "T02/D1 清洗槽清洗完成")
    check(c["order_status"] == "completed", "ORD-T02-D1 全部工序清洗完成，处理单自动完结")

    banner("阶段 7  T01 在 D2 定影：迟报占用验证 + 晚取/早取按卷判定（部分卷超窗）")
    enter_fix = t1_fix["enter_at"]
    must(URLS["D2"], "POST", "/api/events/enter",
         {"order_id": "ORD-T01-D2", "step_index": 2, "at": enter_fix, "operator": "D2-定影岗"})
    step(f"T01 定影已入槽 SL-D2-FIX，计划入槽 {t(enter_fix)}（实际入槽不被计划改写）")

    st_before = must(URLS["D2"], "GET", "/api/slots/SL-D2-FIX/status")["slot_status"]
    usage_fix = next(u for u in st_before["usages"] if u["order_id"] == "ORD-T01-D2" and u["step_index"] == 2)
    check(st_before["occupied"] is True and usage_fix["state"] == "occupied"
          and usage_fix["removed_at"] is None,
          "物理取出已发生但取出记录尚未上报：槽仍占用（取出迟报前槽仍占用）")

    # 逐卷实际取出时刻：R01/R02 合格；R03 浸泡 445s > 其上界 440（晚取）；
    # R04 浸泡 270s < 其下界 280（早取）。管级取出时刻取最晚卷 B+1295，迟至 B+1300 才上报。
    remove_payload = {
        "order_id": "ORD-T01-D2", "step_index": 2,
        "at": B + 1295, "reported_at": B + 1300, "operator": "D2-定影岗",
        "rolls": [
            {"roll_id": "R01", "at": B + 1195},
            {"roll_id": "R02", "at": B + 1192},
            {"roll_id": "R03", "at": B + 1295},
            {"roll_id": "R04", "at": B + 1120},
        ],
    }
    rm = must(URLS["D2"], "POST", "/api/events/remove", remove_payload)
    check(rm["verdict_counts"] == {"within": 2, "early": 1, "late": 1},
          f"逐卷判定结果 {rm['verdict_counts']}（R03 晚取超窗、R04 早取超窗）")
    verdicts = {ra["roll_id"]: ra for ra in rm["event"]["roll_actuals"]}
    check(verdicts["R03"]["verdict"] == "late" and verdicts["R03"]["soak_seconds"] == 445
          and verdicts["R03"]["bound_max"] == 440, "R03 实际 445s > 上界 440s → late")
    check(verdicts["R04"]["verdict"] == "early" and verdicts["R04"]["soak_seconds"] == 270
          and verdicts["R04"]["bound_min"] == 280, "R04 实际 270s < 下界 280s → early")

    st_mid = must(URLS["D2"], "GET", "/api/slots/SL-D2-FIX/status")["slot_status"]
    usage_mid = next(u for u in st_mid["usages"] if u["order_id"] == "ORD-T01-D2" and u["step_index"] == 2)
    check(st_mid["occupied"] is True and usage_mid["cleaned_at"] is None
          and usage_mid["report_lag_seconds"] == 5,
          f"取出已报但清洗未完成：槽仍占用；迟报滞后 {usage_mid['report_lag_seconds']}s 已留痕")

    must(URLS["D2"], "POST", "/api/events/clean",
         {"order_id": "ORD-T01-D2", "step_index": 2, "at": B + 1385})
    st_after = must(URLS["D2"], "GET", "/api/slots/SL-D2-FIX/status")["slot_status"]
    check(st_after["occupied"] is False, "清洗完成后 SL-D2-FIX 释放，可办理下一批")

    banner("阶段 8  排程台从两台现场台拉取实绩，为仍可达成的卷从实绩续排后续")
    rp = must(URLS["sched"], "POST", "/api/plans/replan", {"as_of": B + 1400, "push": True})
    step(f"续排 {rp['replan_id']} 基于 {rp['based_on']}，新计划 {rp['plan_id']}")
    for p in rp["pull"]:
        step(f"  拉取现场台 {p['site_id']}: ok={p['ok']} 事件={p.get('events')} 处理单={p.get('orders')}")
    check(rp["event_count"] == 21, f"汇总两台现场台实绩事件 21 条（实得 {rp['event_count']}）")
    check(rp["feasible"] is True, "剔除超窗卷后，存活卷后续工序仍可在交片前落定")
    excluded = {e["roll_id"]: e for e in rp["excluded_rolls"]}
    check(set(excluded) == {"R03", "R04"}, f"超窗卷被剔除、不再重排: {sorted(excluded)}")
    check(excluded["R03"]["verdict"] == "late" and excluded["R04"]["verdict"] == "early",
          "剔除原因随报告保留（含实际时长与上下界）")
    cont = rp["continued_tubes"][0]
    check(cont["tube_id"] == "T01" and cont["roll_ids"] == ["R01", "R02"]
          and cont["remaining_step_indices"] == [3],
          "仅 T01 中 R01/R02 仍可达成，续排唯一剩余工序：step3 清洗（已取出的定影不补记、不重排）")
    new_tube = rp["plan"]["tubes"][0]
    new_wash = new_tube["steps"][0]
    check(new_wash["step_index"] == 3 and new_wash["site_id"] == "D2"
          and new_wash["enter_at"] == B + 1400 and new_wash["remove_at"] == B + 2050
          and new_wash["soak_seconds"] == 650,
          f"续排清洗时段 {t(new_wash['enter_at'])}→{t(new_wash['remove_at'])}（浸泡取 R01/R02 交集 650s）")
    check(all(p["ok"] for p in rp["push"]) and len(rp["push"]) == 1,
          f"修订时段已推回 D2 处理单: {[{p['order_id']: p['ok'] for p in rp['push']}]}")

    original = must(URLS["sched"], "GET", f"/api/plans/{plan_id}")["plan"]["result"]
    old_wash = next(s for t in original["tubes"] if t["tube_id"] == "T01" for s in t["steps"]
                    if s["step_index"] == 3)
    check(old_wash["enter_at"] == B + 1190, "原计划 P1 的清洗时段保持不变（计划版本化，未被实绩改写）")
    rev_order = must(URLS["D2"], "GET", "/api/orders/ORD-T01-D2")["order"]
    rev_wash = next(s for s in rev_order["steps"] if s["step_index"] == 3)
    check(rev_wash["enter_at"] == B + 1400, "D2 处理单的计划清洗时段已更新为续排版本")
    check(len(must(URLS["D2"], "GET", "/api/events?order_id=ORD-T01-D2")["events"]) == 3,
          "续排/修订只改计划列：ORD-T01-D2 仍只有定影 3 条实绩（入槽/取出/清洗），未被改写")

    step("按续排时段在 D2 执行 R01/R02 的清洗（超窗的 R03/R04 已退出，仅逐卷登记存活卷）……")
    must(URLS["D2"], "POST", "/api/events/enter",
         {"order_id": "ORD-T01-D2", "step_index": 3, "at": B + 1400, "operator": "D2-清洗岗"})
    rw = must(URLS["D2"], "POST", "/api/events/remove",
              {"order_id": "ORD-T01-D2", "step_index": 3, "at": B + 2050,
               "operator": "D2-清洗岗",
               "rolls": [{"roll_id": "R01", "at": B + 2050}, {"roll_id": "R02", "at": B + 2050}]})
    check(rw["verdict_counts"] == {"within": 2, "early": 0, "late": 0},
          "续排清洗 R01/R02 实际 650s 均在各自界内（R02 恰为下界 650）")
    wash_actual_ids = {ra["roll_id"] for ra in rw["event"]["roll_actuals"]}
    check(wash_actual_ids == {"R01", "R02"}, "清洗取出只登记仍可达成的 R01/R02，未把超窗卷补记回工序")
    cw = must(URLS["D2"], "POST", "/api/events/clean",
              {"order_id": "ORD-T01-D2", "step_index": 3, "at": B + 2170})
    check(cw["order_status"] == "completed", "ORD-T01-D2 完结：R01/R02 按续排完成全部工序")

    banner("阶段 9  找不到完整安排时，系统报告无法落定的工序")
    ev1 = must(URLS["sched"], "POST", "/api/plans/evaluate",
               {"now": B, "roll_ids": ["R01"], "deadline_offset_seconds": 900})
    check(ev1["feasible"] is False and len(ev1["unsettled"]) >= 1, "紧时限案例判定不可行")
    u0 = ev1["unsettled"][0]
    check(u0["step_index"] == 3 and u0["slot_type"] == "wash"
          and u0["reason"] == "deadline_exceeded",
          f"无法落定工序: R01 step3 清洗（{u0['detail']}）")
    say(f"      报告: {json.dumps(u0, ensure_ascii=False)}")

    ev2 = must(URLS["sched"], "POST", "/api/plans/evaluate",
               {"now": B, "disable_slot_types": ["wash"]})
    check(ev2["feasible"] is False, "缺少清洗槽型案例判定不可行")
    wash_items = [u for u in ev2["unsettled"] if u["slot_type"] == "wash" and u["reason"] == "no_slot_capacity"]
    check(len(wash_items) == 2, f"两个管的清洗工序均被报告无法落定（{len(wash_items)} 条）")
    for u in wash_items:
        say(f"      无法落定: 管 {u['tube_id']} 卷 {u['roll_ids']} step{u['step_index']} "
            f"{u['slot_type_cn']} —— {u['detail']}")

    banner("阶段 10  终态审计：各台独立库中的单据/实绩/移交回执")
    for base, name in ((URLS["D1"], "D1"), (URLS["D2"], "D2")):
        st = must(base, "GET", "/api/export/state")
        say(f"\n    {name} 现场台库 {st['site_id']}：处理单 {len(st['orders'])} 张，"
            f"实绩事件 {len(st['events'])} 条，封管 {len(st['seals'])} 次，移交记录 {len(st['handoffs'])} 条")
        for o in st["orders"]:
            say(f"      处理单 {o['order_id']:<14s} 管 {o['tube_id']} 状态={o['status']}")
        for hh in st["handoffs"]:
            say(f"      移交 {hh['handoff_id']:<12s} 方向={hh['direction']:<3s} "
                f"{hh['from_site_id']}->{hh['to_site_id']} 状态={hh['status']} "
                f"回执={hh['receipt_id'] or '-'} 尝试={hh['attempts']}")
    sched_plans = must(URLS["sched"], "GET", "/api/plans")["plans"]
    check(len(sched_plans) == 2, f"排程台保存 1 个初始计划 + 1 个续排计划（实得 {len(sched_plans)}）")

    banner("演示结论")
    say("  已验证：三进程独立启动/各自 SQLite；可合管（6 卷→2 管）；双方向移交路线；")
    say("          封管凭据先持久化；回执丢失后不重复授权、重送保留原结果；两台现场台均经历重启；")
    say("          迟报前槽仍占用；晚取/早取逐卷判定并剔除超窗卷；从实绩为存活卷续排并执行；")
    say("          不可行时精确报告无法落定的工序。全部为数据模拟，未接任何真实设备。")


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
                print(f"   {name:5s} {url}   日志: {LOGDIR / (name + '.log')}")
        else:
            stop_all()
            print(f"\n服务已停止。数据库与日志保留在: {RUNTIME}")
            print(f"  排程台库: {RUNTIME / 'scheduler.db'}")
            print(f"  D1 库:    {RUNTIME / 'field_d1.db'}")
            print(f"  D2 库:    {RUNTIME / 'field_d2.db'}")
            print(f"  日志目录: {LOGDIR}")
    if FAILURES:
        print(f"\n===== 演示存在 {len(FAILURES)} 个失败断言 =====")
        for f in FAILURES:
            print("  - " + f)
        return 1
    print("\n===== DEMO PASSED：所有断言通过 =====")
    return 0


if __name__ == "__main__":
    sys.exit(main())

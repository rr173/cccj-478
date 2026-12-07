#!/usr/bin/env python3
"""可复跑示例：摄影学校课程相纸额度 —— 发放独占、离线用纸、作业结算与释放再发放。

一条命令跑完相纸领用/作业结算故事线（纯数据模拟，不接任何放大设备）：

  0. 启动三个独立后端：相纸管理台 PAPER（8130，paper_admin.db）与两个分别
     持库、可重启的现场台 D1 文华暗房（8131，field_d1.db）、
     D2 晨光暗房（8132，field_d2.db）；
  1. 管理台登记课程 C2026 总张数 100，及学生 S01 个人上限 60、S02 上限 40；
  2. 为「课程×学生×暗房」发放 5 笔额度（共 95 张），课程/个人双控拒绝超发，
     同一学生 S01 在 D1/D2 各有额度；同号重放/同号改内容语义核验；
  3. 两台现场台从管理台拉取额度并持久化，反复拉取同一笔额度不增加张数；
     现场台重启后额度账仍在；
  4. 停掉管理台（模拟长时间断网）：两台现场台凭本地额度继续开办/竞争/办结/
     取消；D1 上 6 路并发抢 Q2 最后 3 张（恰好 3 笔成功）；D1 中途重启；
  5. 管理台重启（发放台账持久）；D2 实绩先报（乱序）；管理员对 Q1 下停用令，
     D1 拉取时因 J-D1-02 仍预留 10 张而被闸门挡住；办结 J-D1-02（末笔实绩
     暂不上报）后再次拉取，Q1 才在现场停用；
  6. B1 批次「停用记录 + 前两笔作业实绩」先到，独缺 J-D1-02：管理台绝不
     释放；注入一次响应丢弃模拟回执丢失，同批同号重送返回原结果；
  7. B2 迟到的 J-D1-02 实绩到齐 → Q1 按 26 张实际结算、释放 4 张；同批重放、
     新批次重复传输、停用记录重复、同号异内容改报全部按幂等/冲突规则处理，
     账目不重复计费、不重复退款；
  8. 释放的 4 张立即再发放给 S01/D1（Q6），现场拉取、开办 J-D1-06 并用纸
     4 张、上报、停用 Q6（实绩已齐 → 立即关闭，释放 0）；课程 100 张在
     「已结算消耗 + 现场持有在途 + 可发放」三段守恒；
  9. 再次重启 D1 与管理台，全部作业/额度/停用/释放/幂等记录延续；按额度
     与作业查询结算明细与课程/学生总览。

用法:
    python3 examples/run_paper_demo.py
    python3 examples/run_paper_demo.py --keep     # 跑完保留三个服务便于 curl
"""
from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from filmflow.domain import DEMO_BASE_TS, clock_label  # noqa: E402
from filmflow.httpkit import TransportError, request_json  # noqa: E402

RUNTIME = ROOT / "runtime" / "paper_demo"
LOGDIR = RUNTIME / "logs"
PIDD = RUNTIME / "pids"

PORTS = {"PAPER": 8130, "D1": 8131, "D2": 8132}
URLS = {k: f"http://127.0.0.1:{p}" for k, p in PORTS.items()}
B = DEMO_BASE_TS

FAILURES: list[str] = []


def banner(title: str) -> None:
    print("\n" + "=" * 96)
    print(f"  {title}")
    print("=" * 96, flush=True)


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
            f"{json.dumps(data, ensure_ascii=False)[:1200]}")
    if isinstance(data, dict) and data.get("ok") is False:
        raise AssertionError(f"{method} {path} 业务失败: "
                             f"{json.dumps(data, ensure_ascii=False)[:1200]}")
    return data


def expect_error(base: str, method: str, path: str, body, code: str,
                  status: int = 409) -> dict:
    st, data = req(base, method, path, body)
    err = (data or {}).get("error", {}) if isinstance(data, dict) else {}
    ok = st == status and err.get("code") == code
    check(ok, f"{method} {path} 被拒 {status}/{code}（实得 {st}/"
              f"{err.get('code')}: {err.get('message', '')[:80]}）")
    return data if ok else data


# ---------------------------------------------------------------------------
# 进程管理（与 run_archive_demo 同一套可重启子进程 harness）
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
                cmdline = Path(f"/proc/{pid}/cmdline").read_bytes().replace(b"\0", b" ").decode(
                    errors="replace")
                if "paper_" in cmdline and _pid_alive(pid):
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
    CMDS["PAPER"] = [py, "-m", "filmflow.paper_admin_app",
                     "--db", str(RUNTIME / "paper_admin.db"),
                     "--host", "127.0.0.1", "--port", str(PORTS["PAPER"])]
    CMDS["D1"] = [py, "-m", "filmflow.paper_field_app",
                  "--db", str(RUNTIME / "field_d1.db"),
                  "--site-id", "D1", "--site-name", "文华暗房",
                  "--host", "127.0.0.1", "--port", str(PORTS["D1"]),
                  "--admin", URLS["PAPER"]]
    CMDS["D2"] = [py, "-m", "filmflow.paper_field_app",
                  "--db", str(RUNTIME / "field_d2.db"),
                  "--site-id", "D2", "--site-name", "晨光暗房",
                  "--host", "127.0.0.1", "--port", str(PORTS["D2"]),
                  "--admin", URLS["PAPER"]]


def start_proc(name: str) -> None:
    log_path = LOGDIR / f"{name}.log"
    lf = open(log_path, "ab", buffering=0)
    LOG_HANDLES[name] = lf
    p = subprocess.Popen(CMDS[name], cwd=str(ROOT), stdout=lf, stderr=subprocess.STDOUT,
                         stdin=subprocess.DEVNULL, env=os.environ.copy(),
                         start_new_session=True)
    PROCS[name] = p
    (PIDD / f"{name}.pid").write_text(str(p.pid))
    deadline = time.time() + 25
    while time.time() < deadline:
        if p.poll() is not None:
            raise RuntimeError(f"{name} 提前退出，见 {log_path}\n"
                               f"{log_path.read_text(errors='replace')[-2000:]}")
        try:
            status, data = request_json("GET", URLS[name] + "/api/paper/health", timeout=2)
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


def overview_row(course_id: str = "C2026", student_id: str | None = None) -> dict:
    q = f"/api/paper/admin/overview?course_id={course_id}"
    if student_id:
        q += f"&student_id={student_id}"
    return must(URLS["PAPER"], "GET", q)["courses"][0]


def student_row(ov: dict, student_id: str) -> dict:
    return next(s for s in ov["students"] if s["student_id"] == student_id)


# ---------------------------------------------------------------------------
# 演示主线
# ---------------------------------------------------------------------------
def run() -> None:
    cleanup_previous()
    build_commands()

    banner("阶段 0  启动三个独立后端：管理台 8130 + 两个各持库现场台 D1/D2（8131/8132）")
    for name in ("PAPER", "D1", "D2"):
        start_proc(name)
        h = must(URLS[name], "GET", "/api/paper/health")
        db = Path(h["db"]).name if h.get("db") else "-"
        step(f"{name:5s} 就绪 service={h['service']} site={h.get('site_id','-')} db={db}")
    check(all((RUNTIME / name).exists() for name in
              ("paper_admin.db", "field_d1.db", "field_d2.db")),
          "三个进程分别持有独立 SQLite 库：paper_admin.db / field_d1.db / field_d2.db")

    # -- 阶段 1：登记课程总张数与学生个人上限 ----------------------------------
    banner(f"阶段 1  管理台登记课程 C2026 总张数 100 与学生个人上限（模拟时钟 {t(B)}）")
    c = must(URLS["PAPER"], "POST", "/api/paper/courses", {
        "op_id": "P-COURSE", "course_id": "C2026",
        "name": "2026 秋季摄影专业课·放大工艺", "total_sheets": 100, "at": B})
    check(c["course"]["balance"]["available_to_issue"] == 100,
          "课程 C2026 登记总张数 100，初始可发放 100")
    must(URLS["PAPER"], "POST", "/api/paper/students", {
        "op_id": "P-STU-S01", "course_id": "C2026", "student_id": "S01",
        "name": "林晓", "cap_sheets": 60, "at": B + 1})
    must(URLS["PAPER"], "POST", "/api/paper/students", {
        "op_id": "P-STU-S02", "course_id": "C2026", "student_id": "S02",
        "name": "陈默", "cap_sheets": 40, "at": B + 2})
    ov = overview_row()
    check([(s["student_id"], s["cap_sheets"]) for s in ov["students"]]
          == [("S01", 60), ("S02", 40)], "两名学生个人上限已登记：S01=60、S02=40")

    replay = must(URLS["PAPER"], "POST", "/api/paper/courses", {
        "op_id": "P-COURSE", "course_id": "C2026",
        "name": "2026 秋季摄影专业课·放大工艺", "total_sheets": 100, "at": B})
    check(replay.get("replayed") is True, "课程登记同号同内容重送返回原结果（replayed=true）")
    expect_error(URLS["PAPER"], "POST", "/api/paper/courses", {
        "op_id": "P-COURSE", "course_id": "C2026",
        "name": "改名", "total_sheets": 100, "at": B}, "idempotency_conflict")
    expect_error(URLS["PAPER"], "POST", "/api/paper/courses", {
        "op_id": "P-COURSE-2", "course_id": "C2026", "name": "重复课程",
        "total_sheets": 100, "at": B}, "course_exists")

    # -- 阶段 2：发放 5 笔额度 -------------------------------------------------
    banner("阶段 2  按 课程×学生×暗房 发放额度：发放即现场独占，课程/个人双控不得超发")
    issues = [
        ("ISS-Q1", "Q1", "S01", "D1", 30, B + 10),
        ("ISS-Q2", "Q2", "S01", "D1", 10, B + 11),
        ("ISS-Q3", "Q3", "S01", "D2", 20, B + 12),   # 同一学生 S01 在第二间暗房
        ("ISS-Q4", "Q4", "S02", "D2", 20, B + 13),
        ("ISS-Q5", "Q5", "S02", "D1", 15, B + 14),
    ]
    for op, qid, stu, site, sheets, at in issues:
        r = must(URLS["PAPER"], "POST", "/api/paper/quotas", {
            "op_id": op, "quota_id": qid, "course_id": "C2026",
            "student_id": stu, "site_id": site, "sheets": sheets,
            "note": f"{site} 放大额度 {sheets}", "at": at})
        step(f"  发放 {qid}: C2026/{stu}/{site} = {sheets} 张 → "
             f"课程可发 {r['course_balance']['available_to_issue']}，"
             f"{stu} 可发 {r['student_balance']['available_to_issue']}")
    ov = overview_row()
    check(ov["open_quota_sheets"] == 95 and ov["issuable_sheets"] == 5,
          f"5 笔共发 95 张，课程剩余可发放 5（实得 open={ov['open_quota_sheets']}）")
    s1, s2 = student_row(ov, "S01"), student_row(ov, "S02")
    check(s1["issuable_sheets"] == 0 and s1["open_quota_sheets"] == 60,
          "S01 个人上限 60 已被 Q1+Q2(D1,40) 与 Q3(D2,20) 占满，个人剩余 0")
    check(s2["issuable_sheets"] == 5 and s2["open_quota_sheets"] == 35,
          "S02 已发 Q4(D2,20)+Q5(D1,15)=35，个人剩余 5")

    expect_error(URLS["PAPER"], "POST", "/api/paper/quotas", {
        "op_id": "ISS-BAD-S1", "quota_id": "Q-BAD-S1", "course_id": "C2026",
        "student_id": "S01", "site_id": "D1", "sheets": 1, "at": B + 15},
        "student_cap_exceeded")
    expect_error(URLS["PAPER"], "POST", "/api/paper/quotas", {
        "op_id": "ISS-BAD-C", "quota_id": "Q-BAD-C", "course_id": "C2026",
        "student_id": "S02", "site_id": "D2", "sheets": 10, "at": B + 16},
        "course_quota_exceeded")
    q1_replay = must(URLS["PAPER"], "POST", "/api/paper/quotas", {
        "op_id": "ISS-Q1", "quota_id": "Q1", "course_id": "C2026",
        "student_id": "S01", "site_id": "D1", "sheets": 30,
        "note": "D1 放大额度 30", "at": B + 10})
    check(q1_replay.get("replayed") is True and q1_replay["quota"]["quota_id"] == "Q1",
          "发放请求同号同内容重送返回原额度（不产生第二笔）")
    expect_error(URLS["PAPER"], "POST", "/api/paper/quotas", {
        "op_id": "ISS-Q1", "quota_id": "Q1", "course_id": "C2026",
        "student_id": "S01", "site_id": "D1", "sheets": 99, "at": B + 10},
        "idempotency_conflict")
    check(len(must(URLS["PAPER"], "GET", "/api/paper/quotas")["quotas"]) == 5,
          "被拒/重放均未增加额度，管理台仍只有 5 笔")

    # -- 阶段 3：现场拉取持久化 + 重复领取不增量 + 重启 ------------------------
    banner("阶段 3  D1/D2 从管理台领取额度并本地持久化；反复拉取同一笔不增加可用张数")
    pull_d1 = must(URLS["D1"], "POST", "/api/paper/quotas/pull", {"at": B + 20})
    check(sorted(pull_d1["quota_ids"]) == ["Q1", "Q2", "Q5"],
          f"D1 拉到本站 3 笔额度: {pull_d1['quota_ids']}")
    check(all(q["available_sheets"] == q["sheets"] and q["reserved_sheets"] == 0
              and q["used_sheets"] == 0 for q in pull_d1["quotas"]),
          "首次领取后各笔 可用=发放张数，预留/已用均为 0")
    must(URLS["D1"], "POST", "/api/paper/quotas/pull", {"at": B + 21})
    pull_d1_3 = must(URLS["D1"], "POST", "/api/paper/quotas/pull", {})
    d1_quotas = must(URLS["D1"], "GET", "/api/paper/quotas")["quotas"]
    check(pull_d1_3["quota_count"] == 3 and len(d1_quotas) == 3
          and {q["quota_id"]: q["sheets"] for q in d1_quotas}
          == {"Q1": 30, "Q2": 10, "Q5": 15}
          and all(q["available_sheets"] == q["sheets"] for q in d1_quotas),
          "D1 反复拉取 3 次仍是同样 3 笔、张数不叠加（upsert 按 quota_id 幂等）")
    pull_d2 = must(URLS["D2"], "POST", "/api/paper/quotas/pull", {"at": B + 22})
    check(sorted(pull_d2["quota_ids"]) == ["Q3", "Q4"], "D2 拉到本站 Q3(S01,20)/Q4(S02,20)")
    must(URLS["D2"], "POST", "/api/paper/quotas/pull", {"at": B + 23})

    step("重启 D1、D2（kill 后用同一 db/端口/参数拉起），验证额度本地持久")
    restart_proc("D1")
    restart_proc("D2")
    d1q = {q["quota_id"]: q for q in must(URLS["D1"], "GET", "/api/paper/quotas")["quotas"]}
    d2q = {q["quota_id"]: q for q in must(URLS["D2"], "GET", "/api/paper/quotas")["quotas"]}
    check(d1q["Q1"]["sheets"] == 30 and d1q["Q1"]["available_sheets"] == 30
          and d2q["Q3"]["sheets"] == 20 and d2q["Q4"]["available_sheets"] == 20,
          "两台现场台重启后已领额度与可用张数全部仍在（SQLite 持久化）")

    # -- 阶段 4：断网离线用纸与竞争 ------------------------------------------
    banner("阶段 4  停掉管理台模拟长时间断网：两台现场台仅靠本地额度办理作业")
    stop_proc("PAPER")
    step("管理台进程已停止；以下所有开办/预留/办结/取消/查询均只访问现场台本地库")

    # D1：J1 预留 Q1:12，随后中途重启 D1
    j1 = must(URLS["D1"], "POST", "/api/paper/jobs", {
        "op_id": "JOB-J1", "job_id": "J-D1-01", "course_id": "C2026",
        "student_id": "S01", "estimated_sheets": 12,
        "allocations": [{"quota_id": "Q1", "sheets": 12}],
        "note": "黑白毕业展放大 A 组", "at": B + 100})["job"]
    check(j1["status"] == "reserved" and j1["estimated_sheets"] == 12,
          "D1 作业 J-D1-01 开办，在 Q1 预留 12 张")
    q1 = must(URLS["D1"], "GET", "/api/paper/quotas/Q1")["quota"]
    check(q1["reserved_sheets"] == 12 and q1["available_sheets"] == 18,
          f"Q1 账：预留 12 / 可用 18（{t(B + 100)}）")
    restart_proc("D1")
    j1r = must(URLS["D1"], "GET", "/api/paper/jobs/J-D1-01")["job"]
    q1r = must(URLS["D1"], "GET", "/api/paper/quotas/Q1")["quota"]
    check(j1r["status"] == "reserved" and j1r["allocations"][0]["reserved_sheets"] == 12
          and q1r["reserved_sheets"] == 12 and q1r["available_sheets"] == 18,
          "D1 在 J1 预留后重启：作业与额度预留完整保留，可继续办理")

    # J3：一笔作业跨 Q1(8)+Q2(7) 两笔额度
    j3 = must(URLS["D1"], "POST", "/api/paper/jobs", {
        "op_id": "JOB-J3", "job_id": "J-D1-03", "course_id": "C2026",
        "student_id": "S01", "estimated_sheets": 15,
        "allocations": [{"quota_id": "Q1", "sheets": 8},
                        {"quota_id": "Q2", "sheets": 7}],
        "note": "跨两笔额度的联合作业", "at": B + 110})["job"]
    check(sorted(a["quota_id"] for a in j3["allocations"]) == ["Q1", "Q2"],
          "J-D1-03 一笔作业同时占用同一学生本站的 Q1 与 Q2 两笔可用额度")
    q1 = must(URLS["D1"], "GET", "/api/paper/quotas/Q1")["quota"]
    q2 = must(URLS["D1"], "GET", "/api/paper/quotas/Q2")["quota"]
    check(q1["reserved_sheets"] == 20 and q1["available_sheets"] == 10
          and q2["reserved_sheets"] == 7 and q2["available_sheets"] == 3,
          f"多额度占用后 Q1 可用 10、Q2 可用 3（{t(B + 110)}）")

    # 超额竞争被拒
    expect_error(URLS["D1"], "POST", "/api/paper/jobs", {
        "op_id": "JOB-JBAD", "job_id": "J-D1-BAD", "course_id": "C2026",
        "student_id": "S01", "allocations": [{"quota_id": "Q1", "sheets": 12}],
        "at": B + 111}, "insufficient_available")
    st, _ = req(URLS["D1"], "GET", "/api/paper/jobs/J-D1-BAD")
    check(st == 404, "被拒作业不落库（J-D1-BAD 查询 404），不产生预留")

    # 6 路并发抢 Q2 仅剩的 3 张：SQLite IMMEDIATE 串行裁决，恰好 3 笔成功
    banner("阶段 4b  多个作业竞争：6 路并发各抢 Q2 的 1 张（Q2 仅剩 3 张可用）")

    def conc_create(i: int):
        return request_json("POST", URLS["D1"] + "/api/paper/jobs", body={
            "op_id": f"CONC-OP-{i}", "job_id": f"J-CONC-{i}",
            "course_id": "C2026", "student_id": "S01",
            "allocations": [{"quota_id": "Q2", "sheets": 1}], "at": B + 112},
            timeout=15)

    with ThreadPoolExecutor(max_workers=6) as pool:
        conc_results = list(pool.map(conc_create, range(6)))
    wins = [i for i, (st, _) in enumerate(conc_results) if st == 200]
    losses = [(i, (data or {}).get("error", {}).get("code"))
              for i, (st, data) in enumerate(conc_results) if st != 200]
    check(len(wins) == 3 and all(code == "insufficient_available"
                                 for _, code in losses),
          f"并发竞争恰好 {len(wins)} 笔成功、{len(losses)} 笔因额度不足被拒: "
          f"赢家 {wins}，败者码 {sorted(set(c for _, c in losses))}")
    q2 = must(URLS["D1"], "GET", "/api/paper/quotas/Q2")["quota"]
    check(q2["reserved_sheets"] == 10 and q2["available_sheets"] == 0,
          f"竞争后 Q2 整笔 10 张全部被预留（J3 的 7 + 并发赢家 3），可用 0")
    for i in wins:  # 办结/取消这 3 个并发赢家，释放回 Q2
        must(URLS["D1"], "POST", f"/api/paper/jobs/J-CONC-{i}/cancel",
             {"op_id": f"CN-CONC-{i}", "at": B + 113})
    q2 = must(URLS["D1"], "GET", "/api/paper/quotas/Q2")["quota"]
    check(q2["reserved_sheets"] == 7 and q2["available_sheets"] == 3,
          "3 笔并发作业取消后，其预留释放，Q2 回到 J3 预留 7 / 可用 3")

    # J2 成为 Q1 最后 10 张的赢家（Q1 此时可用 10）
    j2 = must(URLS["D1"], "POST", "/api/paper/jobs", {
        "op_id": "JOB-J2", "job_id": "J-D1-02", "course_id": "C2026",
        "student_id": "S01", "allocations": [{"quota_id": "Q1", "sheets": 10}],
        "note": "中画幅放大（末笔实绩稍后上报）", "at": B + 120})["job"]
    q1 = must(URLS["D1"], "GET", "/api/paper/quotas/Q1")["quota"]
    check(j2["status"] == "reserved" and q1["reserved_sheets"] == 30
          and q1["available_sheets"] == 0,
          "J-D1-02 预留 Q1 最后 10 张：Q1 的 30 张全部被在途作业预留，可用 0")

    # J4 预留后取消（未用纸作业取消，预留全额恢复）
    must(URLS["D1"], "POST", "/api/paper/jobs", {
        "op_id": "JOB-J4", "job_id": "J-D1-04", "course_id": "C2026",
        "student_id": "S01", "allocations": [{"quota_id": "Q2", "sheets": 2}],
        "at": B + 121})
    q2 = must(URLS["D1"], "GET", "/api/paper/quotas/Q2")["quota"]
    check(q2["reserved_sheets"] == 9 and q2["available_sheets"] == 1,
          "J-D1-04 预留 Q2:2 后 Q2 预留 9 / 可用 1")
    cn4 = must(URLS["D1"], "POST", "/api/paper/jobs/J-D1-04/cancel",
               {"op_id": "CN-J4", "reason": "学生改期，未用纸", "at": B + 122})
    check(cn4["job"]["status"] == "cancelled" and cn4["released_sheets"] == 2,
          "J-D1-04 取消成功，2 张预留恢复为 Q2 可用量")
    cn4r = must(URLS["D1"], "POST", "/api/paper/jobs/J-D1-04/cancel",
                {"op_id": "CN-J4", "reason": "学生改期，未用纸", "at": B + 122})
    check(cn4r.get("replayed") is True, "取消请求同号同内容重送返回原取消结果")
    expect_error(URLS["D1"], "POST", "/api/paper/jobs/J-D1-04/cancel",
                 {"op_id": "CN-J4-AGAIN", "at": B + 123}, "invalid_job_state")
    expect_error(URLS["D1"], "POST", "/api/paper/jobs/J-D1-04/cancel",
                 {"op_id": "CN-J4", "reason": "内容被改过", "at": B + 122},
                 "idempotency_conflict")
    q2 = must(URLS["D1"], "GET", "/api/paper/quotas/Q2")["quota"]
    check(q2["reserved_sheets"] == 7 and q2["available_sheets"] == 3,
          "取消/重放/冲突后 Q2 账仍为 J3 预留 7 / 可用 3（无重复释放）")

    # 办结 J1：实际 10（含 1 废片）≤ 预留 12，退回 Q1 两张
    d1j1 = must(URLS["D1"], "POST", "/api/paper/jobs/J-D1-01/complete", {
        "op_id": "DONE-J1", "at": B + 130,
        "actual_allocations": [{"quota_id": "Q1", "actual": 10}],
        "waste_sheets": 1, "note": "9 张成图 + 1 张废片"})
    check(d1j1["job"]["status"] == "completed"
          and d1j1["job"]["actual_total"] == 10
          and d1j1["released_sheets"] == 2,
          f"J-D1-01 办结：实际 10（含废片 1）≤ 预留 12，退回 Q1 {d1j1['released_sheets']} 张")
    d1j1r = must(URLS["D1"], "POST", "/api/paper/jobs/J-D1-01/complete", {
        "op_id": "DONE-J1", "at": B + 130,
        "actual_allocations": [{"quota_id": "Q1", "actual": 10}],
        "waste_sheets": 1, "note": "9 张成图 + 1 张废片"})
    check(d1j1r.get("replayed") is True
          and d1j1r["job"]["actual_total"] == 10,
          "办结请求同号重放返回原结算，不重复扣用")
    # 实际超过预留被拒
    expect_error(URLS["D1"], "POST", "/api/paper/jobs/J-D1-03/complete", {
        "op_id": "DONE-J3-BAD", "at": B + 1305,
        "actual_allocations": [{"quota_id": "Q1", "actual": 99},
                               {"quota_id": "Q2", "actual": 7}]},
        "actual_exceeds_reserved")

    # 办结 J3：Q1 实际 7（退 1）、Q2 实际 7（足额，含 2 废片）
    d1j3 = must(URLS["D1"], "POST", "/api/paper/jobs/J-D1-03/complete", {
        "op_id": "DONE-J3", "at": B + 131,
        "actual_allocations": [{"quota_id": "Q1", "actual": 7},
                               {"quota_id": "Q2", "actual": 7}],
        "waste_sheets": 2})
    check(d1j3["job"]["actual_total"] == 14 and d1j3["released_sheets"] == 1,
          "J-D1-03 跨额度办结：实际 14，仅 Q1 退回 1 张（Q2 预留 7 用满）")
    q1 = must(URLS["D1"], "GET", "/api/paper/quotas/Q1")["quota"]
    q2 = must(URLS["D1"], "GET", "/api/paper/quotas/Q2")["quota"]
    check(q1["used_sheets"] == 17 and q1["reserved_sheets"] == 10
          and q1["available_sheets"] == 3,
          f"Q1 账：已用 J1 10+J3 7=17，J2 预留 10，可用 3（{t(B + 131)}）")
    check(q2["used_sheets"] == 7 and q2["reserved_sheets"] == 0
          and q2["available_sheets"] == 3,
          "Q2 账：J3 实扣 7，预留清零，可用恢复为 3")

    # S02 在 D1 的 Q5：J5 预留 15 → 实际 14（含废片 2）
    must(URLS["D1"], "POST", "/api/paper/jobs", {
        "op_id": "JOB-J5", "job_id": "J-D1-05", "course_id": "C2026",
        "student_id": "S02", "allocations": [{"quota_id": "Q5", "sheets": 15}],
        "at": B + 140})
    d1j5 = must(URLS["D1"], "POST", "/api/paper/jobs/J-D1-05/complete", {
        "op_id": "DONE-J5", "at": B + 141,
        "actual_allocations": [{"quota_id": "Q5", "actual": 14}],
        "waste_sheets": 2})
    q5 = must(URLS["D1"], "GET", "/api/paper/quotas/Q5")["quota"]
    check(d1j5["job"]["actual_total"] == 14 and q5["used_sheets"] == 14
          and q5["available_sheets"] == 1,
          "S02 的 D1 作业 J-D1-05 用 Q5 实际 14（含废片 2），Q5 余 1")

    # D2 离线故事：S01 用 Q3 两单（8 + 11），S02 用 Q4（取消一单 + 办结 18）
    must(URLS["D2"], "POST", "/api/paper/jobs", {
        "op_id": "JOB-D2-1", "job_id": "J-D2-01", "course_id": "C2026",
        "student_id": "S01", "allocations": [{"quota_id": "Q3", "sheets": 8}],
        "at": B + 200})
    must(URLS["D2"], "POST", "/api/paper/jobs/J-D2-01/complete", {
        "op_id": "DONE-D2-1", "at": B + 201,
        "actual_allocations": [{"quota_id": "Q3", "actual": 8}], "waste_sheets": 1})
    must(URLS["D2"], "POST", "/api/paper/jobs", {
        "op_id": "JOB-D2-2", "job_id": "J-D2-02", "course_id": "C2026",
        "student_id": "S01", "allocations": [{"quota_id": "Q3", "sheets": 12}],
        "at": B + 210})
    must(URLS["D2"], "POST", "/api/paper/jobs/J-D2-02/complete", {
        "op_id": "DONE-D2-2", "at": B + 211,
        "actual_allocations": [{"quota_id": "Q3", "actual": 11}]})
    must(URLS["D2"], "POST", "/api/paper/jobs", {
        "op_id": "JOB-D2-3", "job_id": "J-D2-03", "course_id": "C2026",
        "student_id": "S02", "allocations": [{"quota_id": "Q4", "sheets": 12}],
        "at": B + 220})
    must(URLS["D2"], "POST", "/api/paper/jobs/J-D2-03/cancel",
         {"op_id": "CN-D2-3", "reason": "未用纸取消", "at": B + 221})
    must(URLS["D2"], "POST", "/api/paper/jobs", {
        "op_id": "JOB-D2-4", "job_id": "J-D2-04", "course_id": "C2026",
        "student_id": "S02", "allocations": [{"quota_id": "Q4", "sheets": 20}],
        "at": B + 230})
    must(URLS["D2"], "POST", "/api/paper/jobs/J-D2-04/complete", {
        "op_id": "DONE-D2-4", "at": B + 231,
        "actual_allocations": [{"quota_id": "Q4", "actual": 18}], "waste_sheets": 3})
    q3 = must(URLS["D2"], "GET", "/api/paper/quotas/Q3")["quota"]
    q4 = must(URLS["D2"], "GET", "/api/paper/quotas/Q4")["quota"]
    check(q3["used_sheets"] == 19 and q3["available_sheets"] == 1,
          f"D2 的 Q3（S01 在第二暗房）两单实扣 8+11=19，余 1（{t(B + 231)}）")
    check(q4["used_sheets"] == 18 and q4["reserved_sheets"] == 0
          and q4["available_sheets"] == 2,
          "D2 的 Q4：J-D2-03 取消释放 12，J-D2-04 实扣 18，余 2")

    reserved_now = must(URLS["D1"], "GET", "/api/paper/jobs?status=reserved")["jobs"]
    check([j["job_id"] for j in reserved_now] == ["J-D1-02"],
          f"断网阶段结束时 D1 唯一仍预留的作业是末笔 J-D1-02: "
          f"{[j['job_id'] for j in reserved_now]}")
    bundle_d1 = must(URLS["D1"], "GET", "/api/paper/export/bundle")
    bundle_d2 = must(URLS["D2"], "GET", "/api/paper/export/bundle")
    check(len(bundle_d1["jobs"]) == 8 and len(bundle_d1["deactivations"]) == 0
          and len(bundle_d2["jobs"]) == 4,
          f"现场导出包可查全部作业：D1 {len(bundle_d1['jobs'])} 单"
          "（5 个命名单 + 3 个并发赢家单；3 个并发败者被拒不落库）、"
          f"D2 {len(bundle_d2['jobs'])} 单；尚无停用记录")
    step("断网期间现场台始终可查作业与各笔额度 可用/预留/已用；管理台全程未被访问")

    # -- 阶段 5：管理台恢复 + 停用闸门 ----------------------------------------
    banner("阶段 5  管理台重启恢复；D2 实绩乱序先报；Q1 停用令被「已有预留」闸门挡住")
    start_proc("PAPER")
    qs_admin = must(URLS["PAPER"], "GET", "/api/paper/quotas")["quotas"]
    check(len(qs_admin) == 5 and overview_row()["issuable_sheets"] == 5,
          "管理台同库重启后 5 笔额度与课程余额（可发 5）完整延续")

    # D2 实绩先于任何停用到达（晚报/乱序）
    b_d2 = must(URLS["PAPER"], "POST", "/api/paper/sync/batches", {
        "op_id": "BATCH-D2-ALL", "site_id": "D2", "at": B + 300,
        "jobs": bundle_d2["jobs"], "deactivations": []})
    check(b_d2["duplicate_jobs"] == 0 and len(b_d2["jobs"]) == 4,
          "D2 批次 4 单作业实绩入账（乱序先报，与 Q1 停用故事无关）")
    settle_q3 = must(URLS["PAPER"], "GET", "/api/paper/settlements?quota_id=Q3")["settlements"]
    settle_q4 = must(URLS["PAPER"], "GET", "/api/paper/settlements?quota_id=Q4")["settlements"]
    check(sum(r["actual_sheets"] or 0 for r in settle_q3) == 19
          and sum(r["actual_sheets"] or 0 for r in settle_q4) == 18,
          "管理台按原作业×额度结算 D2：Q3=19、Q4=18（取消单 actual 为空不计；重复/乱序不影响）")
    ov = overview_row()
    s01, s02 = student_row(ov, "S01"), student_row(ov, "S02")
    check(s01["settled_used"] == 19 and s02["settled_used"] == 18
          and ov["issuable_sheets"] == 5,
          "总览「已结算用量」先反映 D2 实绩；额度未关闭前可发放盘仍按整笔在途冻结=5")

    # 管理员对 Q1 下停用令
    dcmd = must(URLS["PAPER"], "POST",
                "/api/paper/admin/quotas/Q1/deactivate", {
                    "op_id": "DEACT-Q1-CMD", "at": B + 310,
                    "reason": "本课程 D1 该额度阶段结束，停用并收回未用"})
    check(dcmd["status"] == "deactivation_requested", "管理台登记 Q1 停用令（待现场执行）")
    pull_blocked = must(URLS["D1"], "POST", "/api/paper/quotas/pull", {"at": B + 311})
    q1_deact = next(d for d in pull_blocked["deactivations"] if d["quota_id"] == "Q1")
    check(q1_deact["applied"] is False and q1_deact["reason"] == "open_reservations"
          and q1_deact["open_jobs"] == [{"job_id": "J-D1-02", "reserved_sheets": 10}],
          "D1 拉取停用令：Q1 仍有 J-D1-02 预留 10 张 → 现场拒绝停用（已有预留必须先办结）")
    q1d = must(URLS["D1"], "GET", "/api/paper/quotas/Q1")["quota"]
    check(q1d["deactivation_state"] == "deactivation_blocked"
          and q1d["deactivation_blocked"]["open_jobs"][0]["job_id"] == "J-D1-02",
          "Q1 本地状态标记 deactivation_blocked 并记录占用作业；仍可继续办结作业")
    q1a = must(URLS["PAPER"], "GET", "/api/paper/quotas/Q1")["quota"]
    check(q1a["category"] == "deactivation_commanded",
          "管理台侧 Q1 类别为 deactivation_commanded（停用令已下、停用记录未到）")

    # 办结末笔 J-D1-02（本地落账，但其完成报告暂不发送 → 末笔实绩迟到）
    d_j2 = must(URLS["D1"], "POST", "/api/paper/jobs/J-D1-02/complete", {
        "op_id": "DONE-J2", "at": B + 320,
        "actual_allocations": [{"quota_id": "Q1", "actual": 9}],
        "note": "放大 9 张（含废片已计入）"})
    check(d_j2["job"]["actual_total"] == 9 and d_j2["released_sheets"] == 1,
          "末笔 J-D1-02 本地办结：实扣 Q1 9（预留 10，退 1）；其上报刻意延后")
    q1 = must(URLS["D1"], "GET", "/api/paper/quotas/Q1")["quota"]
    check(q1["used_sheets"] == 26 and q1["available_sheets"] == 4
          and q1["reserved_sheets"] == 0,
          f"Q1 现场最终账：实扣 J1 10+J3 7+J2 9=26，未用 4（{t(B + 320)}）")

    pull_ok = must(URLS["D1"], "POST", "/api/paper/quotas/pull", {"at": B + 321})
    q1_deact2 = next(d for d in pull_ok["deactivations"] if d["quota_id"] == "Q1")
    check(q1_deact2["applied"] is True and q1_deact2["record_id"] == "DEACT-Q1"
          and q1_deact2["job_ids"] == ["J-D1-01", "J-D1-02", "J-D1-03"],
          "预留清空后再次拉取：Q1 在现场停用，生成确定性停用记录 DEACT-Q1（含全部 3 笔作业）")
    q1d = must(URLS["D1"], "GET", "/api/paper/quotas/Q1")["quota"]
    check(q1d["deactivation_state"] == "deactivated"
          and q1d["deactivation_record_id"] == "DEACT-Q1",
          "Q1 本地状态 deactivated；停用后不能再预留")
    expect_error(URLS["D1"], "POST", "/api/paper/jobs", {
        "op_id": "JOB-AFTER-DEACT", "job_id": "J-AFTER-DEACT",
        "course_id": "C2026", "student_id": "S01",
        "allocations": [{"quota_id": "Q1", "sheets": 1}], "at": B + 322},
        "quota_deactivated")
    deacts_d1 = must(URLS["D1"], "GET", "/api/paper/deactivations")["deactivations"]
    check(any(d["quota_id"] == "Q1" for d in deacts_d1),
          "现场停用记录已持久化（重启前可查，导出包含）")
    bundle_d1 = must(URLS["D1"], "GET", "/api/paper/export/bundle")
    deact_q1 = next(d for d in bundle_d1["deactivations"] if d["quota_id"] == "Q1")
    job_j2 = next(j for j in bundle_d1["jobs"] if j["job_id"] == "J-D1-02")

    # -- 阶段 6：停用先到、末笔实绩迟到、回执丢失重传 ---------------------------
    banner("阶段 6  B1：停用记录先到 + J1/J3 实绩到，独缺末笔 J-D1-02 → 不得提前释放")
    b1 = {"op_id": "BATCH-D1-DEACT-Q1", "site_id": "D1", "at": B + 330,
          "jobs": [j for j in bundle_d1["jobs"] if j["job_id"] in ("J-D1-01", "J-D1-03")],
          "deactivations": [deact_q1]}
    must(URLS["PAPER"], "POST", "/api/paper/sim/faults", {
        "id": "paper-drop-b1", "method": "POST",
        "path": "/api/paper/sync/batches", "mode": "drop_response", "once": True})
    dropped = False
    try:
        request_json("POST", URLS["PAPER"] + "/api/paper/sync/batches", body=b1, timeout=10)
    except TransportError:
        dropped = True
    check(dropped, "注入一次性 drop_response：B1 业务已提交但响应丢失（客户端 TransportError）")
    b1_retry = must(URLS["PAPER"], "POST", "/api/paper/sync/batches", b1)
    check(b1_retry.get("replayed") is True,
          "用同一批次 op_id 同报文重送：管理台返回原批次结果（replayed=true），不重复入账")
    q1a = must(URLS["PAPER"], "GET", "/api/paper/quotas/Q1")["quota"]
    check(q1a["status"] == "deactivation_recorded" and q1a["released_sheets"] == 0
          and q1a["used_total"] == 0,
          "Q1 已登记停用记录但未关闭：released=0、used_total 保持关闭前 0")
    check(q1a["gate"]["missing_jobs"] == ["J-D1-02"]
          and q1a["gate"]["all_jobs_terminal"] is False,
          f"关闭闸门报告缺末笔实绩 J-D1-02: {q1a['gate']['missing_jobs']}")
    settle_q1 = must(URLS["PAPER"], "GET", "/api/paper/settlements?quota_id=Q1")["settlements"]
    check(sorted((r["job_id"], r["actual_sheets"]) for r in settle_q1)
          == [("J-D1-01", 10), ("J-D1-03", 7)],
          "Q1 此刻只有 J1=10、J3=7 两笔结算，J2 迟到实绩尚未到")
    ov = overview_row()
    check(ov["issuable_sheets"] == 5 and student_row(ov, "S01")["issuable_sheets"] == 0
          and ov["pending_settlement_sheets"] == 30,
          "提前释放被阻止：课程可发仍为 5、S01 仍为 0；Q1 的 30 张计入 pending_settlement")
    q1_detail = must(URLS["PAPER"], "GET", "/api/paper/quotas/Q1")["quota"]
    check(q1_detail["release"] is None, "Q1 尚无释放审计记录（未退款/未释放）")

    # -- 阶段 7：末笔实绩到齐 → 释放 4；重复传输账目不变 ------------------------
    banner("阶段 7  B2：迟到的 J-D1-02 等剩余 D1 记录到齐 → Q1 结算 26、释放 4")
    b2_jobs = [j for j in bundle_d1["jobs"]
               if j["job_id"] not in ("J-D1-01", "J-D1-03")]
    b2 = {"op_id": "BATCH-D1-LATE-J2", "site_id": "D1", "at": B + 340,
          "jobs": b2_jobs, "deactivations": []}
    b2r = must(URLS["PAPER"], "POST", "/api/paper/sync/batches", b2)
    q1_closed = next(q for q in b2r["closed_quotas"] if q["quota_id"] == "Q1")
    check(q1_closed["closed"] is True and q1_closed["used_total"] == 26
          and q1_closed["released_sheets"] == 4,
          f"末笔 J2=9 到齐，闸门打开：Q1 实际结算 26，释放未用 4（{q1_closed}）")
    q1a = must(URLS["PAPER"], "GET", "/api/paper/quotas/Q1")["quota"]
    check(q1a["status"] == "closed" and q1a["used_total"] == 26
          and q1a["released_sheets"] == 4
          and q1a["release"]["sheets"] == 4,
          "Q1 状态 closed，释放审计 REL 记录 4 张回课程与 S01")
    ov = overview_row()
    s01, s02 = student_row(ov, "S01"), student_row(ov, "S02")
    check(ov["issuable_sheets"] == 9 and ov["closed_consumed_sheets"] == 26
          and ov["held_by_site_sheets"] == 65 and ov["pending_settlement_sheets"] == 0,
          f"课程盘：可发放 9（原 5+释放 4）、已结算消耗 26、现场持有 65（Q2/Q3/Q4/Q5）")
    check(s01["issuable_sheets"] == 4 and s01["closed_consumed_sheets"] == 26
          and s01["held_by_site_sheets"] == 30,
          "S01 个人盘同步释放 4：cap60 = 持有 Q2+Q3 30 + 已结算 Q1 26 + 可发 4")
    check(s02["issuable_sheets"] == 5 and s02["held_by_site_sheets"] == 35,
          "S02 不受 Q1 释放影响：仍持有 Q4+Q5=35，可发 5")
    check(ov["total_sheets"] == ov["held_by_site_sheets"]
          + ov["pending_settlement_sheets"] + ov["closed_consumed_sheets"]
          + ov["issuable_sheets"],
          "课程 100 张守恒：持有 + 待结算 + 已结算消耗 + 可发放 = 100")
    check(s01["cap_sheets"] == s01["held_by_site_sheets"]
          + s01["pending_settlement_sheets"] + s01["closed_consumed_sheets"]
          + s01["issuable_sheets"],
          "S01 个人上限 60 同样守恒")

    banner("阶段 7b  重复传输与同号异内容：账目只认一次")
    b2_replay = must(URLS["PAPER"], "POST", "/api/paper/sync/batches", b2)
    check(b2_replay.get("replayed") is True, "B2 整批同号同内容重送 → 原结果 replay")
    b2_dup = {"op_id": "BATCH-D1-DUP-J2", "site_id": "D1", "at": B + 341,
              "jobs": [job_j2], "deactivations": []}
    dup_r = must(URLS["PAPER"], "POST", "/api/paper/sync/batches", b2_dup)
    check(dup_r["duplicate_jobs"] == 1 and dup_r["closed_quotas"] == [],
          "新批次号重复发送 J-D1-02：按作业号去重 1 条，Q1 已关闭不再触发释放")
    b_deact_dup = {"op_id": "BATCH-D1-DUP-DEACT", "site_id": "D1", "at": B + 342,
                   "jobs": [], "deactivations": [deact_q1]}
    dd = must(URLS["PAPER"], "POST", "/api/paper/sync/batches", b_deact_dup)
    check(dd["duplicate_deactivations"] == 1 and dd["closed_quotas"] == [],
          "重复发送 Q1 停用记录：按额度号去重，不产生第二条停用/释放")
    settle_q1 = must(URLS["PAPER"], "GET", "/api/paper/settlements?quota_id=Q1")["settlements"]
    check(sum(r["actual_sheets"] or 0 for r in settle_q1) == 26
          and len(settle_q1) == 3,
          f"重复传输后 Q1 结算仍为 3 行合计 26（无重复计费）: "
          f"{[(r['job_id'], r['actual_sheets']) for r in settle_q1]}")
    q1a = must(URLS["PAPER"], "GET", "/api/paper/quotas/Q1")["quota"]
    check(q1a["release"]["release_id"] == q1_closed["release_id"]
          and q1a["released_sheets"] == 4,
          "释放审计仍只有原 REL 一笔、4 张（无重复退款）")
    expect_error(URLS["PAPER"], "POST", "/api/paper/sync/batches",
                 {**b2, "at": B + 999}, "idempotency_conflict")
    conflict_j2 = json.loads(json.dumps(job_j2))
    conflict_j2["allocations"][0]["actual_sheets"] = 8
    conflict_j2["actual_total"] = 8
    expect_error(URLS["PAPER"], "POST", "/api/paper/sync/batches", {
        "op_id": "BATCH-D1-CONFLICT", "site_id": "D1", "at": B + 343,
        "jobs": [conflict_j2], "deactivations": []}, "job_report_conflict")
    q1a = must(URLS["PAPER"], "GET", "/api/paper/quotas/Q1")["quota"]
    ov = overview_row()
    check(q1a["used_total"] == 26 and q1a["released_sheets"] == 4
          and ov["issuable_sheets"] == 9,
          "同号作业改报不同实际数被拒后，Q1 账目与课程可发放保持不变")

    # -- 阶段 8：释放后再发放 → 现场使用 → 停用闭环 ----------------------------
    banner("阶段 8  释放的 4 张再发放给 S01/D1（Q6），现场拉取即用，走完结算-停用闭环")
    q6 = must(URLS["PAPER"], "POST", "/api/paper/quotas", {
        "op_id": "ISS-Q6-REISSUE", "quota_id": "Q6", "course_id": "C2026",
        "student_id": "S01", "site_id": "D1", "sheets": 4,
        "note": "Q1 停用结算后释放 4 张的再发放", "at": B + 350})
    check(q6["quota"]["quota_id"] == "Q6"
          and q6["student_balance"]["available_to_issue"] == 0
          and q6["course_balance"]["available_to_issue"] == 5,
          "Q6=4 再发放成功：S01 个人盘重新占满（可发 0），课程可发回到 5")
    expect_error(URLS["PAPER"], "POST", "/api/paper/quotas", {
        "op_id": "ISS-Q7-S1", "quota_id": "Q7-X", "course_id": "C2026",
        "student_id": "S01", "site_id": "D1", "sheets": 1, "at": B + 351},
        "student_cap_exceeded")
    q7 = must(URLS["PAPER"], "POST", "/api/paper/quotas", {
        "op_id": "ISS-Q7", "quota_id": "Q7", "course_id": "C2026",
        "student_id": "S02", "site_id": "D2", "sheets": 5,
        "note": "S02 剩余个人额度与课程尾量 5 张", "at": B + 352})
    check(q7["course_balance"]["available_to_issue"] == 0
          and q7["student_balance"]["available_to_issue"] == 0,
          "Q7=5 发放给 S02/D2：课程 100 张与 S02 上限 40 同时恰好占满")
    expect_error(URLS["PAPER"], "POST", "/api/paper/quotas", {
        "op_id": "ISS-Q8", "quota_id": "Q8", "course_id": "C2026",
        "student_id": "S02", "site_id": "D2", "sheets": 1, "at": B + 353},
        "course_quota_exceeded")

    pull_d1_new = must(URLS["D1"], "POST", "/api/paper/quotas/pull", {"at": B + 360})
    check("Q6" in pull_d1_new["quota_ids"] and pull_d1_new["quota_count"] == 4,
          f"D1 再次拉取获得再发放的 Q6（本站现持 {pull_d1_new['quota_count']} 笔）；"
          "Q1 快照为已停用，不复活")
    q6d = must(URLS["D1"], "GET", "/api/paper/quotas/Q6")["quota"]
    check(q6d["sheets"] == 4 and q6d["available_sheets"] == 4
          and q6d["deactivation_state"] == "active",
          "Q6 在 D1 本地可用 4 张、状态 active（再发放额度立即可用）")
    j6 = must(URLS["D1"], "POST", "/api/paper/jobs", {
        "op_id": "JOB-J6", "job_id": "J-D1-06", "course_id": "C2026",
        "student_id": "S01", "allocations": [{"quota_id": "Q6", "sheets": 4}],
        "note": "再发放额度的收尾放大", "at": B + 361})["job"]
    check(j6["status"] == "reserved", "用再发放的 Q6 开办 J-D1-06，预留 4 张")
    d_j6 = must(URLS["D1"], "POST", "/api/paper/jobs/J-D1-06/complete", {
        "op_id": "DONE-J6", "at": B + 362,
        "actual_allocations": [{"quota_id": "Q6", "actual": 4}], "waste_sheets": 1})
    check(d_j6["job"]["actual_total"] == 4, "J-D1-06 办结：Q6 实际用满 4（含 1 废片）")
    bundle_d1 = must(URLS["D1"], "GET", "/api/paper/export/bundle")
    j6_rec = next(j for j in bundle_d1["jobs"] if j["job_id"] == "J-D1-06")
    b3 = must(URLS["PAPER"], "POST", "/api/paper/sync/batches", {
        "op_id": "BATCH-D1-Q6", "site_id": "D1", "at": B + 370,
        "jobs": [j6_rec], "deactivations": []})
    check(b3["jobs"][0].get("ingested") is True, "Q6 作业实绩上报管理台并结算")

    must(URLS["PAPER"], "POST", "/api/paper/admin/quotas/Q6/deactivate",
         {"op_id": "DEACT-Q6-CMD", "at": B + 371})
    pull_q6 = must(URLS["D1"], "POST", "/api/paper/quotas/pull", {"at": B + 372})
    q6_deact = next(d for d in pull_q6["deactivations"] if d["quota_id"] == "Q6")
    check(q6_deact["applied"] is True and q6_deact["job_ids"] == ["J-D1-06"],
          "Q6 无在途预留，停用令一次拉取即在现场生效")
    bundle_d1 = must(URLS["D1"], "GET", "/api/paper/export/bundle")
    deact_q6 = next(d for d in bundle_d1["deactivations"] if d["quota_id"] == "Q6")
    b4 = must(URLS["PAPER"], "POST", "/api/paper/sync/batches", {
        "op_id": "BATCH-D1-DEACT-Q6", "site_id": "D1", "at": B + 380,
        "jobs": [], "deactivations": [deact_q6]})
    q6_closed = next((q for q in b4["closed_quotas"] if q["quota_id"] == "Q6"), None)
    check(q6_closed is not None and q6_closed["used_total"] == 4
          and q6_closed["released_sheets"] == 0,
          "Q6 停用记录到达时其最终实绩已齐（B3 先到）→ 立即关闭，释放 0（无未用可退）")

    # -- 阶段 9：重启延续 + 明细查询 + 最终守恒 --------------------------------
    banner("阶段 9  最后重启 D1 与管理台（同库/同端口），核验全部账目与查询接口")
    restart_proc("D1")
    restart_proc("PAPER")
    d1_jobs = must(URLS["D1"], "GET", "/api/paper/jobs")["jobs"]
    d1_deacts = must(URLS["D1"], "GET", "/api/paper/deactivations")["deactivations"]
    check(len(d1_jobs) == 9 and all(j["status"] != "reserved" for j in d1_jobs),
          f"D1 重启后 {len(d1_jobs)} 单作业（5 完成：J1/J2/J3/J5/J6；"
          "4 取消：J4 与 3 个并发赢家）全部延续，无悬挂预留")
    check({d["quota_id"] for d in d1_deacts} == {"Q1", "Q6"},
          f"D1 重启后停用记录仍在: {sorted(d['quota_id'] for d in d1_deacts)}")
    q6d = must(URLS["D1"], "GET", "/api/paper/quotas/Q6")["quota"]
    check(q6d["deactivation_state"] == "deactivated" and q6d["used_sheets"] == 4
          and q6d["available_sheets"] == 0,
          "Q6 重启后仍为已停用、已用 4、可用 0")

    ov = overview_row()
    s01, s02 = student_row(ov, "S01"), student_row(ov, "S02")
    check(ov["total_sheets"] == 100
          and ov["held_by_site_sheets"] == 70
          and ov["closed_consumed_sheets"] == 30
          and ov["issuable_sheets"] == 0
          and ov["pending_settlement_sheets"] == 0,
          f"最终课程账守恒且全部落定：持有 {ov['held_by_site_sheets']}（Q2=10/Q3=20/"
          f"Q4=20/Q5=15/Q7=5）+ 已结算 {ov['closed_consumed_sheets']}（Q1=26/Q6=4）"
          f" + 可发 {ov['issuable_sheets']} = 100")
    check(s01["held_by_site_sheets"] == 30 and s01["closed_consumed_sheets"] == 30
          and s01["issuable_sheets"] == 0,
          "S01 最终：持有 Q2+Q3=30，已结算 Q1 26+Q6 4=30，上限 60 用尽")
    check(s02["held_by_site_sheets"] == 40 and s02["closed_consumed_sheets"] == 0
          and s02["issuable_sheets"] == 0,
          "S02 最终：Q4+Q5+Q7 持有 40，个人上限 40 用尽（其作业实绩已结算但额度未停用关闭）")

    # 按额度 / 按作业的结算明细
    q1_detail = must(URLS["PAPER"], "GET", "/api/paper/quotas/Q1")["quota"]
    check([(a["job_id"], a["reserved_sheets"], a["actual_sheets"])
           for a in q1_detail["allocations"]]
          == [("J-D1-01", 12, 10), ("J-D1-02", 10, 9), ("J-D1-03", 8, 7)],
          "按额度 Q1 查询结算明细：3 笔作业的预留/实际逐行可查")
    j3_detail = must(URLS["PAPER"], "GET", "/api/paper/settlements?job_id=J-D1-03")["settlements"]
    check(sorted((r["quota_id"], r["reserved_sheets"], r["actual_sheets"])
                 for r in j3_detail) == [("Q1", 8, 7), ("Q2", 7, 7)],
          "按作业 J-D1-03 查询结算明细：跨 Q1/Q2 两笔额度的扣用拆分正确")
    all_settle = must(URLS["PAPER"], "GET", "/api/paper/settlements")["settlements"]
    total_actual = sum(r["actual_sheets"] or 0 for r in all_settle)
    check(total_actual == 10 + 9 + 7 + 7 + 14 + 8 + 11 + 18 + 4,
          f"全量结算明细实际扣用合计 {total_actual} = 26(Q1)+7(Q2)+14(Q5)"
          f"+19(Q3)+18(Q4)+4(Q6) = 88（取消单不计扣用）")
    batches = must(URLS["PAPER"], "GET", "/api/paper/sync/batches")["batches"]
    batch_ops = {b["batch_op_id"]: b for b in batches}
    check("BATCH-D1-DEACT-Q1" in batch_ops and batch_ops["BATCH-D1-DEACT-Q1"]["duplicate_jobs"] == 0,
          f"批次审计可查 {len(batches)} 个批次（含重放/去重计数）")
    overview_s01 = must(URLS["PAPER"], "GET",
                         "/api/paper/admin/overview?course_id=C2026&student_id=S01")["courses"][0]
    check(len(overview_s01["students"]) == 1
          and overview_s01["students"][0]["student_id"] == "S01",
          "按课程+学生过滤的总览接口只返回 S01 一行完整账目")

    banner("演示结论")
    say("  已验证：")
    say("   • 管理台登记课程总张数(100)与学生个人上限(S01=60/S02=40)，发放即独占，"
        "课程与个人双控拒绝超发；同学生可在 D1/D2 多暗房持有多笔额度；")
    say("   • 现场台拉取额度本地持久化，反复领取同一笔不增张数；D1/D2 多次 kill 重启后账目延续；")
    say("   • 管理台停止期间两台现场台离线开办：一笔作业跨多笔额度、6 路并发竞争"
        "（恰好 3 笔成功）、超额拒绝、办结实际≤预留并退回未用、未用纸作业取消释放；")
    say("   • 停用令经拉取下发，有预留作业时闸门挡住；办结后现场停用、停用后禁止再预留；")
    say("   • 停用记录先到而末笔实绩迟到时管理台不释放；响应丢失后同批重放返回原结果；")
    say("   • 实绩到齐按原作业×额度结算 Q1=26 并释放 4，新批次重复/重复停用/同号异内容"
        "均不重复计费退款或被拒；")
    say("   • 释放的 4 张再发放(Q6)并在现场用纸、结算、停用闭环；课程 100 张三段守恒；")
    say("   • 管理台/现场台重启后全部状态延续；按课程/学生总览与按额度/作业明细可查。")
    say("  全部为 Python 标准库 + SQLite + HTTP 的数据模拟，未对接任何设备。")
    say("\n  最终课程总览 JSON：")
    say(json.dumps(ov, ensure_ascii=False, indent=2))


def main() -> int:
    keep = "--keep" in sys.argv
    try:
        run()
    except Exception as exc:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        print(f"\n[PAPER DEMO ERROR] {exc}", file=sys.stderr)
        FAILURES.append(f"演示脚本异常: {exc}")
    finally:
        if keep:
            print("\n[keep] 服务保持运行：")
            for name, url in URLS.items():
                print(f"   {name:5s} {url}   日志: {LOGDIR / (name + '.log')}")
        else:
            stop_all()
            print(f"\n服务已停止。数据库与日志保留在: {RUNTIME}")
    if FAILURES:
        print(f"\n===== PAPER DEMO 存在 {len(FAILURES)} 个失败断言 =====")
        for f in FAILURES:
            print("  - " + f)
        return 1
    print("\n===== PAPER DEMO PASSED：所有断言通过 =====")
    return 0


if __name__ == "__main__":
    sys.exit(main())

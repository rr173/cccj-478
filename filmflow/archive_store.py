"""底片档案库：收档、重装（换夹）、预约、领取、取消、归还的持久化与领域逻辑。

设计要点：
* 独立 SQLite 库，所有写操作在一个 ``BEGIN IMMEDIATE`` 事务内完成，
  SQLite 的库级写锁使全部写操作天然具有某个完整的先后顺序（可串行化）。
* 每个写操作带客户端幂等号 ``op_id``：同号同内容重送返回原结果，
  同号改内容拒绝；幂等记录随库持久，服务重启后继续有效。
* 物理模型：档案夹（folders）内含若干连续片条（folder_strips），
  片条记录原卷与连续帧范围；帧的当前归属 = 未退役夹中覆盖该帧的片条。
* 预约锁（loan_locks）上有部分唯一索引，数据库层保证同一夹不会同时
  被两张有效借阅单占用；重装在同一事务内迁移待领取单的锁。
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
from typing import Any, Callable, Optional

from .security import canonical_json
from .domain import parse_ts
from .storage import connect_db, init_schema, new_id, now_ts, transaction

ARCHIVE_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS archived_rolls (
    roll_id TEXT PRIMARY KEY,
    total_frames INTEGER NOT NULL,
    initial_folder_id TEXT NOT NULL,
    archived_at INTEGER NOT NULL,
    recipe_json TEXT NOT NULL,
    evidence_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS folders (
    folder_id TEXT PRIMARY KEY,
    status TEXT NOT NULL,              -- in_stock 在库 / lent 已借出 / retired 已退役
    created_at INTEGER NOT NULL,
    retired_at INTEGER,
    remount_id TEXT,
    lent_loan_id TEXT
);
CREATE TABLE IF NOT EXISTS folder_strips (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    folder_id TEXT NOT NULL,
    roll_id TEXT NOT NULL,
    start_frame INTEGER NOT NULL,
    end_frame INTEGER NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_strips_folder ON folder_strips(folder_id);
CREATE INDEX IF NOT EXISTS idx_strips_roll ON folder_strips(roll_id);
CREATE TABLE IF NOT EXISTS loans (
    loan_id TEXT PRIMARY KEY,
    status TEXT NOT NULL,              -- pending 待领取 / lent 已出库 / returned 已归还 / cancelled 已取消
    requested_json TEXT NOT NULL,
    permitted_json TEXT NOT NULL,
    note TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS loan_frames (
    loan_id TEXT NOT NULL,
    kind TEXT NOT NULL,                -- requested 申请帧 / permitted 本单许可帧
    roll_id TEXT NOT NULL,
    frame_no INTEGER NOT NULL,
    PRIMARY KEY (loan_id, kind, roll_id, frame_no)
);
CREATE TABLE IF NOT EXISTS loan_locks (
    loan_id TEXT NOT NULL,
    folder_id TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (loan_id, folder_id)
);
-- 有效借阅单（待领取/已出库）才持锁（取消/归还即删行），全量唯一即等价于
-- 部分唯一索引：同一夹在任一时刻至多被一张有效借阅单占用
CREATE UNIQUE INDEX IF NOT EXISTS ux_lock_folder ON loan_locks(folder_id);
CREATE TABLE IF NOT EXISTS deliveries (
    delivery_id TEXT PRIMARY KEY,
    loan_id TEXT NOT NULL,
    picked_at INTEGER NOT NULL,
    returned_at INTEGER,
    manifest_json TEXT NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_deliveries_loan ON deliveries(loan_id);
CREATE TABLE IF NOT EXISTS remounts (
    remount_id TEXT PRIMARY KEY,
    at INTEGER NOT NULL,
    source_folder_ids_json TEXT NOT NULL,
    layout_json TEXT NOT NULL,
    lock_migration_json TEXT NOT NULL,
    request_json TEXT NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS operations (
    op_id TEXT PRIMARY KEY,
    op_type TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    response_json TEXT NOT NULL,
    created_at INTEGER NOT NULL
);
"""


class ArchiveError(Exception):
    """领域/持久化层异常，HTTP 层按 status/code 翻译为响应。"""

    def __init__(self, status: int, code: str, message: str, extra: Optional[dict] = None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.extra = extra or {}


# ---------------------------------------------------------------------------
# 纯函数工具
# ---------------------------------------------------------------------------

def normalize_refs(refs: list[dict[str, Any]]) -> dict[str, list[int]]:
    """把帧引用（frames 列表或 start_frame/end_frame 范围）归一为 卷→排序帧号。"""
    out: dict[str, set[int]] = {}
    for ref in refs or []:
        roll_id = ref.get("roll_id")
        if not roll_id or not isinstance(roll_id, str):
            raise ArchiveError(400, "bad_frame_ref", f"帧引用缺少 roll_id: {ref}")
        if "frames" in ref and ref["frames"] is not None:
            raw_frames = ref["frames"]
            if not isinstance(raw_frames, list) or not raw_frames:
                raise ArchiveError(400, "bad_frame_ref", f"frames 必须是非空整数列表: {ref}")
            frames = list(raw_frames)
        elif "start_frame" in ref and "end_frame" in ref:
            try:
                start, end = int(ref["start_frame"]), int(ref["end_frame"])
            except (TypeError, ValueError):
                raise ArchiveError(400, "bad_frame_ref", f"帧范围不是整数: {ref}")
            if start > end:
                raise ArchiveError(400, "bad_frame_ref", f"帧范围起止颠倒: {ref}")
            frames = list(range(start, end + 1))
        else:
            raise ArchiveError(400, "bad_frame_ref", f"帧引用须给 frames 或 start_frame/end_frame: {ref}")
        bucket = out.setdefault(roll_id, set())
        for f in frames:
            try:
                fno = int(f)
            except (TypeError, ValueError):
                raise ArchiveError(400, "bad_frame_ref", f"帧号不是整数: {ref}")
            if fno <= 0:
                raise ArchiveError(400, "bad_frame_ref", f"帧号必须为正整数（帧号从 1 起）: {ref}")
            bucket.add(fno)
    return {roll: sorted(frames) for roll, frames in out.items()}


def frames_to_ranges(frames: list[int]) -> list[dict[str, int]]:
    """排序帧号列表压缩为连续范围。"""
    ranges: list[dict[str, int]] = []
    if not frames:
        return ranges
    ordered = sorted(frames)
    start = prev = ordered[0]
    for fno in ordered[1:]:
        if fno == prev + 1:
            prev = fno
            continue
        ranges.append({"start_frame": start, "end_frame": prev})
        start = prev = fno
    ranges.append({"start_frame": start, "end_frame": prev})
    return ranges


def refs_to_ranges(refs: dict[str, list[int]]) -> list[dict[str, Any]]:
    return [
        {"roll_id": roll, **rng}
        for roll in sorted(refs)
        for rng in frames_to_ranges(refs[roll])
    ]


def _manifest_signature(manifest: list[dict[str, Any]]) -> str:
    """交付清单的规范化指纹：夹号排序，夹内片条按卷/起止排序（frames 与范围两种写法等价）。"""
    canon = []
    for item in sorted(manifest, key=lambda x: str(x.get("folder_id"))):
        refs = normalize_refs(item.get("ranges", []))
        canon.append({
            "folder_id": item["folder_id"],
            "ranges": [
                {"roll_id": roll, **rng}
                for roll in sorted(refs)
                for rng in frames_to_ranges(refs[roll])
            ],
        })
    return canonical_json(canon)


# ---------------------------------------------------------------------------
# 档案库
# ---------------------------------------------------------------------------

class ArchiveStore:
    def __init__(self, path: str):
        self.path = path
        init_schema(path, ARCHIVE_SCHEMA)

    # -- 幂等基建 -----------------------------------------------------------
    def replay_or_none(self, op_id: Optional[str], request_obj: dict[str, Any]) -> Optional[dict[str, Any]]:
        """只读幂等预检：命中返回原结果，同号改内容抛 409，未命中返回 None。

        用于在发起外部核实（如拉取现场台证据）之前短路重送请求；
        最终裁决仍以 :meth:`_write` 事务内检查为准（并发安全）。
        """
        if not op_id:
            return None
        digest = hashlib.sha256(canonical_json(request_obj).encode("utf-8")).hexdigest()
        conn = connect_db(self.path)
        try:
            row = conn.execute("SELECT * FROM operations WHERE op_id=?", (op_id,)).fetchone()
        finally:
            conn.close()
        if row is None:
            return None
        if row["request_hash"] != digest:
            raise ArchiveError(
                409, "idempotency_conflict",
                f"幂等号 {op_id} 已用于 {row['op_type']}，同号改内容拒绝",
                {"op_id": op_id, "existing_op_type": row["op_type"]},
            )
        return json.loads(row["response_json"])

    def _write(
        self,
        op_id: Optional[str],
        op_type: str,
        request_obj: dict[str, Any],
        worker: Callable[[sqlite3.Connection], dict[str, Any]],
    ) -> tuple[dict[str, Any], bool]:
        if not op_id:
            raise ArchiveError(400, "op_id_required", "写操作必须携带客户端幂等号 op_id")
        digest = hashlib.sha256(canonical_json(request_obj).encode("utf-8")).hexdigest()
        with transaction(self.path) as conn:
            row = conn.execute(
                "SELECT * FROM operations WHERE op_id=?", (op_id,)
            ).fetchone()
            if row is not None:
                if row["request_hash"] != digest:
                    raise ArchiveError(
                        409, "idempotency_conflict",
                        f"幂等号 {op_id} 已用于 {row['op_type']}，同号改内容拒绝",
                        {"op_id": op_id, "existing_op_type": row["op_type"]},
                    )
                return json.loads(row["response_json"]), True
            try:
                result = worker(conn)
                conn.execute(
                    "INSERT INTO operations(op_id,op_type,request_hash,response_json,created_at)"
                    " VALUES(?,?,?,?,?)",
                    (op_id, op_type, digest,
                     json.dumps(result, ensure_ascii=False), now_ts()),
                )
            except sqlite3.IntegrityError as exc:
                # 唯一索引冲突（夹占用互斥/主键竞争）：并发操作按先后顺序串行裁决，
                # 后到者得到确定性的 409，而不是 500。
                raise ArchiveError(
                    409, "serialization_conflict",
                    f"与并发写操作冲突（{exc}），该操作未生效，请按最新状态重试",
                    {"op_id": op_id, "op_type": op_type},
                ) from exc
            return result, False

    # -- 内部查询工具 -------------------------------------------------------
    @staticmethod
    def _get_roll(conn: sqlite3.Connection, roll_id: str) -> Optional[sqlite3.Row]:
        return conn.execute(
            "SELECT * FROM archived_rolls WHERE roll_id=?", (roll_id,)
        ).fetchone()

    @staticmethod
    def _get_folder(conn: sqlite3.Connection, folder_id: str) -> Optional[sqlite3.Row]:
        return conn.execute(
            "SELECT * FROM folders WHERE folder_id=?", (folder_id,)
        ).fetchone()

    @staticmethod
    def _strips_conn(conn: sqlite3.Connection, folder_id: str) -> list[dict[str, Any]]:
        rows = conn.execute(
            "SELECT roll_id,start_frame,end_frame FROM folder_strips"
            " WHERE folder_id=? ORDER BY roll_id,start_frame",
            (folder_id,),
        ).fetchall()
        return [dict(r) for r in rows]

    def _folder_summary_conn(self, conn: sqlite3.Connection, folder_id: str) -> dict[str, Any]:
        folder = self._get_folder(conn, folder_id)
        if folder is None:
            raise ArchiveError(404, "folder_not_found", f"档案夹不存在: {folder_id}")
        ranges = self._strips_conn(conn, folder_id)
        return {
            "folder_id": folder_id,
            "status": folder["status"],
            "ranges": ranges,
            "frame_count": sum(int(r["end_frame"]) - int(r["start_frame"]) + 1 for r in ranges),
            "lent_loan_id": folder["lent_loan_id"],
            "remount_id": folder["remount_id"],
        }

    @staticmethod
    def _folder_of_frame(conn: sqlite3.Connection, roll_id: str, frame: int) -> dict[str, Any]:
        row = conn.execute(
            "SELECT fs.folder_id AS folder_id, f.status AS status"
            " FROM folder_strips fs JOIN folders f ON f.folder_id=fs.folder_id"
            " WHERE fs.roll_id=? AND fs.start_frame<=? AND fs.end_frame>=?"
            " AND f.status!='retired'",
            (roll_id, frame, frame),
        ).fetchone()
        if row is None:
            raise ArchiveError(
                409, "frame_not_in_stock",
                f"卷 {roll_id} 帧 {frame} 当前不在任何在库/在借条中（可能尚在重装中间态）",
                {"roll_id": roll_id, "frame": frame},
            )
        return dict(row)

    def _check_frames_known(self, conn: sqlite3.Connection, refs: dict[str, list[int]]) -> None:
        for roll_id, frames in refs.items():
            roll = self._get_roll(conn, roll_id)
            if roll is None:
                raise ArchiveError(404, "roll_not_archived",
                                   f"卷 {roll_id} 尚未收档，不能出现在借阅/重装中")
            total = int(roll["total_frames"])
            for fno in frames:
                if fno > total:
                    raise ArchiveError(
                        400, "frame_out_of_range",
                        f"卷 {roll_id} 总帧数 {total}，帧 {fno} 越界（帧号从 1 起）",
                        {"roll_id": roll_id, "frame": fno, "total_frames": total},
                    )

    @staticmethod
    def _refs_contains(refs: dict[str, list[int]], roll_id: str, frame: int) -> bool:
        return frame in refs.get(roll_id, [])

    # -- 收档 ---------------------------------------------------------------
    def intake_roll(
        self,
        request: dict[str, Any],
        recipe: list[dict[str, Any]],
        evidence: list[dict[str, Any]],
        fetch_log: list[dict[str, Any]],
    ) -> tuple[dict[str, Any], bool]:
        op_id = request.get("op_id")
        at = parse_ts(request.get("at")) or now_ts()

        def worker(conn: sqlite3.Connection) -> dict[str, Any]:
            roll_id = request.get("roll_id")
            if not roll_id:
                raise ArchiveError(400, "bad_intake", "收档缺少 roll_id")
            try:
                total = int(request.get("total_frames"))
            except (TypeError, ValueError):
                raise ArchiveError(400, "bad_intake", "total_frames 必须是正整数")
            if total <= 0:
                raise ArchiveError(400, "bad_intake", "total_frames 必须是正整数",
                                   {"total_frames": request.get("total_frames")})
            folder_id = request.get("initial_folder_id")
            if not folder_id:
                raise ArchiveError(400, "bad_intake", "收档缺少 initial_folder_id")
            if self._get_roll(conn, roll_id) is not None:
                raise ArchiveError(409, "roll_already_archived",
                                   f"卷 {roll_id} 已收档，同一卷只收一次",
                                   {"roll_id": roll_id})
            if self._get_folder(conn, folder_id) is not None:
                raise ArchiveError(409, "folder_id_reused",
                                   f"档案夹编号 {folder_id} 已存在（含已退役夹），编号不能复用")
            conn.execute(
                "INSERT INTO archived_rolls(roll_id,total_frames,initial_folder_id,archived_at,"
                "recipe_json,evidence_json) VALUES(?,?,?,?,?,?)",
                (roll_id, total, folder_id, at,
                 json.dumps(recipe, ensure_ascii=False),
                 json.dumps({"evidence": evidence, "fetch_log": fetch_log}, ensure_ascii=False)),
            )
            conn.execute(
                "INSERT INTO folders(folder_id,status,created_at) VALUES(?, 'in_stock', ?)",
                (folder_id, at),
            )
            conn.execute(
                "INSERT INTO folder_strips(folder_id,roll_id,start_frame,end_frame,created_at)"
                " VALUES(?,?,1,?,?)",
                (folder_id, roll_id, total, at),
            )
            return {
                "roll_id": roll_id,
                "total_frames": total,
                "initial_folder_id": folder_id,
                "archived_at": at,
                "qualified_step_indices": sorted({e["step_index"] for e in evidence
                                                  if e.get("verdict") == "within"}),
                "evidence_count": len(evidence),
                "folder": self._folder_summary_conn(conn, folder_id),
            }

        return self._write(op_id, "intake", request, worker)

    # -- 重装（换夹） --------------------------------------------------------
    def remount(self, request: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        op_id = request.get("op_id")
        at = parse_ts(request.get("at")) or now_ts()

        def worker(conn: sqlite3.Connection) -> dict[str, Any]:
            sources = list(dict.fromkeys(request.get("source_folder_ids") or []))
            new_folders = request.get("new_folders") or []
            if not sources:
                raise ArchiveError(400, "bad_remount", "必须指定至少一个在库夹 source_folder_ids")
            if not new_folders:
                raise ArchiveError(400, "bad_remount", "必须给出新夹布局 new_folders")

            # 1) 源夹必须存在且全部在库（已出借/已退役不能参与）
            current_frames: set[tuple[str, int]] = set()
            for fid in sources:
                folder = self._get_folder(conn, fid)
                if folder is None:
                    raise ArchiveError(404, "folder_not_found", f"源夹不存在: {fid}")
                if folder["status"] == "retired":
                    raise ArchiveError(409, "folder_retired", f"源夹 {fid} 已退役，不能重装")
                if folder["status"] == "lent":
                    raise ArchiveError(409, "folder_lent",
                                       f"源夹 {fid} 已出借，借阅期间不能参与重装",
                                       {"loan_id": folder["lent_loan_id"]})
                for strip in self._strips_conn(conn, fid):
                    for fno in range(int(strip["start_frame"]), int(strip["end_frame"]) + 1):
                        current_frames.add((strip["roll_id"], fno))

            # 2) 校验新夹编号（退役编号也不能复用）与片条写法
            proposed: dict[tuple[str, int], str] = {}
            layout: list[dict[str, Any]] = []
            for nf in new_folders:
                nfid = nf.get("folder_id")
                if not nfid:
                    raise ArchiveError(400, "bad_remount", "新夹缺少 folder_id")
                if self._get_folder(conn, nfid) is not None:
                    raise ArchiveError(409, "folder_id_reused",
                                       f"新夹编号 {nfid} 已被使用（含已退役夹），编号不能复用")
                strip_refs = normalize_refs(nf.get("strips", []))
                self._check_frames_known(conn, strip_refs)
                ranges = refs_to_ranges(strip_refs)
                layout.append({"folder_id": nfid, "ranges": ranges})
                for roll_id, frames in strip_refs.items():
                    for fno in frames:
                        key = (roll_id, fno)
                        if key in proposed:
                            raise ArchiveError(
                                409, "duplicate_frame",
                                f"卷 {roll_id} 帧 {fno} 在新布局中进入多个夹，每帧必须恰好进入一个新夹",
                                {"roll_id": roll_id, "frame": fno,
                                 "folders": [proposed[key], nfid]},
                            )
                        proposed[key] = nfid

            # 3) 分区不变量：源夹中的每帧恰好进入一个新夹，不多不少
            if set(proposed.keys()) != current_frames:
                missing = sorted(current_frames - set(proposed.keys()))
                extra = sorted(set(proposed.keys()) - current_frames)
                raise ArchiveError(
                    409, "partition_mismatch",
                    "原夹中的每帧必须恰好进入一个新夹：新布局与源夹帧集合不一致，整个重装失败",
                    {"missing_frames": [{"roll_id": r, "frame": f} for r, f in missing],
                     "extra_frames": [{"roll_id": r, "frame": f} for r, f in extra]},
                )

            # 4) 每张待领取单在新布局下仍须满足全部条件
            pending_rows = conn.execute(
                "SELECT * FROM loans WHERE status='pending' ORDER BY loan_id"
            ).fetchall()
            migration: dict[str, list[str]] = {}
            assignment: dict[str, str] = {}
            for loan_row in pending_rows:
                loan_id = loan_row["loan_id"]
                requested = self._loan_frame_refs_conn(conn, loan_id, "requested")
                permitted = self._loan_frame_refs_conn(conn, loan_id, "permitted")
                cover = sorted({
                    proposed[(roll_id, fno)]
                    for roll_id, frames in requested.items()
                    for fno in frames
                })
                for nfid in cover:
                    if nfid in assignment and assignment[nfid] != loan_id:
                        raise ArchiveError(
                            409, "remount_lock_conflict",
                            f"重装后夹 {nfid} 同时被借阅单 {assignment[nfid]} 与 {loan_id} 需要，"
                            "同一夹不能同时供两张有效借阅单占用，整个重装失败",
                            {"folder_id": nfid, "loan_ids": [assignment[nfid], loan_id]},
                        )
                    # 夹内其他帧也必须在本单许可内
                    for (roll_id, fno), owner in proposed.items():
                        if owner == nfid and not self._refs_contains(permitted, roll_id, fno):
                            raise ArchiveError(
                                409, "remount_permit_violation",
                                f"重装后借阅单 {loan_id} 需领取夹 {nfid}，但其中卷 {roll_id} 帧 {fno} "
                                "不在本单许可帧内，整个重装失败",
                                {"loan_id": loan_id, "folder_id": nfid,
                                 "roll_id": roll_id, "frame": fno},
                            )
                    assignment[nfid] = loan_id
                migration[loan_id] = cover

            # 5) 全部条件通过，单事务落库
            remount_id = new_id("RM")
            for fid in sources:
                conn.execute(
                    "UPDATE folders SET status='retired', retired_at=?, remount_id=? WHERE folder_id=?",
                    (at, remount_id, fid),
                )
            for nf in layout:
                conn.execute(
                    "INSERT INTO folders(folder_id,status,created_at,remount_id) VALUES(?, 'in_stock', ?, ?)",
                    (nf["folder_id"], at, remount_id),
                )
                for strip in nf["ranges"]:
                    conn.execute(
                        "INSERT INTO folder_strips(folder_id,roll_id,start_frame,end_frame,created_at)"
                        " VALUES(?,?,?,?,?)",
                        (nf["folder_id"], strip["roll_id"],
                         strip["start_frame"], strip["end_frame"], at),
                    )
            # 迁移待领取单的锁（先删后插，唯一索引保证不冲突）
            for loan_id, new_lock_ids in migration.items():
                conn.execute("DELETE FROM loan_locks WHERE loan_id=?", (loan_id,))
                for nfid in new_lock_ids:
                    conn.execute(
                        "INSERT INTO loan_locks(loan_id,folder_id,created_at) VALUES(?,?,?)",
                        (loan_id, nfid, at),
                    )
            conn.execute(
                "INSERT INTO remounts(remount_id,at,source_folder_ids_json,layout_json,"
                "lock_migration_json,request_json,created_at) VALUES(?,?,?,?,?,?,?)",
                (remount_id, at, json.dumps(sources), json.dumps(layout, ensure_ascii=False),
                 json.dumps(migration, ensure_ascii=False),
                 json.dumps(request, ensure_ascii=False), now_ts()),
            )
            return {
                "remount_id": remount_id,
                "at": at,
                "retired_folder_ids": sources,
                "new_folders": [self._folder_summary_conn(conn, nf["folder_id"]) for nf in layout],
                "lock_migration": migration,
            }

        return self._write(op_id, "remount", request, worker)

    # -- 预约 ---------------------------------------------------------------
    @staticmethod
    def _loan_frame_refs_conn(
        conn: sqlite3.Connection, loan_id: str, kind: str
    ) -> dict[str, list[int]]:
        rows = conn.execute(
            "SELECT roll_id,frame_no FROM loan_frames WHERE loan_id=? AND kind=? ORDER BY frame_no",
            (loan_id, kind),
        ).fetchall()
        out: dict[str, list[int]] = {}
        for r in rows:
            out.setdefault(r["roll_id"], []).append(int(r["frame_no"]))
        return out

    def create_loan(self, request: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        op_id = request.get("op_id")
        at = parse_ts(request.get("at")) or now_ts()

        def worker(conn: sqlite3.Connection) -> dict[str, Any]:
            loan_id = request.get("loan_id")
            if not loan_id:
                raise ArchiveError(400, "bad_loan", "预约缺少 loan_id")
            if conn.execute("SELECT 1 FROM loans WHERE loan_id=?", (loan_id,)).fetchone():
                raise ArchiveError(409, "loan_exists", f"借阅单 {loan_id} 已存在",
                                   {"loan_id": loan_id})
            requested = normalize_refs(request.get("requested", []))
            permitted = normalize_refs(request.get("permitted", []))
            if not requested:
                raise ArchiveError(400, "bad_loan", "申请帧 requested 不能为空")
            self._check_frames_known(conn, requested)
            self._check_frames_known(conn, permitted)

            # 申请帧必须全部在本单许可内
            for roll_id, frames in requested.items():
                for fno in frames:
                    if not self._refs_contains(permitted, roll_id, fno):
                        raise ArchiveError(
                            400, "request_not_permitted",
                            f"申请帧 卷{roll_id}帧{fno} 不在本单获准接触的帧内",
                            {"roll_id": roll_id, "frame": fno},
                        )

            # 一次锁定覆盖全部申请帧的现存夹
            folder_ids: set[str] = set()
            for roll_id, frames in requested.items():
                for fno in frames:
                    loc = self._folder_of_frame(conn, roll_id, fno)
                    if loc["status"] == "lent":
                        raise ArchiveError(
                            409, "folder_lent",
                            f"覆盖卷{roll_id}帧{fno} 的夹 {loc['folder_id']} 已借出",
                            {"folder_id": loc["folder_id"]},
                        )
                    folder_ids.add(loc["folder_id"])

            # 夹内其他帧也必须在本单许可内
            for fid in sorted(folder_ids):
                for strip in self._strips_conn(conn, fid):
                    for fno in range(int(strip["start_frame"]), int(strip["end_frame"]) + 1):
                        if not self._refs_contains(permitted, strip["roll_id"], fno):
                            raise ArchiveError(
                                409, "folder_escape",
                                f"夹 {fid} 内卷{strip['roll_id']}帧{fno} 不在本单许可帧内；"
                                "整夹出借要求夹内全部帧都在许可范围内",
                                {"folder_id": fid, "roll_id": strip["roll_id"], "frame": fno},
                            )

            # 同一夹不能同时供两张有效借阅单占用
            qmarks = ",".join("?" * len(folder_ids))
            busy = conn.execute(
                f"SELECT loan_id,folder_id FROM loan_locks WHERE folder_id IN ({qmarks}) ORDER BY folder_id",
                sorted(folder_ids),
            ).fetchall()
            if busy:
                raise ArchiveError(
                    409, "folder_busy",
                    f"夹 {busy[0]['folder_id']} 已被有效借阅单 {busy[0]['loan_id']} 占用",
                    {"conflicts": [dict(r) for r in busy]},
                )

            conn.execute(
                "INSERT INTO loans(loan_id,status,requested_json,permitted_json,note,"
                "created_at,updated_at) VALUES(?, 'pending', ?, ?, ?, ?, ?)",
                (loan_id, json.dumps(refs_to_ranges(requested), ensure_ascii=False),
                 json.dumps(refs_to_ranges(permitted), ensure_ascii=False),
                 request.get("note"), at, at),
            )
            for kind, refs in (("requested", requested), ("permitted", permitted)):
                for roll_id, frames in refs.items():
                    for fno in frames:
                        conn.execute(
                            "INSERT INTO loan_frames(loan_id,kind,roll_id,frame_no) VALUES(?,?,?,?)",
                            (loan_id, kind, roll_id, fno),
                        )
            for fid in sorted(folder_ids):
                conn.execute(
                    "INSERT INTO loan_locks(loan_id,folder_id,created_at) VALUES(?,?,?)",
                    (loan_id, fid, at),
                )
            return self._loan_dict_conn(conn, loan_id)

        return self._write(op_id, "loan", request, worker)

    def _loan_dict_conn(self, conn: sqlite3.Connection, loan_id: str) -> dict[str, Any]:
        row = conn.execute("SELECT * FROM loans WHERE loan_id=?", (loan_id,)).fetchone()
        if row is None:
            raise ArchiveError(404, "loan_not_found", f"借阅单不存在: {loan_id}")
        d = dict(row)
        d["requested"] = refs_to_ranges(self._loan_frame_refs_conn(conn, loan_id, "requested"))
        d["permitted"] = refs_to_ranges(self._loan_frame_refs_conn(conn, loan_id, "permitted"))
        locks = [r["folder_id"] for r in conn.execute(
            "SELECT folder_id FROM loan_locks WHERE loan_id=? ORDER BY folder_id", (loan_id,))]
        d["locked_folder_ids"] = locks
        d["locked_folders"] = [self._folder_summary_conn(conn, fid) for fid in locks]
        d.pop("requested_json", None)
        d.pop("permitted_json", None)
        return d

    # -- 领取 / 取消 / 归还 --------------------------------------------------
    def _build_manifest_conn(self, conn: sqlite3.Connection, folder_ids: list[str]) -> list[dict[str, Any]]:
        manifest = []
        for fid in sorted(folder_ids):
            summary = self._folder_summary_conn(conn, fid)
            manifest.append({
                "folder_id": fid,
                "ranges": summary["ranges"],
                "frame_count": summary["frame_count"],
            })
        return manifest

    def pickup(self, loan_id: str, request: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        op_id = request.get("op_id")
        at = parse_ts(request.get("at")) or now_ts()

        def worker(conn: sqlite3.Connection) -> dict[str, Any]:
            loan = conn.execute("SELECT * FROM loans WHERE loan_id=?", (loan_id,)).fetchone()
            if loan is None:
                raise ArchiveError(404, "loan_not_found", f"借阅单不存在: {loan_id}")
            if loan["status"] != "pending":
                raise ArchiveError(
                    409, "invalid_loan_state",
                    f"借阅单 {loan_id} 当前状态 {loan['status']}，只有待领取单可以领取",
                    {"loan_id": loan_id, "status": loan["status"]},
                )
            lock_rows = conn.execute(
                "SELECT folder_id FROM loan_locks WHERE loan_id=? ORDER BY folder_id", (loan_id,)
            ).fetchall()
            folder_ids = [r["folder_id"] for r in lock_rows]
            manifest = self._build_manifest_conn(conn, folder_ids)
            for item in manifest:
                folder = self._get_folder(conn, item["folder_id"])
                if folder["status"] != "in_stock":
                    raise ArchiveError(409, "folder_lent",
                                       f"夹 {item['folder_id']} 当前状态 {folder['status']}，不能出库")
            if request.get("delivered") is not None:
                if _manifest_signature(request["delivered"]) != _manifest_signature(manifest):
                    raise ArchiveError(
                        409, "manifest_mismatch",
                        "申报的实际交付清单与当前应交付夹/帧范围不一致",
                        {"expected": manifest, "delivered": request["delivered"]},
                    )
            delivery_id = new_id("DLV")
            conn.execute(
                "INSERT INTO deliveries(delivery_id,loan_id,picked_at,manifest_json,created_at)"
                " VALUES(?,?,?,?,?)",
                (delivery_id, loan_id, at,
                 json.dumps(manifest, ensure_ascii=False), now_ts()),
            )
            conn.execute(
                "UPDATE loans SET status='lent', updated_at=? WHERE loan_id=?", (at, loan_id)
            )
            for fid in folder_ids:
                conn.execute(
                    "UPDATE folders SET status='lent', lent_loan_id=? WHERE folder_id=?",
                    (loan_id, fid),
                )
            return {
                "delivery_id": delivery_id,
                "loan_id": loan_id,
                "picked_at": at,
                "manifest": manifest,
                "message": "整单出库：按当时夹内实际帧范围快照交付，历史不可改写",
            }

        return self._write(op_id, "pickup", request, worker)

    def cancel(self, loan_id: str, request: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        op_id = request.get("op_id")
        at = parse_ts(request.get("at")) or now_ts()

        def worker(conn: sqlite3.Connection) -> dict[str, Any]:
            loan = conn.execute("SELECT * FROM loans WHERE loan_id=?", (loan_id,)).fetchone()
            if loan is None:
                raise ArchiveError(404, "loan_not_found", f"借阅单不存在: {loan_id}")
            if loan["status"] != "pending":
                raise ArchiveError(
                    409, "invalid_loan_state",
                    f"借阅单 {loan_id} 当前状态 {loan['status']}，只有待领取单可以取消；"
                    "已出库单不能通过取消改掉历史交付",
                    {"loan_id": loan_id, "status": loan["status"]},
                )
            conn.execute("DELETE FROM loan_locks WHERE loan_id=?", (loan_id,))
            conn.execute(
                "UPDATE loans SET status='cancelled', updated_at=? WHERE loan_id=?", (at, loan_id)
            )
            return {"loan_id": loan_id, "status": "cancelled", "cancelled_at": at}

        return self._write(op_id, "cancel", request, worker)

    def return_loan(self, loan_id: str, request: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        op_id = request.get("op_id")
        at = parse_ts(request.get("at")) or now_ts()

        def worker(conn: sqlite3.Connection) -> dict[str, Any]:
            loan = conn.execute("SELECT * FROM loans WHERE loan_id=?", (loan_id,)).fetchone()
            if loan is None:
                raise ArchiveError(404, "loan_not_found", f"借阅单不存在: {loan_id}")
            if loan["status"] != "lent":
                raise ArchiveError(
                    409, "invalid_loan_state",
                    f"借阅单 {loan_id} 当前状态 {loan['status']}，只有已出库单可以归还",
                    {"loan_id": loan_id, "status": loan["status"]},
                )
            delivery = conn.execute(
                "SELECT * FROM deliveries WHERE loan_id=? AND returned_at IS NULL"
                " ORDER BY picked_at DESC, rowid DESC LIMIT 1",
                (loan_id,),
            ).fetchone()
            if delivery is None:
                raise ArchiveError(409, "delivery_missing",
                                   f"借阅单 {loan_id} 没有未归还的交付记录")
            stored_manifest = json.loads(delivery["manifest_json"])
            if request.get("returned") is not None:
                if _manifest_signature(request["returned"]) != _manifest_signature(stored_manifest):
                    raise ArchiveError(
                        409, "manifest_mismatch",
                        "归还清单与原交付清单不一致：出库后按原交付清单整单归还，不能通过重装/取消改写",
                        {"original_delivery": stored_manifest, "returned": request["returned"]},
                    )
            folder_ids = [item["folder_id"] for item in stored_manifest]
            conn.execute(
                "UPDATE deliveries SET returned_at=? WHERE delivery_id=?",
                (at, delivery["delivery_id"]),
            )
            conn.execute(
                "UPDATE loans SET status='returned', updated_at=? WHERE loan_id=?", (at, loan_id)
            )
            conn.execute("DELETE FROM loan_locks WHERE loan_id=?", (loan_id,))
            for fid in folder_ids:
                conn.execute(
                    "UPDATE folders SET status='in_stock', lent_loan_id=NULL WHERE folder_id=?",
                    (fid,),
                )
            return {
                "loan_id": loan_id,
                "status": "returned",
                "returned_at": at,
                "delivery_id": delivery["delivery_id"],
                "returned_manifest": stored_manifest,
            }

        return self._write(op_id, "return", request, worker)

    # -- 查询 ---------------------------------------------------------------
    def list_rolls(self) -> list[dict[str, Any]]:
        conn = connect_db(self.path)
        try:
            rows = conn.execute("SELECT * FROM archived_rolls ORDER BY roll_id").fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d["recipe"] = json.loads(d.pop("recipe_json"))
                evidence = json.loads(d.pop("evidence_json"))
                d["evidence"] = evidence["evidence"]
                d["fetch_log"] = evidence["fetch_log"]
                d["qualified_step_indices"] = sorted({
                    e["step_index"] for e in d["evidence"] if e.get("verdict") == "within"
                })
                out.append(d)
            return out
        finally:
            conn.close()

    def list_folders(self, status: Optional[str] = None) -> list[dict[str, Any]]:
        conn = connect_db(self.path)
        try:
            if status:
                rows = conn.execute(
                    "SELECT folder_id FROM folders WHERE status=? ORDER BY folder_id", (status,)
                ).fetchall()
            else:
                rows = conn.execute("SELECT folder_id FROM folders ORDER BY folder_id").fetchall()
            return [self._folder_summary_conn(conn, r["folder_id"]) for r in rows]
        finally:
            conn.close()

    def get_folder(self, folder_id: str) -> Optional[dict[str, Any]]:
        conn = connect_db(self.path)
        try:
            if self._get_folder(conn, folder_id) is None:
                return None
            summary = self._folder_summary_conn(conn, folder_id)
            # 解析 JSON 后精确匹配，避免 LIKE 子串把 F1 误匹配到 F11
            history = []
            for r in conn.execute("SELECT remount_id,at,source_folder_ids_json,layout_json"
                                  " FROM remounts ORDER BY at,rowid").fetchall():
                sources = json.loads(r["source_folder_ids_json"])
                layout = json.loads(r["layout_json"])
                if folder_id in sources or any(nf["folder_id"] == folder_id for nf in layout):
                    history.append({"remount_id": r["remount_id"], "at": r["at"],
                                    "role": "retired" if folder_id in sources else "created"})
            summary["remount_history"] = history
            return summary
        finally:
            conn.close()

    def list_loans(self, status: Optional[str] = None) -> list[dict[str, Any]]:
        conn = connect_db(self.path)
        try:
            if status:
                rows = conn.execute(
                    "SELECT loan_id FROM loans WHERE status=? ORDER BY rowid", (status,)
                ).fetchall()
            else:
                rows = conn.execute("SELECT loan_id FROM loans ORDER BY rowid").fetchall()
            return [self._loan_dict_conn(conn, r["loan_id"]) for r in rows]
        finally:
            conn.close()

    def get_loan(self, loan_id: str) -> Optional[dict[str, Any]]:
        conn = connect_db(self.path)
        try:
            if conn.execute("SELECT 1 FROM loans WHERE loan_id=?", (loan_id,)).fetchone() is None:
                return None
            return self._loan_dict_conn(conn, loan_id)
        finally:
            conn.close()

    def delivery_plan(self, loan_id: str) -> dict[str, Any]:
        """预约当前该交哪些夹：待领取单给当前锁夹与实际帧范围；历史单给已落库交付快照。"""
        conn = connect_db(self.path)
        try:
            loan = conn.execute("SELECT * FROM loans WHERE loan_id=?", (loan_id,)).fetchone()
            if loan is None:
                raise ArchiveError(404, "loan_not_found", f"借阅单不存在: {loan_id}")
            if loan["status"] == "pending":
                locks = [r["folder_id"] for r in conn.execute(
                    "SELECT folder_id FROM loan_locks WHERE loan_id=? ORDER BY folder_id",
                    (loan_id,))]
                return {
                    "loan_id": loan_id,
                    "status": "pending",
                    "folders": self._build_manifest_conn(conn, locks),
                }
            deliveries = conn.execute(
                "SELECT delivery_id,picked_at,returned_at,manifest_json FROM deliveries"
                " WHERE loan_id=? ORDER BY picked_at,rowid",
                (loan_id,),
            ).fetchall()
            return {
                "loan_id": loan_id,
                "status": loan["status"],
                "folders": [],
                "deliveries": [
                    {"delivery_id": d["delivery_id"], "picked_at": d["picked_at"],
                     "returned_at": d["returned_at"], "manifest": json.loads(d["manifest_json"])}
                    for d in deliveries
                ],
            }
        finally:
            conn.close()

    def list_deliveries(self, loan_id: Optional[str] = None) -> list[dict[str, Any]]:
        conn = connect_db(self.path)
        try:
            if loan_id:
                rows = conn.execute(
                    "SELECT * FROM deliveries WHERE loan_id=? ORDER BY picked_at,rowid", (loan_id,)
                ).fetchall()
            else:
                rows = conn.execute("SELECT * FROM deliveries ORDER BY picked_at,rowid").fetchall()
            out = []
            for d in rows:
                item = dict(d)
                item["manifest"] = json.loads(item.pop("manifest_json"))
                out.append(item)
            return out
        finally:
            conn.close()

    def list_remounts(self) -> list[dict[str, Any]]:
        conn = connect_db(self.path)
        try:
            rows = conn.execute("SELECT * FROM remounts ORDER BY rowid").fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d["source_folder_ids"] = json.loads(d.pop("source_folder_ids_json"))
                d["layout"] = json.loads(d.pop("layout_json"))
                d["lock_migration"] = json.loads(d.pop("lock_migration_json"))
                d.pop("request_json", None)
                out.append(d)
            return out
        finally:
            conn.close()

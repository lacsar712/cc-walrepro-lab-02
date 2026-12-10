# -*- coding: utf-8 -*-
"""越界锁与重放写口守护。

三处写口（检查点钉、崩溃重放、WAL段装载）共用同一套对账：
检查点重做起点一旦越出段内最大日志号，开跑即整段退回，禁止从空气里安装记录。

- 越界检查点只挂越界灯，重放队列与段装载策略读到同一条拒因；
- 起点拉回段内后只挂可开跑灯，越界灯与可重放灯永不并亮；
- 重放写口按检查点加互斥锁，左右两席抢同一张检查点时只有一席能进；
- 大批量重放先过值班内存红线，超限整批不收，部分完成一律回滚。
"""
from __future__ import annotations

import os
import sqlite3
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

from db import connect, now_iso
from services.policy import validate_status
from services.wal_core import parse_segment, replay_segments

CKPT_TABLE = "wal_checkpoint"
REPLAY_TABLE = "crash_replay"
SEG_TABLE = "wal_segment"

# 重放主行处于这些状态即占着该检查点的重放槽
ACTIVE_REPLAY_STATUS = ("重放中", "待重放", "已重放", "待验")
# 坏段状态：不计入在槽内存水位
BAD_SEG_STATUS = ("撕裂", "截断", "校验坏", "缺口", "未过", "阻塞")
DEFAULT_MEM_BUDGET = 8 * 1024 * 1024


class GuardError(ValueError):
    """守护写口拒收。"""


class BoundaryViolation(GuardError):
    """重做起点越界或引擎整段退回。"""


class PortBusy(GuardError):
    """写口已被另一席占住。"""


class MemoryOverRedline(GuardError):
    """内存水位冲过值班红线。"""


class ActiveReplayConflict(GuardError):
    """同一检查点已有占槽重放主行。"""


def memory_budget_bytes() -> int:
    try:
        return int(os.environ.get("WALREPRO_MEM_BUDGET") or DEFAULT_MEM_BUDGET)
    except (TypeError, ValueError):
        return DEFAULT_MEM_BUDGET


def reject_reason(redo_lsn: float | int, max_lsn: float | int, seg_no: str) -> str:
    return (
        "重做起点" + str(int(redo_lsn)) + "越出段" + str(seg_no)
        + "内最大日志号" + str(int(max_lsn)) + "：开跑即整段退回，禁止从空气安装记录"
    )


# ---------------------------------------------------------------- 段与检查点对账

def _segment_blob(seg_row: sqlite3.Row | dict[str, Any]) -> bytes:
    path = Path(str(seg_row.get("fixture_path") or ""))
    if not path.is_file():
        raise GuardError("段试档缺失：" + str(path))
    return path.read_bytes()


def segment_max_lsn(seg_row: sqlite3.Row | dict[str, Any]) -> int:
    """读段试档，取段内校验通过记录的最大日志号。"""
    parsed = parse_segment(_segment_blob(seg_row))
    records = parsed.get("records") or []
    good = [int(r.get("lsn")) for r in records if r.get("crc_ok")]
    if not good:
        raise GuardError("段" + str(seg_row.get("seg_no")) + "没有可对账的记录")
    return max(good)


def _fetch_segment(conn: sqlite3.Connection, seg_no: str) -> dict[str, Any] | None:
    row = conn.execute("SELECT * FROM " + SEG_TABLE + " WHERE seg_no=?", (seg_no,)).fetchone()
    return dict(row) if row else None


def _fetch_checkpoint(conn: sqlite3.Connection, ckpt_no: str) -> dict[str, Any] | None:
    row = conn.execute("SELECT * FROM " + CKPT_TABLE + " WHERE ckpt_no=?", (ckpt_no,)).fetchone()
    return dict(row) if row else None


def checkpoint_bounds(conn: sqlite3.Connection, ckpt: dict[str, Any]) -> dict[str, Any]:
    """单张检查点的越界对账。写口路径：试档不可读直接拒收。"""
    redo = float(ckpt.get("redo_lsn") or 0)
    seg_no = str(ckpt.get("seg_no") or "")
    seg = _fetch_segment(conn, seg_no)
    if not seg:
        raise GuardError("检查点" + str(ckpt.get("ckpt_no")) + "引用的段" + seg_no + "不在册")
    try:
        max_lsn = segment_max_lsn(seg)
    except GuardError as exc:
        raise GuardError(str(exc)) from exc
    out = redo > max_lsn
    return {
        "ckpt_no": ckpt.get("ckpt_no"),
        "seg_no": seg_no,
        "redo_lsn": int(redo),
        "max_lsn": int(max_lsn),
        "out_of_bounds": out,
        "reason": reject_reason(redo, max_lsn, seg_no) if out else "",
        "lamp": "越界" if out else "可开跑",
        "runnable": not out,
    }


def checkpoint_bounds_quiet(conn: sqlite3.Connection, ckpt: dict[str, Any]) -> dict[str, Any]:
    """读路径对账：试档不可读挂中性待核灯，不抛异常。"""
    redo = float(ckpt.get("redo_lsn") or 0)
    seg_no = str(ckpt.get("seg_no") or "")
    base = {
        "ckpt_no": ckpt.get("ckpt_no"),
        "seg_no": seg_no,
        "redo_lsn": int(redo),
        "max_lsn": None,
        "out_of_bounds": False,
        "reason": "",
        "lamp": "待核",
        "runnable": False,
    }
    seg = _fetch_segment(conn, seg_no)
    if not seg:
        base["reason"] = "段" + seg_no + "不在册，无法对账重做起点"
        return base
    try:
        base["max_lsn"] = segment_max_lsn(seg)
    except GuardError as exc:
        base["reason"] = str(exc)
        return base
    if redo > base["max_lsn"]:
        base["out_of_bounds"] = True
        base["reason"] = reject_reason(redo, base["max_lsn"], seg_no)
        base["lamp"] = "越界"
    else:
        base["lamp"] = "可开跑"
        base["runnable"] = True
    return base


# ---------------------------------------------------------------- 写口互斥锁

def acquire_port(conn: sqlite3.Connection, lock_key: str, holder: str) -> None:
    try:
        conn.execute(
            "INSERT INTO replay_lock(lock_key, holder, taken_at) VALUES (?,?,?)",
            (lock_key, holder, now_iso()),
        )
    except sqlite3.IntegrityError as exc:
        row = conn.execute("SELECT holder FROM replay_lock WHERE lock_key=?", (lock_key,)).fetchone()
        owner = row["holder"] if row else "另一席"
        raise PortBusy("写口 " + lock_key + " 已被 " + owner + " 占住") from exc


def release_port(conn: sqlite3.Connection, lock_key: str) -> None:
    conn.execute("DELETE FROM replay_lock WHERE lock_key=?", (lock_key,))


def reset_ports() -> None:
    with connect() as conn:
        conn.execute("DELETE FROM replay_lock")
        conn.commit()


def hold_port(lock_key: str, holder: str) -> None:
    """测试/运维入口：直接占住一个写口。"""
    with connect() as conn:
        acquire_port(conn, lock_key, holder)
        conn.commit()


@contextmanager
def write_port(lock_key: str, holder: str) -> Iterator[sqlite3.Connection]:
    """独占一个重放/检查点写口；提交或异常都保证释放。"""
    conn = connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        acquire_port(conn, lock_key, holder)
        try:
            yield conn
        except Exception:
            # 回滚同时撤销锁插入，写口自动让出席位
            conn.rollback()
            raise
        else:
            # 释放锁与业务改动同一事务提交，杜绝锁行残留
            release_port(conn, lock_key)
            conn.commit()
    finally:
        conn.close()


# ---------------------------------------------------------------- 内存水位

def _live_segments(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = conn.execute("SELECT * FROM " + SEG_TABLE).fetchall()
    return [dict(r) for r in rows if str(r["status"]) not in BAD_SEG_STATUS]


def _load_bytes(segments: list[dict[str, Any]]) -> int:
    total = 0
    for seg in segments:
        try:
            total += int(float(seg.get("byte_len") or 0))
        except (TypeError, ValueError):
            continue
    return total


def record_watermark(conn: sqlite3.Connection, scope: str, load_bytes: int, actor: str) -> None:
    conn.execute(
        "INSERT INTO replay_watermark(scope, load_bytes, actor, created_at) VALUES (?,?,?,?)",
        (scope, float(load_bytes), actor, now_iso()),
    )


def memory_meter(conn: sqlite3.Connection) -> dict[str, Any]:
    live = _live_segments(conn)
    live_bytes = _load_bytes(live)
    peak_row = conn.execute("SELECT MAX(load_bytes) AS m FROM replay_watermark").fetchone()
    peak = max(live_bytes, int(peak_row["m"] or 0))
    redline = memory_budget_bytes()
    return {
        "redline_bytes": redline,
        "live_bytes": live_bytes,
        "peak_bytes": peak,
        "over_redline": peak > redline,
        "live_segment_count": len(live),
    }


# ---------------------------------------------------------------- 守护重放

def _engine_status_to_row_status(engine_status: str) -> str:
    if engine_status in ("撕裂", "截断", "校验坏", "缺口"):
        return engine_status
    if engine_status == "成功":
        return "已重放"
    raise BoundaryViolation("重放引擎整段退回：" + str(engine_status))


def _insert_replay_row(
    conn: sqlite3.Connection,
    replay_no: str,
    ckpt_no: str,
    applied: int,
    skipped: int,
    status: str,
    actor: str,
    note: str,
) -> int:
    validate_status(REPLAY_TABLE, status)
    cur = conn.execute(
        "INSERT INTO " + REPLAY_TABLE
        + "(replay_no, ckpt_no, applied, skipped, status, note, actor, created_at, updated_at)"
        + " VALUES (?,?,?,?,?,?,?,?,?)",
        (replay_no, ckpt_no, float(applied), float(skipped), status, note, actor, now_iso(), now_iso()),
    )
    row_id = int(cur.lastrowid)
    conn.execute(
        "INSERT INTO audit_log(table_name, row_id, action, detail, actor, created_at) VALUES (?,?,?,?,?,?)",
        (REPLAY_TABLE, row_id, "guarded-create", "守护写口重放 " + replay_no, actor, now_iso()),
    )
    return row_id


def _run_replay_locked(
    conn: sqlite3.Connection,
    replay_no: str,
    ckpt: dict[str, Any],
    actor: str,
    note: str,
) -> dict[str, Any]:
    bounds = checkpoint_bounds(conn, ckpt)
    if bounds["out_of_bounds"]:
        raise BoundaryViolation(bounds["reason"])
    dup = conn.execute(
        "SELECT replay_no FROM " + REPLAY_TABLE
        + " WHERE ckpt_no=? AND status IN (" + ",".join("?" for _ in ACTIVE_REPLAY_STATUS) + ")",
        (ckpt["ckpt_no"], *ACTIVE_REPLAY_STATUS),
    ).fetchone()
    if dup:
        raise ActiveReplayConflict(
            "检查点" + str(ckpt["ckpt_no"]) + "已有占槽重放 " + str(dup["replay_no"]) + "，拒绝互相覆盖"
        )
    seg = _fetch_segment(conn, bounds["seg_no"])
    assert seg is not None
    load_bytes = _load_bytes([seg])
    meter = memory_meter(conn)
    projected = max(meter["peak_bytes"], meter["live_bytes"] + load_bytes)
    if projected > meter["redline_bytes"]:
        raise MemoryOverRedline(
            "本次装载 " + str(load_bytes) + " 字节将把水位推到 " + str(projected)
            + "，超过值班红线 " + str(meter["redline_bytes"]) + "，整批不收"
        )
    rep = replay_segments([_segment_blob(seg)])
    if str(rep.get("status")) == "失败":
        raise BoundaryViolation(str(rep.get("reason") or "重放失败，整段退回"))
    row_status = _engine_status_to_row_status(str(rep.get("status")))
    row_id = _insert_replay_row(
        conn,
        replay_no,
        str(ckpt["ckpt_no"]),
        int(rep.get("applied_count") or 0),
        int(rep.get("skipped_count") or 0),
        row_status,
        actor,
        note or "guarded-start",
    )
    record_watermark(conn, "replay:" + str(ckpt["ckpt_no"]), meter["live_bytes"] + load_bytes, actor)
    return {
        "replay_id": row_id,
        "replay_no": replay_no,
        "ckpt_no": ckpt["ckpt_no"],
        "status": row_status,
        "applied_count": int(rep.get("applied_count") or 0),
        "skipped_count": int(rep.get("skipped_count") or 0),
        "redo_lsn": bounds["redo_lsn"],
        "max_lsn": bounds["max_lsn"],
        "engine_reason": rep.get("reason") or "",
    }


def start_replay(replay_no: str, ckpt_no: str, actor: str, note: str = "") -> dict[str, Any]:
    """单席开跑：越界拒收、写口互斥、内存红线，任一不过整段退回。"""
    replay_no = (replay_no or "").strip()
    ckpt_no = (ckpt_no or "").strip()
    if not replay_no or not ckpt_no:
        raise GuardError("重放号与检查点号都不能为空")
    lock_key = "replay:" + ckpt_no
    with write_port(lock_key, actor + "/" + uuid.uuid4().hex[:8]) as conn:
        ckpt = _fetch_checkpoint(conn, ckpt_no)
        if not ckpt:
            raise GuardError("检查点" + ckpt_no + "不在册")
        return _run_replay_locked(conn, replay_no, ckpt, actor, note)


def start_batch(pairs: list[tuple[str, str]], actor: str) -> dict[str, Any]:
    """大批量开跑：一次事务锁齐所有写口，任一检查点越界或水位超限，整批回滚。"""
    clean: list[tuple[str, str]] = []
    for replay_no, ckpt_no in pairs or []:
        replay_no, ckpt_no = str(replay_no or "").strip(), str(ckpt_no or "").strip()
        if not replay_no or not ckpt_no:
            raise GuardError("重放号与检查点号都不能为空")
        clean.append((replay_no, ckpt_no))
    if not clean:
        raise GuardError("批量重放至少要点名一张检查点")
    keys = ["replay:" + ckpt_no for _, ckpt_no in clean]
    if len(set(keys)) != len(keys):
        raise ActiveReplayConflict("同一批里同一张检查点被点了两次，拒绝左右互抢")
    holder = actor + "/" + uuid.uuid4().hex[:8]
    conn = connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        for key in keys:
            acquire_port(conn, key, holder)
        staged: list[dict[str, Any]] = []
        extra_load = 0
        meter = memory_meter(conn)
        for replay_no, ckpt_no in clean:
            ckpt = _fetch_checkpoint(conn, ckpt_no)
            if not ckpt:
                raise GuardError("检查点" + ckpt_no + "不在册")
            bounds = checkpoint_bounds(conn, ckpt)
            if bounds["out_of_bounds"]:
                raise BoundaryViolation(bounds["reason"])
            seg = _fetch_segment(conn, bounds["seg_no"])
            assert seg is not None
            extra_load += _load_bytes([seg])
        projected = max(meter["peak_bytes"], meter["live_bytes"] + extra_load)
        if projected > meter["redline_bytes"]:
            raise MemoryOverRedline(
                "本批装载 " + str(extra_load) + " 字节后水位 " + str(projected)
                + " 超过值班红线 " + str(meter["redline_bytes"]) + "，整批不收"
            )
        for replay_no, ckpt_no in clean:
            ckpt = _fetch_checkpoint(conn, ckpt_no)
            assert ckpt is not None
            staged.append(_run_replay_locked(conn, replay_no, ckpt, actor, "guarded-batch"))
        for key in keys:
            release_port(conn, key)
        conn.commit()
        return {"count": len(staged), "items": staged, "memory": memory_meter(conn)}
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


# ---------------------------------------------------------------- 起点拉回

def recover_checkpoint(ckpt_no: str, new_redo: float | int, actor: str) -> dict[str, Any]:
    """把越界检查点的重做起点拉回段内；拉不回就继续挂越界锁。"""
    ckpt_no = (ckpt_no or "").strip()
    try:
        new_redo = int(float(new_redo))
    except (TypeError, ValueError) as exc:
        raise GuardError("重做起点必须是整数日志号") from exc
    if new_redo < 0:
        raise BoundaryViolation("重做起点不能为负")
    with write_port("checkpoint:" + ckpt_no, actor + "/" + uuid.uuid4().hex[:8]) as conn:
        ckpt = _fetch_checkpoint(conn, ckpt_no)
        if not ckpt:
            raise GuardError("检查点" + ckpt_no + "不在册")
        seg = _fetch_segment(conn, str(ckpt["seg_no"]))
        if not seg:
            raise GuardError("段" + str(ckpt["seg_no"]) + "不在册")
        max_lsn = segment_max_lsn(seg)
        if new_redo > max_lsn:
            raise BoundaryViolation(reject_reason(new_redo, max_lsn, str(ckpt["seg_no"])))
        old_redo = ckpt["redo_lsn"]
        conn.execute(
            "UPDATE " + CKPT_TABLE + " SET redo_lsn=?, status=?, updated_at=? WHERE id=?",
            (float(new_redo), "已钉", now_iso(), ckpt["id"]),
        )
        conn.execute(
            "INSERT INTO audit_log(table_name, row_id, action, detail, actor, created_at) VALUES (?,?,?,?,?,?)",
            (
                CKPT_TABLE,
                ckpt["id"],
                "recover-redo",
                "重做起点 " + str(int(float(old_redo))) + " 拉回 " + str(new_redo),
                actor,
                now_iso(),
            ),
        )
        refreshed = _fetch_checkpoint(conn, ckpt_no)
        assert refreshed is not None
        return checkpoint_bounds(conn, refreshed)


# ---------------------------------------------------------------- 普通 CRUD 守口

def assert_checkpoint_writable(seg_no: str, redo_lsn: float | int, status: str) -> None:
    """检查点写口：越界检查点只许以阻塞状态在册。"""
    with connect() as conn:
        seg = _fetch_segment(conn, str(seg_no or ""))
        if not seg:
            raise GuardError("段" + str(seg_no) + "不在册，无法对账重做起点")
        try:
            max_lsn = segment_max_lsn(seg)
        except GuardError as exc:
            raise GuardError(str(exc)) from exc
        if float(redo_lsn) > max_lsn and str(status) != "阻塞":
            raise BoundaryViolation(reject_reason(redo_lsn, max_lsn, str(seg_no)))


def assert_checkpoint_status_change(ckpt_no: str, new_status: str) -> None:
    with connect() as conn:
        ckpt = _fetch_checkpoint(conn, str(ckpt_no or ""))
        if not ckpt:
            raise GuardError("检查点" + str(ckpt_no) + "不在册")
        bounds = checkpoint_bounds_quiet(conn, ckpt)
        if bounds["out_of_bounds"] and new_status != "阻塞":
            raise BoundaryViolation(bounds["reason"])


def assert_replay_writable(ckpt_no: str, applied: float | int, status: str) -> None:
    """重放写口：越界检查点只能挂阻塞主行且安装数必须为零（甲红防线）。"""
    with connect() as conn:
        ckpt = _fetch_checkpoint(conn, str(ckpt_no or ""))
        if not ckpt:
            raise GuardError("检查点" + str(ckpt_no) + "不在册")
        bounds = checkpoint_bounds_quiet(conn, ckpt)
        if bounds["out_of_bounds"]:
            if str(status) != "阻塞":
                raise BoundaryViolation(bounds["reason"])
            if float(applied or 0) > 0:
                raise BoundaryViolation(
                    bounds["reason"] + "；越界影子重放安装数必须为 0，收到 " + str(applied)
                )


def assert_replay_status_change(ckpt_no: str, new_status: str) -> None:
    with connect() as conn:
        ckpt = _fetch_checkpoint(conn, str(ckpt_no or ""))
        if not ckpt:
            raise GuardError("检查点" + str(ckpt_no) + "不在册")
        bounds = checkpoint_bounds_quiet(conn, ckpt)
        if bounds["out_of_bounds"] and new_status != "阻塞":
            raise BoundaryViolation(bounds["reason"])


# ---------------------------------------------------------------- 三页统一总览

def guard_view() -> dict[str, Any]:
    with connect() as conn:
        ckpts = [dict(r) for r in conn.execute("SELECT * FROM " + CKPT_TABLE + " ORDER BY id").fetchall()]
        replays = [dict(r) for r in conn.execute("SELECT * FROM " + REPLAY_TABLE + " ORDER BY id").fetchall()]
        segs = [dict(r) for r in conn.execute("SELECT * FROM " + SEG_TABLE + " ORDER BY id").fetchall()]
        meter = memory_meter(conn)

        bounds_by_ckpt: dict[str, dict[str, Any]] = {}
        ckpt_rows: list[dict[str, Any]] = []
        for ckpt in ckpts:
            bounds = checkpoint_bounds_quiet(conn, ckpt)
            bounds_by_ckpt[str(ckpt["ckpt_no"])] = bounds
            # 越界灯与可开跑灯禁并写由构造保证，invariant_ok 再统一兜底
            ckpt_rows.append({
                "ckpt_no": ckpt["ckpt_no"],
                "seg_no": ckpt["seg_no"],
                "redo_lsn": bounds["redo_lsn"],
                "max_lsn": bounds["max_lsn"],
                "status": ckpt["status"],
                "lamp": bounds["lamp"],
                "out_of_bounds": bounds["out_of_bounds"],
                "runnable": bounds["runnable"],
                "reason": bounds["reason"],
            })

        replay_rows: list[dict[str, Any]] = []
        shadow_installs = 0
        for rep in replays:
            b = bounds_by_ckpt.get(str(rep["ckpt_no"]))
            is_oob = bool(b and b["out_of_bounds"])
            shadow = is_oob and (float(rep.get("applied") or 0) > 0 or str(rep.get("status")) != "阻塞")
            if shadow:
                shadow_installs += 1
            replay_rows.append({
                "replay_no": rep["replay_no"],
                "ckpt_no": rep["ckpt_no"],
                "applied": rep["applied"],
                "skipped": rep["skipped"],
                "status": rep["status"],
                "out_of_bounds": is_oob,
                "shadow_install": shadow,
                "reject_reason": b["reason"] if is_oob else "",
                "runnable": bool(b and b["runnable"]),
            })

        # 段册：越界检查点未拉回前，下一次重放槽不许预亮
        seg_rows: list[dict[str, Any]] = []
        for seg in segs:
            seg_no = str(seg["seg_no"])
            owners = [key for key, b in bounds_by_ckpt.items() if b["seg_no"] == seg_no]
            locked = any(bounds_by_ckpt[key]["out_of_bounds"] for key in owners)
            active = [
                rep for rep in replays
                if str(rep["ckpt_no"]) in owners and str(rep["status"]) in ACTIVE_REPLAY_STATUS
            ]
            if locked:
                slot, reason = "越界锁", "段上有越界检查点未拉回，重放槽冻结"
            elif active:
                slot, reason = "已占槽", "已有 " + str(len(active)) + " 条占槽重放"
            else:
                slot, reason = "待开跑", "重放槽空置，可接下一次开跑"
            seg_rows.append({
                "seg_no": seg_no,
                "status": seg["status"],
                "byte_len": seg["byte_len"],
                "replay_count": len(active),
                "slot": slot,
                "slot_lit": slot != "待开跑",
                "reason": reason,
                "checkpoint_nos": owners,
            })

        oob_count = sum(1 for row in ckpt_rows if row["out_of_bounds"])
        runnable_count = sum(1 for row in ckpt_rows if row["runnable"])
        return {
            "checkpoints": ckpt_rows,
            "replays": replay_rows,
            "segments": seg_rows,
            "memory": meter,
            "shadow_installs": shadow_installs,
            "counts": {
                "checkpoint_total": len(ckpt_rows),
                "out_of_bounds": oob_count,
                "runnable": runnable_count,
                "lamp_conflicts": sum(1 for row in ckpt_rows if row["out_of_bounds"] and row["runnable"]),
            },
            "invariant_ok": shadow_installs == 0
            and all(not (row["out_of_bounds"] and row["runnable"]) for row in ckpt_rows),
        }

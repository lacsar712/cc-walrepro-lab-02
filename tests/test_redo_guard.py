# -*- coding: utf-8 -*-
"""越界锁守护测试：检查点钉 / 崩溃重放 / WAL段装载三处同锁。

对应失败测：
- 甲：重放主行已写入而检查点仍停在段尾之外（计数已增、起点仍越界）。
- 乙：段装载策略把越界重放对账成可开跑齐套（附页谎称可开跑）。
- 争用：同一 CKPT-FAR 被左右两席抢开跑（检查点写口与重放写口）。
"""
from __future__ import annotations

import threading
import uuid

import pytest

from db import connect, now_iso
from seed import seed_data
from services import redo_guard as g
from services.redo_guard import (
    ActiveReplayConflict,
    BoundaryViolation,
    GuardError,
    MemoryOverRedline,
    PortBusy,
    write_port,
)
from services.wal_gate import snapshot, triage


@pytest.fixture()
def desk(tmp_path, monkeypatch):
    monkeypatch.setenv("WALREPRO_DATA", str(tmp_path))
    # 全局唯一内存库：共享缓存内存库在最后一个连接关闭时回收，重名会串库
    db_uri = "file:walrepro-" + uuid.uuid4().hex + "?mode=memory&cache=shared"
    monkeypatch.setenv("WALREPRO_DB", db_uri)
    # 并发争用测试需要第二席耐心等写锁，拿到后再由唯一约束判 PortBusy
    monkeypatch.setenv("WALREPRO_LOCK_TIMEOUT", "15")
    # keeper 连接贯穿用例生命周期，否则 seed_data 关连接后内存库会被立即回收
    from db import connect as _connect
    keeper = _connect()
    seed_data()
    yield tmp_path
    keeper.close()


@pytest.fixture()
def file_desk(tmp_path, monkeypatch):
    """并发争用专用：共享缓存内存库是表级锁，文件库 WAL 才能验证写口串行化。"""
    monkeypatch.setenv("WALREPRO_DATA", str(tmp_path))
    monkeypatch.delenv("WALREPRO_DB", raising=False)
    monkeypatch.setenv("WALREPRO_LOCK_TIMEOUT", "15")
    seed_data()
    return tmp_path


def _insert_ckpt(ckpt_no: str, redo_lsn: float, seg_no: str = "SEG-01", status: str = "已钉") -> None:
    with connect() as conn:
        conn.execute(
            "INSERT INTO wal_checkpoint(ckpt_no, seg_no, redo_lsn, fuzzy_flag, status, note, actor, created_at, updated_at)"
            " VALUES (?,?,?,?,?,?,?,?,?)",
            (ckpt_no, seg_no, float(redo_lsn), "锐利", status, "test", "admin", now_iso(), now_iso()),
        )
        conn.commit()


def _replay_rows(ckpt_no: str) -> list[dict]:
    with connect() as conn:
        return [dict(r) for r in conn.execute(
            "SELECT * FROM crash_replay WHERE ckpt_no=?", (ckpt_no,)
        ).fetchall()]


# ---------------------------------------------------------------- 越界对账三页同锁

def test_oob_checkpoint_carries_single_reject_reason_on_three_pages(desk):
    view = g.guard_view()
    far = next(c for c in view["checkpoints"] if c["ckpt_no"] == "CKPT-FAR")
    assert far["out_of_bounds"] is True
    assert far["runnable"] is False
    assert far["lamp"] == "越界"
    assert "超出" in far["reason"] or "越出" in far["reason"]
    # 越界灯与可重放灯禁并写：只能有一种现行结局
    assert all(not (c["out_of_bounds"] and c["runnable"]) for c in view["checkpoints"])
    assert view["counts"]["lamp_conflicts"] == 0

    # 崩溃重放队列读到同一条拒因
    far_replay = next(r for r in view["replays"] if r["ckpt_no"] == "CKPT-FAR")
    assert far_replay["out_of_bounds"] is True
    assert far_replay["reject_reason"] == far["reason"]

    # 段装载策略附页：重放槽冻结，不预亮可开跑
    seg01 = next(s for s in view["segments"] if s["seg_no"] == "SEG-01")
    assert seg01["slot"] == "越界锁"
    assert seg01["slot_lit"] is True

    # 联读门闩与阻断队列都挂出越界项
    snap = snapshot("probe")
    assert any("越界锁·CKPT-FAR" in c["title"] for c in snap["readiness"]["checks"])
    assert snap["guard"]["invariant_ok"] is True
    kinds = {(i["kind"], i["ref"]) for i in triage()["items"]}
    assert ("越界", "CKPT-FAR") in kinds
    assert ("越界", "SEG-01") in kinds


def test_runnable_checkpoint_lights_only_green_lamp(desk):
    _insert_ckpt("CKPT-OK", 100.0)
    view = g.guard_view()
    row = next(c for c in view["checkpoints"] if c["ckpt_no"] == "CKPT-OK")
    assert row["out_of_bounds"] is False
    assert row["runnable"] is True
    assert row["lamp"] == "可开跑"
    seg01 = next(s for s in view["segments"] if s["seg_no"] == "SEG-01")
    # 段上仍有 CKPT-FAR 越界，槽继续冻结；拉回后才允许待开跑
    assert seg01["slot"] == "越界锁"


# ---------------------------------------------------------------- 失败测甲：越界不得落重放主行

def test_failure_a_guarded_start_rejects_oob_without_any_row(desk):
    with pytest.raises(BoundaryViolation):
        g.start_replay("RPL-A", "CKPT-FAR", "admin")
    rows = _replay_rows("CKPT-FAR")
    # 只有种子里那条 applied=0 的阻塞行，没有新主行混进来
    assert all(float(r["applied"]) == 0.0 and r["status"] == "阻塞" for r in rows)
    assert len(rows) == 1


def test_failure_a_raw_crud_cannot_install_against_oob_checkpoint(desk):
    from services.replays_svc import create_item, update_status
    # 甲红：applied 已增而起点仍越界 —— 写口必须拒收
    with pytest.raises(BoundaryViolation):
        create_item({
            "replay_no": "RPL-A-RAW", "ckpt_no": "CKPT-FAR",
            "applied": 5, "skipped": 0, "status": "已重放",
        }, "admin")
    # 阻塞状态也不许带安装数（越界影子重放不得当成已安装）
    with pytest.raises(BoundaryViolation):
        create_item({
            "replay_no": "RPL-A-RAW2", "ckpt_no": "CKPT-FAR",
            "applied": 1, "skipped": 0, "status": "阻塞",
        }, "admin")
    # 零安装的阻塞行允许在册
    item = create_item({
        "replay_no": "RPL-A-HOLD", "ckpt_no": "CKPT-FAR",
        "applied": 0, "skipped": 0, "status": "阻塞",
    }, "admin")
    assert item["status"] == "阻塞"
    # 状态改判离开阻塞同样被挡
    with pytest.raises(BoundaryViolation):
        update_status(item["id"], "已重放", "admin")


def test_failure_a_checkpoint_write_port_keeps_oob_blocked(desk):
    from services.checkpoints_svc import create_item, update_status
    # 越界检查点只许以阻塞状态在册
    with pytest.raises(BoundaryViolation):
        create_item({
            "ckpt_no": "CKPT-BAD", "seg_no": "SEG-01", "redo_lsn": 5000,
            "fuzzy_flag": "锐利", "status": "已钉",
        }, "admin")
    item = create_item({
        "ckpt_no": "CKPT-BAD", "seg_no": "SEG-01", "redo_lsn": 5000,
        "fuzzy_flag": "锐利", "status": "阻塞",
    }, "admin")
    with pytest.raises(BoundaryViolation):
        update_status(item["id"], "已钉", "admin")


# ---------------------------------------------------------------- 失败测乙：附页不得谎称可开跑

def test_failure_b_segment_slot_never_prelit_for_oob(desk):
    view = g.guard_view()
    seg01 = next(s for s in view["segments"] if s["seg_no"] == "SEG-01")
    assert seg01["slot"] != "待开跑"
    assert "冻结" in seg01["reason"]
    # 引擎层本身也必须整段退回，不返回任何安装
    from services.wal_core import replay_segments, scenario_ckpt_beyond
    rep = replay_segments([scenario_ckpt_beyond()])
    assert rep["status"] == "失败"
    assert rep["applied_count"] == 0
    assert rep["pages"] == {}


def test_failure_b_recovering_in_bounds_reopens_slot_and_lights_green(desk):
    rec = g.recover_checkpoint("CKPT-FAR", 105, "admin")
    assert rec["out_of_bounds"] is False
    assert rec["runnable"] is True
    view = g.guard_view()
    assert all(not c["out_of_bounds"] for c in view["checkpoints"])
    seg01 = next(s for s in view["segments"] if s["seg_no"] == "SEG-01")
    # RPL-01 占着 CKPT-01 的槽，所以 SEG-01 是已占槽而不是越界锁，且绝不预亮越界灯
    assert seg01["slot"] in ("已占槽", "待开跑")
    assert seg01["slot"] != "越界锁"


def test_recover_still_beyond_keeps_lock(desk):
    with pytest.raises(BoundaryViolation):
        g.recover_checkpoint("CKPT-FAR", 99999, "admin")
    view = g.guard_view()
    far = next(c for c in view["checkpoints"] if c["ckpt_no"] == "CKPT-FAR")
    assert far["lamp"] == "越界"


# ---------------------------------------------------------------- 争用失败测：左右两席

def test_contention_two_seats_start_same_checkpoint_only_one_wins(file_desk):
    _insert_ckpt("CKPT-RACE", 100.0)
    outcomes: dict[str, str] = {}

    def seat(name: str, replay_no: str) -> None:
        try:
            g.start_replay(replay_no, "CKPT-RACE", name)
            outcomes[name] = "won"
        except (ActiveReplayConflict, PortBusy):
            outcomes[name] = "lost"

    t1 = threading.Thread(target=seat, args=("left-seat", "RPL-LEFT"))
    t2 = threading.Thread(target=seat, args=("right-seat", "RPL-RIGHT"))
    t1.start()
    t2.start()
    t1.join()
    t2.join()
    assert sorted(outcomes.values()) == ["lost", "won"]
    rows = _replay_rows("CKPT-RACE")
    assert len(rows) == 1
    assert rows[0]["status"] == "已重放"
    with connect() as conn:
        assert conn.execute("SELECT COUNT(*) AS c FROM replay_lock").fetchone()["c"] == 0


def test_contention_checkpoint_write_port_is_mutually_exclusive(file_desk):
    # 左席先占住检查点写口，右席同键即被 PortBusy 顶回
    g.hold_port("checkpoint:CKPT-FAR", "left-seat")
    with pytest.raises(PortBusy):
        with write_port("checkpoint:CKPT-FAR", "right-seat"):
            pytest.fail("右席不应拿到写口")
    g.reset_ports()

    # 两席并发同键：SQLite 写锁把第二席串行化，全程不留锁
    entered: list[str] = []

    def seat(name: str) -> None:
        with write_port("checkpoint:CKPT-FAR", name):
            entered.append(name)

    t1 = threading.Thread(target=seat, args=("left-seat",))
    t2 = threading.Thread(target=seat, args=("right-seat",))
    t1.start()
    t2.start()
    t1.join()
    t2.join()
    assert sorted(entered) == ["left-seat", "right-seat"]
    with connect() as conn:
        assert conn.execute("SELECT COUNT(*) AS c FROM replay_lock").fetchone()["c"] == 0


def test_contention_recover_and_start_hit_same_checkpoint_lock_chain(desk):
    # 起点拉回与开跑走不同写口键，但都先过越界对账：越界未拉回时开跑必败
    with pytest.raises(BoundaryViolation):
        g.start_replay("RPL-X", "CKPT-FAR", "admin")
    g.recover_checkpoint("CKPT-FAR", 102, "admin")
    out = g.start_replay("RPL-X", "CKPT-FAR", "admin")
    assert out["status"] == "已重放"
    assert out["applied_count"] >= 1


# ---------------------------------------------------------------- 内存红线与整批原子性

def test_memory_redline_blocks_and_leaves_no_partial_row(desk, monkeypatch):
    _insert_ckpt("CKPT-RED", 100.0)
    monkeypatch.setenv("WALREPRO_MEM_BUDGET", "100")
    with pytest.raises(MemoryOverRedline):
        g.start_replay("RPL-MEM", "CKPT-RED", "admin")
    assert _replay_rows("CKPT-RED") == []
    view = g.guard_view()
    # 拒单不记账，水位不被失败装载冲高
    assert view["memory"]["peak_bytes"] <= 1024


def test_batch_is_all_or_nothing_when_one_checkpoint_oob(file_desk):
    _insert_ckpt("CKPT-B1", 100.0)
    before = len(_replay_rows("CKPT-B1")) + len(_replay_rows("CKPT-FAR"))
    with pytest.raises(BoundaryViolation):
        g.start_batch([("RPL-B1", "CKPT-B1"), ("RPL-B2", "CKPT-FAR")], "admin")
    after = len(_replay_rows("CKPT-B1")) + len(_replay_rows("CKPT-FAR"))
    assert before == after
    with connect() as conn:
        assert conn.execute("SELECT COUNT(*) AS c FROM replay_lock").fetchone()["c"] == 0


def test_batch_duplicate_checkpoint_rejected(desk):
    with pytest.raises(ActiveReplayConflict):
        g.start_batch([("RPL-D1", "CKPT-FAR"), ("RPL-D2", "CKPT-FAR")], "admin")


def test_batch_memory_redline_rolls_back_whole_batch(desk, monkeypatch):
    _insert_ckpt("CKPT-M1", 100.0)
    _insert_ckpt("CKPT-M2", 100.0)
    monkeypatch.setenv("WALREPRO_MEM_BUDGET", "400")
    before = len(_replay_rows("CKPT-M1")) + len(_replay_rows("CKPT-M2"))
    with pytest.raises(MemoryOverRedline):
        g.start_batch([("RPL-M1", "CKPT-M1"), ("RPL-M2", "CKPT-M2")], "admin")
    after = len(_replay_rows("CKPT-M1")) + len(_replay_rows("CKPT-M2"))
    assert before == after
    with connect() as conn:
        assert conn.execute("SELECT COUNT(*) AS c FROM replay_lock").fetchone()["c"] == 0
    # 红线放宽后整批可以落账
    monkeypatch.setenv("WALREPRO_MEM_BUDGET", str(8 * 1024 * 1024))
    out = g.start_batch([("RPL-M1", "CKPT-M1"), ("RPL-M2", "CKPT-M2")], "admin")
    assert out["count"] == 2
    assert g.guard_view()["memory"]["over_redline"] is False


def test_guarded_start_writes_consistent_row_counts(desk):
    _insert_ckpt("CKPT-RUN", 100.0)
    out = g.start_replay("RPL-RUN", "CKPT-RUN", "admin")
    rows = _replay_rows("CKPT-RUN")
    assert len(rows) == 1
    row = rows[0]
    assert float(row["applied"]) == float(out["applied_count"])
    assert float(row["skipped"]) == float(out["skipped_count"])
    # 段册计数与重放主行账实齐
    view = g.guard_view()
    seg01 = next(s for s in view["segments"] if s["seg_no"] == "SEG-01")
    active = [r for r in view["replays"] if r["ckpt_no"] in seg01["checkpoint_nos"]]
    assert seg01["replay_count"] == len([
        r for r in active if r["status"] in ("重放中", "待重放", "已重放", "待验")
    ])


def test_guard_view_invariant_holds_on_seed(desk):
    view = g.guard_view()
    assert view["invariant_ok"] is True
    assert view["shadow_installs"] == 0
    assert view["memory"]["over_redline"] is False


def test_unknown_segment_and_checkpoint_are_rejected(desk):
    with pytest.raises(GuardError):
        g.start_replay("RPL-Z", "CKPT-MISSING", "admin")
    from services.checkpoints_svc import create_item
    with pytest.raises(GuardError):
        create_item({
            "ckpt_no": "CKPT-NOSEG", "seg_no": "SEG-NOPE", "redo_lsn": 1,
            "fuzzy_flag": "锐利", "status": "已钉",
        }, "admin")

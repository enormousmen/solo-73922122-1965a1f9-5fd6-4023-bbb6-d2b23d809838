"""诊断日志取样（cgroup.freeze）核心状态机测试。

覆盖：
- 正常 冻结确认->读文件->解冻确认 全流程
- 同组并发只受理一次
- 5 秒截止（等待冻结超时 / 读取超时）-> 丢弃副本并解冻
- 读文件失败 / 非普通文件（符号链接）
- 1 MiB 上限截断
- 构建退出中止取样
- thaw 未确认 -> thaw_pending -> retry 补做解冻
- 重启后恢复并完成
- 原组消失 invalid；同路径新组绝不被旧操作写入
"""

from __future__ import annotations

import asyncio
import shutil
from pathlib import Path

import pytest

from app.cgroup import CgroupIdentityChangedError, CgroupReader
from app.config import Settings
from app.database import Database
from app.diagnostic import (
    REASON_BUILD_EXITED,
    REASON_DEADLINE,
    REASON_FILE_MISSING,
    REASON_FILE_NOT_REGULAR,
    REASON_GROUP_GONE,
    REASON_GROUP_REPLACED,
    DS_ABORTED,
    DS_COMPLETE,
    DS_FAILED,
    DS_INVALID,
    DS_THAW_PENDING,
    BuildIdentityMissingError,
    DiagnosticService,
    SampleBusyError,
    UnknownBuildError,
)
from app.events import BuildEventHub
from app.service import OomService
from scripts.sample_group import SampleGroupSim

REL = "ci/build-diag"
GID = 700001


def make_settings(base: Path, **overrides) -> Settings:
    defaults = dict(
        cgroup_root=str(base / "cgroups"),
        db_path=str(base / "data" / "t.db"),
        evidence_dir=str(base / "evidence"),
        work_root=str(base / "work"),
        sample_dir=str(base / "samples"),
        sampler_enabled=False,
        recovery_interval_seconds=0,
        freeze_poll_interval=0.01,
        thaw_confirm_timeout_seconds=1.0,
        sample_deadline_seconds=5.0,
    )
    defaults.update(overrides)
    return Settings(**defaults)


class Harness:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.db = Database(settings.db_path)
        self.hub = BuildEventHub()
        self.reader = CgroupReader(settings)
        self.diag = DiagnosticService(
            settings, self.db, reader=self.reader, hub=self.hub
        )
        self.oom = OomService(
            settings, self.db, self.reader, event_hub=self.hub
        )
        self.sim: SampleGroupSim | None = None

    def start_sim(self, rel=REL, gid=GID, **kw) -> SampleGroupSim:
        kw.setdefault("freeze_delay", 0.05)
        kw.setdefault("thaw_delay", 0.05)
        kw.setdefault("write_interval", 0.02)
        self.sim = SampleGroupSim(
            self.settings.cgroup_root, rel, gid, self.settings.work_root, **kw
        )
        self.sim.initialize()
        self.sim.start()
        return self.sim

    async def start(self):
        await self.db.connect()

    async def stop(self):
        if self.sim is not None:
            self.sim.stop()
        await self.db.close()

    async def start_build(self, bid="B", gid=GID, rel=REL):
        ack = await self.oom.handle_notification(bid, "start", rel, gid)
        assert ack["accepted"] is True, ack

    def freeze_file(self, rel=REL) -> Path:
        return Path(self.settings.cgroup_root) / rel / "cgroup.freeze"

    def events_file(self, rel=REL) -> Path:
        return Path(self.settings.cgroup_root) / rel / "cgroup.events"

    def diag_file(self, gid=GID) -> Path:
        return Path(self.settings.work_root) / str(gid) / "diagnostic.log"


@pytest.fixture
def h(tmp_path):
    harness = Harness(make_settings(tmp_path))
    asyncio.run(harness.start())
    try:
        yield harness
    finally:
        asyncio.run(harness.stop())


def run(coro):
    return asyncio.run(coro)


# ---------------------------------------------------------------------------
# 正常路径
# ---------------------------------------------------------------------------


def test_successful_sample_waits_frozen_and_confirms_thaw(h: Harness):
    h.start_sim(freeze_delay=0.25, thaw_delay=0.1)

    async def scenario():
        await h.start_build()
        row = await h.diag.request_sample("B")
        assert row["status"] == DS_COMPLETE, row
        assert row["copy_available"] == 1
        assert 0.2 <= (row["freeze_wait_seconds"] or 0) < 1.0
        # freeze 已复位且 events 确认 frozen=0
        assert h.freeze_file().read_text().strip() == "0"
        assert "frozen 0" in h.events_file().read_text()
        body = await h.diag.serialize(row)
        assert "seq=" in body["content"]
        assert body["content_base64"]
        # 副本文件确实落在 sample_dir
        assert Path(row["copy_path"]).is_file()

    run(scenario())


def test_unknown_build_and_missing_identity(tmp_path):
    settings = make_settings(tmp_path)
    h2 = Harness(settings)

    async def scenario():
        await h2.start()
        with pytest.raises(UnknownBuildError):
            await h2.diag.request_sample("ghost")
        # 有构建行但没有组身份
        await h2.db.ensure_build("X")
        with pytest.raises(BuildIdentityMissingError):
            await h2.diag.request_sample("X")
        await h2.stop()

    run(scenario())


def test_finished_build_skips_freeze_and_reads_directly(h: Harness):
    h.start_sim()

    async def scenario():
        await h.start_build("DONE")
        await h.oom.handle_notification("DONE", "finish", REL, GID)
        # 把 freeze 文件改成 1 也不应影响/需要冻结流程
        row = await h.diag.request_sample("DONE")
        assert row["status"] == DS_COMPLETE, row
        assert row["phase"] == "complete_without_freeze"
        # 没有写过 freeze=1，文件保持初始 0
        assert h.freeze_file().read_text().strip() == "0"

    run(scenario())


# ---------------------------------------------------------------------------
# 并发互斥
# ---------------------------------------------------------------------------


def test_same_group_only_one_sample_accepted(h: Harness):
    # 较长冻结延迟，保证第一个取样停在 freeze_wait
    h.start_sim(freeze_delay=1.0, thaw_delay=0.05)

    async def scenario():
        await h.start_build()
        first = asyncio.ensure_future(h.diag.request_sample("B"))
        # 等到服务写下 freeze=1
        for _ in range(200):
            if h.freeze_file().read_text().strip() == "1":
                break
            await asyncio.sleep(0.01)
        assert h.freeze_file().read_text().strip() == "1"

        with pytest.raises(SampleBusyError):
            await h.diag.request_sample("B")

        row = await asyncio.wait_for(first, timeout=5)
        assert row["status"] == DS_COMPLETE

    run(scenario())


def test_different_groups_not_mutually_exclusive(tmp_path):
    settings = make_settings(tmp_path)
    h2 = Harness(settings)

    async def scenario():
        await h2.start()
        h2.start_sim(rel="ci/g1", gid=111, freeze_delay=0.3)
        sim2 = SampleGroupSim(
            settings.cgroup_root, "ci/g2", 222, settings.work_root,
            freeze_delay=0.3, thaw_delay=0.05, write_interval=0.05,
        )
        sim2.initialize()
        sim2.start()
        try:
            await h2.start_build("B1", gid=111, rel="ci/g1")
            await h2.start_build("B2", gid=222, rel="ci/g2")
            r1, r2 = await asyncio.gather(
                h2.diag.request_sample("B1"), h2.diag.request_sample("B2")
            )
            assert r1["status"] == DS_COMPLETE
            assert r2["status"] == DS_COMPLETE
        finally:
            sim2.stop()
            await h2.stop()

    run(scenario())


# ---------------------------------------------------------------------------
# 截止时间 / 失败 / 退出 / 断开
# ---------------------------------------------------------------------------


def test_freeze_wait_deadline_aborts_and_thaws(tmp_path):
    settings = make_settings(
        tmp_path,
        sample_deadline_seconds=0.3,
        thaw_confirm_timeout_seconds=2.0,
    )
    h2 = Harness(settings)
    h2.start_sim(freeze_delay=10.0, thaw_delay=0.05)

    async def scenario():
        await h2.start()
        await h2.start_build()
        row = await h2.diag.request_sample("B")
        assert row["status"] == DS_ABORTED, row
        assert row["reason_code"] == REASON_DEADLINE
        # 已写解冻 0，且模拟器发现期望翻转后 events 仍为 frozen=0
        assert h2.freeze_file().read_text().strip() == "0"
        for _ in range(100):
            if "frozen 0" in h2.events_file().read_text():
                break
            await asyncio.sleep(0.02)
        assert "frozen 0" in h2.events_file().read_text()
        # 没有副本留存
        assert row["copy_available"] == 0
        assert not list(Path(settings.sample_dir).glob("*.log"))
        await h2.stop()

    run(scenario())


def test_slow_read_deadline_discards_and_thaws(tmp_path):
    settings = make_settings(tmp_path, sample_deadline_seconds=0.25)
    h2 = Harness(settings)
    h2.start_sim(freeze_delay=0.02, thaw_delay=0.05)

    async def fake_slow_read(cgid):
        await asyncio.sleep(5)
        return await h2.diag._read_copy_orig(cgid)  # type: ignore[attr-defined]

    async def scenario():
        await h2.start()
        await h2.start_build()
        h2.diag._read_copy_orig = h2.diag._read_copy  # type: ignore[attr-defined]
        h2.diag._read_copy = fake_slow_read  # type: ignore[method-assign]
        row = await h2.diag.request_sample("B")
        assert row["status"] == DS_ABORTED
        assert row["reason_code"] == REASON_DEADLINE
        assert h2.freeze_file().read_text().strip() == "0"
        await h2.stop()

    run(scenario())


def test_missing_diagnostic_file_fails_and_thaws(h: Harness):
    # 不起 writer 线程，保证删除 diagnostic.log 后不会被重建
    h.start_sim(writer=False, freeze_delay=0.02)
    h.diag_file().unlink()

    async def scenario():
        await h.start_build()
        row = await h.diag.request_sample("B")
        assert row["status"] == DS_FAILED, row
        assert row["reason_code"] == REASON_FILE_MISSING
        assert h.freeze_file().read_text().strip() == "0"

    run(scenario())


def test_symlink_diagnostic_file_rejected(h: Harness, tmp_path):
    # 关闭模拟写入线程，避免测试构造的符号链接被“运行器”自身跟随写入
    h.start_sim(writer=False, freeze_delay=0.02)
    target = tmp_path / "outside.log"
    target.write_text("secret\n", encoding="utf-8")
    diag = h.diag_file()
    diag.unlink()
    diag.symlink_to(target)

    async def scenario():
        await h.start_build()
        row = await h.diag.request_sample("B")
        assert row["status"] == DS_FAILED
        assert row["reason_code"] == REASON_FILE_NOT_REGULAR
        # 符号链接目标没有被服务改动/返回
        assert target.read_text() == "secret\n"
        assert h.freeze_file().read_text().strip() == "0"

    run(scenario())


def test_copy_capped_at_one_mib(h: Harness):
    h.start_sim(freeze_delay=0.01, write_interval=10)

    async def scenario():
        await h.start_build()
        payload = (b"x" * (1024 * 1024)) + b"TAIL-SHOULD-BE-CUT" * 100
        h.diag_file().write_bytes(payload)
        row = await h.diag.request_sample("B")
        assert row["status"] == DS_COMPLETE, row
        assert row["size_bytes"] == 1024 * 1024
        assert row["truncated"] == 1
        ser = await h.diag.serialize(row)
        import base64

        data = base64.b64decode(ser["content_base64"])
        assert len(data) == 1024 * 1024
        assert data == b"x" * (1024 * 1024)

    run(scenario())


def test_build_exit_aborts_sample(h: Harness):
    h.start_sim(freeze_delay=5.0, thaw_delay=0.05)

    async def scenario():
        await h.start_build()
        task = asyncio.ensure_future(h.diag.request_sample("B"))
        for _ in range(200):
            if h.freeze_file().read_text().strip() == "1":
                break
            await asyncio.sleep(0.01)
        # 运行器发来 finish 通知
        ack = await h.oom.handle_notification("B", "finish", REL, GID)
        assert ack["accepted"] is True
        row = await asyncio.wait_for(task, timeout=5)
        assert row["status"] == DS_ABORTED, row
        assert row["reason_code"] == REASON_BUILD_EXITED
        assert h.freeze_file().read_text().strip() == "0"

    run(scenario())


def test_client_event_aborts_and_discards(h: Harness):
    h.start_sim(freeze_delay=5.0, thaw_delay=0.05)

    async def scenario():
        await h.start_build()
        gone = asyncio.Event()

        async def set_soon():
            await asyncio.sleep(0.2)
            gone.set()

        setter = asyncio.ensure_future(set_soon())
        row = await h.diag.request_sample("B", client_event=gone)
        await setter
        assert row["status"] == DS_ABORTED
        assert row["reason_code"] == "client_disconnected"
        assert h.freeze_file().read_text().strip() == "0"

    run(scenario())


# ---------------------------------------------------------------------------
# thaw_pending / retry / 重启恢复
# ---------------------------------------------------------------------------


def test_thaw_pending_then_retry_completes(tmp_path):
    settings = make_settings(
        tmp_path,
        freeze_poll_interval=0.01,
        thaw_confirm_timeout_seconds=0.15,
    )
    h2 = Harness(settings)
    h2.start_sim(freeze_delay=0.05, thaw_delay=0.6)

    async def scenario():
        await h2.start()
        await h2.start_build()
        row = await h2.diag.request_sample("B")
        assert row["status"] == DS_THAW_PENDING, row
        assert row["pending_final_status"] == DS_COMPLETE
        assert row["copy_available"] == 1
        sample_id = row["id"]

        # 立即 retry 可能仍未确认；等到延迟过去后 retry 必须补完解冻
        await asyncio.sleep(0.7)
        row2 = await h2.diag.recover_sample(sample_id)
        assert row2["status"] == DS_COMPLETE, row2
        assert "frozen 0" in h2.events_file().read_text()
        ser = await h2.diag.serialize(row2)
        assert ser["content_base64"]

        # 对终态记录再次 recover 是幂等的
        row3 = await h2.diag.recover_sample(sample_id)
        assert row3["status"] == DS_COMPLETE
        await h2.stop()

    run(scenario())


def test_restart_recovers_pending_thaw(tmp_path):
    settings = make_settings(
        tmp_path, thaw_confirm_timeout_seconds=0.2
    )
    h1 = Harness(settings)
    sim = h1.start_sim(freeze_delay=0.03, thaw_delay=0.4)

    async def first_life():
        await h1.start()
        await h1.start_build()
        row = await h1.diag.request_sample("B")
        assert row["status"] == DS_THAW_PENDING
        await h1.db.close()

    run(first_life())
    sim.stop()

    # “重启”：新服务实例 + 同一个 SQLite/样本目录；模拟器继续代表外部 cgroup 世界
    sim2 = SampleGroupSim(
        settings.cgroup_root, REL, GID, settings.work_root,
        freeze_delay=0.03, thaw_delay=0.1, write_interval=10,
    ).start()
    h2 = Harness(settings)

    async def second_life():
        await h2.start()
        rows = await h2.diag.recover_all_pending()
        assert len(rows) == 1
        assert rows[0]["status"] == DS_COMPLETE, rows[0]
        latest = await h2.diag.latest_sample_for_build("B")
        ser = await h2.diag.serialize(latest)
        assert ser["content_base64"]
        await h2.stop()

    try:
        run(second_life())
    finally:
        sim2.stop()


def test_restart_before_read_marks_aborted_after_thaw(tmp_path):
    """崩溃在 freeze_wait（无副本、无 pending_final_status）：
    恢复时确保解冻并落 aborted，而不是错误地返回副本。"""
    settings = make_settings(tmp_path, thaw_confirm_timeout_seconds=1.0)
    h1 = Harness(settings)
    h1.start_sim(freeze_delay=5.0)  # 冻结一直不生效

    async def arrange():
        await h1.start()
        await h1.start_build()
        sid = await h1.db.insert_diagnostic_sample(
            {
                "uid": "deadbeef00000001",
                "build_id": "B",
                "status": "freeze_wait",
                "cgroup_path": REL,
                "cgroup_id": GID,
            }
        )
        # 模拟服务已经写了 freeze=1 后被 kill
        h1.freeze_file().write_text("1\n")
        await h1.db.close()
        return sid

    sid = run(arrange())

    # 新实例 + 一个立即生效的调和器（把冻结/解冻延迟都设很小）
    sim2 = SampleGroupSim(
        settings.cgroup_root, REL, GID, settings.work_root,
        freeze_delay=0.01, thaw_delay=0.01, write_interval=10,
    ).start()
    h2 = Harness(settings)

    async def recover():
        await h2.start()
        row = await h2.diag.recover_sample(sid)
        assert row["status"] == DS_ABORTED, row
        assert row["copy_available"] == 0
        assert h2.freeze_file().read_text().strip() == "0"
        await h2.stop()

    try:
        run(recover())
    finally:
        sim2.stop()


# ---------------------------------------------------------------------------
# 组消失 / 换组隔离
# ---------------------------------------------------------------------------


def _insert_pending(db: Database, settings: Settings, **over) -> int:
    import asyncio as _aio

    async def ins():
        await db.connect()
        fields = {
            "uid": over.pop("uid", "pend0001"),
            "build_id": over.pop("build_id", "B"),
            "status": DS_THAW_PENDING,
            "cgroup_path": REL,
            "cgroup_id": GID,
            "pending_final_status": DS_COMPLETE,
        }
        fields.update(over)
        sid = await db.insert_diagnostic_sample(fields)
        # 放一个“已持久化副本”
        p = Path(settings.sample_dir) / f"{fields['uid']}.log"
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(b"frozen-copy")
        await db.update_diagnostic_sample(
            sid, copy_path=str(p), copy_available=1, size_bytes=11
        )
        await db.close()
        return sid

    return _aio.run(ins())


def test_recover_missing_group_marks_invalid(tmp_path):
    settings = make_settings(tmp_path)
    # 先建组与构建身份，再删掉整个组目录
    sim = SampleGroupSim(
        settings.cgroup_root, REL, GID, settings.work_root, writer=False
    )
    sim.initialize()
    db = Database(settings.db_path)
    sid = _insert_pending(db, settings)
    shutil.rmtree(Path(settings.cgroup_root) / REL)

    h2 = Harness(settings)

    async def scenario():
        await h2.start()
        row = await h2.diag.recover_sample(sid)
        assert row["status"] == DS_INVALID
        assert row["reason_code"] == REASON_GROUP_GONE
        await h2.stop()

    run(scenario())


def test_recover_replaced_group_never_writes_new_group(tmp_path):
    settings = make_settings(tmp_path)
    sim = SampleGroupSim(
        settings.cgroup_root, REL, GID, settings.work_root, writer=False
    )
    sim.initialize()
    db = Database(settings.db_path)
    sid = _insert_pending(db, settings, uid="pend0002")

    # 同路径删旧建新（新 ID），新组当前处于 frozen=1 / freeze=1
    old_dir = Path(settings.cgroup_root) / REL
    shutil.rmtree(old_dir)
    new_gid = GID + 999
    new_sim = SampleGroupSim(
        settings.cgroup_root, REL, new_gid, settings.work_root, writer=False
    )
    new_sim.initialize()
    (Path(settings.work_root) / str(new_gid)).mkdir(parents=True, exist_ok=True)
    nf = Path(settings.cgroup_root) / REL / "cgroup.freeze"
    nf.write_text("1\n")
    (Path(settings.cgroup_root) / REL / "cgroup.events").write_text(
        "populated 1\nfrozen 1\n"
    )

    h2 = Harness(settings)

    async def scenario():
        await h2.start()
        row = await h2.diag.recover_sample(sid)
        assert row["status"] == DS_INVALID
        assert row["reason_code"] == REASON_GROUP_REPLACED
        # 关键安全断言：旧操作没有把新组解冻
        assert nf.read_text().strip() == "1"
        assert "frozen 1" in (
            Path(settings.cgroup_root) / REL / "cgroup.events"
        ).read_text()
        await h2.stop()

    run(scenario())


def test_freezer_write_identity_guard(tmp_path):
    settings = make_settings(tmp_path)
    sim = SampleGroupSim(
        settings.cgroup_root, REL, GID, settings.work_root, writer=False
    )
    sim.initialize()
    reader = CgroupReader(settings)
    # 正确身份可写
    assert reader.write_freeze(REL, True, GID) == GID
    assert (Path(settings.cgroup_root) / REL / "cgroup.freeze").read_text().strip() == "1"
    # 错误身份拒绝且文件不变
    with pytest.raises(CgroupIdentityChangedError):
        reader.write_freeze(REL, False, 123456)
    assert (Path(settings.cgroup_root) / REL / "cgroup.freeze").read_text().strip() == "1"

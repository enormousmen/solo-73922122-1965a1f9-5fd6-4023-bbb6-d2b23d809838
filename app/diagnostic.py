"""诊断日志取样核心服务。

完整规则（与需求逐条对应）：

1. 值班员按构建号发起取样；构建必须已有 start 通知确认的 cgroup 组身份。
2. 运行器文件布局固定为 ``<work_root>/<cgroup_id>/diagnostic.log``，
   只读这一个普通文件，最多 1 MiB（见 RunnerFileReader）。
3. 服务独占 ``cgroup.freeze``：同一 cgroup 组同时只受理一次取样，
   并发请求得到 sample_in_progress（409），不同组互不阻塞。
4. 仍在运行的构建：先写 cgroup.freeze=1，**轮询同组 cgroup.events 的
   frozen==1 确认冻结**后才读文件；读完先持久化副本，再写 freeze=0，
   **确认 frozen==0 后**才把副本返回给调用方。
5. 受理后 5 秒内未完成读取、读文件失败、构建退出、客户端断开：
   一律丢弃副本并尝试解冻。
6. 解冻未在时限内确认：行状态置 thaw_pending（待恢复）。
   显式 retry、重新发起请求或进程重启后的启动恢复都会继续把解冻做完，
   然后按持久化的 pending_final_status 落终态（complete/aborted/failed）。
7. 每次写 cgroup.freeze 前都核对 cgroup_id。原组消失 -> invalid；
   同路径换成新组（ID 不同）-> invalid 且绝不向该路径写 freeze，
   因此旧操作不可能解冻/污染新组。
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import os
import secrets
from datetime import datetime, timezone
from pathlib import Path

from .cgroup import (
    CgroupIdentityChangedError,
    CgroupNotFoundError,
    CgroupReader,
)
from .config import Settings
from .database import Database
from .events import BuildEventHub
from .runnerfiles import (
    DiagnosticCopy,
    DiagnosticFileNotFound,
    DiagnosticFileNotRegular,
    RunnerFileReader,
)

# ---- 取样行状态 ----
DS_ACCEPTED = "accepted"            # 已受理，尚未写 freeze
DS_FREEZE_WAIT = "freeze_wait"      # freeze=1 已写，等待 frozen=1
DS_READING = "reading"              # 已确认冻结，正在读文件
DS_READ_COMPLETE = "read_complete"  # 副本已持久化（内部阶段状态也会写 status）
DS_THAWING = "thawing"              # freeze=0 已写，等待 frozen=0
DS_THAW_PENDING = "thaw_pending"    # 解冻未确认，待恢复
DS_COMPLETE = "complete"
DS_ABORTED = "aborted"
DS_FAILED = "failed"
DS_INVALID = "invalid"

TERMINAL_STATUSES = (DS_COMPLETE, DS_ABORTED, DS_FAILED, DS_INVALID)
ACTIVE_STATUSES = (
    DS_ACCEPTED,
    DS_FREEZE_WAIT,
    DS_READING,
    DS_READ_COMPLETE,
    DS_THAWING,
    DS_THAW_PENDING,
)

# 中止原因码
REASON_DEADLINE = "deadline_exceeded"
REASON_BUILD_EXITED = "build_exited"
REASON_CLIENT_GONE = "client_disconnected"
REASON_INTERRUPTED = "interrupted_before_completion"
REASON_FILE_MISSING = "diagnostic_missing"
REASON_FILE_NOT_REGULAR = "diagnostic_not_regular"
REASON_READ_ERROR = "diagnostic_read_error"
REASON_GROUP_GONE = "group_disappeared"
REASON_GROUP_REPLACED = "group_replaced"


class DiagnosticError(Exception):
    """取样域异常基类。"""


class UnknownBuildError(DiagnosticError):
    """构建号不存在。"""


class UnknownSampleError(DiagnosticError):
    """取样记录不存在。"""


class BuildIdentityMissingError(DiagnosticError):
    """构建尚无已确认的 cgroup_path/cgroup_id，无法安全取样。"""


class SampleBusyError(DiagnosticError):
    """同组已有取样在进行。"""

    def __init__(self, cgroup_id: int | None, sample_id: int | str | None = None):
        self.cgroup_id = cgroup_id
        self.sample_ref = sample_id
        super().__init__(f"cgroup 组 {cgroup_id} 已有取样操作进行中: {sample_id}")


class _StopFlow(Exception):
    """内部控制流：冻结/读取阶段需要收尾。"""

    def __init__(self, final_status: str, reason_code: str, reason: str):
        self.final_status = final_status      # aborted / failed / invalid
        self.reason_code = reason_code
        self.reason = reason
        super().__init__(reason)


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


class DiagnosticService:
    def __init__(
        self,
        settings: Settings,
        database: Database,
        reader: CgroupReader | None = None,
        file_reader: RunnerFileReader | None = None,
        hub: BuildEventHub | None = None,
    ):
        self.settings = settings
        self.db = database
        self.reader = reader or CgroupReader(settings)
        self.files = file_reader or RunnerFileReader(
            settings.work_root, settings.sample_max_bytes
        )
        self.hub = hub
        self._locks: dict[int, asyncio.Lock] = {}
        self._inflight: dict[int, int] = {}
        self._recovery_task: asyncio.Task | None = None
        # 故障注入：演示“读完后、解冻前”进程被强杀
        self._fault_crash_before_thaw = False

    # ------------------------------------------------------------------
    # 生命周期 / 恢复循环
    # ------------------------------------------------------------------

    async def start(self) -> None:
        await self.db.connect()
        # 始终启动恢复协程：它至少完成一遍启动恢复；
        # recovery_interval_seconds<=0 时做完即退出，不做周期扫描。
        self._recovery_task = asyncio.create_task(self._recovery_loop())

    async def stop(self) -> None:
        if self._recovery_task is not None:
            self._recovery_task.cancel()
            try:
                await self._recovery_task
            except asyncio.CancelledError:
                pass
            self._recovery_task = None

    async def _recovery_loop(self) -> None:
        # 启动后先稍让一步，避免与应用启动竞争；
        # 无论周期扫描是否开启，这一遍“启动恢复”都必须执行，
        # 以兑现“重启后继续处理待恢复解冻”。
        try:
            await asyncio.sleep(0.2)
            await self.recover_all_pending()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # 恢复循环不能死
            await self._audit_sampler_error(exc)

        interval = max(0.0, self.settings.recovery_interval_seconds)
        if interval <= 0:
            return
        while True:
            await asyncio.sleep(interval)
            try:
                await self.recover_all_pending()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                await self._audit_sampler_error(exc)

    async def _audit_sampler_error(self, exc: Exception) -> None:
        try:
            await self.db.ensure_build("_diagnostic_recovery")
            await self.db.insert_event(
                "_diagnostic_recovery",
                "diag_recovery_loop_error",
                f"待恢复解冻扫描异常：{exc!r}",
            )
        except Exception:
            pass

    async def recover_all_pending(self) -> list[dict]:
        rows = await self.db.list_pending_samples(TERMINAL_STATUSES)
        results: list[dict] = []
        for row in rows:
            try:
                updated = await self.recover_sample(row["id"])
                results.append(dict(updated))
            except SampleBusyError:
                # 本进程已有操作在处理该行
                continue
            except Exception as exc:  # 单行恢复失败不影响其他行
                try:
                    await self.db.insert_event(
                        row["build_id"],
                        "diag_recovery_error",
                        f"恢复取样 {row['uid']} 失败：{exc!r}",
                        cgroup_path=row["cgroup_path"],
                        cgroup_id=row["cgroup_id"],
                    )
                except Exception:
                    pass
        return results

    # ------------------------------------------------------------------
    # 锁
    # ------------------------------------------------------------------

    def _lock_for(self, cgroup_id: int) -> asyncio.Lock:
        lock = self._locks.get(cgroup_id)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[cgroup_id] = lock
        return lock

    # ------------------------------------------------------------------
    # 故障注入（仅演示/测试，由配置开关保护路由）
    # ------------------------------------------------------------------

    def arm_crash_before_thaw(self) -> None:
        self._fault_crash_before_thaw = True

    def _maybe_crash_before_thaw(self) -> None:
        if self._fault_crash_before_thaw:
            self._fault_crash_before_thaw = False
            # 副本与数据库状态均已落盘；模拟 SIGKILL / 容器异常退出
            os._exit(86)

    # ------------------------------------------------------------------
    # 对外主入口
    # ------------------------------------------------------------------

    async def request_sample(
        self, build_id: str, client_event: asyncio.Event | None = None
    ) -> dict:
        """受理一次取样并尽量推进到终态，返回最新行（dict）。

        - 同组已有内存操作在跑 -> SampleBusyError
        - 该构建存在未终态取样（上次 thaw_pending / 重启残留）-> 继续恢复它
        - 否则新建一次取样
        """
        await self.db.connect()
        build = await self.db.get_build(build_id)
        if build is None:
            raise UnknownBuildError(build_id)
        cgroup_path = build["cgroup_path"]
        cgroup_id = build["cgroup_id"]
        if not cgroup_path or cgroup_id is None:
            raise BuildIdentityMissingError(build_id)

        lock = self._lock_for(cgroup_id)
        # 本进程内该组已有操作持锁运行：同一组同时只受理一次 -> busy。
        # 必须先于“未终态行恢复”判断，否则并发重复请求会变成排队等待。
        if lock.locked():
            raise SampleBusyError(cgroup_id, self._inflight.get(cgroup_id))

        active = await self.db.get_active_sample_for_build(
            build_id, TERMINAL_STATUSES
        )
        if active is not None:
            # 锁当前空闲：这是上一请求留下的 thaw_pending（或重启残留），
            # “重试后继续处理”——推进既有操作而不是新建。
            return await self.recover_sample(active["id"])

        if lock.locked():
            # 极端竞争下的双保险
            raise SampleBusyError(cgroup_id, self._inflight.get(cgroup_id))

        async with lock:
            # 拿到锁后复查：可能在等锁期间别的协程已建档
            active = await self.db.get_active_sample_for_build(
                build_id, TERMINAL_STATUSES
            )
            if active is not None:
                return await self._recover_locked(active)

            uid = secrets.token_hex(8)
            sample_id = await self.db.insert_diagnostic_sample(
                {
                    "uid": uid,
                    "build_id": build_id,
                    "status": DS_ACCEPTED,
                    "phase": "accepted",
                    "cgroup_path": cgroup_path,
                    "cgroup_id": cgroup_id,
                }
            )
            self._inflight[cgroup_id] = sample_id
            await self._event(
                build_id,
                "diag_sample_accepted",
                f"受理诊断取样 sample={uid} cgroup={cgroup_path} id={cgroup_id}",
                cgroup_path,
                cgroup_id,
            )
            row = await self.db.get_diagnostic_sample(sample_id)
            assert row is not None
            # 锁内复查构建状态：只有“受理时仍在运行、取样期间退出”才中止；
            # 受理前已结束的构建允许免冻结直接读取。
            fresh_build = await self.db.get_build(build_id)
            already_finished = bool(
                fresh_build["finish_notified"] or fresh_build["finished_at"]
            )
            try:
                if already_finished:
                    # 构建在受理前已退出：不会再有写入者，无需冻结，直接读
                    await self._read_and_persist(
                        row, client_event, freeze_used=False, exit_matters=False
                    )
                    await self.db.update_diagnostic_sample(
                        sample_id,
                        status=DS_COMPLETE,
                        phase="complete_without_freeze",
                        completed_at=_utcnow(),
                    )
                    await self._event(
                        build_id,
                        "diag_sample_complete",
                        f"构建已退出，免冻结读取完成 sample={uid}",
                        cgroup_path,
                        cgroup_id,
                    )
                else:
                    await self._freeze_read_thaw(row, client_event)
            except _StopFlow as stop:
                # 截止/退出/断开/读失败/组失效：丢弃副本并按规则解冻或标 invalid
                await self._stop_and_finalize(sample_id, stop)
            except asyncio.CancelledError:
                # 客户端断开/服务关闭导致任务被取消：尽力解冻并保留待恢复状态，
                # 绝不让组停在 frozen=1。
                await self._cancelled_cleanup(sample_id)
                raise
            finally:
                self._inflight.pop(cgroup_id, None)

            row = await self.db.get_diagnostic_sample(sample_id)
            return dict(row)  # type: ignore[arg-type]

    # 友好别名：不同调用习惯
    sample_for_build = request_sample
    sample_diagnostic_log = request_sample
    take_sample = request_sample
    sample_build_diagnostic = request_sample
    create_sample = request_sample

    async def recover_pending(self) -> list[dict]:
        return await self.recover_all_pending()

    async def continue_sample(self, ref: "int | str") -> dict:
        return await self.recover_sample(ref)

    # ------------------------------------------------------------------
    # 冻结 -> 读取 -> 解冻 主流程
    # ------------------------------------------------------------------

    async def _freeze_read_thaw(self, row, client_event) -> None:
        sample_id = row["id"]
        build_id = row["build_id"]
        path = row["cgroup_path"]
        cgid = row["cgroup_id"]
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.settings.sample_deadline_seconds
        freeze_started = loop.time()

        # 1) 写 freeze=1（写前核对身份）
        try:
            await asyncio.to_thread(self.reader.write_freeze, path, True, cgid)
        except CgroupNotFoundError as exc:
            raise _StopFlow(
                DS_INVALID, REASON_GROUP_GONE, f"写 freeze 前组已消失: {exc}"
            ) from exc
        except CgroupIdentityChangedError as exc:
            raise _StopFlow(
                DS_INVALID,
                REASON_GROUP_REPLACED,
                f"拒绝冻结同路径新组: {exc}",
            ) from exc

        await self.db.update_diagnostic_sample(
            sample_id, status=DS_FREEZE_WAIT, phase="freeze_written"
        )
        await self._event(
            build_id,
            "diag_freeze_requested",
            f"已写 cgroup.freeze=1，等待 cgroup.events frozen=1 sample={row['uid']}",
            path,
            cgid,
        )

        # 2) 等 frozen==1，同时盯截止时间 / 构建退出 / 客户端断开 / 换组
        while True:
            stop_reason = await self._abort_reason(build_id, client_event)
            if stop_reason is not None:
                raise _StopFlow(DS_ABORTED, stop_reason, self._reason_text(stop_reason))
            if loop.time() >= deadline:
                raise _StopFlow(
                    DS_ABORTED, REASON_DEADLINE, "受理后 5 秒内未完成冻结确认/读取"
                )
            try:
                state = await asyncio.to_thread(self.reader.read_freeze_state, path)
                if state.cgroup_id != cgid:
                    raise CgroupIdentityChangedError(path, cgid, state.cgroup_id)
            except CgroupIdentityChangedError as exc:
                raise _StopFlow(
                    DS_INVALID, REASON_GROUP_REPLACED, str(exc)
                ) from exc
            except CgroupNotFoundError as exc:
                raise _StopFlow(
                    DS_INVALID, REASON_GROUP_GONE, f"等待冻结期间组消失: {exc}"
                ) from exc
            except (OSError, ValueError):
                # 模拟层可能正在原子替换 cgroup.events；截止时间内继续轮询
                state = None

            if state is not None and state.frozen:
                freeze_wait = loop.time() - freeze_started
                await self.db.update_diagnostic_sample(
                    sample_id, freeze_wait_seconds=freeze_wait
                )
                await self._event(
                    build_id,
                    "diag_freeze_confirmed",
                    f"cgroup.events frozen=1 已确认，等待耗时 {freeze_wait:.3f}s",
                    path,
                    cgid,
                )
                break

            remaining = deadline - loop.time()
            await asyncio.sleep(
                min(self.settings.freeze_poll_interval, max(0.001, remaining))
            )

        # 3) 冻结已确认：读文件（仍受同一截止时间约束）并持久化副本
        await self.db.update_diagnostic_sample(sample_id, status=DS_READING)
        await self._read_and_persist(
            row, client_event, freeze_used=True, deadline=deadline, exit_matters=True
        )

        # 故障注入点：副本已落盘、状态已提交，解冻尚未发出
        self._maybe_crash_before_thaw()

        # 4) 解冻并确认；未确认则进入 thaw_pending
        await self._thaw_and_finalize(sample_id)

    async def _read_and_persist(
        self,
        row,
        client_event,
        freeze_used: bool,
        deadline: float | None = None,
        exit_matters: bool = True,
    ) -> None:
        sample_id = row["id"]
        build_id = row["build_id"]
        cgid = row["cgroup_id"]
        loop = asyncio.get_running_loop()
        if deadline is None:
            deadline = loop.time() + self.settings.sample_deadline_seconds

        copy = await self._read_copy_guarded(
            cgid,
            build_id,
            client_event,
            deadline,
            exit_matters=exit_matters,
        )

        sample_dir = self.settings.sample_dir
        os.makedirs(sample_dir, exist_ok=True)
        dest = os.path.join(sample_dir, f"{row['uid']}.log")
        tmp = dest + ".part"
        try:
            with open(tmp, "wb") as fh:
                fh.write(copy.content)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, dest)
        except OSError as exc:
            self._safe_unlink(tmp)
            raise _StopFlow(
                DS_FAILED, REASON_READ_ERROR, f"持久化诊断副本失败: {exc}"
            ) from exc

        digest = hashlib.sha256(copy.content).hexdigest()
        await self.db.update_diagnostic_sample(
            sample_id,
            status=DS_READ_COMPLETE,
            phase="read_complete",
            pending_final_status=DS_COMPLETE,
            copy_path=dest,
            copy_available=1,
            size_bytes=copy.bytes_read,
            original_size_bytes=copy.original_size,
            truncated=1 if copy.truncated else 0,
            sha256=digest,
        )
        await self._event(
            build_id,
            "diag_copy_read",
            (
                f"已读取 diagnostic.log {copy.bytes_read} 字节"
                f"（原始 {copy.original_size}，截断={copy.truncated}，"
                f"上限 {copy.max_bytes}）sha256={digest[:16]}…"
            ),
            row["cgroup_path"],
            cgid,
        )

    async def _read_copy_guarded(
        self,
        cgid: int,
        build_id: str,
        client_event: asyncio.Event | None,
        deadline: float,
        exit_matters: bool = True,
    ) -> DiagnosticCopy:
        """在截止时间与断开/退出信号下执行文件读取。"""
        remaining = deadline - asyncio.get_running_loop().time()
        if remaining <= 0:
            raise _StopFlow(DS_ABORTED, REASON_DEADLINE, "读取前 5 秒截止时间已到")
        reason = await self._abort_reason(
            build_id, client_event, exit_matters=exit_matters
        )
        if reason is not None:
            raise _StopFlow(DS_ABORTED, reason, self._reason_text(reason))

        read_task = asyncio.ensure_future(self._read_copy(cgid))
        wait_tasks: list[asyncio.Task] = []
        if client_event is not None:
            wait_tasks.append(asyncio.ensure_future(client_event.wait()))
        finish_event = self.hub.finish_event(build_id) if self.hub else None
        if finish_event is not None and exit_matters:
            wait_tasks.append(asyncio.ensure_future(finish_event.wait()))

        try:
            done, _pending = await asyncio.wait(
                {read_task, *wait_tasks},
                timeout=remaining,
                return_when=asyncio.FIRST_COMPLETED,
            )
        except asyncio.CancelledError:
            read_task.cancel()
            for task in wait_tasks:
                task.cancel()
            raise
        finally:
            for task in wait_tasks:
                if not task.done():
                    task.cancel()

        # 信号优先：即使读取也恰好完成，断开/退出仍按需求丢弃副本
        signal_reason = await self._abort_reason(
            build_id, client_event, exit_matters=exit_matters
        )
        if signal_reason is not None:
            read_task.cancel()
            raise _StopFlow(
                DS_ABORTED, signal_reason, self._reason_text(signal_reason)
            )

        if read_task not in done:
            read_task.cancel()
            raise _StopFlow(
                DS_ABORTED,
                REASON_DEADLINE,
                "受理后 5 秒内未读完 diagnostic.log",
            )

        exc = read_task.exception()
        if exc is not None:
            if isinstance(exc, DiagnosticFileNotFound):
                raise _StopFlow(
                    DS_FAILED,
                    REASON_FILE_MISSING,
                    f"组 {cgid} 的 diagnostic.log 不存在: {exc}",
                ) from exc
            if isinstance(exc, DiagnosticFileNotRegular):
                raise _StopFlow(
                    DS_FAILED,
                    REASON_FILE_NOT_REGULAR,
                    f"diagnostic.log 不是安全的普通文件: {exc}",
                ) from exc
            raise _StopFlow(
                DS_FAILED,
                REASON_READ_ERROR,
                f"读取 diagnostic.log 失败: {exc!r}",
            ) from exc
        return read_task.result()

    async def _read_copy(self, cgid: int) -> DiagnosticCopy:
        """实际阻塞读取（单独方法，便于测试注入延迟/故障）。"""
        return await asyncio.to_thread(self.files.read_diagnostic, cgid)

    # ------------------------------------------------------------------
    # 中止收尾 / 解冻 / 恢复
    # ------------------------------------------------------------------

    async def _cancelled_cleanup(self, sample_id: int) -> None:
        """任务被取消（客户端断开/关闭）时的尽力收尾。

        用 shield 保护关键的解冻写与状态落库；即使本次取消继续向上抛，
        SQLite 中的 thaw_pending/非终态行也会让重启恢复接手。
        """
        try:
            row = await self.db.get_diagnostic_sample(sample_id)
            if row is None or row["status"] in TERMINAL_STATUSES:
                return
            # 尚未读出有效副本：按客户端断开丢弃
            if not row["copy_available"]:
                self._discard_copy_files(row)
                await self.db.update_diagnostic_sample(
                    sample_id,
                    pending_final_status=DS_ABORTED,
                    reason_code=REASON_CLIENT_GONE,
                    reason=self._reason_text(REASON_CLIENT_GONE),
                )
            await asyncio.shield(self._thaw_and_finalize(sample_id))
        except asyncio.CancelledError:
            # shield 内部仍会继续；这里必须把取消抛出去
            raise
        except Exception:
            # 最后的安全网：任何意外都留下非终态行供恢复
            try:
                await self.db.update_diagnostic_sample(
                    sample_id, status=DS_THAW_PENDING
                )
            except Exception:
                pass

    async def _stop_and_finalize(self, sample_id: int, stop: _StopFlow) -> dict:
        """把 _StopFlow 落到数据库，并执行“丢弃副本 + 解冻”。"""
        row = await self.db.get_diagnostic_sample(sample_id)
        assert row is not None

        if stop.final_status == DS_INVALID:
            # 原组消失/被换：标记失效，不做任何 freeze 写
            self._discard_copy_files(row)
            await self.db.update_diagnostic_sample(
                sample_id,
                status=DS_INVALID,
                phase="invalid",
                reason_code=stop.reason_code,
                reason=stop.reason,
                copy_available=0,
                copy_path=None,
                pending_final_status=None,
                completed_at=_utcnow(),
            )
            await self._event(
                row["build_id"],
                "diag_group_invalid",
                stop.reason,
                row["cgroup_path"],
                row["cgroup_id"],
            )
            return dict(await self.db.get_diagnostic_sample(sample_id))  # type: ignore[arg-type]

        # aborted / failed：先丢弃副本，再解冻
        self._discard_copy_files(row)
        await self.db.update_diagnostic_sample(
            sample_id,
            reason_code=stop.reason_code,
            reason=stop.reason,
            copy_available=0,
            copy_path=None,
            pending_final_status=stop.final_status,
        )
        return await self._thaw_and_finalize(sample_id)

    async def _thaw_and_finalize(self, sample_id: int) -> dict:
        """写 freeze=0 并等待 frozen=0；确认后按 pending_final_status 落终态。

        解冻未确认 -> status=thaw_pending（非终态），等待 retry/重启/周期恢复。
        组消失/被换 -> invalid，且不向新组写任何东西。
        """
        row = await self.db.get_diagnostic_sample(sample_id)
        assert row is not None
        target = row["pending_final_status"] or self._infer_final_target(row)
        path = row["cgroup_path"]
        cgid = row["cgroup_id"]

        try:
            confirmed = await self._write_and_confirm_thaw(path, cgid, sample_id)
        except _StopFlow as stop:
            # 解冻阶段发现组没了/被换
            self._discard_copy_files(row)
            await self.db.update_diagnostic_sample(
                sample_id,
                status=DS_INVALID,
                phase="invalid",
                reason_code=stop.reason_code,
                reason=stop.reason,
                copy_available=0,
                copy_path=None,
                pending_final_status=None,
                completed_at=_utcnow(),
            )
            await self._event(
                row["build_id"], "diag_group_invalid", stop.reason, path, cgid
            )
            return dict(await self.db.get_diagnostic_sample(sample_id))  # type: ignore[arg-type]

        if confirmed:
            fields = {
                "status": target,
                "phase": f"{target}_after_thaw",
                "completed_at": _utcnow(),
            }
            if target in (DS_ABORTED, DS_FAILED):
                # 终态前再次确保副本已丢弃
                fresh = await self.db.get_diagnostic_sample(sample_id)
                self._discard_copy_files(fresh)
                fields["copy_available"] = 0
                fields["copy_path"] = None
            await self.db.update_diagnostic_sample(sample_id, **fields)
            event_type = {
                DS_COMPLETE: "diag_sample_complete",
                DS_ABORTED: "diag_sample_aborted",
                DS_FAILED: "diag_sample_failed",
            }.get(target, "diag_sample_finalized")
            fresh = await self.db.get_diagnostic_sample(sample_id)
            await self._event(
                row["build_id"],
                event_type,
                f"解冻已确认 frozen=0，取样落为终态 {target} sample={row['uid']} "
                f"reason={fresh['reason_code'] if fresh else None}",
                path,
                cgid,
            )
        else:
            await self.db.update_diagnostic_sample(
                sample_id,
                status=DS_THAW_PENDING,
                phase="thaw_unconfirmed",
                pending_final_status=target,
            )
            await self._event(
                row["build_id"],
                "diag_thaw_pending",
                (
                    f"解冻在 {self.settings.thaw_confirm_timeout_seconds}s 内未确认，"
                    f"保留待恢复状态；重试本操作或重启服务后会继续解冻，"
                    f"目标终态={target}"
                ),
                path,
                cgid,
            )
        final_row = await self.db.get_diagnostic_sample(sample_id)
        return dict(final_row)  # type: ignore[arg-type]

    async def _write_and_confirm_thaw(
        self, path: str, cgid: int, sample_id: int
    ) -> bool:
        """返回是否已确认 frozen=0。身份异常转成 _StopFlow(invalid)。"""
        try:
            await asyncio.to_thread(self.reader.write_freeze, path, False, cgid)
        except CgroupNotFoundError as exc:
            raise _StopFlow(
                DS_INVALID, REASON_GROUP_GONE, f"解冻前组已消失: {exc}"
            ) from exc
        except CgroupIdentityChangedError as exc:
            raise _StopFlow(
                DS_INVALID, REASON_GROUP_REPLACED, f"拒绝解冻同路径新组: {exc}"
            ) from exc

        await self.db.update_diagnostic_sample(sample_id, status=DS_THAWING)

        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.settings.thaw_confirm_timeout_seconds
        while True:
            try:
                state = await asyncio.to_thread(self.reader.read_freeze_state, path)
                if state.cgroup_id != cgid:
                    raise CgroupIdentityChangedError(path, cgid, state.cgroup_id)
                if not state.frozen:
                    return True
            except CgroupIdentityChangedError as exc:
                raise _StopFlow(
                    DS_INVALID, REASON_GROUP_REPLACED, str(exc)
                ) from exc
            except CgroupNotFoundError as exc:
                raise _StopFlow(
                    DS_INVALID, REASON_GROUP_GONE, f"等待解冻确认时组消失: {exc}"
                ) from exc
            except (OSError, ValueError):
                pass  # 瞬时读取异常，时限内重试
            if loop.time() >= deadline:
                return False
            await asyncio.sleep(self.settings.freeze_poll_interval)

    async def recover_sample(self, ref: "int | str") -> dict:
        """显式重试 / 重启恢复入口：把一条未终态取样推进到终态。"""
        row = await self.db.get_diagnostic_sample(ref)
        if row is None:
            raise UnknownSampleError(str(ref))
        if row["status"] in TERMINAL_STATUSES:
            return dict(row)

        cgid = row["cgroup_id"]
        if cgid is None:
            # 没有身份钉住信息（理论上不会），无法安全操作
            await self.db.update_diagnostic_sample(
                row["id"],
                status=DS_INVALID,
                reason_code=REASON_GROUP_GONE,
                reason="取样记录缺少 cgroup_id，无法安全恢复",
                completed_at=_utcnow(),
            )
            return dict(await self.db.get_diagnostic_sample(row["id"]))  # type: ignore[arg-type]

        lock = self._lock_for(cgid)
        async with lock:
            row = await self.db.get_diagnostic_sample(ref)
            if row is None or row["status"] in TERMINAL_STATUSES:
                return dict(row) if row is not None else {}
            return await self._recover_locked(row)

    async def _recover_locked(self, row) -> dict:
        """持锁恢复：先做身份/存在性检查，再确保解冻并按目标落终态。"""
        sample_id = row["id"]
        cgid = row["cgroup_id"]
        path = row["cgroup_path"]
        self._inflight[cgid] = sample_id
        try:
            try:
                _dir, actual_id = await asyncio.to_thread(
                    self.reader.identify, path
                )
            except CgroupNotFoundError:
                stop = _StopFlow(
                    DS_INVALID,
                    REASON_GROUP_GONE,
                    f"恢复时原组已不存在: {path}",
                )
                return await self._stop_and_finalize(sample_id, stop)

            if actual_id != cgid:
                stop = _StopFlow(
                    DS_INVALID,
                    REASON_GROUP_REPLACED,
                    (
                        f"恢复时发现同路径组已更换：钉住 id={cgid}，"
                        f"实际 id={actual_id}；旧操作不得改动新组"
                    ),
                )
                return await self._stop_and_finalize(sample_id, stop)

            await self.db.update_diagnostic_sample(
                sample_id, attempts=int(row["attempts"] or 1) + 1
            )
            await self._event(
                row["build_id"],
                "diag_recovery",
                f"继续恢复取样 {row['uid']}（第 {int(row['attempts'] or 1) + 1} 次）",
                path,
                cgid,
            )
            return await self._thaw_and_finalize(sample_id)
        finally:
            self._inflight.pop(cgid, None)

    # ------------------------------------------------------------------
    # 查询 / 序列化
    # ------------------------------------------------------------------

    async def get_sample(self, ref: "int | str") -> dict | None:
        row = await self.db.get_diagnostic_sample(ref)
        return dict(row) if row is not None else None

    async def latest_sample_for_build(self, build_id: str) -> dict | None:
        rows = await self.db.list_diagnostic_samples(build_id, limit=1)
        return dict(rows[0]) if rows else None

    async def list_samples(
        self, build_id: str | None = None, limit: int = 100
    ) -> list[dict]:
        rows = await self.db.list_diagnostic_samples(build_id, limit)
        return [dict(r) for r in rows]

    async def serialize(
        self, row: dict, include_content: bool = True
    ) -> dict:
        """补充 base64/文本副本与操作 URL。只有 complete 才返回副本内容。"""
        result = dict(row)
        result["terminal"] = row.get("status") in TERMINAL_STATUSES
        result["max_bytes"] = self.settings.sample_max_bytes
        result["download_url"] = (
            f"/api/v1/diagnostic-samples/{row['id']}/content"
            if row.get("copy_available") and row.get("status") == DS_COMPLETE
            else None
        )
        result["recover_url"] = (
            f"/api/v1/diagnostic-samples/{row['id']}/recover"
            if row.get("status") not in TERMINAL_STATUSES
            else None
        )
        result["content_base64"] = None
        result["content"] = None
        if (
            include_content
            and row.get("status") == DS_COMPLETE
            and row.get("copy_available")
            and row.get("copy_path")
        ):
            try:
                data = await asyncio.to_thread(
                    self._read_copy_file, row["copy_path"]
                )
                result["content_base64"] = base64.b64encode(data).decode("ascii")
                result["content"] = data.decode("utf-8", errors="replace")
            except OSError:
                # 副本文件丢失：状态与磁盘不一致，标记但不炸查询
                result["content_base64"] = None
        return result

    @staticmethod
    def _read_copy_file(path: str) -> bytes:
        with open(path, "rb") as fh:
            return fh.read()

    # ------------------------------------------------------------------
    # 小工具
    # ------------------------------------------------------------------

    async def _abort_reason(
        self,
        build_id: str,
        client_event: asyncio.Event | None,
        exit_matters: bool = True,
    ) -> str | None:
        if client_event is not None and client_event.is_set():
            return REASON_CLIENT_GONE
        if not exit_matters:
            return None
        if self.hub is not None and self.hub.finish_event(build_id).is_set():
            return REASON_BUILD_EXITED
        # 再查一次库，覆盖 hub 未接线/跨组件情况
        build = await self.db.get_build(build_id)
        if build is not None and (
            build["finish_notified"] or build["finished_at"] is not None
        ):
            return REASON_BUILD_EXITED
        return None

    @staticmethod
    def _reason_text(code: str) -> str:
        return {
            REASON_DEADLINE: "受理后 5 秒内未完成冻结确认或文件读取，副本已丢弃并解冻",
            REASON_BUILD_EXITED: "取样期间构建退出，按规则丢弃副本并解冻",
            REASON_CLIENT_GONE: "客户端断开连接，丢弃副本并解冻",
            REASON_INTERRUPTED: "服务中断时尚未完成读取，重启恢复后丢弃未完成副本并解冻",
            REASON_FILE_MISSING: "运行器工作根的组 ID 目录下缺少 diagnostic.log",
            REASON_FILE_NOT_REGULAR: "diagnostic.log 存在符号链接/非普通文件，拒绝读取",
            REASON_READ_ERROR: "读取 diagnostic.log 失败",
            REASON_GROUP_GONE: "原始 cgroup 组已消失，取样标记 invalid",
            REASON_GROUP_REPLACED: "同路径已是非原身份的新组，旧操作不得改动它",
        }.get(code, code)

    def _discard_copy_files(self, row) -> None:
        if row is None:
            return
        path = row["copy_path"]
        if path:
            self._safe_unlink(path)
        self._safe_unlink(str(path) + ".part") if path else None
        # 兜底：按 uid 清理 sample_dir 下的副本/临时文件
        uid = row["uid"] if "uid" in row.keys() else None  # type: ignore[attr-defined]
        if uid:
            base = Path(self.settings.sample_dir)
            self._safe_unlink(base / f"{uid}.log")
            self._safe_unlink(base / f"{uid}.log.part")

    @staticmethod
    def _safe_unlink(path: "str | os.PathLike[str] | None") -> None:
        if not path:
            return
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
        except OSError:
            pass

    def _infer_final_target(self, row) -> str:
        if row["pending_final_status"]:
            return row["pending_final_status"]
        if row["copy_available"] and row["copy_path"]:
            return DS_COMPLETE
        return DS_ABORTED

    async def _event(
        self,
        build_id: str,
        event_type: str,
        detail: str,
        cgroup_path: str | None = None,
        cgroup_id: int | None = None,
    ) -> None:
        try:
            await self.db.insert_event(
                build_id, event_type, detail, cgroup_path, cgroup_id
            )
        except Exception:
            # 事件记录失败不能影响取样主流程
            pass

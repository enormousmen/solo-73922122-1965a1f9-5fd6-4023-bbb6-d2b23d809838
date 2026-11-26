"""FastAPI 应用入口。

OOM 判定路由：
- GET  /health                       健康检查
- POST /api/v1/notifications         运行器开工/退出通知
- GET  /api/v1/builds                构建结论列表
- GET  /api/v1/builds/{build_id}     单个构建的完整证据链
- POST /api/v1/admin/sample-now      立即触发一次 OOM 采样

诊断日志取样路由（cgroup.freeze）：
- POST /api/v1/builds/{build_id}/diagnostic-sample   发起/重试取样（阻塞到出结果）
- GET  /api/v1/builds/{build_id}/diagnostic-sample    该构建最近一次取样
- GET  /api/v1/builds/{build_id}/diagnostic-samples  该构建全部取样记录
- GET  /api/v1/diagnostic-samples                    取样记录列表
- GET  /api/v1/diagnostic-samples/{ref}              取样详情（含 base64 副本）
- GET  /api/v1/diagnostic-samples/{ref}/content      下载原始副本字节
- POST /api/v1/diagnostic-samples/{ref}/recover      重试待恢复的解冻
- POST /api/v1/admin/recover-pending-freezes         扫描恢复全部待解冻操作
"""

from __future__ import annotations

import asyncio
import os

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import Response

from .cgroup import CgroupReader
from .config import Settings, get_settings
from .database import Database
from .diagnostic import (
    REASON_DEADLINE,
    REASON_FILE_MISSING,
    REASON_FILE_NOT_REGULAR,
    DS_ABORTED,
    DS_COMPLETE,
    DS_FAILED,
    DS_INVALID,
    DS_THAW_PENDING,
    BuildIdentityMissingError,
    DiagnosticService,
    SampleBusyError,
    UnknownBuildError,
    UnknownSampleError,
)
from .events import BuildEventHub
from .schemas import BuildStatusOut, NotificationAck, NotificationIn
from .service import OomService


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    reader = CgroupReader(settings)
    database = Database(settings.db_path)
    hub = BuildEventHub()
    service = OomService(settings, database, reader, event_hub=hub)
    diagnostic = DiagnosticService(
        settings, database, reader=reader, hub=hub
    )

    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await service.start()
        await diagnostic.start()
        app.state.service = service
        app.state.diagnostic = diagnostic
        try:
            yield
        finally:
            await diagnostic.stop()
            await service.stop()

    app = FastAPI(
        title="CI 构建 OOM / 诊断取样 API",
        version="1.1.0",
        description=(
            "cgroup v2 OOM 判定，以及基于独占 cgroup.freeze 的 "
            "diagnostic.log 冻结副本取样"
        ),
        lifespan=lifespan,
    )
    app.state.service = service
    app.state.diagnostic = diagnostic
    app.state.db = database

    def get_service() -> OomService:
        return app.state.service

    def get_diagnostic() -> DiagnosticService:
        return app.state.diagnostic

    # ------------------------------------------------------------------
    # 健康检查 / OOM 路由（保持原有契约）
    # ------------------------------------------------------------------

    @app.get("/health")
    async def health() -> dict:
        return {
            "status": "ok",
            "cgroup_root": settings.cgroup_root,
            "work_root": settings.work_root,
        }

    @app.post("/api/v1/notifications", response_model=NotificationAck)
    async def receive_notification(
        payload: NotificationIn,
        svc: OomService = Depends(get_service),
    ) -> NotificationAck:
        result = await svc.handle_notification(
            build_id=payload.build_id,
            lifecycle=payload.lifecycle,
            cgroup_path=payload.cgroup_path,
            runner_cgroup_id=payload.cgroup_id,
        )
        return NotificationAck(**result)

    @app.get("/api/v1/builds", response_model=list[dict])
    async def list_builds(svc: OomService = Depends(get_service)) -> list[dict]:
        return await svc.list_builds()

    @app.get("/api/v1/builds/{build_id}", response_model=BuildStatusOut)
    async def get_build(
        build_id: str, svc: OomService = Depends(get_service)
    ) -> BuildStatusOut:
        status = await svc.get_status(build_id)
        if status is None:
            raise HTTPException(status_code=404, detail=f"未知构建: {build_id}")
        return BuildStatusOut(**status)

    @app.post("/api/v1/admin/sample-now")
    async def sample_now(svc: OomService = Depends(get_service)) -> dict:
        results = await svc.sample_once()
        return {"sampled": results}

    # ------------------------------------------------------------------
    # 诊断取样辅助
    # ------------------------------------------------------------------

    async def _watch_client_disconnect(
        request: Request, gone: asyncio.Event
    ) -> None:
        try:
            while not gone.is_set():
                if await request.is_disconnected():
                    gone.set()
                    return
                await asyncio.sleep(0.1)
        except asyncio.CancelledError:
            raise

    def _raise_sample_http_error(exc: Exception) -> None:
        if isinstance(exc, UnknownBuildError):
            raise HTTPException(status_code=404, detail=f"未知构建: {exc}") from exc
        if isinstance(exc, BuildIdentityMissingError):
            raise HTTPException(
                status_code=409,
                detail=(
                    "构建尚无已确认的 cgroup 组身份，"
                    "请先发送带正确 cgroup 信息的 start 通知"
                ),
            ) from exc
        if isinstance(exc, SampleBusyError):
            raise HTTPException(
                status_code=409,
                detail={
                    "error": "sample_already_in_progress",
                    "cgroup_id": exc.cgroup_id,
                    "sample_ref": exc.sample_ref,
                },
            ) from exc
        if isinstance(exc, UnknownSampleError):
            raise HTTPException(status_code=404, detail=f"未知取样记录: {exc}") from exc
        raise exc

    def _http_status_for_row(row: dict) -> int:
        status = row.get("status")
        reason = row.get("reason_code")
        if status == DS_COMPLETE:
            return 200
        if status == DS_INVALID:
            return 410
        if status == DS_THAW_PENDING or status not in (
            DS_ABORTED,
            DS_FAILED,
            DS_INVALID,
            DS_COMPLETE,
        ):
            return 202
        if status == DS_ABORTED:
            return 504 if reason == REASON_DEADLINE else 409
        if status == DS_FAILED:
            if reason == REASON_FILE_MISSING:
                return 404
            if reason == REASON_FILE_NOT_REGULAR:
                return 415
            return 500
        return 200

    async def _run_build_sample(
        build_id: str,
        request: Request,
        download: bool,
        svc: DiagnosticService,
    ):
        gone = asyncio.Event()
        watcher = asyncio.create_task(_watch_client_disconnect(request, gone))
        try:
            row = await svc.request_sample(build_id, client_event=gone)
        except (
            UnknownBuildError,
            BuildIdentityMissingError,
            SampleBusyError,
        ) as exc:
            watcher.cancel()
            _raise_sample_http_error(exc)
            raise  # 不可达
        finally:
            watcher.cancel()

        status_code = _http_status_for_row(row)

        wants_bytes = (
            download
            or request.query_params.get("download") in {"1", "true", "yes"}
            or "application/octet-stream" in request.headers.get("accept", "")
        )
        if wants_bytes and row["status"] == DS_COMPLETE and row.get("copy_path"):
            try:
                data = await asyncio.to_thread(
                    DiagnosticService._read_copy_file, row["copy_path"]
                )
            except OSError as exc:
                raise HTTPException(status_code=500, detail=f"副本文件丢失: {exc}") from exc
            return Response(
                content=data,
                status_code=200,
                media_type="application/octet-stream",
                headers={
                    "Content-Disposition": (
                        f'attachment; filename="diagnostic-{build_id}.log"'
                    ),
                    "X-Sample-Id": str(row["id"]),
                    "X-Sample-Uid": row["uid"],
                    "X-Sample-Truncated": str(int(bool(row["truncated"]))),
                    "X-Sample-Sha256": row["sha256"] or "",
                },
            )

        body = await svc.serialize(row, include_content=True)
        return Response(
            content=_json_dumps(body),
            status_code=status_code,
            media_type="application/json",
        )

    # ------------------------------------------------------------------
    # 诊断取样：构建作用域路由（含若干直观别名）
    # ------------------------------------------------------------------

    @app.post("/api/v1/builds/{build_id}/diagnostic-sample")
    async def post_diagnostic_sample(
        build_id: str,
        request: Request,
        download: bool = Query(default=False),
        svc: DiagnosticService = Depends(get_diagnostic),
    ):
        return await _run_build_sample(build_id, request, download, svc)

    # 别名：更短/更贴近“诊断日志”命名习惯
    @app.post("/api/v1/builds/{build_id}/diagnostic")
    async def post_diagnostic_alias(
        build_id: str,
        request: Request,
        download: bool = Query(default=False),
        svc: DiagnosticService = Depends(get_diagnostic),
    ):
        return await _run_build_sample(build_id, request, download, svc)

    @app.post("/api/v1/builds/{build_id}/samples/diagnostic")
    async def post_diagnostic_alias2(
        build_id: str,
        request: Request,
        download: bool = Query(default=False),
        svc: DiagnosticService = Depends(get_diagnostic),
    ):
        return await _run_build_sample(build_id, request, download, svc)

    @app.get("/api/v1/builds/{build_id}/diagnostic-sample")
    async def get_latest_diagnostic_sample(
        build_id: str,
        svc: DiagnosticService = Depends(get_diagnostic),
    ) -> dict:
        row = await svc.latest_sample_for_build(build_id)
        if row is None:
            raise HTTPException(
                status_code=404, detail=f"构建 {build_id} 暂无诊断取样记录"
            )
        return await svc.serialize(row)

    @app.get("/api/v1/builds/{build_id}/diagnostic")
    async def get_latest_diagnostic_alias(
        build_id: str,
        svc: DiagnosticService = Depends(get_diagnostic),
    ) -> dict:
        row = await svc.latest_sample_for_build(build_id)
        if row is None:
            raise HTTPException(
                status_code=404, detail=f"构建 {build_id} 暂无诊断取样记录"
            )
        return await svc.serialize(row)

    @app.get("/api/v1/builds/{build_id}/diagnostic-samples")
    async def list_build_diagnostic_samples(
        build_id: str,
        svc: DiagnosticService = Depends(get_diagnostic),
    ) -> dict:
        rows = await svc.list_samples(build_id)
        items = [await svc.serialize(r, include_content=False) for r in rows]
        return {"build_id": build_id, "count": len(items), "samples": items}

    @app.get("/api/v1/builds/{build_id}/diagnostic-sample/content")
    async def get_build_diagnostic_content(
        build_id: str,
        svc: DiagnosticService = Depends(get_diagnostic),
    ) -> Response:
        row = await svc.latest_sample_for_build(build_id)
        if row is None:
            raise HTTPException(status_code=404, detail="该构建暂无诊断取样记录")
        if row["status"] != DS_COMPLETE or not row.get("copy_path"):
            raise HTTPException(
                status_code=409,
                detail={"error": "copy_not_available", "status": row["status"]},
            )
        try:
            data = await asyncio.to_thread(
                DiagnosticService._read_copy_file, row["copy_path"]
            )
        except OSError as exc:
            raise HTTPException(status_code=500, detail=f"副本文件丢失: {exc}") from exc
        return Response(
            content=data,
            media_type="application/octet-stream",
            headers={
                "Content-Disposition": f'attachment; filename="diagnostic-{build_id}.log"',
                "X-Sample-Id": str(row["id"]),
                "X-Sample-Sha256": row["sha256"] or "",
            },
        )

    @app.post("/api/v1/builds/{build_id}/recover-freeze")
    async def recover_build_freeze(
        build_id: str,
        svc: DiagnosticService = Depends(get_diagnostic),
    ) -> dict:
        row = await svc.latest_sample_for_build(build_id)
        if row is None:
            raise HTTPException(status_code=404, detail="该构建没有待恢复的取样")
        try:
            updated = await svc.recover_sample(row["id"])
        except UnknownSampleError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        return await svc.serialize(updated)

    # ------------------------------------------------------------------
    # 诊断取样：全局取样资源路由
    # ------------------------------------------------------------------

    @app.get("/api/v1/diagnostic-samples")
    async def list_diagnostic_samples(
        build_id: str | None = Query(default=None),
        limit: int = Query(default=100, le=500),
        svc: DiagnosticService = Depends(get_diagnostic),
    ) -> dict:
        rows = await svc.list_samples(build_id, limit)
        items = [await svc.serialize(r, include_content=False) for r in rows]
        return {"count": len(items), "samples": items}

    @app.post("/api/v1/diagnostic-samples")
    async def create_diagnostic_sample_by_body(
        request: Request,
        svc: DiagnosticService = Depends(get_diagnostic),
    ):
        try:
            payload = await request.json()
        except Exception:
            payload = {}
        build_id = (payload or {}).get("build_id")
        if not build_id:
            raise HTTPException(status_code=422, detail="请求体需要 build_id")
        return await _run_build_sample(str(build_id), request, False, svc)

    @app.get("/api/v1/diagnostic-samples/{sample_ref}")
    async def get_diagnostic_sample(
        sample_ref: str,
        svc: DiagnosticService = Depends(get_diagnostic),
    ) -> dict:
        row = await svc.get_sample(sample_ref)
        if row is None:
            raise HTTPException(status_code=404, detail=f"未知取样记录: {sample_ref}")
        return await svc.serialize(row)

    @app.get("/api/v1/diagnostic-samples/{sample_ref}/content")
    async def get_diagnostic_content(
        sample_ref: str,
        svc: DiagnosticService = Depends(get_diagnostic),
    ) -> Response:
        row = await svc.get_sample(sample_ref)
        if row is None:
            raise HTTPException(status_code=404, detail=f"未知取样记录: {sample_ref}")
        if row["status"] != DS_COMPLETE or not row.get("copy_path"):
            raise HTTPException(
                status_code=409,
                detail={
                    "error": "copy_not_available",
                    "status": row["status"],
                    "recover_url": (
                        f"/api/v1/diagnostic-samples/{row['id']}/recover"
                        if row["status"] != DS_COMPLETE
                        else None
                    ),
                },
            )
        try:
            data = await asyncio.to_thread(
                DiagnosticService._read_copy_file, row["copy_path"]
            )
        except OSError as exc:
            raise HTTPException(status_code=500, detail=f"副本文件丢失: {exc}") from exc
        return Response(
            content=data,
            media_type="application/octet-stream",
            headers={
                "Content-Disposition": f'attachment; filename="{row["uid"]}-diagnostic.log"',
                "X-Sample-Id": str(row["id"]),
                "X-Sample-Sha256": row["sha256"] or "",
            },
        )

    @app.post("/api/v1/diagnostic-samples/{sample_ref}/recover")
    async def recover_diagnostic_sample(
        sample_ref: str,
        svc: DiagnosticService = Depends(get_diagnostic),
    ) -> dict:
        try:
            row = await svc.recover_sample(sample_ref)
        except UnknownSampleError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except SampleBusyError as exc:
            raise HTTPException(
                status_code=409,
                detail={
                    "error": "sample_already_in_progress",
                    "sample_ref": exc.sample_ref,
                },
            ) from exc
        return await svc.serialize(row)

    # ------------------------------------------------------------------
    # 管理：恢复扫描 / 故障注入
    # ------------------------------------------------------------------

    @app.post("/api/v1/admin/recover-pending-freezes")
    async def recover_pending_freezes(
        svc: DiagnosticService = Depends(get_diagnostic),
    ) -> dict:
        rows = await svc.recover_all_pending()
        return {"recovered": [await svc.serialize(r, include_content=False) for r in rows]}

    @app.post("/api/v1/admin/faults/arm-crash-before-thaw")
    async def arm_crash_before_thaw(
        svc: DiagnosticService = Depends(get_diagnostic),
    ) -> dict:
        if not settings.fault_hooks_enabled:
            raise HTTPException(
                status_code=404,
                detail="故障注入接口未启用（设置 ENABLE_FAULT_HOOKS=1 开启）",
            )
        svc.arm_crash_before_thaw()
        return {
            "armed": True,
            "kind": "os._exit_after_read_persisted_before_thaw",
            "warning": "下一次诊断取样会在副本落盘后、解冻前强杀服务进程",
        }

    @app.post("/api/v1/admin/faults/exit-process")
    async def exit_process() -> dict:
        """仅供演示/测试在禁止 kill 信号的沙箱里回收 uvicorn 进程。"""
        if not settings.fault_hooks_enabled:
            raise HTTPException(status_code=404, detail="故障注入接口未启用")
        # 先返回响应再退出，给响应一点发出时间
        async def _die() -> None:
            await asyncio.sleep(0.2)
            os._exit(0)

        asyncio.create_task(_die())
        return {"exiting": True}

    return app


def _json_dumps(body: dict) -> str:
    import json

    return json.dumps(body, ensure_ascii=False)


app = create_app()

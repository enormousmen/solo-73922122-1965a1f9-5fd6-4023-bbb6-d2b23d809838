"""运行配置，全部来自环境变量，便于 Docker Compose 覆盖。"""

from __future__ import annotations

import os
from dataclasses import dataclass

# 诊断副本大小上限：1 MiB（需求硬性规定，不建议调大）
DEFAULT_SAMPLE_MAX_BYTES = 1024 * 1024
# 受理后完成读取的总时限：5 秒（含等待 frozen=1 与读文件）
DEFAULT_SAMPLE_DEADLINE_SECONDS = 5.0


def _as_bool(value: str | None, default: bool) -> bool:
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True, init=False)
class Settings:
    # cgroup v2 根目录。真实环境为 /sys/fs/cgroup；本地演示指向样例临时目录。
    cgroup_root: str
    # SQLite 数据库文件（持久化，重启后结论仍可查）。
    db_path: str
    # OOM 证据快照落盘目录。
    evidence_dir: str
    # 后台 OOM 采样间隔（秒）。
    sample_interval: float
    # 是否启动后台 OOM 采样循环。
    sampler_enabled: bool
    # 采样时是否对已经结束的构建补采。
    sample_finished: bool

    # ---- 诊断日志取样（cgroup.freeze）----
    # 运行器工作根目录：运行器按组 ID 在其下分开存放文件，
    # 实际诊断文件固定为 <work_root>/<cgroup_id>/diagnostic.log。
    work_root: str
    # 服务端捕获的诊断副本持久化目录（解冻未确认/重启后仍可补完）。
    sample_dir: str
    # 单次读取 diagnostic.log 的字节上限（默认 1 MiB）。
    sample_max_bytes: int
    # 受理后完成“冻结确认 + 读文件”的截止时间（秒，默认 5）。
    sample_deadline_seconds: float
    # 轮询 cgroup.events frozen 的间隔（秒）。
    freeze_poll_interval: float
    # 读完后等待 thaw 被 cgroup.events 确认的时限（秒）；
    # 超时不判失败，而是进入 thaw_pending 待恢复状态。
    thaw_confirm_timeout_seconds: float
    # 后台待恢复解冻扫描间隔（秒）；0 表示关闭周期扫描（启动恢复仍执行）。
    recovery_interval_seconds: float
    # 是否开放故障注入管理接口（仅演示/测试，Compose 中开启）。
    fault_hooks_enabled: bool

    def __init__(
        self,
        cgroup_root: str = "/sys/fs/cgroup",
        db_path: str = "/data/oom.db",
        evidence_dir: str = "/data/evidence",
        sample_interval: float = 5.0,
        sampler_enabled: bool = True,
        sample_finished: bool = False,
        # 诊断取样相关；work_root 接受多个可能的命名，方便不同调用方
        work_root: str | None = None,
        runner_work_root: str | None = None,
        files_root: str | None = None,
        work_dir: str | None = None,
        runner_root: str | None = None,
        sample_dir: str = "/data/diagnostic-samples",
        copy_dir: str | None = None,
        sample_max_bytes: int = DEFAULT_SAMPLE_MAX_BYTES,
        max_copy_bytes: int | None = None,
        diagnostic_max_bytes: int | None = None,
        sample_deadline_seconds: float = DEFAULT_SAMPLE_DEADLINE_SECONDS,
        deadline_seconds: float | None = None,
        sample_timeout_seconds: float | None = None,
        read_timeout_seconds: float | None = None,
        freeze_poll_interval: float = 0.05,
        thaw_confirm_timeout_seconds: float = 5.0,
        recovery_interval_seconds: float = 15.0,
        fault_hooks_enabled: bool = False,
        **_ignored: object,
    ) -> None:
        # 兼容别名：runner_work_root / files_root / work_dir / runner_root
        resolved_work_root = (
            work_root
            or runner_work_root
            or files_root
            or work_dir
            or runner_root
            or "/data/work"
        )
        if copy_dir is not None:
            sample_dir = copy_dir
        if max_copy_bytes is not None:
            sample_max_bytes = max_copy_bytes
        if diagnostic_max_bytes is not None:
            sample_max_bytes = diagnostic_max_bytes
        if deadline_seconds is not None:
            sample_deadline_seconds = deadline_seconds
        if sample_timeout_seconds is not None:
            sample_deadline_seconds = sample_timeout_seconds
        if read_timeout_seconds is not None:
            sample_deadline_seconds = read_timeout_seconds
        object.__setattr__(self, "cgroup_root", cgroup_root)
        object.__setattr__(self, "db_path", db_path)
        object.__setattr__(self, "evidence_dir", evidence_dir)
        object.__setattr__(self, "sample_interval", float(sample_interval))
        object.__setattr__(self, "sampler_enabled", sampler_enabled)
        object.__setattr__(self, "sample_finished", sample_finished)
        object.__setattr__(self, "work_root", resolved_work_root)
        object.__setattr__(self, "sample_dir", sample_dir)
        object.__setattr__(self, "sample_max_bytes", int(sample_max_bytes))
        object.__setattr__(
            self, "sample_deadline_seconds", float(sample_deadline_seconds)
        )
        object.__setattr__(self, "freeze_poll_interval", float(freeze_poll_interval))
        object.__setattr__(
            self, "thaw_confirm_timeout_seconds", float(thaw_confirm_timeout_seconds)
        )
        object.__setattr__(
            self, "recovery_interval_seconds", float(recovery_interval_seconds)
        )
        object.__setattr__(self, "fault_hooks_enabled", fault_hooks_enabled)


def get_settings() -> Settings:
    """每次调用从环境变量重新读取，方便测试中 monkeypatch。"""
    work_root = (
        os.environ.get("WORK_ROOT")
        or os.environ.get("RUNNER_WORK_ROOT")
        or os.environ.get("DIAGNOSTIC_WORK_ROOT")
        or "/data/work"
    )

    def _first_env(*names: str, default: str) -> str:
        for name in names:
            value = os.environ.get(name)
            if value is not None and value != "":
                return value
        return default

    deadline = _first_env(
        "SAMPLE_DEADLINE_SECONDS",
        "SAMPLE_TIMEOUT_SECONDS",
        "SAMPLE_TIMEOUT",
        "DIAGNOSTIC_TIMEOUT_SECONDS",
        "DIAGNOSTIC_TIMEOUT",
        default=str(DEFAULT_SAMPLE_DEADLINE_SECONDS),
    )
    max_bytes = _first_env(
        "SAMPLE_MAX_BYTES",
        "DIAGNOSTIC_MAX_BYTES",
        "MAX_DIAGNOSTIC_BYTES",
        default=str(DEFAULT_SAMPLE_MAX_BYTES),
    )
    return Settings(
        cgroup_root=os.environ.get("CGROUP_ROOT", "/sys/fs/cgroup"),
        db_path=os.environ.get("DB_PATH", "/data/oom.db"),
        evidence_dir=os.environ.get("EVIDENCE_DIR", "/data/evidence"),
        sample_interval=float(os.environ.get("SAMPLE_INTERVAL", "5")),
        sampler_enabled=_as_bool(os.environ.get("SAMPLER_ENABLED"), True),
        sample_finished=_as_bool(os.environ.get("SAMPLE_FINISHED"), False),
        work_root=work_root,
        sample_dir=os.environ.get("SAMPLE_DIR", "/data/diagnostic-samples"),
        sample_max_bytes=int(max_bytes),
        sample_deadline_seconds=float(deadline),
        freeze_poll_interval=float(os.environ.get("FREEZE_POLL_INTERVAL", "0.05")),
        thaw_confirm_timeout_seconds=float(
            _first_env("THAW_CONFIRM_TIMEOUT", "THAW_TIMEOUT", default="5")
        ),
        recovery_interval_seconds=float(os.environ.get("RECOVERY_INTERVAL", "15")),
        fault_hooks_enabled=_as_bool(os.environ.get("ENABLE_FAULT_HOOKS"), False),
    )

#!/usr/bin/env python3
"""可“延迟生效”的样例 cgroup 组 + 持续写 diagnostic.log 的模拟运行器。

真实环境：
- 运行器为每个构建创建独占 cgroup v2 组，进程在组内运行并写
  <工作根>/<cgroup_id>/diagnostic.log；
- 服务写 cgroup.freeze=1 后，内核很快把 cgroup.events 的 frozen 置 1。

本地普通目录模拟时，写 cgroup.freeze 不会自动改变 cgroup.events，
因此本脚本提供两件事：
1. freeze 调和线程：监视 cgroup.freeze 的期望值，经过可配置延迟
   （--freeze-delay / --thaw-delay）后才把 cgroup.events 的 frozen
   改成对应值，用来演示/验证服务确实在“等待 frozen 确认”，而不是
   写完 freeze 就当成功；
2. diagnostic.log 写入线程：仅当 cgroup.events frozen=0（冻结真正生效）
   时持续追加带序号的日志；冻结期间停笔，解冻后继续追加。

用法：
    python -m scripts.sample_group init --cgroup-root ./sample-cgroups \
        --rel ci/runner-diag --cgroup-id 424242 --work-root ./sample-work

    python -m scripts.sample_group run --cgroup-root ./sample-cgroups \
        --rel ci/runner-diag --cgroup-id 424242 --work-root ./sample-work \
        --freeze-delay 1.5 --thaw-delay 0.8
"""

from __future__ import annotations

import argparse
import os
import signal
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

DIAGNOSTIC_NAME = "diagnostic.log"

DEFAULT_EVENTS_LOCAL = (
    "low 0\n"
    "high 0\n"
    "max 0\n"
    "oom 0\n"
    "oom_kill 0\n"
    "oom_group_kill 0\n"
)


def atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def init_sample_group(
    cgroup_root: str | Path,
    rel: str,
    cgroup_id: int,
    work_root: str | Path | None = None,
    seed_lines: int = 5,
) -> tuple[Path, Path | None]:
    """创建模拟组与运行器工作目录，返回 (组目录, diagnostic.log 路径)。"""
    group_dir = Path(cgroup_root) / rel
    group_dir.mkdir(parents=True, exist_ok=True)
    (group_dir / ".cgroup_id").write_text(str(int(cgroup_id)), encoding="utf-8")
    atomic_write_text(group_dir / "cgroup.freeze", "0\n")
    atomic_write_text(group_dir / "cgroup.events", "populated 1\nfrozen 0\n")
    (group_dir / "memory.events.local").write_text(
        DEFAULT_EVENTS_LOCAL, encoding="utf-8"
    )

    diag_path: Path | None = None
    if work_root is not None:
        work_dir = Path(work_root) / str(int(cgroup_id))
        work_dir.mkdir(parents=True, exist_ok=True)
        diag_path = work_dir / DIAGNOSTIC_NAME
        if not diag_path.exists():
            now = datetime.now(timezone.utc).isoformat()
            with open(diag_path, "w", encoding="utf-8") as fh:
                for seq in range(1, seed_lines + 1):
                    fh.write(
                        f"{now} seq={seq:08d} boot "
                        "sample runner diagnostic seed line\n"
                    )
    return group_dir, diag_path


def _read_freeze_desired(group_dir: Path) -> int | None:
    try:
        return int((group_dir / "cgroup.freeze").read_text().strip())
    except (OSError, ValueError):
        return None


def _read_frozen(group_dir: Path) -> int | None:
    try:
        for line in (group_dir / "cgroup.events").read_text().splitlines():
            if line.startswith("frozen"):
                return int(line.split()[1])
    except (OSError, ValueError, IndexError):
        return None
    return None


def _write_events(group_dir: Path, frozen: int, populated: int = 1) -> None:
    atomic_write_text(
        group_dir / "cgroup.events",
        f"populated {populated}\nfrozen {frozen}\n",
    )


class SampleGroupSim:
    """在后台线程中运行 freeze 延迟调和与 diagnostic.log 追加。"""

    def __init__(
        self,
        cgroup_root: str | Path,
        rel: str,
        cgroup_id: int,
        work_root: str | Path | None = None,
        freeze_delay: float = 1.0,
        thaw_delay: float | None = None,
        write_interval: float = 0.1,
        tick: float = 0.03,
        writer: bool = True,
    ):
        self.cgroup_root = Path(cgroup_root)
        self.rel = rel
        self.group_dir = self.cgroup_root / rel
        self.cgroup_id = int(cgroup_id)
        self.work_root = Path(work_root) if work_root is not None else None
        self.diag_path = (
            self.work_root / str(self.cgroup_id) / DIAGNOSTIC_NAME
            if self.work_root is not None
            else None
        )
        self.freeze_delay = float(freeze_delay)
        self.thaw_delay = float(
            self.freeze_delay if thaw_delay is None else thaw_delay
        )
        self.write_interval = float(write_interval)
        self.tick = float(tick)
        self.writer_enabled = writer
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []

    def initialize(self) -> tuple[Path, Path | None]:
        return init_sample_group(
            self.cgroup_root, self.rel, self.cgroup_id, self.work_root
        )

    def start(self) -> "SampleGroupSim":
        self._stop.clear()
        if self.writer_enabled and self.diag_path is not None:
            t = threading.Thread(target=self._write_loop, daemon=True)
            t.start()
            self._threads.append(t)
        t2 = threading.Thread(target=self._reconcile_loop, daemon=True)
        t2.start()
        self._threads.append(t2)
        return self

    def stop(self, timeout: float = 3.0) -> None:
        self._stop.set()
        for t in self._threads:
            t.join(timeout=timeout)
        self._threads.clear()

    def __enter__(self) -> "SampleGroupSim":
        return self.start()

    def __exit__(self, *exc: object) -> None:
        self.stop()

    # ------------------------------------------------------------------

    def _reconcile_loop(self) -> None:
        pending_target: int | None = None
        pending_since = 0.0
        while not self._stop.is_set():
            desired = _read_freeze_desired(self.group_dir)
            current = _read_frozen(self.group_dir)
            if desired is None or current is None:
                time.sleep(self.tick)
                continue

            if desired == current:
                pending_target = None
            else:
                now = time.monotonic()
                if pending_target != desired:
                    pending_target = desired
                    pending_since = now
                delay = self.freeze_delay if desired == 1 else self.thaw_delay
                if now - pending_since >= delay:
                    # 提交前再核对一次期望值，防止延迟窗口内 1->0 翻转后误冻结
                    latest = _read_freeze_desired(self.group_dir)
                    if latest == desired:
                        _write_events(self.group_dir, frozen=desired)
                        pending_target = None
            time.sleep(self.tick)

    def _write_loop(self) -> None:
        assert self.diag_path is not None
        self.diag_path.parent.mkdir(parents=True, exist_ok=True)
        seq = 0
        while not self._stop.is_set():
            frozen = _read_frozen(self.group_dir)
            if frozen == 0:
                seq += 1
                now = datetime.now(timezone.utc).isoformat()
                line = (
                    f"{now} seq={seq:08d} pid=4242 "
                    "compiling diagnostic bundle; "
                    "the quick brown fox jumps over the lazy dog 0123456789\n"
                )
                try:
                    with open(self.diag_path, "a", encoding="utf-8") as fh:
                        fh.write(line)
                        fh.flush()
                        os.fsync(fh.fileno())
                except OSError:
                    pass
            self._stop.wait(self.write_interval)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="样例 cgroup 组 / 模拟运行器")
    sub = parser.add_subparsers(dest="cmd", required=True)

    def add_common(p: argparse.ArgumentParser) -> None:
        p.add_argument("--cgroup-root", required=True)
        p.add_argument("--rel", required=True)
        p.add_argument("--cgroup-id", required=True, type=int)
        p.add_argument("--work-root", default=None)

    p_init = sub.add_parser("init", help="创建样例组与 diagnostic.log")
    add_common(p_init)

    p_run = sub.add_parser("run", help="创建并持续运行延迟调和 + 日志写入")
    add_common(p_run)
    p_run.add_argument("--freeze-delay", type=float, default=1.5)
    p_run.add_argument("--thaw-delay", type=float, default=0.8)
    p_run.add_argument("--write-interval", type=float, default=0.1)
    p_run.add_argument("--tick", type=float, default=0.03)
    p_run.add_argument("--no-writer", action="store_true")
    p_run.add_argument(
        "--max-runtime",
        type=float,
        default=0.0,
        help=">0 时运行该秒数后自行退出（测试/一次性演示用），0 表示一直运行",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if args.cmd == "init":
        group_dir, diag = init_sample_group(
            args.cgroup_root, args.rel, args.cgroup_id, args.work_root
        )
        print(f"initialized group={group_dir} diagnostic={diag}")
        return 0

    # run
    root = Path(args.cgroup_root).resolve()
    sim = SampleGroupSim(
        cgroup_root=root,
        rel=args.rel,
        cgroup_id=args.cgroup_id,
        work_root=args.work_root,
        freeze_delay=args.freeze_delay,
        thaw_delay=args.thaw_delay,
        write_interval=args.write_interval,
        tick=args.tick,
        writer=not args.no_writer,
    )
    sim.initialize()
    sim.start()
    print(
        f"sample group running: {root / args.rel} id={args.cgroup_id} "
        f"freeze_delay={args.freeze_delay}s thaw_delay={args.thaw_delay}s",
        flush=True,
    )

    stop = threading.Event()

    def _handle(signum: int, _frame: object) -> None:
        print(f"received signal {signum}, stopping", flush=True)
        stop.set()

    signal.signal(signal.SIGTERM, _handle)
    signal.signal(signal.SIGINT, _handle)

    if args.max_runtime and args.max_runtime > 0:
        def _timeout_stop() -> None:
            stop.wait(timeout=args.max_runtime)
            stop.set()

        threading.Thread(target=_timeout_stop, daemon=True).start()

    try:
        while not stop.is_set():
            time.sleep(0.2)
    finally:
        sim.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())

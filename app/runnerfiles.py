"""运行器工作根目录中的诊断文件读取层。

目录约定（需求）：
    <work_root>/<cgroup_id>/diagnostic.log

运行器按组 ID 在工作根目录下分开存放文件；取样时只取组内进程写的
普通文件 diagnostic.log，最多读取 1 MiB。

安全要点：
- cgroup_id 是内核/模拟层给出的整数，路径分量不可被构造为 ``..``；
- 组 ID 目录与 diagnostic.log 都拒绝符号链接；
- 最终以 ``open(..., O_NOFOLLOW)`` + ``fstat`` 确认是普通文件，
  拒绝目录/FIFO/socket/设备；
- 读取上限硬截断为 settings.sample_max_bytes（默认 1 MiB），
  多读 1 字节用于判断是否发生截断。
"""

from __future__ import annotations

import os
import stat
from dataclasses import dataclass
from pathlib import Path

DIAGNOSTIC_FILENAME = "diagnostic.log"


class DiagnosticFileError(OSError):
    """诊断文件不可读的基类。"""


class DiagnosticFileNotFound(DiagnosticFileError, FileNotFoundError):
    """<work_root>/<id>/diagnostic.log 不存在。"""


class DiagnosticFileNotRegular(DiagnosticFileError):
    """diagnostic.log 不是普通文件（符号链接/目录/FIFO/设备等）。"""


@dataclass(frozen=True)
class DiagnosticCopy:
    content: bytes
    original_size: int          # fstat 得到的原始大小
    bytes_read: int             # 实际读入字节数（<= max_bytes）
    max_bytes: int              # 本次读取上限
    truncated: bool             # 原文件是否超过上限
    path: str


class RunnerFileReader:
    def __init__(self, work_root: str | os.PathLike[str], max_bytes: int = 1 << 20):
        self._root = Path(work_root)
        self._max_bytes = int(max_bytes)

    @property
    def root(self) -> Path:
        return self._root

    def group_dir(self, cgroup_id: int) -> Path:
        cid = int(cgroup_id)
        if cid < 0:
            raise ValueError(f"非法 cgroup_id: {cgroup_id!r}")
        return self._root / str(cid)

    def diagnostic_path(self, cgroup_id: int) -> Path:
        return self.group_dir(cgroup_id) / DIAGNOSTIC_FILENAME

    def _ensure_safe_group_dir(self, group_dir: Path) -> None:
        """组 ID 目录本身不能是符号链接，且解析后必须仍在工作根内。"""
        try:
            lst = group_dir.lstat()
        except FileNotFoundError as exc:
            raise DiagnosticFileNotFound(str(group_dir)) from exc
        if stat.S_ISLNK(lst.st_mode):
            raise DiagnosticFileNotRegular(
                f"组 ID 目录不允许是符号链接: {group_dir}"
            )
        if not stat.S_ISDIR(lst.st_mode):
            raise DiagnosticFileNotRegular(f"组 ID 路径不是目录: {group_dir}")
        root_resolved = self._root.resolve()
        if group_dir.resolve().parent != root_resolved:
            # 正常布局下 group_dir.resolve() 的父目录就是 work_root
            raise DiagnosticFileNotRegular(f"组 ID 目录越界: {group_dir}")

    def read_diagnostic(self, cgroup_id: int) -> DiagnosticCopy:
        """读取指定组的 diagnostic.log（同步阻塞实现，调用方放线程池）。"""
        group_dir = self.group_dir(cgroup_id)
        self._ensure_safe_group_dir(group_dir)
        path = group_dir / DIAGNOSTIC_FILENAME

        flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0)
        if hasattr(os, "O_NOFOLLOW"):
            flags |= os.O_NOFOLLOW
        try:
            fd = os.open(path, flags)
        except FileNotFoundError as exc:
            raise DiagnosticFileNotFound(str(path)) from exc
        except OSError as exc:
            # Linux 下 O_NOFOLLOW 命中符号链接为 ELOOP
            if isinstance(exc, FileNotFoundError):
                raise DiagnosticFileNotFound(str(path)) from exc
            raise DiagnosticFileNotRegular(f"{path} 无法作为普通文件打开: {exc}") from exc

        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                raise DiagnosticFileNotRegular(f"{path} 不是普通文件")
            original_size = int(st.st_size)

            cap = self._max_bytes
            chunks: list[bytes] = []
            remaining = cap + 1  # 多取 1 字节判断截断
            total = 0
            while remaining > 0:
                chunk = os.read(fd, min(1024 * 1024, remaining))
                if not chunk:
                    break
                chunks.append(chunk)
                total += len(chunk)
                remaining -= len(chunk)
            raw = b"".join(chunks)
            truncated = total > cap or original_size > cap
            content = raw[:cap]
            return DiagnosticCopy(
                content=content,
                original_size=original_size,
                bytes_read=len(content),
                max_bytes=cap,
                truncated=truncated,
                path=str(path),
            )
        finally:
            os.close(fd)

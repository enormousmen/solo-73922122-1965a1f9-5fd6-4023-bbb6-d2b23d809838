"""cgroup v2 读取层。

关键设计：**cgroup 身份用“组目录 inode 号”标识，而不是路径字符串**。
同一路径的组被删除重建后，路径相同但 inode 变了，属于另一个组；
只凭路径会把新组的 memory.events.local 读数算到旧构建头上。
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from .config import Settings


class CgroupNotFoundError(FileNotFoundError):
    """目标 cgroup 组已不存在（被删组）。"""


class CgroupEventsUnreadableError(OSError):
    """组存在但 memory.events.local 不可读。"""


class CgroupIdentityChangedError(RuntimeError):
    """同路径上的组已不是当初钉住身份的那个组（删旧建新）。

    任何旧操作在写 cgroup.freeze（尤其是解冻 0）之前发现身份变化，
    都必须立即中止，绝不能改动新组。
    """

    def __init__(self, path: str, expected_id: int | None, actual_id: int | None):
        self.path = path
        self.expected_id = expected_id
        self.actual_id = actual_id
        super().__init__(
            f"cgroup 路径 {path!r} 身份已变化：期望 cgroup_id={expected_id}，"
            f"实测={actual_id}；旧操作不得作用于新组"
        )


# 本地模拟组的“代际标识”文件名。
# 真实 cgroup kernfs 上组身份就是目录 inode（cgroup ID）且运行期不复用；
# 普通文件系统（overlay/tmpfs）删目录后会立刻复用 inode，
# 因此模拟样例组在创建时写入该文件保存唯一 ID，读取层优先采用。
SIM_ID_FILE = ".cgroup_id"


@dataclass(frozen=True)
class CgroupInspection:
    cgroup_path: str       # 相对根的规范化路径，如 ci/build-123
    absolute_path: str     # 组目录绝对路径
    cgroup_id: int         # 组目录 inode 号（内核 cgroup ID 与该 inode 同号）
    oom_kill: int          # memory.events.local 中的 oom_kill
    raw_content: str       # memory.events.local 原始文本，作为证据保留


class CgroupReader:
    def __init__(self, settings: Settings):
        self._root = Path(settings.cgroup_root).resolve()

    @property
    def root(self) -> Path:
        return self._root

    def _resolve_group_dir(self, rel_path: str) -> Path:
        """把相对路径解析到 cgroup 根之下，禁止路径穿越。"""
        rel = PurePosixPath(rel_path)
        if rel.is_absolute():
            rel = PurePosixPath(*rel.parts[1:])
        parts = [p for p in rel.parts if p not in ("", ".")]
        if not parts or ".." in parts:
            raise ValueError(f"非法 cgroup 路径: {rel_path!r}")
        group_dir = (self._root.joinpath(*parts)).resolve()
        # 解析后必须仍在 cgroup 根目录内
        if group_dir != self._root and self._root not in group_dir.parents:
            raise ValueError(f"cgroup 路径越界: {rel_path!r}")
        return group_dir

    @staticmethod
    def parse_events_local(raw: str) -> dict[str, int]:
        """解析 memory.events.local（逐行 ``key value``）。

        典型内容：
            low 0
            high 0
            max 0
            oom 0
            oom_kill 0
            oom_group_kill 0
        """
        result: dict[str, int] = {}
        for lineno, line in enumerate(raw.splitlines(), start=1):
            line = line.strip()
            if not line:
                continue
            pieces = line.split()
            if len(pieces) != 2:
                raise ValueError(f"无法解析第 {lineno} 行: {line!r}")
            key, value = pieces
            try:
                result[key] = int(value)
            except ValueError as exc:
                raise ValueError(f"第 {lineno} 行计数不是整数: {line!r}") from exc
        if "oom_kill" not in result:
            raise ValueError("memory.events.local 中缺少 oom_kill 字段")
        return result

    def _read_cgroup_id(self, group_dir: Path, st: os.stat_result | None = None) -> int:
        """读取组身份：模拟代际标识优先，否则回退目录 inode（真实 cgroup ID）。"""
        if st is None:
            st = group_dir.stat()
        sim_id_file = group_dir / SIM_ID_FILE
        if sim_id_file.is_file():
            try:
                return int(sim_id_file.read_text(encoding="utf-8").strip())
            except (ValueError, OSError) as exc:
                raise CgroupEventsUnreadableError(
                    f"{sim_id_file} 内容非法: {exc}"
                ) from exc
        return st.st_ino

    def identify(self, rel_path: str) -> tuple[Path, int]:
        """实测路径当前对应的组目录与 cgroup_id；组不存在抛 CgroupNotFoundError。"""
        group_dir = self._resolve_group_dir(rel_path)
        try:
            st = group_dir.stat()
        except FileNotFoundError as exc:
            raise CgroupNotFoundError(str(group_dir)) from exc
        return group_dir, self._read_cgroup_id(group_dir, st)

    def inspect(self, rel_path: str) -> CgroupInspection:
        """读取一个 cgroup 组的当前状态；组不存在时抛 CgroupNotFoundError。"""
        group_dir = self._resolve_group_dir(rel_path)
        try:
            st = group_dir.stat()
        except FileNotFoundError as exc:
            raise CgroupNotFoundError(str(group_dir)) from exc

        cgroup_id = self._read_cgroup_id(group_dir, st)

        events_file = group_dir / "memory.events.local"
        try:
            raw = events_file.read_text(encoding="utf-8")
        except FileNotFoundError as exc:
            # 组目录还在但控制文件缺失，通常是尚未完成初始化或已被删
            raise CgroupNotFoundError(str(events_file)) from exc
        except OSError as exc:
            raise CgroupEventsUnreadableError(str(events_file)) from exc

        counters = self.parse_events_local(raw)
        normalized = os.path.relpath(group_dir, self._root)
        return CgroupInspection(
            cgroup_path=normalized,
            absolute_path=str(group_dir),
            cgroup_id=cgroup_id,
            oom_kill=counters["oom_kill"],
            raw_content=raw,
        )

    # ------------------------------------------------------------------
    # cgroup.freeze / cgroup.events（诊断取样）
    # ------------------------------------------------------------------

    @staticmethod
    def parse_key_value_events(raw: str) -> dict[str, int]:
        """解析通用 cgroup events 文件（逐行 ``key value``），容忍空行。"""
        result: dict[str, int] = {}
        for line in raw.splitlines():
            line = line.strip()
            if not line:
                continue
            pieces = line.split()
            if len(pieces) != 2:
                raise ValueError(f"无法解析的事件行: {line!r}")
            result[pieces[0]] = int(pieces[1])
        return result

    def read_freeze_state(self, rel_path: str) -> "FreezeState":
        """读取 cgroup.events 的 frozen/populated 与当前身份。

        文件瞬时不可读（例如模拟器正在原子替换）时抛 OSError/ValueError，
        调用方在截止时间内应当重试。
        """
        group_dir, cgroup_id = self.identify(rel_path)
        events_file = group_dir / "cgroup.events"
        raw = events_file.read_text(encoding="utf-8")
        events = self.parse_key_value_events(raw)
        if "frozen" not in events:
            raise ValueError("cgroup.events 中缺少 frozen 字段")
        desired: int | None = None
        freeze_file = group_dir / "cgroup.freeze"
        try:
            desired = int(freeze_file.read_text(encoding="utf-8").strip())
        except (FileNotFoundError, ValueError, OSError):
            desired = None
        return FreezeState(
            cgroup_id=cgroup_id,
            frozen=bool(events["frozen"]),
            populated=bool(events.get("populated", 1)),
            desired_freeze=desired,
            raw_events=raw,
        )

    def write_freeze(
        self, rel_path: str, freeze: bool, expected_cgroup_id: int | None
    ) -> int:
        """写 cgroup.freeze，写前强制核对组身份。

        - 组不存在：CgroupNotFoundError
        - 同路径身份与 expected_cgroup_id 不同：CgroupIdentityChangedError，
          且**绝不写入**（保护同路径新组不被旧操作解冻/冻结）
        - expected_cgroup_id 为 None 时不做身份钉住（不推荐）
        返回实测 cgroup_id。
        """
        group_dir, cgroup_id = self.identify(rel_path)
        if expected_cgroup_id is not None and cgroup_id != expected_cgroup_id:
            raise CgroupIdentityChangedError(rel_path, expected_cgroup_id, cgroup_id)
        freeze_file = group_dir / "cgroup.freeze"
        try:
            with open(freeze_file, "w", encoding="utf-8") as fh:
                fh.write("1\n" if freeze else "0\n")
                fh.flush()
                os.fsync(fh.fileno())
        except FileNotFoundError as exc:
            raise CgroupNotFoundError(str(freeze_file)) from exc
        return cgroup_id


@dataclass(frozen=True)
class FreezeState:
    cgroup_id: int
    frozen: bool
    populated: bool
    desired_freeze: int | None
    raw_events: str

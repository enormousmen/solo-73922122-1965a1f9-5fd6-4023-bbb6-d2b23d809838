"""SQLite 持久化层（aiosqlite，WAL 模式）。

存储三类数据：
- builds：构建主档（组路径、组 ID、生命周期状态、最终结论，结论可重算）
- readings：每一次有效读数（只存与开工组同 ID 的读数，换组读数绝不入库）
- events：通知与采样过程中的异常/审计事件（重复通知、换组、删组、计数回退等）

读数表 append-only：任何重复通知都不会 UPDATE/DELETE 既有读数，
因此重复 start 不可能重置基线或结论。
"""

from __future__ import annotations

import aiosqlite

SCHEMA = """
CREATE TABLE IF NOT EXISTS builds (
    build_id        TEXT PRIMARY KEY,
    cgroup_path     TEXT,
    cgroup_id       INTEGER,
    started_at      TEXT,
    finished_at     TEXT,
    start_notified  INTEGER NOT NULL DEFAULT 0,
    finish_notified INTEGER NOT NULL DEFAULT 0,
    status          TEXT,
    reason_code     TEXT,
    reason          TEXT,
    baseline_oom_kill INTEGER,
    max_oom_kill    INTEGER,
    evidence_files  TEXT NOT NULL DEFAULT '[]'
);

CREATE TABLE IF NOT EXISTS readings (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    build_id    TEXT NOT NULL,
    kind        TEXT NOT NULL,           -- start / sample / finish
    source      TEXT NOT NULL,           -- notification / sampler
    cgroup_path TEXT NOT NULL,
    cgroup_id   INTEGER NOT NULL,
    oom_kill    INTEGER NOT NULL,
    raw_content TEXT NOT NULL,
    created_at  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    FOREIGN KEY (build_id) REFERENCES builds(build_id)
);
CREATE INDEX IF NOT EXISTS idx_readings_build ON readings(build_id, id);

CREATE TABLE IF NOT EXISTS events (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    build_id    TEXT NOT NULL,
    event_type  TEXT NOT NULL,
    cgroup_path TEXT,
    cgroup_id   INTEGER,
    detail      TEXT NOT NULL,
    created_at  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    FOREIGN KEY (build_id) REFERENCES builds(build_id)
);
CREATE INDEX IF NOT EXISTS idx_events_build ON events(build_id, id);

-- 诊断日志取样操作。状态必须持久化，使得“解冻尚未确认”时
-- 服务被杀/重启后仍能找到待恢复操作并继续解冻。
CREATE TABLE IF NOT EXISTS diagnostic_samples (
    id                    INTEGER PRIMARY KEY AUTOINCREMENT,
    uid                   TEXT NOT NULL UNIQUE,
    build_id              TEXT NOT NULL,
    cgroup_path           TEXT,
    cgroup_id             INTEGER,              -- 钉住的原始组身份
    status                TEXT NOT NULL,        -- 见 diagnostic.DS_*
    phase                 TEXT,                -- 更细的内部阶段
    reason_code           TEXT,
    reason                TEXT,
    pending_final_status  TEXT,                 -- 解冻确认后应落的终态 complete/aborted/failed
    copy_path             TEXT,                 -- 持久化副本路径（未丢弃时）
    copy_available        INTEGER NOT NULL DEFAULT 0,
    size_bytes            INTEGER,
    original_size_bytes   INTEGER,
    truncated             INTEGER NOT NULL DEFAULT 0,
    sha256                TEXT,
    freeze_wait_seconds   REAL,
    attempts              INTEGER NOT NULL DEFAULT 1,
    created_at            TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    updated_at            TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    completed_at          TEXT
);
CREATE INDEX IF NOT EXISTS idx_diag_build ON diagnostic_samples(build_id, id);
CREATE INDEX IF NOT EXISTS idx_diag_status ON diagnostic_samples(status);
"""


class Database:
    def __init__(self, path: str):
        self._path = path
        self._db: aiosqlite.Connection | None = None

    async def connect(self) -> None:
        import os

        if self._db is not None:
            return  # 幂等：多个服务组件共享同一个 Database 实例
        parent = os.path.dirname(os.path.abspath(self._path))
        os.makedirs(parent, exist_ok=True)
        self._db = await aiosqlite.connect(self._path)
        self._db.row_factory = aiosqlite.Row
        await self._db.execute("PRAGMA journal_mode=WAL")
        await self._db.execute("PRAGMA foreign_keys=ON")
        await self._db.execute("PRAGMA synchronous=NORMAL")
        await self._db.executescript(SCHEMA)
        await self._db.commit()

    async def close(self) -> None:
        if self._db is not None:
            await self._db.close()
            self._db = None

    @property
    def conn(self) -> aiosqlite.Connection:
        assert self._db is not None, "Database 尚未 connect()"
        return self._db

    # ---------- builds ----------

    async def ensure_build(self, build_id: str) -> None:
        await self.conn.execute(
            "INSERT OR IGNORE INTO builds(build_id) VALUES (?)", (build_id,)
        )
        await self.conn.commit()

    async def get_build(self, build_id: str) -> aiosqlite.Row | None:
        async with self.conn.execute(
            "SELECT * FROM builds WHERE build_id=?", (build_id,)
        ) as cur:
            return await cur.fetchone()

    async def list_builds(self) -> list[aiosqlite.Row]:
        async with self.conn.execute(
            "SELECT * FROM builds ORDER BY rowid DESC"
        ) as cur:
            return list(await cur.fetchall())

    async def list_active_build_ids(self) -> list[str]:
        async with self.conn.execute(
            "SELECT build_id FROM builds WHERE finished_at IS NULL ORDER BY rowid"
        ) as cur:
            rows = await cur.fetchall()
        return [r["build_id"] for r in rows]

    async def mark_lifecycle(
        self, build_id: str, lifecycle: str, cgroup_path: str, cgroup_id: int
    ) -> None:
        if lifecycle == "start":
            await self.conn.execute(
                """
                UPDATE builds SET
                    cgroup_path=COALESCE(cgroup_path, ?),
                    cgroup_id=COALESCE(cgroup_id, ?),
                    started_at=COALESCE(started_at, strftime('%Y-%m-%dT%H:%M:%fZ','now')),
                    start_notified=1
                WHERE build_id=?
                """,
                (cgroup_path, cgroup_id, build_id),
            )
        else:
            await self.conn.execute(
                """
                UPDATE builds SET
                    finished_at=COALESCE(finished_at, strftime('%Y-%m-%dT%H:%M:%fZ','now')),
                    finish_notified=1
                WHERE build_id=?
                """,
                (build_id,),
            )
        await self.conn.commit()

    async def update_conclusion(
        self,
        build_id: str,
        status: str,
        reason_code: str | None,
        reason: str,
        baseline: int | None,
        maximum: int | None,
        evidence_files: str,
    ) -> None:
        await self.conn.execute(
            """
            UPDATE builds SET status=?, reason_code=?, reason=?,
                baseline_oom_kill=?, max_oom_kill=?, evidence_files=?
            WHERE build_id=?
            """,
            (status, reason_code, reason, baseline, maximum, evidence_files, build_id),
        )
        await self.conn.commit()

    # ---------- readings（append-only）----------

    async def insert_reading(
        self,
        build_id: str,
        kind: str,
        source: str,
        cgroup_path: str,
        cgroup_id: int,
        oom_kill: int,
        raw_content: str,
    ) -> int:
        cur = await self.conn.execute(
            """
            INSERT INTO readings(build_id, kind, source, cgroup_path, cgroup_id,
                                 oom_kill, raw_content)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (build_id, kind, source, cgroup_path, cgroup_id, oom_kill, raw_content),
        )
        await self.conn.commit()
        return cur.lastrowid

    async def list_readings(self, build_id: str) -> list[aiosqlite.Row]:
        async with self.conn.execute(
            "SELECT * FROM readings WHERE build_id=? ORDER BY id", (build_id,)
        ) as cur:
            return list(await cur.fetchall())

    # ---------- events ----------

    async def insert_event(
        self,
        build_id: str,
        event_type: str,
        detail: str,
        cgroup_path: str | None = None,
        cgroup_id: int | None = None,
    ) -> int:
        cur = await self.conn.execute(
            """
            INSERT INTO events(build_id, event_type, cgroup_path, cgroup_id, detail)
            VALUES (?, ?, ?, ?, ?)
            """,
            (build_id, event_type, cgroup_path, cgroup_id, detail),
        )
        await self.conn.commit()
        return cur.lastrowid

    async def list_events(self, build_id: str) -> list[aiosqlite.Row]:
        async with self.conn.execute(
            "SELECT * FROM events WHERE build_id=? ORDER BY id", (build_id,)
        ) as cur:
            return list(await cur.fetchall())

    # ---------- diagnostic samples ----------

    _DIAG_UPDATABLE = {
        "status",
        "phase",
        "reason_code",
        "reason",
        "pending_final_status",
        "copy_path",
        "copy_available",
        "size_bytes",
        "original_size_bytes",
        "truncated",
        "sha256",
        "freeze_wait_seconds",
        "attempts",
        "cgroup_path",
        "cgroup_id",
        "completed_at",
        "updated_at",
    }

    async def insert_diagnostic_sample(self, fields: dict) -> int:
        cols = ["uid", "build_id", "status"]
        vals = [fields["uid"], fields["build_id"], fields["status"]]
        for key in (
            "phase",
            "cgroup_path",
            "cgroup_id",
            "reason_code",
            "reason",
            "pending_final_status",
        ):
            if key in fields:
                cols.append(key)
                vals.append(fields[key])
        placeholders = ", ".join("?" for _ in cols)
        async with self.conn.execute(
            f"INSERT INTO diagnostic_samples ({', '.join(cols)}) "
            f"VALUES ({placeholders})",
            vals,
        ) as cur:
            pk = cur.lastrowid
        await self.conn.commit()
        return pk

    async def update_diagnostic_sample(self, sample_id: int, **fields) -> None:
        if not fields:
            return
        unknown = set(fields) - self._DIAG_UPDATABLE
        if unknown:
            raise ValueError(f"不可更新的取样字段: {sorted(unknown)}")
        sets = ", ".join(f"{k}=?" for k in fields)
        values = list(fields.values())
        # 每次状态推进都刷新 updated_at（除非调用方显式给了）
        if "updated_at" not in fields:
            sets += ", updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now')"
        values.append(sample_id)
        await self.conn.execute(
            f"UPDATE diagnostic_samples SET {sets} WHERE id=?", values
        )
        await self.conn.commit()

    async def get_diagnostic_sample(
        self, ref: "int | str"
    ) -> aiosqlite.Row | None:
        """按数字主键或 uid 查询。"""
        if isinstance(ref, int) or (isinstance(ref, str) and ref.isdigit()):
            async with self.conn.execute(
                "SELECT * FROM diagnostic_samples WHERE id=?", (int(ref),)
            ) as cur:
                row = await cur.fetchone()
            if row is not None:
                return row
        async with self.conn.execute(
            "SELECT * FROM diagnostic_samples WHERE uid=?", (str(ref),)
        ) as cur:
            return await cur.fetchone()

    async def get_active_sample_for_build(
        self, build_id: str, terminal_statuses: tuple[str, ...]
    ) -> aiosqlite.Row | None:
        placeholders = ", ".join("?" for _ in terminal_statuses)
        async with self.conn.execute(
            f"""
            SELECT * FROM diagnostic_samples
            WHERE build_id=? AND status NOT IN ({placeholders})
            ORDER BY id DESC LIMIT 1
            """,
            (build_id, *terminal_statuses),
        ) as cur:
            return await cur.fetchone()

    async def list_diagnostic_samples(
        self, build_id: str | None = None, limit: int = 100
    ) -> list[aiosqlite.Row]:
        if build_id is not None:
            async with self.conn.execute(
                "SELECT * FROM diagnostic_samples WHERE build_id=? "
                "ORDER BY id DESC LIMIT ?",
                (build_id, limit),
            ) as cur:
                return list(await cur.fetchall())
        async with self.conn.execute(
            "SELECT * FROM diagnostic_samples ORDER BY id DESC LIMIT ?", (limit,)
        ) as cur:
            return list(await cur.fetchall())

    async def list_pending_samples(
        self, terminal_statuses: tuple[str, ...]
    ) -> list[aiosqlite.Row]:
        placeholders = ", ".join("?" for _ in terminal_statuses)
        async with self.conn.execute(
            f"SELECT * FROM diagnostic_samples WHERE status NOT IN ({placeholders}) "
            "ORDER BY id",
            terminal_statuses,
        ) as cur:
            return list(await cur.fetchall())

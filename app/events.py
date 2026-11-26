"""进程内构建生命周期事件总线。

诊断取样进行中需要尽快感知“构建退出”：运行器的 finish 通知进入
OomService 后会通过本总线唤醒正在等待 frozen 的取样协程。

只做进程内唤醒；跨进程/重启的状态一律以 SQLite 与持久化的
diagnostic_samples 行为准。
"""

from __future__ import annotations

import asyncio


class BuildEventHub:
    def __init__(self) -> None:
        self._finish_events: dict[str, asyncio.Event] = {}

    def finish_event(self, build_id: str) -> asyncio.Event:
        event = self._finish_events.get(build_id)
        if event is None:
            event = asyncio.Event()
            self._finish_events[build_id] = event
        return event

    def notify_finish(self, build_id: str) -> None:
        """finish 通知处理完成后调用；唤醒所有等待该构建退出的协程。"""
        self.finish_event(build_id).set()

    def clear(self, build_id: str) -> None:
        event = self._finish_events.pop(build_id, None)
        if event is not None:
            event.clear()

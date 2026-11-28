"""结算服务的进程内共享状态：调试窗口注册表 + 请求注册表。

设计要点（对应需求）：
- 窗口归属结算进程，管理服务关闭/重启不影响窗口倒计时与结算处理。
- 同一时刻最多一个有效窗口：为新订单开窗口会立即作废旧窗口，
  在途请求即刻失去旧窗口资格（资格在日志真正出队时再次校验）。
- 请求只在“开始处理”的瞬间绑定当时的有效窗口；旧请求不能加入新窗口。
"""
from __future__ import annotations

import threading
import time
import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class RequestStatus(str, Enum):
    QUEUED = "queued"        # 已接单，尚未开始处理
    RUNNING = "running"      # 处理中
    PAUSED = "paused"        # 被值班员手动暂停
    DONE = "done"            # 正常完成
    FAILED = "failed"        # 处理失败（如超时模拟）


@dataclass
class Window:
    """一次临时 DEBUG 调试窗口。"""

    window_id: str
    order_id: str
    started_at: float          # monotonic 时间，用于倒计时
    expires_at: float          # monotonic 到期时间
    wall_started_at: float     # 墙上时钟，仅用于展示
    wall_expires_at: float
    reason: str = ""

    def is_active(self, now: Optional[float] = None) -> bool:
        return (now or time.monotonic()) < self.expires_at

    def remaining(self, now: Optional[float] = None) -> float:
        return max(0.0, self.expires_at - (now or time.monotonic()))

    def to_dict(self) -> dict:
        now = time.monotonic()
        return {
            "window_id": self.window_id,
            "order_id": self.order_id,
            "reason": self.reason,
            "started_at": self.wall_started_at,
            "expires_at": self.wall_expires_at,
            "remaining_seconds": round(self.remaining(now), 2),
            "active": self.is_active(now),
        }


@dataclass
class RequestRecord:
    """一笔结算请求的元数据（日志内容落盘到 logs/<req_id>.log）。"""

    request_id: str
    order_id: str
    status: RequestStatus
    created_at: float
    # 请求“开始处理”那一刻绑定的窗口；之后窗口切换不会改变该绑定
    bound_window_id: Optional[str] = None
    bound_order_id: Optional[str] = None
    # 该请求是否曾真正写出过 DEBUG 行（用于页面展示与测试断言）
    debug_written: bool = False
    debug_dropped: int = 0
    info_written: int = 0
    finished_at: Optional[float] = None
    error: Optional[str] = None
    # 暂停控制：线程在结算步骤间检查该事件
    pause_event: threading.Event = field(default_factory=threading.Event)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def to_dict(self) -> dict:
        with self.lock:
            return {
                "request_id": self.request_id,
                "order_id": self.order_id,
                "status": self.status.value,
                "created_at": self.created_at,
                "finished_at": self.finished_at,
                "bound_window_id": self.bound_window_id,
                "bound_order_id": self.bound_order_id,
                "debug_written": self.debug_written,
                "debug_dropped": self.debug_dropped,
                "info_written": self.info_written,
                "paused": self.pause_event.is_set(),
                "error": self.error,
            }


class WindowRegistry:
    """管理当前调试窗口，线程安全。"""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._current: Optional[Window] = None

    def open(self, order_id: str, duration_seconds: float, reason: str = "") -> Window:
        now = time.monotonic()
        wall = time.time()
        window = Window(
            window_id=uuid.uuid4().hex[:12],
            order_id=order_id,
            started_at=now,
            expires_at=now + max(1.0, float(duration_seconds)),
            wall_started_at=wall,
            wall_expires_at=wall + max(1.0, float(duration_seconds)),
            reason=reason,
        )
        with self._lock:
            old = self._current
            self._current = window
        if old is not None:
            # 旧窗口立即失效；在途请求在下次出队日志时即感知
            pass
        return window

    def current(self) -> Optional[Window]:
        with self._lock:
            if self._current is not None and not self._current.is_active():
                self._current = None
            return self._current

    def close(self) -> Optional[str]:
        """显式关闭当前窗口，返回被关闭的窗口 ID。在途请求即刻失去资格。"""
        with self._lock:
            old = self._current
            self._current = None
            return old.window_id if old else None

    def get(self, window_id: str) -> Optional[Window]:
        with self._lock:
            cur = self.current()
            return cur if cur is not None and cur.window_id == window_id else None

    def snapshot(self) -> Optional[dict]:
        cur = self.current()
        return cur.to_dict() if cur else None


class RequestRegistry:
    """所有结算请求的登记表，线程安全。"""

    def __init__(self, limit: int = 200) -> None:
        self._lock = threading.RLock()
        self._items: dict[str, RequestRecord] = {}
        self._limit = limit

    def add(self, record: RequestRecord) -> None:
        with self._lock:
            self._items[record.request_id] = record
            # 控制内存：淘汰最早的已完成记录
            if len(self._items) > self._limit:
                for rid in list(self._items.keys()):
                    if self._items[rid].status in (RequestStatus.DONE, RequestStatus.FAILED):
                        self._items.pop(rid, None)
                        break

    def get(self, request_id: str) -> Optional[RequestRecord]:
        with self._lock:
            return self._items.get(request_id)

    def list(self) -> list[dict]:
        with self._lock:
            records = sorted(self._items.values(), key=lambda r: r.created_at, reverse=True)
            return [r.to_dict() for r in records]

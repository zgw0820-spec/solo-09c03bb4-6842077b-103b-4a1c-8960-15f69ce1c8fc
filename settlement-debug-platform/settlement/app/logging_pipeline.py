"""日志写入管线。

关键语义：
- 业务线程只负责把日志记录放入有界队列，由单一后台写盘线程串行落盘，
  避免结算逻辑被磁盘 IO 阻塞。
- “暂停日志写入”是全局开关：暂停期间记录继续排队（队列深度可观测），
  不丢任何 INFO；恢复后按 FIFO 全部落盘。
- DEBUG 资格在“真正出队准备写盘”时才最终判定：
  只有记录绑定的窗口此刻仍是当前有效窗口才写盘，
  否则即使早已排队也丢弃（窗口到期 / 切换别的订单都会触发丢弃）。
"""
from __future__ import annotations

import os
import queue
import threading
import time
from dataclasses import dataclass
from typing import Optional

from .state import RequestRecord, RequestRegistry, WindowRegistry

INFO = "INFO"
DEBUG = "DEBUG"
WARNING = "WARNING"
ERROR = "ERROR"

_WRITE_LEVELS = {INFO, DEBUG, WARNING, ERROR}


@dataclass
class LogRecord:
    level: str
    request_id: str
    order_id: str
    message: str
    # 发出该记录时绑定的窗口；INFO 等始终落盘的级别为 None
    window_id: Optional[str]
    enqueued_at: float          # monotonic
    wall_time: float            # 落盘展示用墙上时间（入队时刻）


class LogPipeline:
    def __init__(
        self,
        log_dir: str,
        windows: WindowRegistry,
        requests: RequestRegistry,
        max_queue: int = 10000,
    ) -> None:
        self.log_dir = log_dir
        os.makedirs(self.log_dir, exist_ok=True)
        self._windows = windows
        self._requests = requests
        self._queue: queue.Queue[LogRecord] = queue.Queue(maxsize=max_queue)
        self._max_queue = max_queue

        # 全局“暂停日志写入”开关
        self.write_paused = threading.Event()
        self._stop = threading.Event()
        self._held: Optional[LogRecord] = None  # 暂停期间已取出但暂存的记录

        self._lock = threading.Lock()
        self.total_written = 0
        self.total_debug_dropped = 0
        self.total_enqueued = 0

        self._thread = threading.Thread(
            target=self._run, name="log-writer", daemon=True
        )

    # ------------------------------------------------------------------ 生命周期
    def start(self) -> None:
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        self._thread.join(timeout=timeout)

    # ------------------------------------------------------------------ 业务入口
    def emit(
        self,
        level: str,
        request_id: str,
        order_id: str,
        message: str,
        window_id: Optional[str] = None,
    ) -> bool:
        if level not in _WRITE_LEVELS:
            raise ValueError(f"unknown log level: {level}")
        record = LogRecord(
            level=level,
            request_id=request_id,
            order_id=order_id,
            message=message,
            window_id=window_id,
            enqueued_at=time.monotonic(),
            wall_time=time.time(),
        )
        try:
            # 队列满时业务线程短暂等待而非无限阻塞结算
            self._queue.put(record, timeout=2.0)
        except queue.Full:
            return False
        with self._lock:
            self.total_enqueued += 1
        return True

    def pause_writes(self) -> None:
        self.write_paused.set()

    def resume_writes(self) -> None:
        self.write_paused.clear()

    # ------------------------------------------------------------------ 统计/状态
    def stats(self) -> dict:
        held = 1 if self._held is not None else 0
        with self._lock:
            return {
                "write_paused": self.write_paused.is_set(),
                "queue_depth": self._queue.qsize() + held,
                "queue_capacity": self._max_queue,
                "total_enqueued": self.total_enqueued,
                "total_written": self.total_written,
                "total_debug_dropped": self.total_debug_dropped,
                "alive": self._thread.is_alive(),
            }

    def log_path(self, request_id: str) -> str:
        # 系统级事件（窗口开关等，不属于任何请求）统一写入 system.log
        if request_id == "-":
            return os.path.join(self.log_dir, "system.log")
        # 防目录穿越：请求号只允许字母数字-_
        safe = "".join(ch for ch in request_id if ch.isalnum() or ch in "-_")
        if not safe or safe != request_id:
            raise ValueError("invalid request_id")
        return os.path.join(self.log_dir, f"{safe}.log")

    def read_log(self, request_id: str) -> str:
        path = self.log_path(request_id)
        if not os.path.exists(path):
            return ""
        with open(path, "r", encoding="utf-8") as fh:
            return fh.read()

    # ------------------------------------------------------------------ 写盘线程
    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                record = self._queue.get(timeout=0.5)
            except queue.Empty:
                continue

            # 暂停写入：记录暂存本地（仍计入 queue_depth），恢复后重新判定资格
            if self.write_paused.is_set():
                self._held = record
                while self.write_paused.is_set() and not self._stop.is_set():
                    self.write_paused.wait(timeout=0.25)
                self._held = None
                if self._stop.is_set():
                    # 关停时尽量把剩余记录写完，INFO 不丢
                    self._write_or_drop(record)
                    break

            self._write_or_drop(record)

        # 优雅关停：排空队列，INFO 全部落盘；DEBUG 按当前资格处理
        while True:
            try:
                record = self._queue.get_nowait()
            except queue.Empty:
                break
            self._write_or_drop(record)

    def _write_or_drop(self, record: LogRecord) -> None:
        if record.level == DEBUG:
            # 资格最终判定：绑定窗口必须仍是当前有效窗口
            active = self._windows.get(record.window_id) if record.window_id else None
            if active is None:
                with self._lock:
                    self.total_debug_dropped += 1
                self._bump_counter(record.request_id, debug_dropped=True)
                return

        line = (
            f"{time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(record.wall_time))}"
            f".{int((record.wall_time % 1) * 1000):03d} "
            f"{record.level:<7} [{record.request_id}] order={record.order_id} "
            f"window={record.window_id or '-'} | {record.message}\n"
        )
        try:
            with open(self.log_path(record.request_id), "a", encoding="utf-8") as fh:
                fh.write(line)
                fh.flush()
                os.fsync(fh.fileno())
        except (OSError, ValueError):
            return

        with self._lock:
            self.total_written += 1
        if record.level == DEBUG:
            self._bump_counter(record.request_id, debug_written=True)
        else:
            self._bump_counter(record.request_id, info_written=True)

    def _bump_counter(self, request_id: str, **fields: bool) -> None:
        rec: Optional[RequestRecord] = self._requests.get(request_id)
        if rec is None:
            return
        with rec.lock:
            if fields.get("debug_written"):
                rec.debug_written = True
            if fields.get("debug_dropped"):
                rec.debug_dropped += 1
            if fields.get("info_written"):
                rec.info_written += 1


class RequestLogger:
    """单笔请求的日志门面，在请求开始处理时绑定调试窗口。"""

    def __init__(self, pipeline: LogPipeline, request_id: str, order_id: str) -> None:
        self._pipeline = pipeline
        self._request_id = request_id
        self._order_id = order_id
        self._bound_window: Optional[str] = None
        self._bind_lock = threading.Lock()

    def bind_window(self, window_id: str) -> None:
        with self._bind_lock:
            # 绑定一次即固定：改查别的单产生的新窗口与本请求无关
            if self._bound_window is None:
                self._bound_window = window_id

    @property
    def bound_window(self) -> Optional[str]:
        return self._bound_window

    def _emit(self, level: str, message: str) -> None:
        window_id = self._bound_window if level == DEBUG else None
        self._pipeline.emit(
            level, self._request_id, self._order_id, message, window_id=window_id
        )

    def info(self, message: str) -> None:
        self._emit(INFO, message)

    def debug(self, message: str) -> None:
        self._emit(DEBUG, message)

    def warning(self, message: str) -> None:
        self._emit(WARNING, message)

    def error(self, message: str) -> None:
        self._emit(ERROR, message)

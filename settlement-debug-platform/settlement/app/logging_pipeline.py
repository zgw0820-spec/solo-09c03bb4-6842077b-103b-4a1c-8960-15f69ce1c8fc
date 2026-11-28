"""日志写入管线。

关键语义：
- 有界队列 + 单一后台写盘线程：业务线程只做入队，磁盘 IO 不阻塞结算。
- “暂停日志写入”是全局开关：暂停期间记录继续排队，恢复后按 FIFO 落盘。
- **接单预留**：每笔结算在接单前预留 ``MANDATORY_LOG_SLOTS`` 个必写槽位。
  收单、各结算步骤、成功/失败结果等非 DEBUG 记录消耗这些槽位，因此即使
  队列因暂停写盘而积压，必写日志也不会丢，结算线程也不会等待写盘。
- **DEBUG 尽力而为**：DEBUG 不占预留槽位；积压时在入队阶段直接舍弃，
  接单需要容量时也可回收队列中尚未写盘的 DEBUG。已入队的 DEBUG 在真正
  写盘前仍做窗口资格终判（窗口到期 / 改查别单都会丢弃）。
- **总条数仍有上限**：``队列深度 + 已预留槽位 <= max_queue`` 恒成立，
  队列深度统计包含写盘线程暂停时暂存的一条。并发接单按剩余容量判定，
  容量不足立即拒绝，且该请求不登记、不执行。
"""
from __future__ import annotations

import os
import threading
import time
from collections import deque
from dataclasses import dataclass
from typing import Optional

from .state import RequestRecord, RequestRegistry, WindowRegistry

INFO = "INFO"
DEBUG = "DEBUG"
WARNING = "WARNING"
ERROR = "ERROR"

_WRITE_LEVELS = {INFO, DEBUG, WARNING, ERROR}

# 一笔结算最多需要的“必写”非 DEBUG 记录数（成功路径）：
#   1 收单
# + 1 请求开始处理
# + 1 开始结算
# + 5 五个步骤完成
# + 1 结算成功
# = 9
# 失败路径为 8；额外保留 1 个槽位给主流程兜底异常时的 ERROR 记录，
# 因此取 10。worker._STEPS 变化时需同步调整此常量。
MANDATORY_LOG_SLOTS = 10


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
        slots_per_request: int = MANDATORY_LOG_SLOTS,
    ) -> None:
        if max_queue < 1:
            raise ValueError("max_queue must be positive")
        self.log_dir = log_dir
        os.makedirs(self.log_dir, exist_ok=True)
        self._windows = windows
        self._requests = requests

        self._slots_per_request = max(1, int(slots_per_request))
        self._max_queue = int(max_queue)
        if self._max_queue < self._slots_per_request:
            # 否则任何一笔请求都无法保证完整必写日志，必须显式报配置错误
            raise ValueError(
                f"max_queue ({self._max_queue}) must be >= "
                f"slots_per_request ({self._slots_per_request})"
            )

        # 有界队列：deque + Condition。写盘线程暂停时最多把一条记录暂存在
        # _held 中；队列深度统计包含 _held，因此总条数仍受 max_queue 约束。
        self._cond = threading.Condition(threading.Lock())
        self._pending: deque[LogRecord] = deque()
        self._held: Optional[LogRecord] = None

        # 已接单请求尚未使用的必写槽位
        self._reserved: dict[str, int] = {}
        self._reserved_total = 0

        # 全局“暂停日志写入”开关
        self.write_paused = threading.Event()
        self._stop = threading.Event()

        self.total_written = 0
        self.total_debug_dropped = 0
        self.total_unreserved_dropped = 0
        self.total_enqueued = 0
        self.total_busy_rejected = 0

        self._thread = threading.Thread(
            target=self._run, name="log-writer", daemon=True
        )

    # ------------------------------------------------------------------ 生命周期
    def start(self) -> None:
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        with self._cond:
            self._cond.notify_all()
        self._thread.join(timeout=timeout)

    # ------------------------------------------------------------ 接单容量协商
    def try_reserve(self, request_id: str) -> bool:
        """为一笔新结算预留必写日志槽位；容量不足立即返回 False。

        预留在登记请求之前完成，返回 False 时调用方不得登记、不得提交执行。
        为尽量接单，队列中尚未写盘的 DEBUG 可被回收（DEBUG 允许在积压时
        舍弃）。返回 False 时不会部分回收 DEBUG。
        """
        evicted: list[LogRecord] = []
        with self._cond:
            if request_id in self._reserved:
                return True
            used = self._depth_locked()
            available = self._max_queue - used - self._reserved_total
            if available < self._slots_per_request:
                need = self._slots_per_request - available
                debuggable = sum(1 for r in self._pending if r.level == DEBUG)
                if debuggable < need:
                    return False
                evicted = self._evict_debug_locked(need)
            self._reserved[request_id] = self._slots_per_request
            self._reserved_total += self._slots_per_request
        # 计数更新放在锁外，避免与 RequestRecord.lock 形成锁顺序环
        for rec in evicted:
            self._bump_counter(rec.request_id, debug_dropped=True)
        return True

    def release(self, request_id: str) -> None:
        """请求执行结束，归还未使用的预留槽位（幂等）。"""
        with self._cond:
            remaining = self._reserved.pop(request_id, 0)
            if remaining:
                self._reserved_total -= remaining

    # ------------------------------------------------------------------ 业务入口
    def emit(
        self,
        level: str,
        request_id: str,
        order_id: str,
        message: str,
        window_id: Optional[str] = None,
        required: bool = False,
    ) -> bool:
        """尝试把一条记录入队，返回是否入队成功。

        required=True 表示该记录属于某笔已接单结算的必写日志，会消耗其
        预留槽位；DEBUG 始终尽力而为，required 对 DEBUG 无效。
        """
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
        required = required and level != DEBUG
        drop_debug = False
        drop_unreserved = False
        with self._cond:
            used = self._depth_locked()
            if required and self._reserved.get(request_id, 0) > 0:
                # 消耗预留槽位。不变量保证总占用不超过 max_queue，
                # 因此无需等待队列腾空，结算线程不会被暂停写盘拖住。
                self._reserved[request_id] -= 1
                self._reserved_total -= 1
                self._append_locked(record)
                return True
            if required:
                # 必写记录却没有可用预留：属于内部契约被破坏（预留不足或
                # 提前归还），显式记录而不是静默丢弃，便于观测。
                self.total_unreserved_dropped += 1
                return False
            if used + self._reserved_total >= self._max_queue:
                # 无预留余量：积压时优先舍弃 DEBUG（含为系统/页面 INFO 腾位）
                if level == DEBUG:
                    self.total_debug_dropped += 1
                    drop_debug = True
                else:
                    evicted = self._evict_debug_locked(1)
                    if evicted:
                        # _evict_debug_locked 已累加 total_debug_dropped
                        self._append_locked(record)
                    else:
                        self.total_unreserved_dropped += 1
                        drop_unreserved = True
            else:
                self._append_locked(record)
        # 计数更新放在锁外，避免与 RequestRecord.lock 形成锁顺序环
        if drop_debug:
            self._bump_counter(request_id, debug_dropped=True)
        return not (drop_debug or drop_unreserved)

    def pause_writes(self) -> None:
        self.write_paused.set()

    def resume_writes(self) -> None:
        self.write_paused.clear()

    # ------------------------------------------------------------------ 统计/状态
    def stats(self) -> dict:
        with self._cond:
            depth = self._depth_locked()
            return {
                "write_paused": self.write_paused.is_set(),
                "queue_depth": depth,
                "queue_capacity": self._max_queue,
                "reserved_slots": self._reserved_total,
                "available_slots": max(
                    0, self._max_queue - depth - self._reserved_total
                ),
                "slots_per_request": self._slots_per_request,
                "active_reservations": len(self._reserved),
                "total_enqueued": self.total_enqueued,
                "total_written": self.total_written,
                "total_debug_dropped": self.total_debug_dropped,
                "total_unreserved_dropped": self.total_unreserved_dropped,
                "total_busy_rejected": self.total_busy_rejected,
                "alive": self._thread.is_alive(),
            }

    def note_busy_rejected(self) -> None:
        with self._cond:
            self.total_busy_rejected += 1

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

    # ------------------------------------------------------------------ 内部工具
    def _depth_locked(self) -> int:
        return len(self._pending) + (1 if self._held is not None else 0)

    def _append_locked(self, record: LogRecord) -> None:
        self._pending.append(record)
        self.total_enqueued += 1
        self._cond.notify_all()

    def _evict_debug_locked(self, limit: int) -> list[LogRecord]:
        """从待写队列回收最多 limit 条 DEBUG，保持其余记录相对顺序。

        只回收尚未被写盘线程取走的记录（_held 不回收）。调用方需保证回收
        量不超过队列中 DEBUG 总数。
        """
        kept: deque[LogRecord] = deque()
        evicted: list[LogRecord] = []
        while self._pending:
            rec = self._pending.popleft()
            if rec.level == DEBUG and len(evicted) < limit:
                evicted.append(rec)
            else:
                kept.append(rec)
        self._pending = kept
        self.total_debug_dropped += len(evicted)
        return evicted

    # ------------------------------------------------------------------ 写盘线程
    def _run(self) -> None:
        while True:
            with self._cond:
                while not self._pending and not self._stop.is_set():
                    self._cond.wait(timeout=0.25)
                if not self._pending:
                    # 只有 stop 置位且队列已空时才会走到这里
                    break
                record = self._pending.popleft()
                # 已取出记录仍计入队列深度，保证总量上限
                self._held = record
                self._cond.notify_all()

            # 暂停写入：暂存该条记录等待恢复，保持 FIFO；关停时不等待，
            # 以便“恢复写入并排空”在停机场景下也能完成。
            while self.write_paused.is_set() and not self._stop.is_set():
                self.write_paused.wait(timeout=0.25)

            self._write_or_drop(record)
            with self._cond:
                self._held = None
                self._cond.notify_all()

    def _write_or_drop(self, record: LogRecord) -> None:
        if record.level == DEBUG:
            # 资格最终判定：绑定窗口必须仍是当前有效窗口
            active = self._windows.get(record.window_id) if record.window_id else None
            if active is None:
                with self._cond:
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
            # 磁盘异常：必写记录也无法落盘，如实计入未落盘计数
            with self._cond:
                self.total_unreserved_dropped += 1
            return

        with self._cond:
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
    """单笔请求的日志门面，在请求开始处理时绑定调试窗口。

    非 DEBUG 记录均为必写记录（required=True），消耗接单时预留的槽位。
    """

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

    def _emit(self, level: str, message: str) -> bool:
        window_id = self._bound_window if level == DEBUG else None
        return self._pipeline.emit(
            level,
            self._request_id,
            self._order_id,
            message,
            window_id=window_id,
            required=(level != DEBUG),
        )

    def info(self, message: str) -> bool:
        return self._emit(INFO, message)

    def debug(self, message: str) -> bool:
        return self._emit(DEBUG, message)

    def warning(self, message: str) -> bool:
        return self._emit(WARNING, message)

    def error(self, message: str) -> bool:
        return self._emit(ERROR, message)

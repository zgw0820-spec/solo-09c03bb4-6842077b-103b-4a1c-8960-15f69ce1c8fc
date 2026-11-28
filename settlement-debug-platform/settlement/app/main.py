"""样例结算服务（FastAPI）。

职责：
- 接收结算请求并在后台线程池中并发执行；
- 维护临时 DEBUG 窗口与请求资格；
- 维护队列化日志管线，支持暂停/恢复写入、按请求号读取落盘日志。

该服务不依赖管理服务：管理服务关闭或重启后，
结算处理、窗口倒计时、日志落盘均不受影响。
"""
from __future__ import annotations

import os
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from .logging_pipeline import RequestLogger
from .state import RequestRecord, RequestRegistry, RequestStatus, WindowRegistry
from .worker import run_settlement

LOG_DIR = os.environ.get("LOG_DIR", "/data/logs")
MAX_WORKERS = int(os.environ.get("SETTLE_WORKERS", "16"))

windows = WindowRegistry()
requests_reg = RequestRegistry()

# 延迟到 lifespan 创建，确保使用配置好的 LOG_DIR
pipeline = None  # type: ignore[assignment]
executor: ThreadPoolExecutor | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global pipeline, executor
    from .logging_pipeline import LogPipeline

    pipeline = LogPipeline(LOG_DIR, windows, requests_reg)
    pipeline.start()
    executor = ThreadPoolExecutor(
        max_workers=MAX_WORKERS, thread_name_prefix="settle"
    )
    yield
    # 优雅关停：不再接新任务，已在途的结算让其自然结束
    executor.shutdown(wait=True, cancel_futures=False)
    pipeline.stop(timeout=10.0)


app = FastAPI(title="样例结算服务", version="1.0.0", lifespan=lifespan)


# ----------------------------------------------------------------------- 模型
class WindowOpen(BaseModel):
    order_id: str = Field(min_length=1, max_length=64)
    duration_seconds: float = Field(gt=0, le=86400)
    reason: str = Field(default="", max_length=200)


class SettleRequest(BaseModel):
    order_id: str = Field(min_length=1, max_length=64)
    simulate_timeout: bool = False


# ----------------------------------------------------------------------- 调试窗口
@app.post("/api/debug/window")
def open_window(body: WindowOpen):
    """开启（或切换）临时 DEBUG 窗口。旧窗口立即失效。"""
    window = windows.open(body.order_id, body.duration_seconds, body.reason)
    pipeline.emit(
        "INFO",
        request_id="-",
        order_id=body.order_id,
        message=(
            f"调试窗口已开启 window={window.window_id} "
            f"duration={body.duration_seconds}s reason='{body.reason}'"
        ),
    )
    return window.to_dict()


@app.get("/api/debug/window")
def get_window():
    return {"window": windows.snapshot()}


@app.post("/api/debug/window/close")
def close_window():
    """显式关闭窗口（管理页面“关闭调试”用）。"""
    closed_id = windows.close()
    if closed_id is None:
        return {"closed": False, "reason": "no active window"}
    return {"closed": True, "closed_window_id": closed_id}


# ----------------------------------------------------------------------- 结算
@app.post("/api/settle")
def create_settlement(body: SettleRequest):
    request_id = f"req-{uuid.uuid4().hex[:12]}"
    record = RequestRecord(
        request_id=request_id,
        order_id=body.order_id,
        status=RequestStatus.QUEUED,
        created_at=time.time(),
    )
    requests_reg.add(record)
    logger = RequestLogger(pipeline, request_id, body.order_id)
    pipeline.emit(
        "INFO", request_id, body.order_id,
        f"收到结算请求 order={body.order_id} simulate_timeout={body.simulate_timeout}",
    )

    def _job():
        try:
            run_settlement(record, logger, windows, body.simulate_timeout)
        except Exception as exc:  # 防御：异常也要落到请求状态
            with record.lock:
                record.status = RequestStatus.FAILED
                record.error = repr(exc)
                record.finished_at = time.time()
            logger.error(f"结算线程异常：{exc!r}")

    assert executor is not None
    executor.submit(_job)
    return record.to_dict()


@app.get("/api/requests")
def list_requests():
    return {"requests": requests_reg.list()}


@app.get("/api/requests/{request_id}")
def get_request(request_id: str):
    record = requests_reg.get(request_id)
    if record is None:
        raise HTTPException(status_code=404, detail="request not found")
    return record.to_dict()


@app.post("/api/requests/{request_id}/pause")
def pause_request(request_id: str):
    """暂停单笔请求的处理（不影响其他请求，也不影响日志队列）。"""
    record = requests_reg.get(request_id)
    if record is None:
        raise HTTPException(status_code=404, detail="request not found")
    record.pause_event.set()
    pipeline.emit("INFO", request_id, record.order_id, "请求已被值班员手动暂停")
    return record.to_dict()


@app.post("/api/requests/{request_id}/resume")
def resume_request(request_id: str):
    record = requests_reg.get(request_id)
    if record is None:
        raise HTTPException(status_code=404, detail="request not found")
    record.pause_event.clear()
    pipeline.emit("INFO", request_id, record.order_id, "请求已恢复处理")
    return record.to_dict()


# ----------------------------------------------------------------------- 日志管线
@app.post("/api/logs/pause")
def pause_log_writes():
    pipeline.pause_writes()
    return pipeline.stats()


@app.post("/api/logs/resume")
def resume_log_writes():
    pipeline.resume_writes()
    return pipeline.stats()


@app.get("/api/logs/stats")
def log_stats():
    return pipeline.stats()


@app.get("/api/requests/{request_id}/logs")
def read_request_logs(request_id: str):
    record = requests_reg.get(request_id)
    if record is None:
        raise HTTPException(status_code=404, detail="request not found")
    return {
        "request_id": request_id,
        "log_path": pipeline.log_path(request_id),
        "content": pipeline.read_log(request_id),
        "meta": record.to_dict(),
    }


@app.get("/health")
def health():
    return {"status": "ok", "service": "settlement"}

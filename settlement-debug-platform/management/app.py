"""排障管理服务（FastAPI）。

定位：控制台 + 反向代理，本身不持有调试状态。
- 调试窗口、请求资格、日志队列全部由结算服务维护；
- 关闭网页或重启本服务，结算照常处理，调试窗口仍按原时间到期。
"""
from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import Any

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

SETTLEMENT_BASE = os.environ.get(
    "SETTLEMENT_BASE", "http://settlement:8000"
).rstrip("/")
STATIC_DIR = os.path.join(os.path.dirname(__file__), "static")
# 结算步骤本身较慢，代理超时给足
HTTP_TIMEOUT = httpx.Timeout(30.0, connect=5.0)

client: httpx.AsyncClient | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global client
    client = httpx.AsyncClient(base_url=SETTLEMENT_BASE, timeout=HTTP_TIMEOUT)
    yield
    assert client is not None
    await client.aclose()


app = FastAPI(title="结算排障控制台", version="1.0.0", lifespan=lifespan)


async def _proxy(method: str, path: str, json: Any = None) -> Any:
    assert client is not None
    try:
        resp = await client.request(method, path, json=json)
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail=f"结算服务不可达: {exc}") from exc
    if resp.status_code >= 400:
        # 透传下游错误细节
        try:
            detail = resp.json()
        except ValueError:
            detail = resp.text
        raise HTTPException(status_code=resp.status_code, detail=detail)
    return resp.json()


# ----------------------------------------------------------------------- 请求模型
class WindowBody(BaseModel):
    order_id: str = Field(min_length=1, max_length=64)
    duration_seconds: float = Field(gt=0, le=86400)
    reason: str = Field(default="", max_length=200)


class SettleBody(BaseModel):
    order_id: str = Field(min_length=1, max_length=64)
    simulate_timeout: bool = False


class BatchSettleBody(BaseModel):
    # 逗号/空白分隔的多个订单号，用于并发试跑
    order_ids: list[str] = Field(min_length=1, max_length=20)
    simulate_timeout: bool = False


# ----------------------------------------------------------------------- 调试窗口
@app.post("/api/window")
async def open_window(body: WindowBody):
    return await _proxy("POST", "/api/debug/window", json=body.model_dump())


@app.get("/api/window")
async def get_window():
    return await _proxy("GET", "/api/debug/window")


@app.post("/api/window/close")
async def close_window():
    return await _proxy("POST", "/api/debug/window/close")


# ----------------------------------------------------------------------- 结算试跑
@app.post("/api/settle")
async def settle(body: SettleBody):
    return await _proxy("POST", "/api/settle", json=body.model_dump())


@app.post("/api/settle/batch")
async def settle_batch(body: BatchSettleBody):
    """并发试跑：同时向结算服务发起多笔请求。

    因日志队列积压被拒（503）的订单会单独标记 busy=true 且附可重试提示，
    页面据此高亮；其余订单照常发起。页面可先暂停/恢复写入腾出容量后重试。
    """
    import asyncio

    async def _one(order_id: str):
        try:
            result = await _proxy(
                "POST",
                "/api/settle",
                json={"order_id": order_id, "simulate_timeout": body.simulate_timeout},
            )
            result = dict(result)
            result.setdefault("order_id", order_id)
            result["busy"] = False
            return result
        except HTTPException as exc:
            # 管理服务抛出 HTTPException 时，FastAPI 会把 detail 再包进
            # {"detail": ...}；这里统一解包，busy 判定同时兼容两种形态。
            detail = exc.detail
            if isinstance(detail, dict) and "detail" in detail and len(detail) == 1:
                detail = detail["detail"]
            busy = (
                exc.status_code == 503
                and isinstance(detail, dict)
                and detail.get("code") == "log_queue_busy"
            )
            return {
                "request_id": None,
                "order_id": order_id,
                "error": detail,
                "busy": busy,
                "status_code": exc.status_code,
                "retryable": busy,
            }

    results = await asyncio.gather(
        *[_one(oid.strip()) for oid in body.order_ids if oid.strip()]
    )
    accepted = sum(1 for r in results if r.get("request_id"))
    rejected_busy = sum(1 for r in results if r.get("busy"))
    return {
        "results": list(results),
        "accepted": accepted,
        "rejected_busy": rejected_busy,
    }


@app.get("/api/requests")
async def list_requests():
    return await _proxy("GET", "/api/requests")


@app.get("/api/requests/{request_id}")
async def get_request(request_id: str):
    return await _proxy("GET", f"/api/requests/{request_id}")


@app.post("/api/requests/{request_id}/pause")
async def pause_request(request_id: str):
    return await _proxy("POST", f"/api/requests/{request_id}/pause")


@app.post("/api/requests/{request_id}/resume")
async def resume_request(request_id: str):
    return await _proxy("POST", f"/api/requests/{request_id}/resume")


# ----------------------------------------------------------------------- 日志
@app.post("/api/logs/pause")
async def pause_logs():
    return await _proxy("POST", "/api/logs/pause")


@app.post("/api/logs/resume")
async def resume_logs():
    return await _proxy("POST", "/api/logs/resume")


@app.get("/api/logs/stats")
async def log_stats():
    return await _proxy("GET", "/api/logs/stats")


@app.get("/api/requests/{request_id}/logs")
async def request_logs(request_id: str):
    return await _proxy("GET", f"/api/requests/{request_id}/logs")


@app.get("/health")
async def health():
    # 顺带探测下游，页面可用它判断链路
    downstream = "ok"
    try:
        await _proxy("GET", "/health")
    except HTTPException:
        downstream = "unreachable"
    return {"status": "ok", "service": "management", "settlement": downstream}


@app.get("/")
async def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))


app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

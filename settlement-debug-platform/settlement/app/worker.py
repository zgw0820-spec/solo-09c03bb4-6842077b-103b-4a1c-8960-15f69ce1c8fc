"""结算处理逻辑：后台线程模拟一笔订单的结算流程。

流程拆成多个步骤，每步之间检查暂停事件；每步产生 INFO 日志，
绑定了有效调试窗口的请求额外产生 DEBUG 日志（详细报文/耗时）。
"""
from __future__ import annotations

import random
import threading
import time

from .logging_pipeline import RequestLogger
from .state import RequestRecord, RequestStatus, WindowRegistry

# 结算步骤（名称, 基础耗时秒）
_STEPS = [
    ("加载订单与商户配置", 0.25),
    ("拉取计费明细", 0.45),
    ("费用计算与优惠核销", 0.35),
    ("调用支付渠道预授权", 0.55),
    ("生成结算单并入库", 0.30),
]


def _sleep_interruptible(seconds: float, record: RequestRecord) -> bool:
    """可暂停的等待。暂停期间不消耗时间预算，恢复后继续剩余等待。"""
    remaining = seconds
    while remaining > 0:
        if record.pause_event.is_set():
            # 暂停：不推进 remaining，直到恢复
            record.pause_event.wait(timeout=0.1)
            continue
        chunk = min(0.1, remaining)
        time.sleep(chunk)
        remaining -= chunk
    return True


def run_settlement(
    record: RequestRecord,
    logger: RequestLogger,
    windows: WindowRegistry,
    simulate_timeout: bool = False,
    timeout_step: int = 3,
) -> None:
    """在调用方线程内执行完整结算。"""
    # ---- 开始处理瞬间绑定当前有效窗口（资格的唯一绑定时机）----
    active_window = windows.current()
    with record.lock:
        record.status = RequestStatus.RUNNING
        if active_window is not None and active_window.order_id == record.order_id:
            record.bound_window_id = active_window.window_id
            record.bound_order_id = active_window.order_id
            logger.bind_window(active_window.window_id)
            logger.info(
                f"请求开始处理，命中调试窗口 {active_window.window_id} "
                f"(order={active_window.order_id})，DEBUG 已启用"
            )
        else:
            target = active_window.order_id if active_window else None
            logger.info(
                f"请求开始处理，未命中调试窗口（当前窗口订单={target or '无'}），"
                "仅记录 INFO"
            )

    amount = round(random.uniform(20.0, 5000.0), 2)
    items = random.randint(1, 8)
    logger.info(f"订单 {record.order_id} 开始结算，预估金额 {amount} 元，明细 {items} 条")
    logger.debug(
        f"order_payload={{"
        f"'order_id':'{record.order_id}','amount':{amount},'items':{items},"
        f"'channel':'mock-pay','ts':{time.time():.3f}}}"
    )

    total_steps = len(_STEPS)
    for index, (step_name, base_cost) in enumerate(_STEPS, start=1):
        if not _sleep_interruptible(base_cost, record):
            return

        cost_ms = int(base_cost * 1000)
        logger.info(f"步骤 {index}/{total_steps} 完成：{step_name}（{cost_ms}ms）")
        logger.debug(
            f"step_detail name='{step_name}' cost_ms={cost_ms} "
            f"thread={threading.current_thread().name} "
            f"window_active={windows.current() is not None}"
        )

        # 模拟偶发超时：指定步骤拉长并抛出失败
        if simulate_timeout and index == timeout_step:
            logger.warning(f"步骤 {step_name} 响应缓慢，进入超时等待（模拟线上偶发超时）")
            logger.debug(f"timeout_context step='{step_name}' threshold_ms=3000 retries=2")
            _sleep_interruptible(3.0, record)
            with record.lock:
                record.status = RequestStatus.FAILED
                record.error = "simulated channel timeout"
                record.finished_at = time.time()
            logger.error(f"结算失败：支付渠道预授权超时（order={record.order_id}）")
            return

    settle_no = f"STL-{record.order_id}-{int(time.time())}"
    with record.lock:
        record.status = RequestStatus.DONE
        record.finished_at = time.time()
    logger.info(f"结算成功，结算单号 {settle_no}，最终金额 {amount} 元")
    logger.debug(f"settle_result settle_no='{settle_no}' status='SUCCESS' amount={amount}")

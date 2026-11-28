"""端到端冒烟：真实 uvicorn 进程启动两个服务，走完整 HTTP 链路。

重点验证：
- 管理服务 → 结算服务代理链路与静态页面；
- 关闭/重启管理服务期间，结算照常处理、调试窗口按原时间到期、日志照常落盘；
- 重启后管理服务重新读到结算服务内仍有效的窗口。
"""
from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SITE = "/workspace/.pylibs/lib/python3.11/site-packages"
SETTLE_PORT = 18010
MGMT_PORT = 18011

results: list[tuple[str, bool, str]] = []


def check(name: str, condition: bool, detail: str = "") -> None:
    results.append((name, bool(condition), detail))
    print(f"[{'PASS' if condition else 'FAIL'}] {name}" + (f" — {detail}" if detail and not condition else ""))


def http(method: str, url: str, body: dict | None = None, timeout: float = 10.0):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, json.loads(resp.read().decode())


def wait_health(port: str, name: str, timeout: float = 25.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=2) as r:
                if r.status == 200:
                    return True
        except (urllib.error.URLError, ConnectionError, OSError):
            time.sleep(0.4)
    print(f"!! {name} (port {port}) 未在 {timeout}s 内就绪")
    return False


def start(name: str, module: str, port: int, env: dict) -> subprocess.Popen:
    e = dict(os.environ)
    e["PYTHONPATH"] = ROOT + os.pathsep + SITE
    e.update(env)
    log = open(os.path.join(tempfile.gettempdir(), f"sdp-e2e-{name}.log"), "w")
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", module, "--host", "127.0.0.1", "--port", str(port)],
        cwd=ROOT, env=e, stdout=log, stderr=subprocess.STDOUT,
    )
    return proc


def main() -> int:
    log_dir = tempfile.mkdtemp(prefix="sdp-e2e-logs-")
    settlement = start("settlement", "settlement.app.main:app", SETTLE_PORT,
                       {"LOG_DIR": log_dir, "SETTLE_WORKERS": "8"})
    management = None
    try:
        if not wait_health(SETTLE_PORT, "settlement"):
            return 1
        print("--- 结算服务已就绪")

        # ------------------------------------------------ 1. 先开窗口、发起一笔结算，再启动管理服务
        _, win = http("POST", f"http://127.0.0.1:{SETTLE_PORT}/api/debug/window",
                      {"order_id": "ORD-E2E", "duration_seconds": 45, "reason": "e2e"})
        _, req = http("POST", f"http://127.0.0.1:{SETTLE_PORT}/api/settle",
                      {"order_id": "ORD-E2E"})
        check("1.1 结算服务直连可接单", req["request_id"].startswith("req-"))

        management = start("management", "management.app:app", MGMT_PORT,
                           {"SETTLEMENT_BASE": f"http://127.0.0.1:{SETTLE_PORT}"})
        if not wait_health(MGMT_PORT, "management"):
            return 1
        print("--- 管理服务已就绪")

        # ------------------------------------------------ 2. 通过管理服务代理操作
        _, h = http("GET", f"http://127.0.0.1:{MGMT_PORT}/health")
        check("2.1 管理服务健康且探测到结算服务", h["settlement"] == "ok", str(h))

        with urllib.request.urlopen(f"http://127.0.0.1:{MGMT_PORT}/", timeout=5) as r:
            page = r.read().decode()
        check("2.2 控制台页面可访问", r.status == 200 and "排障控制台" in page)

        _, win_via_mgmt = http("GET", f"http://127.0.0.1:{MGMT_PORT}/api/window")
        check("2.3 管理服务读到结算服务内的窗口",
              win_via_mgmt["window"] is not None and win_via_mgmt["window"]["window_id"] == win["window_id"])

        _, batch = http("POST", f"http://127.0.0.1:{MGMT_PORT}/api/settle/batch",
                        {"order_ids": ["ORD-E2E", "ORD-NOPE-1", "ORD-NOPE-2"], "simulate_timeout": False})
        check("2.4 经代理并发试跑 3 笔", len(batch["results"]) == 3 and all(x["request_id"] for x in batch["results"]))

        # 等待第一笔完成并经代理查日志
        deadline = time.time() + 20
        meta = {}
        while time.time() < deadline:
            _, meta = http("GET", f"http://127.0.0.1:{MGMT_PORT}/api/requests/{req['request_id']}")
            if meta["status"] in ("done", "failed"):
                break
            time.sleep(0.3)
        _, logs = http("GET", f"http://127.0.0.1:{MGMT_PORT}/api/requests/{req['request_id']}/logs")
        check("2.5 目标订单请求完成且 DEBUG 落盘",
              meta["status"] == "done" and meta["debug_written"] is True and "DEBUG" in logs["content"])
        check("2.6 日志文件真实存在于挂载目录",
              os.path.exists(os.path.join(log_dir, f"{req['request_id']}.log")))

        # ------------------------------------------------ 3. 关闭管理服务：结算与窗口不受影响
        print("--- 关闭管理服务（模拟关闭网页/重启管理服务）")
        management.send_signal(signal.SIGTERM)
        management.wait(timeout=15)
        management = None
        time.sleep(1.0)
        try:
            urllib.request.urlopen(f"http://127.0.0.1:{MGMT_PORT}/health", timeout=2)
            check("3.1 管理服务确实已停止", False)
        except (urllib.error.URLError, OSError):
            check("3.1 管理服务确实已停止", True)

        # 管理服务停机期间，直接对结算服务发起新请求：照常处理
        _, req2 = http("POST", f"http://127.0.0.1:{SETTLE_PORT}/api/settle",
                       {"order_id": "ORD-E2E"})
        deadline = time.time() + 20
        meta2 = {}
        while time.time() < deadline:
            _, meta2 = http("GET", f"http://127.0.0.1:{SETTLE_PORT}/api/requests/{req2['request_id']}")
            if meta2["status"] in ("done", "failed"):
                break
            time.sleep(0.3)
        _, logs2 = http("GET", f"http://127.0.0.1:{SETTLE_PORT}/api/requests/{req2['request_id']}/logs")
        check("3.2 管理服务停机期间结算照常处理", meta2["status"] == "done")
        check("3.3 调试窗口仍有效，停机期间开始的目标请求仍写 DEBUG",
              meta2["debug_written"] is True and "DEBUG" in logs2["content"])
        _, win_still = http("GET", f"http://127.0.0.1:{SETTLE_PORT}/api/debug/window")
        check("3.4 窗口在结算进程内继续按原时间倒计时",
              win_still["window"] is not None and win_still["window"]["window_id"] == win["window_id"]
              and win_still["window"]["remaining_seconds"] < 45)

        # ------------------------------------------------ 4. 重启管理服务：状态重新可见
        print("--- 重启管理服务")
        management = start("management", "management.app:app", MGMT_PORT,
                           {"SETTLEMENT_BASE": f"http://127.0.0.1:{SETTLE_PORT}"})
        if not wait_health(MGMT_PORT, "management-restarted"):
            return 1
        _, win_after = http("GET", f"http://127.0.0.1:{MGMT_PORT}/api/window")
        check("4.1 重启后仍能读到同一窗口",
              win_after["window"] is not None and win_after["window"]["window_id"] == win["window_id"])
        _, reqs_after = http("GET", f"http://127.0.0.1:{MGMT_PORT}/api/requests")
        ids = {r["request_id"] for r in reqs_after["requests"]}
        check("4.2 重启后历史请求与日志仍可查询", req["request_id"] in ids and req2["request_id"] in ids)
        _, logs_again = http("GET", f"http://127.0.0.1:{MGMT_PORT}/api/requests/{req['request_id']}/logs")
        # 重启后文件仍在且此前内容不丢（重启后可能还有追加，故用包含关系）
        check("4.3 重启后落盘日志仍在且此前内容不丢",
              logs["content"] and logs_again["content"].startswith(logs["content"][:200]))

        # ------------------------------------------------ 5. 暂停/恢复日志写入经代理生效
        _, stats0 = http("POST", f"http://127.0.0.1:{MGMT_PORT}/api/logs/pause")
        check("5.1 经代理暂停日志写入", stats0["write_paused"] is True)
        _, req3 = http("POST", f"http://127.0.0.1:{MGMT_PORT}/api/settle",
                       {"order_id": "ORD-OTHER"})
        time.sleep(2.5)
        _, empty = http("GET", f"http://127.0.0.1:{MGMT_PORT}/api/requests/{req3['request_id']}/logs")
        check("5.2 暂停期间新请求日志不落地", empty["content"] == "")
        _, stats1 = http("POST", f"http://127.0.0.1:{MGMT_PORT}/api/logs/resume")
        check("5.3 经代理恢复写入", stats1["write_paused"] is False)
        deadline = time.time() + 15
        content3 = ""
        while time.time() < deadline:
            _, l3 = http("GET", f"http://127.0.0.1:{MGMT_PORT}/api/requests/{req3['request_id']}/logs")
            content3 = l3["content"]
            if content3.count("INFO") >= 6:
                break
            time.sleep(0.3)
        check("5.4 恢复后积压 INFO 全部落盘", content3.count("INFO") >= 6,
              f"INFO={content3.count('INFO')}")

    finally:
        for proc in (management, settlement):
            if proc is not None and proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
                try:
                    proc.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    proc.kill()

    passed = sum(1 for _, ok, _ in results if ok)
    print(f"\n================ E2E 结果：{passed}/{len(results)} 通过 ================")
    for name, ok, detail in results:
        if not ok:
            print(f"  未通过：{name} {detail}")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())

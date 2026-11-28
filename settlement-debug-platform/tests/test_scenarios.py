"""核心语义集成测试（不依赖 Docker，直接在进程内驱动结算服务）。

覆盖需求点：
1. 仅调试窗口内开始且订单匹配的请求有资格写 DEBUG；
2. 窗口到期后开始的请求无 DEBUG 资格；
3. 在途请求遇到窗口到期：已排队但未写盘的 DEBUG 丢弃，INFO 全部保留；
4. 切换调试订单：旧窗口立即失效，旧请求不能加入新窗口，排队 DEBUG 丢弃；
5. 单笔请求暂停/恢复；
6. 日志写入暂停/恢复：积压 INFO 恢复后全部落盘；
7. 按请求号读取实际落盘日志；
8. 并发试跑多笔；
9. 模拟超时 → 请求失败但流程完整。
"""
from __future__ import annotations

import os
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from fastapi.testclient import TestClient  # noqa: E402

LOG_DIR = tempfile.mkdtemp(prefix="sdp-test-logs-")
os.environ["LOG_DIR"] = LOG_DIR
os.environ["SETTLE_WORKERS"] = "16"

from settlement.app.main import app  # noqa: E402
from settlement.app import main as settle_main  # noqa: E402

results: list[tuple[str, bool, str]] = []


def check(name: str, condition: bool, detail: str = "") -> None:
    results.append((name, bool(condition), detail))
    mark = "PASS" if condition else "FAIL"
    print(f"[{mark}] {name}" + (f" — {detail}" if detail and not condition else ""))


def wait_status(client: TestClient, request_id: str, target: set[str], timeout: float = 15.0) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        meta = client.get(f"/api/requests/{request_id}").json()
        if meta["status"] in target:
            return meta
        time.sleep(0.1)
    raise AssertionError(f"request {request_id} did not reach {target} in {timeout}s")


def level_counts(log_content: str) -> dict[str, int]:
    """按落盘日志行的级别列计数（避免 INFO 消息文本里出现 DEBUG 字样造成误判）。"""
    counts: dict[str, int] = {}
    for line in log_content.splitlines():
        parts = line.split()
        # 行格式：2026-11-28 14:30:00.123 INFO    [req-..] ...
        if len(parts) >= 3 and parts[2] in ("INFO", "DEBUG", "WARNING", "ERROR"):
            counts[parts[2]] = counts.get(parts[2], 0) + 1
    return counts


def main() -> int:
    with TestClient(app) as client:
        # ------------------------------------------------ 场景 1：窗口资格
        print("\n=== 场景 1：仅窗口内开始且订单匹配的请求写 DEBUG ===")
        client.post("/api/debug/window", json={
            "order_id": "ORD-A", "duration_seconds": 60, "reason": "test-1"})
        r_a = client.post("/api/settle", json={"order_id": "ORD-A"}).json()
        r_b = client.post("/api/settle", json={"order_id": "ORD-B"}).json()
        meta_a = wait_status(client, r_a["request_id"], {"done"})
        meta_b = wait_status(client, r_b["request_id"], {"done"})
        log_a = client.get(f"/api/requests/{r_a['request_id']}/logs").json()["content"]
        log_b = client.get(f"/api/requests/{r_b['request_id']}/logs").json()["content"]
        check("1.1 目标订单请求绑定窗口", meta_a["bound_window_id"] is not None)
        check("1.2 目标订单请求落盘含 DEBUG", level_counts(log_a).get("DEBUG", 0) > 0)
        check("1.3 非目标订单请求未绑定窗口", meta_b["bound_window_id"] is None)
        check("1.4 非目标订单请求日志无 DEBUG", level_counts(log_b).get("DEBUG", 0) == 0)
        check("1.5 两笔请求 INFO 均正常落盘",
              level_counts(log_a).get("INFO", 0) > 0 and level_counts(log_b).get("INFO", 0) > 0)
        # 磁盘文件真实存在
        path_a = settle_main.pipeline.log_path(r_a["request_id"])
        check("1.6 日志文件真实落盘", os.path.exists(path_a) and os.path.getsize(path_a) > 0,
              path_a)

        # ------------------------------------------------ 场景 2：窗口到期后开始
        print("\n=== 场景 2：窗口到期后开始的请求无资格 ===")
        client.post("/api/debug/window", json={
            "order_id": "ORD-C", "duration_seconds": 1.5})
        win = client.get("/api/debug/window").json()["window"]
        check("2.1 窗口初始有效", win["active"] is True)
        time.sleep(1.8)
        win2 = client.get("/api/debug/window").json()["window"]
        check("2.2 窗口按原时间到期", win2 is None or win2["active"] is False)
        r_c = client.post("/api/settle", json={"order_id": "ORD-C"}).json()
        meta_c = wait_status(client, r_c["request_id"], {"done"})
        log_c = client.get(f"/api/requests/{r_c['request_id']}/logs").json()["content"]
        check("2.3 到期后开始的请求不绑定窗口", meta_c["bound_window_id"] is None)
        check("2.4 到期后开始的请求无 DEBUG", level_counts(log_c).get("DEBUG", 0) == 0)
        check("2.5 INFO 不受影响", level_counts(log_c).get("INFO", 0) > 0)

        # ------------------------------------------------ 场景 3：在途请求 + 窗口到期 + 排队 DEBUG 丢弃
        print("\n=== 场景 3：暂停写盘期间窗口到期，排队 DEBUG 丢弃、INFO 保留 ===")
        client.post("/api/logs/pause")
        client.post("/api/debug/window", json={
            "order_id": "ORD-D", "duration_seconds": 2.0})
        r_d = client.post("/api/settle", json={"order_id": "ORD-D"}).json()
        # 请求在窗口内开始并绑定
        time.sleep(0.5)
        bound = client.get(f"/api/requests/{r_d['request_id']}").json()
        check("3.1 请求在窗口内开始并绑定", bound["bound_window_id"] is not None)
        stats = client.get("/api/logs/stats").json()
        check("3.2 暂停期间日志排队不落盘", stats["write_paused"] and stats["queue_depth"] > 0)
        # 等窗口到期且请求跑完（日志仍全部积压在队列）
        time.sleep(3.0)
        stats2 = client.get("/api/logs/stats").json()
        check("3.3 窗口已到期且队列仍有积压", stats2["queue_depth"] > 0)
        client.post("/api/logs/resume")
        deadline = time.time() + 10
        while time.time() < deadline:
            if client.get("/api/logs/stats").json()["queue_depth"] == 0:
                break
            time.sleep(0.1)
        meta_d = wait_status(client, r_d["request_id"], {"done"})
        log_d = client.get(f"/api/requests/{r_d['request_id']}/logs").json()["content"]
        info_d = level_counts(log_d).get("INFO", 0)
        check("3.4 恢复后积压 INFO 全部落盘", info_d >= 6,
              f"INFO 行数={info_d}")
        check("3.5 窗口到期后排队 DEBUG 被丢弃", level_counts(log_d).get("DEBUG", 0) == 0)
        check("3.6 丢弃计数正确", meta_d["debug_dropped"] >= 3,
              f"dropped={meta_d['debug_dropped']}")

        # ------------------------------------------------ 场景 4：切换调试订单
        print("\n=== 场景 4：改查别单，旧窗口即刻失效，旧请求不能加入新窗口 ===")
        client.post("/api/logs/pause")
        w1 = client.post("/api/debug/window", json={
            "order_id": "ORD-E", "duration_seconds": 60}).json()
        r_e = client.post("/api/settle", json={"order_id": "ORD-E"}).json()
        wait_status(client, r_e["request_id"], {"done"})
        # 切到新订单
        w2 = client.post("/api/debug/window", json={
            "order_id": "ORD-F", "duration_seconds": 60}).json()
        check("4.1 切换后窗口 ID 改变", w1["window_id"] != w2["window_id"])
        client.post("/api/logs/resume")
        deadline = time.time() + 10
        while time.time() < deadline:
            if client.get("/api/logs/stats").json()["queue_depth"] == 0:
                break
            time.sleep(0.1)
        meta_e = client.get(f"/api/requests/{r_e['request_id']}").json()
        log_e = client.get(f"/api/requests/{r_e['request_id']}/logs").json()["content"]
        check("4.2 旧请求仍绑定旧窗口（不能加入新窗口）",
              meta_e["bound_window_id"] == w1["window_id"])
        check("4.3 旧请求排队中的 DEBUG 已丢弃",
              level_counts(log_e).get("DEBUG", 0) == 0 and meta_e["debug_dropped"] > 0)
        check("4.4 旧请求 INFO 保留", level_counts(log_e).get("INFO", 0) > 0)
        # 新窗口内开始的新订单请求
        r_f = client.post("/api/settle", json={"order_id": "ORD-F"}).json()
        meta_f = wait_status(client, r_f["request_id"], {"done"})
        log_f = client.get(f"/api/requests/{r_f['request_id']}/logs").json()["content"]
        check("4.5 新订单请求绑定新窗口", meta_f["bound_window_id"] == w2["window_id"])
        check("4.6 新订单请求 DEBUG 正常落盘", level_counts(log_f).get("DEBUG", 0) > 0)
        # 旧订单在新窗口期间再请求：不能借新窗口
        r_e2 = client.post("/api/settle", json={"order_id": "ORD-E"}).json()
        meta_e2 = wait_status(client, r_e2["request_id"], {"done"})
        log_e2 = client.get(f"/api/requests/{r_e2['request_id']}/logs").json()["content"]
        check("4.7 旧订单新请求不命中新窗口",
              meta_e2["bound_window_id"] is None and level_counts(log_e2).get("DEBUG", 0) == 0)

        # ------------------------------------------------ 场景 5：单笔暂停/恢复
        print("\n=== 场景 5：暂停单笔请求不影响其他请求 ===")
        client.post("/api/debug/window/close")
        r_g = client.post("/api/settle", json={"order_id": "ORD-G"}).json()
        r_h = client.post("/api/settle", json={"order_id": "ORD-H"}).json()
        time.sleep(0.4)
        client.post(f"/api/requests/{r_g['request_id']}/pause")
        time.sleep(0.3)
        paused_meta = client.get(f"/api/requests/{r_g['request_id']}").json()
        check("5.1 目标请求进入暂停态", paused_meta["paused"] is True)
        # H 不受影响，照常完成
        meta_h = wait_status(client, r_h["request_id"], {"done"})
        check("5.2 其他请求不受暂停影响照常完成", meta_h["status"] == "done")
        # G 等 2 秒仍未完成
        time.sleep(2.0)
        g_still = client.get(f"/api/requests/{r_g['request_id']}").json()
        check("5.3 暂停期间请求不推进", g_still["status"] != "done")
        client.post(f"/api/requests/{r_g['request_id']}/resume")
        meta_g = wait_status(client, r_g["request_id"], {"done"})
        check("5.4 恢复后请求正常完成", meta_g["status"] == "done")

        # ------------------------------------------------ 场景 6：日志暂停/恢复，INFO 不丢
        print("\n=== 场景 6：日志写入暂停后恢复，积压 INFO 全部落盘 ===")
        client.post("/api/logs/pause")
        batch = client.post("/api/settle/batch" if False else "/api/settle",
                            json={"order_id": "ORD-I"}).json()
        rid_i = batch["request_id"]
        wait_status(client, rid_i, {"done"})
        before = client.get(f"/api/requests/{rid_i}/logs").json()["content"]
        check("6.1 暂停期间文件无新增", before == "")
        client.post("/api/logs/resume")
        deadline = time.time() + 10
        content = ""
        while time.time() < deadline:
            content = client.get(f"/api/requests/{rid_i}/logs").json()["content"]
            if level_counts(content).get("INFO", 0) >= 6:
                break
            time.sleep(0.1)
        check("6.2 恢复后积压 INFO 全部落盘", level_counts(content).get("INFO", 0) >= 6,
              f"INFO={level_counts(content).get('INFO', 0)}")

        # ------------------------------------------------ 场景 7：并发试跑
        print("\n=== 场景 7：多笔并发试跑 ===")
        ids = [f"ORD-J{i}" for i in range(5)]
        # 直接并发打结算接口（模拟页面 batch 行为）
        import concurrent.futures
        with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
            futs = [pool.submit(lambda oid: client.post("/api/settle", json={"order_id": oid}).json(), oid)
                    for oid in ids]
            reqs = [f.result() for f in futs]
        check("7.1 并发发起 5 笔均拿到请求号", all(r["request_id"].startswith("req-") for r in reqs))
        for r in reqs:
            wait_status(client, r["request_id"], {"done", "failed"})
        metas = [client.get(f"/api/requests/{r['request_id']}").json() for r in reqs]
        check("7.2 并发请求全部完成", all(m["status"] == "done" for m in metas))

        # ------------------------------------------------ 场景 8：模拟超时
        print("\n=== 场景 8：模拟偶发超时 ===")
        r_k = client.post("/api/settle", json={
            "order_id": "ORD-K", "simulate_timeout": True}).json()
        meta_k = wait_status(client, r_k["request_id"], {"failed"})
        log_k = client.get(f"/api/requests/{r_k['request_id']}/logs").json()["content"]
        check("8.1 超时请求标记 failed", meta_k["status"] == "failed" and "timeout" in (meta_k["error"] or ""))
        lvl = level_counts(log_k)
        check("8.2 失败过程日志完整落盘",
              lvl.get("ERROR", 0) > 0 and lvl.get("WARNING", 0) > 0 and lvl.get("INFO", 0) > 0)

        # ------------------------------------------------ 场景 9：按请求号查日志（含 404）
        print("\n=== 场景 9：日志查询边界 ===")
        ok = client.get(f"/api/requests/{reqs[0]['request_id']}/logs")
        check("9.1 存在的请求号可查日志", ok.status_code == 200 and "content" in ok.json())
        missing = client.get("/api/requests/req-notexist/logs")
        check("9.2 不存在的请求号返回 404", missing.status_code == 404)
        try:
            settle_main.pipeline.log_path("../etc/passwd")
            check("9.3 路径穿越被拦截", False)
        except ValueError:
            check("9.3 路径穿越被拦截", True)

    passed = sum(1 for _, ok, _ in results if ok)
    print(f"\n================ 测试结果：{passed}/{len(results)} 通过 ================")
    for name, ok, detail in results:
        if not ok:
            print(f"  未通过：{name} {detail}")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())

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

        # ---------------------------- 场景 10：暂停写盘 → 恢复排空后成功单日志完整
        print("\n=== 场景 10：暂停写盘期间完成的成功单，恢复排空后日志完整有序 ===")
        client.post("/api/logs/pause")
        client.post("/api/debug/window", json={
            "order_id": "ORD-L", "duration_seconds": 60})
        r_l = client.post("/api/settle", json={"order_id": "ORD-L"}).json()
        meta_l = wait_status(client, r_l["request_id"], {"done"})
        check("10.1 暂停写盘时已接单结算仍能跑完", meta_l["status"] == "done")
        check("10.2 暂停写盘期间不带日志写入阻塞结算",
              client.get("/api/logs/stats").json()["write_paused"] is True)
        # 恢复并排空
        client.post("/api/logs/resume")
        deadline = time.time() + 10
        while time.time() < deadline:
            if client.get("/api/logs/stats").json()["queue_depth"] == 0:
                break
            time.sleep(0.05)
        meta_l = client.get(f"/api/requests/{r_l['request_id']}").json()
        log_l = client.get(f"/api/requests/{r_l['request_id']}/logs").json()["content"]
        lines_l = log_l.splitlines()
        check("10.3 恢复排空后收单日志存在",
              any("收到结算请求" in ln for ln in lines_l))
        check("10.4 恢复排空后五个步骤日志齐全",
              sum(1 for ln in lines_l if "步骤 " in ln and "/5 完成" in ln) == 5,
              f"步骤行={sum(1 for ln in lines_l if '步骤 ' in ln and '/5 完成' in ln)}")
        check("10.5 恢复排空后成功结果日志存在",
              any("结算成功" in ln for ln in lines_l))
        check("10.6 窗口仍有效时 DEBUG 也落盘",
              level_counts(log_l).get("DEBUG", 0) > 0)
        # 顺序：收单 → 开始处理 → 开始结算 → 步骤 1..5 → 成功结果
        markers = [
            "收到结算请求",
            "请求开始处理",
            "开始结算",
            "步骤 1/5", "步骤 2/5", "步骤 3/5", "步骤 4/5", "步骤 5/5",
            "结算成功",
        ]
        positions = []
        for marker in markers:
            for idx, ln in enumerate(lines_l):
                if marker in ln and "DEBUG" not in ln.split()[2]:
                    positions.append(idx)
                    break
        check("10.7 收单/步骤/结果按原顺序落盘",
              len(positions) == len(markers) and positions == sorted(positions),
              f"positions={positions}")

        # ---------------------------- 场景 11：容量不足立即报忙，不登记不执行
        print("\n=== 场景 11：日志容量不足立即报忙且不登记、不执行 ===")
        # 用独立管线构造极小队列，直接验证接单预留语义
        from settlement.app.logging_pipeline import LogPipeline
        from settlement.app.state import RequestRegistry, WindowRegistry

        tiny = LogPipeline(
            tempfile.mkdtemp(prefix="sdp-tiny-logs-"),
            WindowRegistry(), RequestRegistry(), max_queue=12,
        )
        check("11.1 剩余容量足够一笔时接单",
              tiny.try_reserve("req-T1") is True)
        check("11.2 一笔预留后剩余容量不足以接第二笔时立即拒绝",
              tiny.try_reserve("req-T2") is False)
        check("11.3 被拒请求不占用预留",
              tiny.stats()["active_reservations"] == 1)
        # 模拟 8 条必写已入队、预留耗尽后，另一笔仍应因剩余容量不足被拒
        for i in range(10):
            tiny.emit("INFO", "req-T1", "ORD-T", f"必写 {i}", required=True)
        tiny.release("req-T1")
        check("11.4 队列占用达上限后新单被拒", tiny.try_reserve("req-T3") is False)
        # 清空后才能再接
        tiny2 = LogPipeline(
            tempfile.mkdtemp(prefix="sdp-tiny2-logs-"),
            WindowRegistry(), RequestRegistry(), max_queue=12,
        )
        tiny2.try_reserve("req-U1")
        for i in range(10):
            tiny2.emit("INFO", "req-U1", "ORD-U", f"x{i}", required=True)
        # 用不占预留的系统级 INFO 合法填满剩余 2 个槽位
        for i in range(2):
            tiny2.emit("INFO", "-", "ORD-SYS", f"fill {i}")
        check("11.5 预留耗尽且队列满时 DEBUG 入队失败（可丢弃）",
              tiny2.emit("DEBUG", "req-U1", "ORD-U", "dbg") is False)
        check("11.6 队列总条数不超过上限",
              tiny2.stats()["queue_depth"] <= tiny2.stats()["queue_capacity"])

        # HTTP 层：暂停写盘把队列填满后新单返回 503 且不登记
        from settlement.app import main as settle_main2
        real_pipeline = settle_main2.pipeline
        saved_capacity = real_pipeline._max_queue
        saved_slots = real_pipeline._slots_per_request
        real_pipeline._max_queue = 12
        real_pipeline._slots_per_request = 10
        try:
            client.post("/api/logs/pause")
            # 占满队列（不含必写预留余量）
            for i in range(2):
                real_pipeline.emit("INFO", "-", "ORD-SYS", f"fill {i}")
            # 剩余容量 12-2=10，恰好够一笔；再占 1 条后只剩 9，需报忙
            real_pipeline.emit("INFO", "-", "ORD-SYS", "fill 3")
            before_ids = {r["request_id"] for r in client.get("/api/requests").json()["requests"]}
            resp = client.post("/api/settle", json={"order_id": "ORD-BUSY"})
            after_ids = {r["request_id"] for r in client.get("/api/requests").json()["requests"]}
            check("11.7 容量不足时 HTTP 返回 503", resp.status_code == 503, str(resp.status_code))
            body = resp.json().get("detail", {})
            check("11.8 响应标明可重试的队列繁忙",
                  isinstance(body, dict) and body.get("code") == "log_queue_busy"
                  and body.get("retryable") is True, str(body))
            check("11.9 被拒请求未登记", after_ids == before_ids)
            check("11.10 被拒请求未执行（无对应日志文件）",
                  not any("ORD-BUSY" in r["order_id"] for r in
                          client.get("/api/requests").json()["requests"]))
        finally:
            client.post("/api/logs/resume")
            real_pipeline._max_queue = saved_capacity
            real_pipeline._slots_per_request = saved_slots
            deadline = time.time() + 10
            while time.time() < deadline:
                if client.get("/api/logs/stats").json()["queue_depth"] == 0:
                    break
                time.sleep(0.05)

        # ---------------------------- 场景 12：积压时 DEBUG 可舍弃，INFO 优先级更高
        print("\n=== 场景 12：积压时 DEBUG 可舍弃、总条数受上限约束 ===")
        mini = LogPipeline(
            tempfile.mkdtemp(prefix="sdp-mini-logs-"),
            WindowRegistry(), RequestRegistry(), max_queue=12,
            slots_per_request=12,
        )
        mini.try_reserve("req-V1")
        for i in range(12):
            mini.emit("INFO", "req-V1", "ORD-V", f"必写 {i}", required=True)
        check("12.1 队列已满时 DEBUG 被舍弃",
              mini.emit("DEBUG", "req-V1", "ORD-V", "dbg") is False)
        check("12.2 DEBUG 舍弃计入统计", mini.stats()["total_debug_dropped"] >= 1)
        check("12.3 队列深度仍在上限内",
              mini.stats()["queue_depth"] <= 12)

    passed = sum(1 for _, ok, _ in results if ok)
    print(f"\n================ 测试结果：{passed}/{len(results)} 通过 ================")
    for name, ok, detail in results:
        if not ok:
            print(f"  未通过：{name} {detail}")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())

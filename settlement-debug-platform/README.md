# 结算接口临时 DEBUG 排障平台

值班员排查“结算接口偶发超时”时使用的排障工具：填入订单号和时长开启临时
DEBUG 窗口，并发试跑样例结算，可暂停单笔请求或暂停日志写入，并按请求号
查看**实际落盘**的日志。

## 一、架构与职责划分

```
浏览器 (management/static/index.html)
        │  HTTP
        ▼
管理服务  management/app.py            端口 8080   无状态控制台 + 反向代理
        │  容器网络 HTTP（SETTLEMENT_BASE）
        ▼
样例结算服务  settlement/app/main.py    端口 8000   状态全部在这里
   ├── state.py             调试窗口注册表 / 请求注册表（线程安全）
   ├── logging_pipeline.py  队列化日志管线（单写盘线程，暂停/恢复，资格终判）
   └── worker.py            结算步骤模拟（可暂停、可模拟超时）
        │
        ▼
/data/logs/req-<请求号>.log   每请求一个日志文件，compose 挂载到宿主机 ./data/logs
```

**关键设计：所有调试状态（窗口、资格、日志队列）都在结算服务进程内。**
管理服务只是控制台和代理，关闭网页或重启管理服务：

- 结算请求照常处理；
- DEBUG 窗口在结算进程内继续按原时间到期；
- 日志照常排队、落盘；
- 管理服务重启后重新读到同一窗口、历史请求与已落盘日志。

## 二、DEBUG 资格语义（与需求逐条对应）

1. **仅窗口内开始的目标订单请求有资格**：请求在“开始处理”的瞬间检查当前
   有效窗口，订单号匹配才绑定窗口（`worker.run_settlement`），绑定一次即固定。
2. **窗口到期**：窗口用 monotonic 时间倒计时，到期即失效；到期后开始的请求
   不绑定窗口，只写 INFO。
3. **改查别单**：为新订单开窗会立即作废旧窗口（`WindowRegistry.open`）。
   - 在途请求即刻失去旧窗口资格——DEBUG 记录在**真正出队写盘时**才做最终
     判定（`LogPipeline._write_or_drop`），绑定窗口已不是当前有效窗口即丢弃，
     即使早已排队；
   - 改查前已开始的请求仍绑定旧窗口，**不会**加入新窗口；
4. **INFO 永不因资格问题丢弃**；暂停日志写入期间所有记录继续排队，恢复后
   FIFO 全部落盘（含暂停期间积压的 INFO）。
5. 单笔请求暂停只冻结该请求的结算步骤（暂停不消耗时间预算），不影响其他
   请求，也不影响日志队列。

## 三、启动方式

### Docker Compose（交付方式）

```bash
docker compose up --build
# 控制台：http://localhost:8080
# 结算服务直连：http://localhost:8000 （健康检查 /health）
# 落盘日志：./data/logs/req-<请求号>.log
```

compose 包含两个服务、健康检查、日志卷挂载（`./data/logs`）和
`restart: unless-stopped`。管理服务通过容器名 `http://settlement:8000`
访问结算服务。

### 本地无 Docker 运行

```bash
python3 -m pip install --prefix=.pylibs -r requirements.txt
PYLIBS="$PWD/.pylibs" ./scripts/run_local.sh all
```

## 四、页面功能（http://localhost:8080）

| 区块 | 功能 |
| --- | --- |
| ① 临时 DEBUG 窗口 | 填订单号 + 时长（秒）开启/切换窗口，可手动关闭；显示窗口 ID、剩余秒数、到期时间 |
| ② 并发试跑 | 多个订单号逗号/换行分隔，一键并发发起；可勾选“模拟支付渠道偶发超时” |
| ③ 日志写入管线 | 暂停/恢复日志写入，实时显示队列深度、累计入队/落盘、DEBUG 丢弃数 |
| ④ 请求列表 | 状态、绑定窗口、INFO/DEBUG/丢弃计数；每行可暂停/恢复单笔请求 |
| ⑤ 落盘日志 | 点请求行或输入请求号查询，读取的是磁盘文件实际内容（带级别着色、自动刷新） |

页面每秒轮询窗口/请求/管线状态，每 2 秒刷新当前请求日志。

## 五、主要 HTTP 接口（结算服务为权威实现，管理服务同名代理）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/debug/window` | 开启/切换窗口 `{order_id, duration_seconds, reason?}` |
| GET  | `/api/debug/window` | 查询当前窗口（含剩余秒数） |
| POST | `/api/debug/window/close` | 立即关闭窗口 |
| POST | `/api/settle` | 发起一笔结算 `{order_id, simulate_timeout?}` |
| POST | `/api/settle/batch` | 并发试跑（仅管理服务）`{order_ids:[...], simulate_timeout?}` |
| GET  | `/api/requests` / `/api/requests/{id}` | 请求列表/详情 |
| POST | `/api/requests/{id}/pause` `/resume` | 暂停/恢复单笔请求 |
| POST | `/api/logs/pause` `/resume` | 暂停/恢复日志写盘 |
| GET  | `/api/logs/stats` | 队列与丢弃统计 |
| GET  | `/api/requests/{id}/logs` | 读取该请求实际落盘日志 |
| GET  | `/health` | 健康检查 |

## 六、测试

```bash
# 1) 进程内集成测试（37 项断言，覆盖 9 类场景）
PYTHONPATH=<site-packages>:. python3 tests/test_scenarios.py

# 2) 真实 uvicorn 双进程 E2E（18 项断言，含管理服务停机/重启）
python3 tests/e2e_smoke.py
```

覆盖场景：窗口资格、到期失权、暂停写盘期间窗口到期（排队 DEBUG 丢弃且
INFO 全保留）、改查别单（旧请求不加入新窗口）、单笔暂停隔离、日志管线
暂停/恢复积压不丢、并发试跑、模拟超时失败、日志查询边界（404/路径穿越拦截）、
管理服务关闭与重启后状态一致性。

## 七、已知边界与遗留项

- 窗口/请求状态保存在结算进程内存中：**重启结算服务**会清空窗口与请求
  注册表（已落盘日志文件不受影响，仍在 `./data/logs`）。需求只要求管理服务
  可重启；若要求结算服务也能重启续期，需要把窗口状态外置到 Redis/数据库。
- 同一时刻仅支持一个全局 DEBUG 窗口（符合“改查别单即作废旧窗口”的语义）。
- 日志队列有界（默认 10000），极端积压时业务线程最多阻塞 2 秒，之后该条
  记录入队失败（计数可观测性可进一步增强）。
- 页面无鉴权，默认只暴露在内网/本地；上线前需接入值班系统 SSO 与审计日志。
- 结算服务为模拟实现（固定 5 个步骤、随机金额），接真实结算链路时替换
  `worker.run_settlement` 即可，日志管线与窗口机制无需改动。

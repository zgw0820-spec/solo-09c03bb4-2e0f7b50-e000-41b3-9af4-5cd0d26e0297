# gateway-counter-query

网关请求计数 `http_requests_total` 已迁移到新监控分片。本服务提供查询 API，从
**两套 Prometheus**（旧分片 / 新分片）读取同一指标的**原始样本**，按切换时刻拼接
后累计请求量，供值班员核对跨切换点的流量。

## 计算口径

- **分片路由**：样本时间 `t < switchover` 取旧分片，`t >= switchover` 取新分片。
- **基准**：取 `start` 时刻的样本，或 `[start-300s, start]` 内最近的一个样本
  （`BASELINE_LOOKBACK_SECONDS` 可调）。
- **累加**：对 `(start, end]` 内样本按时间排序，累加相邻样本差值（首个差值为
  `首个窗内样本 - 基准`）；**读数下降时（计数器重置/换分片）计入后一个读数本身**。
- **按需取数**：只访问实际持有所需时间戳的分片。区间和基准都落在一侧时，另一侧
  离线不影响出数（先查新分片，若基准已在新侧找到且区间不跨切换点，则不再访问旧
  分片）。响应里的 `shards_queried` 可验证这一点。
- **在途快照**：切换时刻在查询**受理时**快照一次，查询期间值班员可通过
  `PUT /config/switchover` 修正，在途查询仍用受理时的值（响应回显实际使用的
  `switchover`）。

## 目录

```
app/            FastAPI 查询服务
  core.py         纯逻辑：路由/基准/累加（可单测，fetcher 依赖注入）
  prom_client.py  Prometheus HTTP API 客户端（range-vector 取原始样本）
  config.py       环境配置 + 可热更新的切换时刻
  main.py         HTTP 端点
datasource/     本地数据源：讲 Prometheus /api/v1/query 线格式的 stub + 样本 fixtures
scripts/demo.sh 端到端演示/冒烟（12 项断言）
tests/          单元测试（18 项）
```

原始样本通过 Prometheus 的 range-vector 即时查询获取：
`GET /api/v1/query?query=http_requests_total[<dur>s]&time=<end>`，返回的 matrix
`values` 即未按 step 对齐的真实样本。接真实 Prometheus 时只需改
`PROM_OLD_URL` / `PROM_NEW_URL`。

## 运行

### Docker Compose（推荐）

```bash
docker compose up --build
# API:        http://localhost:8080
# 旧分片数据源: http://localhost:9101   新分片数据源: http://localhost:9102
```

单侧离线演练：

```bash
docker compose stop prom-old   # 新侧查询照常；跨分片查询返回 502 shard_unavailable
docker compose start prom-old
```

### 本地直跑（开发）

```bash
pip install -r app/requirements.txt
FIXTURE=datasource/fixtures/old_shard.json PORT=9101 python3 datasource/server.py &
FIXTURE=datasource/fixtures/new_shard.json PORT=9102 python3 datasource/server.py &
cd app && SWITCHOVER=1796025600 \
  PROM_OLD_URL=http://localhost:9101 PROM_NEW_URL=http://localhost:9102 \
  python3 -m uvicorn main:app --port 8000
```

## API

| 端点 | 说明 |
|---|---|
| `GET /query?start=&end=[&metric=][&labels=]` | 跨分片累计查询。`start`/`end` 支持 unix 秒或 RFC3339；`metric` 默认 `http_requests_total`；`labels` 形如 `job="gateway",instance="gw-1"` |
| `GET /config` | 查看当前切换时刻与分片地址 |
| `PUT /config/switchover` | 修正切换时刻，body `{"switchover": 1796027400}`（也接受 RFC3339 字符串）。在途查询不受影响 |
| `GET /healthz` | 存活探针 |

示例（fixtures 的切换时刻 `T = 1796025600 = 2026-11-30T08:00:00Z`）：

```bash
# 跨切换点：旧分片 4 个样本 + 新分片 5 个样本，含 2 次计数器重置
curl -s "http://localhost:8080/query?start=$((T-600))&end=$((T+600))" | jq
# => {"status":"success","total":470,"resets":2,
#     "baseline":{"time":1796025000,"value":380,"shard":"old"},
#     "shards_queried":["new","old"], ...}

# 值班员修正切换时刻
curl -s -X PUT http://localhost:8080/config/switchover \
  -H 'Content-Type: application/json' -d '{"switchover": "2026-11-30T08:30:00Z"}'
```

错误返回（均带原因，`status=error`）：

| `error` | HTTP | 触发条件 |
|---|---|---|
| `shard_unavailable` | 502 | 所需分片读取失败（连接/超时/Prometheus 报错） |
| `missing_baseline` | 422 | `[start-300s, start]` 内无样本可作基准 |
| `no_samples_in_window` | 422 | `(start, end]` 内无样本 |
| `ambiguous_series` | 422 | 选择器在某分片匹配到多条序列，需用 `labels` 收窄 |
| `invalid_request` | 400 | 时间无法解析、`end<=start`、指标名/标签非法 |

## 测试

```bash
python3 tests/test_core.py                 # 单元测试（无需网络/服务）
docker compose up --build -d               # 或按上文本地直跑
bash scripts/demo.sh                       # 端到端 12 项断言（compose 时 API 在 8080）
```

## 实测结果（2026-11-30，本机 Python 3.11 直跑，链路 = 2 个数据源 + API）

- 单元测试 18/18 通过；`scripts/demo.sh` 12/12 通过。
- 跨分片 `T-600..T+600`：`total=470`，基准取自旧分片 `(T-600, 380)`，两侧样本按
  切换时刻正确归属，2 次读数下降（换分片 640→3、新分片内重置 200→10）均按
  “计入后一个读数”处理。
- 单侧区间：旧侧 `T-1800..T-60` → `560`，`shards_queried=["old"]`；新侧
  `T+60..T+3600` → `1060`，`shards_queried=["new"]`（基准窗虽跨切换点，但最新
  基准样本在新侧，旧分片未被访问）。
- 单侧离线：kill 旧分片后新侧查询仍出 `1060`；kill 新分片后旧侧查询仍出 `560`；
  两种情况下跨分片查询都返回 `502 shard_unavailable` 并注明是哪一侧。
- 错误路径：缺基准、窗内无样本、非法时间、`end<=start`、多序列匹配均返回对应
  错误码与原因。
- 切换时刻热更新：改为 `T+1800` 后同一查询变为旧侧单分片 `total=260`；
  给新分片数据源注入 2s 延迟后，先发查询再在途中改切换时刻——在途查询仍按受理
  时的 `T` 返回 `470`，之后的新查询用新值返回 `260`。

## 未完成项 / 限制

- 本开发环境没有 docker，`docker compose up` 未实际执行；已用等效的本地进程
  组合验证同一链路，compose 文件按标准配置编写，建议在有 docker 的环境跑一次
  `docker compose up --build && bash scripts/demo.sh` 复核。
- 本地数据源是 Prometheus HTTP API 兼容的 stub（fixtures 静态样本），并非真实
  Prometheus；线格式一致，接真 Prometheus 只需改环境变量，但未经真实
  Prometheus 回归（后续可用 `promtool tsdb create-blocks-from` 回填样本做 e2e）。
- 选择器匹配到多条序列时报错而非求和（口径上“同一条序列”）；如需多序列聚合
  要另行定义。
- 切换时刻只保存在内存，重启后回退到 `SWITCHOVER` 环境变量值；未做持久化。
- 计数按 float64 累加，未处理 Prometheus staleness 标记与 native histogram。
- 服务无鉴权/限流，仅限内网值班使用。

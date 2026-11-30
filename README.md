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
- **序列判定**：样本归属按查询**受理时**快照的切换时刻划分；某分片返回的序列
  只有在本次所需时间范围内持有**归该分片所有**的样本时才算有效序列（旧分片在
  切换时刻多返回的一条序列、或样本落在所需范围外的序列，都不参与判定，不会
  误报歧义）。同一分片有多条有效序列，或两侧实际用到的序列**完整标签集**不一致
  （如旧侧基准与新侧读数来自不同 instance），返回 `ambiguous_series` 并在
  `conflicting_series` / `conflicting_labels` 中列出冲突标签。
- **按需取数**：只访问实际持有所需时间戳的分片，每个所需分片最多查询一次。
  区间和基准都落在一侧时，另一侧离线不影响出数（先查新分片，若基准已在新侧
  找到且区间不跨切换点，则不再访问旧分片）。响应里的 `shards_queried` 可验证
  这一点。
- **在途快照**：切换时刻在查询**受理时**快照一次，查询期间值班员可通过
  `PUT /config/switchover` 修正，在途查询仍用受理时的值（响应回显实际使用的
  `switchover`）。

## 目录

```
app/            FastAPI 查询服务
  core.py         纯逻辑：路由/基准/序列判定/累加（可单测，fetcher 依赖注入）
  prom_client.py  Prometheus HTTP API 客户端（range-vector 取原始样本）
  config.py       环境配置 + 可热更新的切换时刻
  main.py         HTTP 端点
datasource/     本地数据源：讲 Prometheus /api/v1/query 线格式的 stub + 样本 fixtures
scripts/demo.sh 端到端演示/冒烟（17 项断言）
tests/          单元测试（26 项）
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
#     "series":{"old":{...,"instance":"gw-1"},"new":{...,"instance":"gw-1"}},
#     "shards_queried":["new","old"], ...}

# 值班员修正切换时刻
curl -s -X PUT http://localhost:8080/config/switchover \
  -H 'Content-Type: application/json' -d '{"switchover": "2026-11-30T08:30:00Z"}'
```

fixtures 里除主序列 `http_requests_total{job="gateway",instance="gw-1"}` 外还有：

- 旧分片上的 `instance="gw-2"`：仅在切换时刻 `T` 有一个样本（切换秒旧分片
  多抓到的杂散序列），用于验证不误报歧义；
- `job="gateway-v2"` 序列对：旧侧 `instance="gw-old"`、新侧 `instance="gw-new"`，
  用于演示两侧标签集不一致时的 `ambiguous_series`。

错误返回（均带原因，`status=error`）：

| `error` | HTTP | 触发条件 |
|---|---|---|
| `shard_unavailable` | 502 | 所需分片读取失败（连接/超时/Prometheus 报错） |
| `missing_baseline` | 422 | `[start-300s, start]` 内无样本可作基准 |
| `no_samples_in_window` | 422 | `(start, end]` 内无样本 |
| `ambiguous_series` | 422 | 某分片在所需范围内有多条有效序列，或两侧实际用到的序列完整标签集不一致；响应带 `conflicting_series`（冲突的完整标签集）与 `conflicting_labels`（取值不同的标签键），需用 `labels` 收窄 |
| `invalid_request` | 400 | 时间无法解析、`end<=start`、指标名/标签非法 |

## 测试

```bash
python3 tests/test_core.py                 # 单元测试（无需网络/服务）
docker compose up --build -d               # 或按上文本地直跑
bash scripts/demo.sh                       # 端到端 17 项断言（compose 时 API 在 8080）
```

## 实测结果（2026-11-30，本机 Python 3.11 直跑，链路 = 2 个数据源 + API）

- 单元测试 26/26 通过；`scripts/demo.sh` 17/17 通过。
- 跨分片 `T-600..T+600`：`total=470`，基准取自旧分片 `(T-600, 380)`，两侧样本按
  切换时刻正确归属，2 次读数下降（换分片 640→3、新分片内重置 200→10）均按
  “计入后一个读数”处理。
- 序列判定（本次修复重点，均与修复前代码同环境对比验证）：
  - 旧分片在切换时刻 `T` 多返回一条 `instance="gw-2"` 序列（仅 1 个样本）：
    修复前同一查询误报 `ambiguous_series`，修复后归新分片所有、被忽略，
    跨分片查询正常返回 `470`，`series.old.instance="gw-1"`。
  - 旧侧基准（`gw-old`）与新侧读数（`gw-new`）来自不同实例：修复前静默给出
    `total=25`（无意义的跨序列累加），修复后返回 `ambiguous_series`，
    `conflicting_labels.instance=["gw-new","gw-old"]`，并附两侧完整标签集。
  - 新分片在 `(T+60, T+4200]` 内有两条有效序列（`gw-1`/`gw-new`）：未加标签
    的查询报 `ambiguous_series`；加 `labels=job="gateway-v2"` 收窄后正常出数
    （`total=20`，仅查新分片）。
  - 比较基于完整标签集：两侧仅差一个选择器未提及的标签（如 `dc`）也会判冲突
    （单元测试覆盖）。
- 单侧区间：旧侧 `T-1800..T-60` → `560`，`shards_queried=["old"]`；新侧
  `T+60..T+3600` → `1060`，`shards_queried=["new"]`（基准窗虽跨切换点，但最新
  基准样本在新侧，旧分片未被访问）。每个所需分片均只取数一次。
- 切换边界：`start=T` 时基准取自旧侧 `(T-10, 640)`、窗内样本全归新侧，
  `total=200`；`end=T` 时窗内样本全归旧侧，`total=260`；恰好落在 `T` 的样本
  归新分片。
- 单侧离线：kill 旧分片后新侧查询仍出 `1060`（含收窄后的 `gateway-v2` 查询
  `20`）；kill 新分片后旧侧查询仍出 `560`；两种情况下跨分片查询都返回
  `502 shard_unavailable` 并注明是哪一侧。
- 错误路径：缺基准、窗内无样本、非法时间、`end<=start`、多序列匹配均返回对应
  错误码与原因。
- 切换时刻热更新：改为 `T+1800` 后，杂散样本 `gw-2@T` 归旧分片，未收窄的同一
  查询如实地报 `ambiguous_series`；加 `labels=instance="gw-1"` 后变为旧侧单分片
  `total=260`。给新分片数据源注入 3s 延迟后，先发查询再在途中改切换时刻——
  在途查询仍按受理时的 `T` 返回 `470`（重复 4 次验证），之后的新查询用新值。

## 未完成项 / 限制

- 本开发环境没有 docker，`docker compose up` 未实际执行；已用等效的本地进程
  组合验证同一链路，compose 文件通过 YAML 解析校验且按标准配置编写，建议在有
  docker 的环境跑一次 `docker compose up --build && bash scripts/demo.sh` 复核。
- 本地数据源是 Prometheus HTTP API 兼容的 stub（fixtures 静态样本），并非真实
  Prometheus；线格式一致，接真 Prometheus 只需改环境变量，但未经真实
  Prometheus 回归（后续可用 `promtool tsdb create-blocks-from` 回填样本做 e2e）。
- 选择器匹配到多条有效序列时报错而非求和（口径上“同一条序列”）；如需多序列
  聚合要另行定义。
- 切换时刻只保存在内存，重启后回退到 `SWITCHOVER` 环境变量值；未做持久化。
- 计数按 float64 累加，未处理 Prometheus staleness 标记与 native histogram。
- 服务无鉴权/限流，仅限内网值班使用。

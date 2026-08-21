# Reliable Notification Service

一个面向企业内部业务系统的 HTTP(S) 通知投递服务 MVP。业务系统提交通知后，只需要确认服务已持久化接收；实际调用供应商 API、失败重试和死信管理由本服务负责。

实现仅依赖 Python 标准库和 SQLite，便于在本地直接运行，也刻意避免为第一版引入消息队列、缓存和调度平台。

## 快速开始

要求 Python 3.11+。

```bash
export NOTIFICATION_API_TOKEN=dev-token
python3 -m notification_service
```

服务默认监听 `127.0.0.1:8080`，数据写入 `data/notifications.db`。

提交一条通知：

```bash
curl -i http://127.0.0.1:8080/v1/deliveries \
  -H 'Authorization: Bearer dev-token' \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: order-paid-20260821-123' \
  -d '{
    "url": "https://vendor.example/webhooks/order-paid",
    "method": "POST",
    "headers": {"X-Tenant": "acme"},
    "body": {"order_id": "123", "amount": 99.00}
  }'
```

返回 `202 Accepted` 表示通知已持久化，不表示供应商已经收到。使用返回的 `id` 查询最终状态：

```bash
curl http://127.0.0.1:8080/v1/deliveries/<delivery-id> \
  -H 'Authorization: Bearer dev-token'
```

运行测试：

```bash
make test
```

也可以使用容器运行：

```bash
docker build -t notification-service .
docker run --rm -p 8080:8080 \
  -e NOTIFICATION_API_TOKEN=dev-token \
  -v "$PWD/data:/data" \
  notification-service
```

## 问题理解与系统边界

本题的核心不是“发一个 HTTP 请求”，而是切断业务事务与不稳定外部系统之间的同步依赖。接收成功必须意味着通知意图已经安全落盘；此后即使供应商短暂失败或服务进程重启，通知仍会继续投递。

本系统解决：

- 统一接收不同 URL、Header 和 Body 的 HTTP 通知。
- 提交幂等，避免业务系统因超时重试而创建重复任务。
- 通知持久化、异步投递、超时控制、失败分类和自动重试。
- Worker 崩溃后的任务接管，以及达到上限后的死信保留和人工重投。
- 单条状态查询、健康检查和按状态统计的 Prometheus 文本指标。
- 基础的 API 鉴权、目标地址校验、Header 校验和请求大小限制。

本系统明确不解决：

- **业务事件生产的一致性**：业务数据库已提交但通知未提交的问题，应由调用方使用 transactional outbox 或 CDC 解决。本服务无法跨业务数据库建立原子事务。
- **严格全局顺序或同一实体顺序**：重试会天然改变完成顺序。需要顺序时应在后续版本增加分区键及串行消费。
- **Exactly-once**：HTTP 请求可能已被供应商执行，但本服务在记录成功前崩溃，因此无法判断是否需要重发。跨两个独立系统无法凭空提供 exactly-once。
- **供应商协议编排**：第一版接收最终 URL、Header 和 Body，不维护模板、签名插件或字段映射 DSL，避免把可靠投递服务变成集成平台。
- **凭证生命周期管理**：MVP 会持久化调用方给出的 Header；生产环境应只接收 Secret 引用并在投递时从密钥管理系统取值。
- **通知结果驱动业务流程**：调用方可以查询状态，但通知响应内容不会参与业务决策，也不会被持久化。

## 架构与数据流

```mermaid
flowchart LR
    A[业务系统] -->|POST + Idempotency-Key| B[接收 API]
    B -->|事务提交后返回 202| C[(SQLite WAL)]
    D[Delivery Workers] -->|原子领取 + 租约| C
    D -->|HTTP 请求| E[外部供应商 API]
    E -->|2xx| D
    D -->|成功 / 下次时间 / 死信| C
    F[运维或调用方] -->|查询 / 指标 / 人工重投| B
```

关键时序：

1. API 校验鉴权、幂等键、目标地址、方法、Header 和 Body。
2. 在 SQLite 事务中写入 `pending` 任务，提交成功后才返回 `202`。
3. Worker 使用 `BEGIN IMMEDIATE` 原子领取到期任务，写入唯一租约 token 并增加尝试次数。
4. 目标返回 2xx 后标记成功；可恢复失败计算下次投递时间；永久失败或耗尽预算进入死信。
5. Worker 在请求已发出后崩溃时，租约到期会被其他 Worker 接管。旧 Worker 的租约 token 已失效，不能覆盖新 Worker 的结果。

状态机：

```text
pending -> in_progress -> succeeded
   ^            |
   |            +-> pending       (可恢复失败且未耗尽预算)
   |            +-> dead_letter   (永久失败或耗尽预算)
   |                    |
   +--------------------+          (人工重投，开始新重试周期)
```

## 可靠性与失败处理

### 投递语义：至少一次

选择 **at-least-once**。原因是宁可在少数故障窗口产生重复，也不能静默丢通知。存在重复的典型窗口是：供应商已成功处理请求，但 Worker 在把结果写回 SQLite 前崩溃。

为了让下游有机会去重，每条通知的 UUID 在每次尝试中保持不变，并自动发送：

- `X-Notification-Id: <delivery-id>`
- `Idempotency-Key: <delivery-id>`（调用方没有设置时）

供应商若支持幂等键，应按该值去重。供应商不支持时，调用方必须接受极少量重复的可能性。

### 失败分类

| 结果 | 策略 | 判断依据 |
|---|---|---|
| 2xx | 成功，不再重试 | 供应商明确接受 |
| 网络错误、连接错误、超时 | 重试 | 通常是暂时故障，且无法确认是否送达 |
| 408、425、429 | 重试 | 请求超时、过早请求或限流通常可恢复 |
| 5xx | 重试 | 供应商服务端故障通常可恢复 |
| 3xx | 进入死信 | 禁止自动重定向，避免凭证泄漏和绕过目标校验 |
| 其他 4xx | 进入死信 | 请求格式、权限等问题不会因原样重试而恢复 |

默认最多尝试 8 次。重试采用指数退避加 full jitter，间隔上限 300 秒；供应商给出 `Retry-After` 时会遵守，但同样受上限约束，避免任务被无限推迟。

耗尽预算或遇到永久失败时，完整任务和最后错误保留在 `dead_letter` 状态，不会丢弃。修复目标系统或配置后，可调用：

```http
POST /v1/deliveries/{id}/retry
```

人工重投会开启新的自动重试周期；`attempt_count` 仍保留生命周期累计次数，`cycle_attempt_count` 表示本轮次数。

### 进程和存储故障

- SQLite 使用 WAL、`synchronous=FULL` 和显式事务；API 仅在提交成功后确认接收。
- `in_progress` 任务带租约。进程退出后无需专门恢复脚本，到期任务会被再次领取。
- 租约 token 防止已超时的旧 Worker 覆盖新 Worker 的状态。
- 服务优雅退出时停止接收并等待正在执行的 Worker，等待上限略长于 HTTP 请求超时。
- SQLite 文件损坏、磁盘永久丢失和节点级故障不由应用层消除；生产部署必须使用有备份和故障恢复能力的持久磁盘。

## API

### `POST /v1/deliveries`

必须提供 `Idempotency-Key`。同一个键和同一份规范化请求会返回原任务；同一个键搭配不同请求会返回 `409`，避免误把不同业务事件合并。

请求字段：

| 字段 | 必填 | 说明 |
|---|---:|---|
| `url` | 是 | 目标地址，生产默认只允许 HTTPS |
| `method` | 否 | `POST`、`PUT` 或 `PATCH`，默认 `POST` |
| `headers` | 否 | 字符串到字符串的对象；Host、Content-Length 等逐跳 Header 禁止传入 |
| `body` | 二选一 | 任意 JSON 值，服务自动序列化并默认使用 `application/json` |
| `body_base64` | 二选一 | 任意二进制 Body 的 Base64 字符串 |

### 其他端点

| 方法与路径 | 用途 | 鉴权 |
|---|---|---:|
| `GET /v1/deliveries/{id}` | 查询任务状态和最后错误 | 是 |
| `POST /v1/deliveries/{id}/retry` | 重新投递死信 | 是 |
| `GET /metrics` | 各状态任务数，Prometheus 文本格式 | 是 |
| `GET /health/live` | 进程存活检查 | 否 |
| `GET /health/ready` | SQLite 可用性检查 | 否 |

## 安全设计

通知服务可以访问外网，又允许调用方提供 URL，因此 SSRF 是必须主动管理的风险：

- 默认只允许 HTTPS。
- 创建任务及每次投递前都重新解析目标，拒绝 loopback、private、link-local、multicast 和 reserved 地址。
- URL 禁止携带用户名密码和 fragment。
- 禁止自动重定向，禁用进程环境中的 HTTP 代理。
- 拒绝 `Host`、`Content-Length`、`Transfer-Encoding` 等敏感或逐跳 Header。
- API 支持固定 Bearer token，并以常量时间比较；生产环境必须设置 token，且应在反向代理层增加 mTLS、调用方身份和限流。
- 默认接收请求最大 1 MiB，避免无界内存和磁盘占用。

应用内 DNS 校验仍存在解析与连接之间的竞态窗口。生产环境不能只依赖这层校验，还应使用 egress firewall/proxy 做目标域名或 IP allowlist，并阻断云元数据地址。若供应商集合稳定，allowlist 比通用公网校验更可靠。

## 关键工程决策与取舍

### 为什么第一版选择 SQLite

SQLite 把“持久队列”和任务状态放在同一个事务数据库中，没有额外服务依赖，能用很少的代码正确表达提交、领取、租约和状态转换。对单节点、低到中等流量的内部 MVP，它比“API + Redis + Celery + 结果数据库”更容易部署、理解和恢复。

代价是写并发和横向扩展有限，也不适合多个容器共享网络文件系统。不使用 SQLite 的首选替代是 PostgreSQL：使用 `SELECT ... FOR UPDATE SKIP LOCKED` 领取任务，同时保留当前状态机和 API。流量进一步上升后，再把待投递事件写入 Kafka/SQS 等队列并使用独立状态库。

### 为什么不追求 exactly-once

在普通 HTTP 供应商没有幂等协议或查询接口时，发送方无法区分“请求未到达”和“已执行但响应丢失”。声称 exactly-once 会掩盖真实故障窗口。第一版明确提供 at-least-once，并把稳定通知 ID 传给下游，是可验证且诚实的语义。

### 为什么不做供应商 Adapter

题目只要求不同 URL、Header 和 Body。通用投递模型已经覆盖这一点。第一版加入供应商注册中心、模板语言、脚本转换或插件系统，会同时引入版本管理、密钥管理、表达式安全和调试成本，却不提升投递可靠性。因此把“构造供应商请求”保留给业务系统。

### 为什么不直接引入消息队列

消息队列能提高吞吐和隔离，但不能自动解决幂等、重试毒消息、状态查询、死信运营或“业务事务到消息”的原子性。当前规模未知时，先使用一个可持久化、可测试的数据库队列，能避免过早支付基础设施和运维成本。

## 演进路线

1. **单节点容量阶段**：增加队列深度、成功率、延迟分位数、最老 pending 年龄和死信告警；增加数据保留与归档任务。
2. **多实例阶段**：迁移 PostgreSQL，使用 `SKIP LOCKED` 并保留租约 token；API 和 Worker 分进程部署，各自独立扩容。
3. **大流量阶段**：接收事务写数据库 outbox，再发布到 Kafka/SQS；按供应商或租户分区，实施独立并发、速率限制和熔断，避免故障供应商占满 Worker。
4. **集成复杂度阶段**：在明确需求后增加加密的供应商凭证、签名策略、目标 allowlist、请求模板版本和回放审计，而不是开放任意代码插件。
5. **跨地域阶段**：根据 RPO/RTO 选择托管多可用区数据库和队列；先定义故障恢复目标，再决定是否需要主动-主动架构。

## 配置

| 环境变量 | 默认值 | 说明 |
|---|---:|---|
| `NOTIFICATION_HOST` | `127.0.0.1` | 监听地址 |
| `NOTIFICATION_PORT` | `8080` | 监听端口 |
| `NOTIFICATION_DB_PATH` | `data/notifications.db` | SQLite 文件路径 |
| `NOTIFICATION_API_TOKEN` | 空 | Bearer token；为空仅适合本地开发 |
| `NOTIFICATION_WORKERS` | `2` | Worker 线程数 |
| `NOTIFICATION_REQUEST_TIMEOUT` | `10` | 单次外部请求超时（秒） |
| `NOTIFICATION_LEASE_SECONDS` | `30` | 任务租约（必须大于请求超时） |
| `NOTIFICATION_MAX_ATTEMPTS` | `8` | 每个自动重试周期的最大尝试数 |
| `NOTIFICATION_BASE_RETRY` | `1` | 退避基数（秒） |
| `NOTIFICATION_MAX_RETRY` | `300` | 单次退避上限（秒） |
| `NOTIFICATION_MAX_REQUEST_BYTES` | `1048576` | API 请求上限 |
| `NOTIFICATION_ALLOW_HTTP_TARGETS` | `false` | 是否允许明文 HTTP，仅本地测试建议开启 |
| `NOTIFICATION_ALLOW_PRIVATE_TARGETS` | `false` | 是否允许私网目标，仅受控环境或本地测试开启 |

## 代码结构

```text
notification_service/
  api.py          HTTP API、鉴权和请求解析
  config.py       环境配置和启动校验
  dispatcher.py   HTTP 投递、失败分类、退避和 Worker
  models.py       领域模型
  store.py        SQLite schema、事务领取和状态转换
  validation.py   URL、方法和 Header 安全校验
tests/
  test_store.py       幂等和租约并发语义
  test_validation.py  SSRF 与 Header 校验
  test_end_to_end.py  真实本机 HTTP 端到端投递
```

测试覆盖关键失败路径，而不仅是 happy path：幂等重复和冲突、过期租约接管、旧租约防覆盖、私网目标拒绝、503/429 自动重试、400 死信、人工重投、稳定下游幂等 ID 和 API 鉴权。

AI 协作过程与取舍记录见 [AI_USAGE.md](AI_USAGE.md)。

<!-- Banner -->
<div align="center">

![OpenZep Banner](./docs/banner.png)

# OpenZep

**Self-hosted Zep API-compatible memory service powered by Graphiti knowledge graph.**

[![License](https://img.shields.io/badge/license-OpenZep%20Proprietary-red?style=flat-square)](./LICENSE)
[![Python](https://img.shields.io/badge/python-3.11--3.12-blue?style=flat-square&logo=python)](https://python.org)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115+-green?style=flat-square&logo=fastapi)](https://fastapi.tiangolo.com)
[![Graphiti](https://img.shields.io/badge/graphiti--core-0.28+-orange?style=flat-square)](https://github.com/getzep/graphiti)
[![Neo4j](https://img.shields.io/badge/Neo4j-5-blue?style=flat-square&logo=neo4j)](https://neo4j.com)

[快速开始](#快速开始) · [API 文档](#api-endpoints) · [配置](#configuration) · [架构](#architecture) · [许可证](#license)

</div>

---

> Zep Cloud 于 2025 年 4 月废弃开源社区版，但大量应用仍依赖 Zep API 格式。
> **OpenZep** 填补这一空白：完全自托管的 Zep API 兼容服务，底层使用 Graphiti 时序知识图谱引擎，支持接入任意 OpenAI 兼容 LLM API。

---

## ✨ 核心特性

- **无缝替换 Zep Cloud** — 已有 Zep 应用零改动迁移，只需修改 endpoint
- **自由选择 LLM** — 支持 Claude、GPT、SiliconFlow、Ollama 等任意 OpenAI 兼容 API
- **完全自托管** — 数据不出本地，无订阅费，无隐私风险
- **真实图谱记忆** — 基于 Graphiti 时序知识图谱，自动提取实体关系，非简单向量检索
- **Graph API 兼容** — 覆盖当前集成使用的 `zep-cloud==3.13.0` graph 调用面
- **Docker 一键部署** — 开箱即用

---

## 快速开始

### 前置要求

- Docker & Docker Compose
- 任意 OpenAI 兼容 LLM API Key

如果你要用 `OPENZEP_INSTALL_MODE=local` 本机运行后端，再额外准备：

- Python 3.11 或 3.12
- 建议先执行 `python3 --version`
- 如果系统里同时有多个 Python，可用 `PYTHON_BIN=python3.12 bash setup.sh` 指定解释器

### 一键启动

```bash
# 1. 克隆项目
git clone https://github.com/N1nEmAn/openzep.git
cd openzep

# 2. 运行 Docker 安装脚本
bash setup_docker.sh

# 3. 验证
curl http://localhost:8000/healthz
# {"status": "ok"}
```

这个脚本会自动处理 Docker 场景下的地址问题。
如果你填的是宿主机上的本地网关或代理，例如 `http://localhost:11434/v1` 或 `http://127.0.0.1:8080/v1`，脚本会在写入 `.env` 时自动改成 `http://host.docker.internal:...`，避免容器内无法访问宿主机服务。

> `docker-compose.yml` 也已内置 `host.docker.internal:host-gateway`，用于 Linux 下访问宿主机。

### 最简配置（仅三行）

```env
LLM_API_KEY=your-api-key
LLM_BASE_URL=https://api.siliconflow.cn/v1
LLM_MODEL=Qwen/Qwen2.5-72B-Instruct
```

> **注意**：如果你的 LLM 端点不支持 embedding（如 Anthropic 官方 API），需额外配置 `EMBEDDER_*` 指向支持 embedding 的服务（SiliconFlow、OpenAI 均支持）。

### 接入现有 Zep 应用

如果你接入的是 **MiroFish**，不要把下面这段 `ZepClient(...)` 示例手动加到源码里。

直接运行：

```bash
bash install_mirofish.sh
```

按提示填写 `LLM API`、`OpenZep API Key`、`OpenZep URL` 和 `MiroFish 路径` 即可。

默认会走 `docker` 安装模式，并在启动容器前自动写好 `.env`：

- 自动配置 `LLM_*` / `EMBEDDER_*`
- 自动修正 Docker 内访问宿主机的 `localhost` / `127.0.0.1`
- 自动写入 `NEO4J_PASSWORD`
- 自动更新 MiroFish 的 `ZEP_BASE_URL`、`ZEP_API_KEY` 和关键 Zep 客户端文件
- 如果检测到 MiroFish 使用 Docker Compose，会自动把容器内需要的 `localhost` / `127.0.0.1` 改成 `host.docker.internal`
- 会自动生成 compose override 文件，为 `mirofish` 服务补上 `host.docker.internal:host-gateway`

如果你明确要本机直接跑 `uvicorn`，可以切到本地模式：

```bash
OPENZEP_INSTALL_MODE=local bash install_mirofish.sh
```

详细说明见 [INSTALL.md](./INSTALL.md)。

下面这段 Python 示例，适用于你自己写的独立 Zep 客户端应用：

```python
from zep_python import ZepClient

client = ZepClient(
    api_key="your-api-key",   # .env 中的 API_KEY，留空则不填
    base_url="http://localhost:8000"
)
```

---

## 实测验证：与 MiroFish 完整集成

OpenZep 已通过与 [MiroFish](https://github.com/666ghj/MiroFish)（多智能体舆论模拟系统）的完整集成测试，验证了全链路兼容性。

### 测试环境

- **openzep** v0.2.0（本次修复版本）
- **mirofish** latest，Docker 部署
- **LLM**：Claude Opus 4.6（通过 OpenAI 兼容接口）
- **Embedder**：BAAI/bge-m3（SiliconFlow）

### 测试流程

1. **图谱构建**：上传 48KB 种子文档，自动提取本体（10种实体类型 + 10种关系类型）
2. **Episode 处理**：异步并行处理 68 个 episode，全部完成
3. **图谱结果**：**161 节点，190 条边**，耗时 966 秒
4. **多智能体模拟**：161 个 Agent 并行运行，Twitter + Reddit 双平台，**168 轮模拟**
5. **总计交互**：**7000+ 次 Agent 行动**
6. **报告生成**：基于模拟数据自动生成结构化预测报告

### 截图

**总览**

<div align="center"><img src="./docs/overview.jpg" width="500"></div>

**图谱可视化（161节点，190边）**

<div align="center"><img src="./docs/graph-visual-1.jpg" width="500"></div>

<div align="center"><img src="./docs/graph-visual-2.jpg" width="500"></div>

**Simulation 准备阶段（161个Agent人设生成）**

<div align="center"><img src="./docs/agent-1.jpg" width="500"></div>

<div align="center"><img src="./docs/agent-2.jpg" width="500"></div>

**预测报告总览**

<div align="center"><img src="./docs/report.jpg" width="500"></div>

### 本次修复的关键兼容性问题

| 问题 | 影响 | 修复方案 |
|------|------|----------|
| 仅支持 `Bearer` 鉴权格式 | mirofish 使用 `Api-Key` 格式，鉴权失败 | 同时支持两种格式 |
| episode 同步处理导致超时 | 大批量 episode 处理超时，图谱构建失败 | 改为持久化队列、写入并发限制和进度轮询 |
| MiroFish 动态 ontology 未生效 | 所有实体都退化成 `ExtractedEntity`，图谱类型单一 | 接入 `/entity-types`，将 ontology 注入 Graphiti 提取流程，仅在无自定义标签时回退 |
| 空图谱查询抛出异常 | 初始化阶段报错 | 捕获异常返回空列表 |
| `EpisodeResponse` 缺少 `processed` 字段 | mirofish 无法轮询摄入结果 | 按摄入状态返回 `processed` 和 `error` |

---

## Architecture

<div align="center">

![Architecture](./docs/architecture.png)

</div>

## API Endpoints

### Sessions

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/api/v2/sessions` | 创建会话 |
| `GET` | `/api/v2/sessions` | 列出所有会话 |
| `POST` | `/api/v2/sessions/search` | 跨会话语义搜索 |
| `GET` | `/api/v2/sessions/{id}` | 获取会话详情 |
| `PATCH` | `/api/v2/sessions/{id}` | 更新会话 metadata |
| `DELETE` | `/api/v2/sessions/{id}` | 删除会话 |

### Memory

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/api/v2/sessions/{id}/memory` | 添加消息，触发知识图谱更新 |
| `GET` | `/api/v2/sessions/{id}/memory` | 获取记忆上下文（图谱 facts） |
| `DELETE` | `/api/v2/sessions/{id}/memory` | 清空会话记忆 |
| `GET` | `/api/v2/sessions/{id}/messages` | 获取消息历史 |
| `GET` | `/api/v2/sessions/{id}/messages/{uuid}` | 获取单条消息 |
| `PATCH` | `/api/v2/sessions/{id}/messages/{uuid}` | 更新消息 metadata |

### Users

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/api/v2/users` | 创建用户 |
| `GET` | `/api/v2/users` | 列出所有用户 |
| `GET` | `/api/v2/users/{id}` | 获取用户详情 |
| `PATCH` | `/api/v2/users/{id}` | 更新用户信息 |
| `DELETE` | `/api/v2/users/{id}` | 删除用户 |
| `GET` | `/api/v2/users/{id}/sessions` | 获取用户的所有会话 |

### Facts & Graph

当前集成固定使用 `zep-cloud==3.13.0`，调用面限于 graph API：

- 创建和配置图谱用 `graph.create`、`graph.set_ontology`。摄入和搜索用 `graph.add`、`graph.add_batch`、`graph.search`。
- Episode 读删用 `graph.episode.get`、`graph.episode.delete`。节点和边读取包括按 UUID 或图谱读取节点、按图谱读取边，以及读取节点关联的边。
- 图谱维护包括添加事实三元组、删除边、删除或更新节点，具体 HTTP 路径见下表。

兼容性验证范围限于上述集成调用。SDK 的 thread（含消息）、context、project、task 和 user
接口不在本次覆盖范围内。Graph SDK 的 clone、图谱详情读取与更新、按用户读取节点或边、
按图谱或用户列出 episode 等方法也未纳入该集成。下文的 session 和独立 batch 路由是服务
额外提供的接口，`graph.add_batch` 对应 `/graph-batch`。

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/api/v2/facts/{uuid}` | 获取单个知识图谱 fact |
| `DELETE` | `/api/v2/facts/{uuid}` | 删除单个 fact |
| `POST` | `/api/v2/graph/create` | 创建图谱 |
| `POST` | `/api/v2/graph/set-ontology` | 设置图谱 ontology |
| `POST` | `/api/v2/graph` | 添加 episode（单条） |
| `POST` | `/api/v2/graph-batch` | 批量添加 episode |
| `GET` | `/api/v2/graph/episodes/{uuid}` | 获取单个 episode 详情 |
| `DELETE` | `/api/v2/graph/episodes/{uuid}` | 删除单个 episode（级联清理关联边与孤儿节点） |
| `POST` | `/api/v2/graph/search` | 知识图谱语义搜索 |
| `POST` | `/api/v2/graph/add-fact-triple` | 添加一条事实三元组 |
| `GET` | `/api/v2/graph/node/{uuid}` | 获取单个图节点 |
| `POST` | `/api/v2/graph/node/graph/{graph_id}` | 按图谱读取节点 |
| `GET` | `/api/v2/graph/node/{uuid}/entity-edges` | 获取节点关联的边 |
| `POST` | `/api/v2/graph/edge/graph/{graph_id}` | 按图谱读取边 |
| `DELETE` | `/api/v2/graph/edge/{uuid}` | 删除单条边 |
| `DELETE` | `/api/v2/graph/node/{uuid}` | 删除单个节点 |
| `PATCH` | `/api/v2/graph/node/{uuid}` | 更新节点名称、摘要、标签或属性 |
| `GET` | `/api/v2/graph/{graph_id}/statistics` | 获取图谱统计信息 |
| `DELETE` | `/api/v2/graph/{graph_id}` | 删除整个图谱 |
| `GET` | `/api/v2/graph/list-all` | 列出所有知识图谱（含节点/边数量） |

#### Graph search

`POST /api/v2/graph/search` 接收必填的 `query`。搜索范围按
`graph_id → user_id → session_id` 选择第一个非空值。三项均未提供时，不指定图谱筛选。
`limit` 默认 10，限制在 1–1000；`min_score` 用于筛选匹配边。
`reranker`、`min_fact_rating` 和 `search_filters` 可传入，当前实现沿用 Graphiti 默认行为。

| `scope` | 响应内容 |
|---|---|
| `edges`（默认） | `edges` 返回匹配边，`facts` 按相同顺序返回边的事实文本。 |
| `nodes` | `nodes` 由匹配边的端点去重后推导。 |
| `episodes` | `episodes` 返回匹配边所引用的 episode。 |

响应包含 `edges`、`nodes`、`episodes` 和 `facts`，当前范围未填充的字段为空数组。
边和节点的 `source_description` 是兼容扩展，可用时取自关联 episode。

### Batch ingestion

本节记录独立的 batch 路由。先创建 batch，再添加 `graph_episode` items，最后调用
`process` 并轮询状态。

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/api/v2/batches` | 创建草稿 batch |
| `POST` | `/api/v2/batches/{id}/items` | 添加图谱 episode items |
| `POST` | `/api/v2/batches/{id}/process` | 开始异步处理 |
| `GET` | `/api/v2/batches/{id}` | 查询 batch 状态 |
| `GET` | `/api/v2/batches/{id}/items` | 查询 item 状态 |
| `DELETE` | `/api/v2/batches/{id}` | 删除 draft/terminal batch（级联删除 items；`processing` 返回 409） |

### 摄入队列（Neo4j 写入节流）

图谱摄入接口（`/graph`、`/graph-batch`、`/sessions/{id}/memory`、`/batches/{id}/process`）
都进入同一个**持久化摄入队列**（SQLite 表 `ingest_jobs`），由固定数量的 worker 执行：

- `GRAPH_MAX_CONCURRENT_INGEST`（默认 2）限制所有进程合计同时运行的 ingest job 数。
  `GRAPH_MAX_COROUTINES`（默认 4）限制单个 job 内 graphiti 的协程并发，两者相乘是协程数的近似上界，
  Cypher 语句数取决于 graphiti 内部执行路径。
- `GRAPH_MAX_CONCURRENT_READS`（默认 4）是每个 API 进程独立的直连 Neo4j 读预算。部署多个
  API 进程时，总预算随进程数相乘。覆盖以下接口的图数据库读取：
  - `POST /graph/search`、节点和边读取、`GET /graph/{id}/statistics`、
    `GET /graph/list-all`、episode 轮询回源。
  - `POST /sessions/search`、`GET /sessions/{id}/memory`、
    `GET /sessions/{id}/messages` 及单条消息读取、`GET /facts/{uuid}`。

  图统计在 Neo4j 端用 `COUNT` 统计节点、边和 episode。整图 DELETE 的 episode 枚举在
  mutation 锁内执行，使用独立于读预算的删除路径。
- `/graph-batch` 与 `POST /batches/{id}/items` 受 `GRAPH_MAX_BATCH_SIZE`（默认 500）限制。
  `/graph-batch` 按 `GRAPH_BULK_CHUNK_SIZE`（默认 50）拆成多个 bulk job，在同一个事务中原子入队。
  `POST /batches/{id}/process` 为每个 item 单独入队。遇到 **429** 时，此前已入队的 item 继续处理，
  调用方可重试提交剩余 item。
  `POST /sessions/{id}/memory` 每次最多接受 `GRAPH_MAX_SESSION_MESSAGES`（默认 200）条消息。
  超出上述条数限制返回 **422**，单条内容另受 `MAX_DATA_SIZE`（10000 字符）限制。
  请求按 `GRAPH_SESSION_MEMORY_CHUNK_SIZE`（默认 20）拆成多个 job 并原子入队。
  同一 session 的分片与同一请求的 bulk 分片均按输入顺序处理。
- 同一个 `graph_id` 的 job 按 ID 以 FIFO 顺序领取。前一个 job 处于运行或退避状态时，后续 job
  等待它进入终态。租约过期后的在途写入见下文。
- 任务落盘：进程重启后未完成的写入会继续执行。此前 `memory` 走 `BackgroundTasks`，
  HTTP 返回 200 后重启即静默丢数据。
- `GRAPH_INGEST_MAX_PENDING`（默认 5000）按工作量单位计。每个 pending 或 running job 占 1 单位，
  job 中的每条 episode 再占 1 单位。默认分片大小下，500 条的 `/graph-batch` 占 510 单位
  （10 个 job 加 500 条 episode），500 个 batch item 逐条入队共占 1000 单位。
  新 job 使积压超过上限时，写接口返回 **429**。
- 限流（包括异常的 `response.status_code == 429`）、超时和已识别的 Neo4j 瞬态错误均可重试。
  bulk 块先有限重试，耗尽后交给队列退避，可重试错误不拆分。
  不可重试错误最多拆分一次，子块仍失败时按条写入并逐条记录进度。

写入接口采用异步确认。`graph.add` 和 `graph.add_batch` 返回已入队的占位 UUID。
客户端可通过 `GET /api/v2/graph/episodes/{uuid}` 查询摄入状态。仅 `done` 返回
`processed: true`。排队和运行中为 `processed: false`，`failed` 和 `cancelled` 同样为
`processed: false`，并带 `error`，客户端应据此停止等待。

当前集成的客户端等待窗口为 600 秒。大批量文档的排队和处理可能超过该窗口，客户端超时后已入队
任务仍可能继续执行。上线前应按实际文档大小和并发做压测，再调整批次大小与摄入并发。

`GET /healthz` 会带上队列水位，方便观察积压：

```json
{"status": "ok", "ingest_queue": {"pending": 0, "running": 0, "done": 143, "failed": 0}}
```

#### 队列契约（多进程 / 重试 / 清理）

多个 API 进程可以共享同一个队列数据库，以下语义由 SQLite 保证，而非进程内存：

- **任务归属与租约（fencing）**：claim 写入 `claimed_by`（进程 owner）、唯一的
  `claim_token` 与 `lease_expires_at`。完成、失败、逐 episode 进度写入都带 `claim_token`
  做归属校验并检查 `rowcount`：租约被其他进程接管后的旧执行者无法再写入任何状态。
  启动/claim 只回收“租约确实已过期”的 `running` 任务；本进程自己的任务只有在该 job
  已不在 `_active_claims`（没有任何 worker 在执行）时才会被回收，不会抢走仍在运行的 worker。
- **心跳**：续租使用独立 SQLite 连接与短事务，不会被 claim 的 `BEGIN IMMEDIATE` 阻塞；
  只有仍对应本进程 `running` 任务的 graph 租约才会续期，释放失败的孤儿租约自然过期。
- **graph 级串行**：`graph_leases` 表记录 `graph_id` 的持有者与过期时间；claim 只选择
  租约空闲或已过期的 graph，因此跨进程任务也共享同一 graph 的租约。
- **破坏性操作互斥**：`DELETE /graph/{id}`、`DELETE /sessions/{id}/memory`、
  `DELETE /graph/episodes/{uuid}`（已落地的 episode）、`DELETE /facts/{uuid}` 都持有
  数据库级 `mutation` 锁。同一进程内的并发调用由 `asyncio.Lock` 串行化，每次获取使用
  独立 token；持锁期间所有进程停止 claim，并等待数据库中的 `running` 任务、本进程
  in-flight 任务以及存活的 graph 租约全部排空后执行。graph 级删除（`/graph/{id}`、
  `/sessions/{id}/memory`）还会在持锁时取消该 graph 的 **pending** 任务（历史 episode
  标记为 `cancelled`），避免删除完成后排队任务继续写入、把数据“复活”。
  `DELETE /facts/{uuid}` **不会**取消该 graph 的 pending 任务：排队中的 episode 仍可能
  重建等价边；取消它们会丢弃与该 fact 无关的排队写入。
  破坏性操作主体本身也受 `GRAPH_INGEST_DRAIN_TIMEOUT_SECONDS` 约束；续锁时会校验
  token / rowcount，锁丢失或主体超时都会让请求以 **409** 失败，而不是假装成功。
- **429 上限原子性**：`enqueue` 的“计数 + 插入”在同一个 `BEGIN IMMEDIATE` 事务内完成，
  多进程并发写入也无法共同越过 `GRAPH_INGEST_MAX_PENDING`。
- **已记录进度的重试**：每个 episode 的完成进度与真实 uuid 持久化在
  `ingest_job_episodes.done` / `result_uuid`。任务重试时跳过已记录为完成的 episode。
  轮询按 episode 粒度返回状态，`done` 为 `processed: true`，`failed` 和 `cancelled` 为
  `processed: false` 并带 `error`。bulk 路径同样把占位 uuid 映射到 graphiti 返回的真实 uuid，删除接口可
  定位真实 episode。`session_memory` 为每条消息记录进度，重试不会重复写入已成功的消息。
- **兼容 API**：`engine.graphiti_engine.add_messages_to_graph` 仅为旧调用方保留，逐条内联
  写入，不经过本队列、不受并发/背压限制，且异常会向上抛出；新代码请使用
  `POST /sessions/{id}/memory`。
- **batch 状态持久化**：`batch_states` / `batch_items` 与队列同库。跨进程领取的
  `batch_item` 能看到并回写同一份状态；已 `succeeded` 的 item 重投递直接返回已有真实
  `episode_uuid`，不会重复写入，批次也能正确从 `processing` 收敛到 `succeeded` / `partial`。
  所有状态迁移都是带 `WHERE status=...` 的条件 UPDATE：`processing` 不会覆盖 `succeeded`，
  `/process` 先用条件迁移认领 item 再入队，入队失败时将 item 回滚为 `queued`。
  单 UUID 入队去重只覆盖占位 UUID、kind 和 graph 均匹配的 `pending` 或 `running` job。
- **batch 崩溃窗口恢复**：`/process` 在“item 标为 `processing`”与“job 插入”之间崩溃时，
  启动阶段会回收没有 pending/running job 的 `processing` item：episode 已完成的重标为
  `succeeded`，已取消的重标为 `cancelled`，已永久失败的重标为 `failed` 并保留错误。
  其余重新入队，队列满时可以重试 `/process`，该入口也会先修复终态。空批次直接终结为
  `succeeded`，不会永久停在 `processing`（也就不会让 `DELETE /batches/{id}` 永远 409）。
  单独打开 batch 存储且队列表尚未初始化时，`requeue_orphaned_items` 返回 0，
  保留现有状态，待队列初始化后再判断哪些 item 可以恢复。
  取消 `batch_item` 的 episode 会同时把该 item 置为 `cancelled` 终态并触发批次收敛；
  handler 发现 item 已终态时不会再写图。
- **bulk 部分提交窗口**：graphiti 的 `add_episode_bulk` 会先持久化 episode，再提取节点/边；
  **超时或提取阶段失败（包括 429）** 都可能留下已提交的 episode，而调用方拿不到对应的
  UUID 映射。重试或拆分可能创建重复 episode；占位 UUID 只能定位成功记录下来的真实 UUID。
  Graphiti 的 `RawEpisode.uuid` 用于读取已存在的节点。按名称、内容和 graph 猜测 UUID
  可能误认合法的重复提交，而且 episode 节点存在时，实体与关系提取仍可能尚未完成。
  安全重放需要稳定的写入标识以及对 episode、实体和关系的完成状态校验。
- **租约与在途写入**：租约 TTL 是故障判定窗口。若执行进程停顿超过 TTL，另一进程可以接管
  同 graph 任务或开始删除；旧进程**已经发出的 Cypher 仍可能提交**。SQLite 的 fencing
  token 约束队列状态，图数据库事务独立提交。固定接管宽限期会延长故障恢复，任意时长的停顿
  或在途事务仍可能跨过宽限期。图数据库级 fencing 需要 Graphiti 的每个写事务在同一事务内
  验证所有权。当前按 at-least-once 处理该窗口。
- **batch 保留期**：draft / `succeeded` / `partial` / `invalid` 批次可随时通过
  `DELETE /api/v2/batches/{id}` 删除，删除在同一事务内级联清理 `batch_items`，因此终态批次
  不会永久增长。`processing` 批次仍被 ingest job 持有，删除返回 **409**。
- **投递语义为 at-least-once**：live job 去重仅作用于入队。进程在 Neo4j 提交后、SQLite 记录
  进度前崩溃时，同一占位 UUID 的写入仍可能重放。
- **取消语义（按 episode）**：`DELETE /graph/episodes/{uuid}` 只取消该 episode，不会连带
  取消同一 job 的其他 episode；仅当 job 的全部 episode 都被取消时 job 才记为 `cancelled`。
  `running` 状态下拒绝取消并返回 **409**（worker 可能已在 `add_episode` 内），不会返回
  200 却继续写入。已落地的 episode 在 mutation 锁内按真实 uuid 删除。bulk 写入若未能
  记录占位 uuid 到真实 uuid 的映射，删除接口返回 **409** 而不是假装删除成功。
  队列仍保留 job 时，使用占位 UUID 删除已落地的 batch episode 会将对应的
  `queued`、`processing` 或 `succeeded` item 标为 `cancelled`。job 清理后，保留的别名仍可用于
  删除图谱中的 episode，批次状态保留当时的摄入结果。按真实 UUID 删除时，占位 UUID
  在保留期内仍可能返回摄入历史。整图删除按带索引的 `ingest_job_episodes.graph_id` 清理
  已记录该图且没有 live job 持有的占位映射。启动迁移仅回填父 job 仍存在的历史 NULL 映射。
  迁移前父 job 已清理的映射仍为 NULL，保留到映射保留期结束。
- **超时上限**：单个 handler（single / session-memory / batch-item job）执行超过
  `GRAPH_INGEST_JOB_TIMEOUT_SECONDS` 会被取消并按超时错误重试；永久失败（含最后一次尝试
  超时）时队列会按 payload 兜底终结对应 `batch_item`，不会留下永久 `processing` 的 item。
  破坏性操作最多等待 `GRAPH_INGEST_DRAIN_TIMEOUT_SECONDS` 让在途写入排空，操作主体也受同一
  上限约束，超时返回 **409**，不会无限阻塞 DELETE。心跳只续期“本进程 + 该 job 仍为
  `running` 且 token 匹配”的租约；无 worker 但仍属于本进程的 `running` 任务会在心跳
  （租约过期后）或下一次 claim / drain 时回收。
- **保留期**：`done` / `cancelled` 任务在 24 小时后自动清理；`failed` 任务保留 7 天用于
  排查，并额外限制为最新 10000 条。占位 uuid → 真实 uuid 的映射独立保留 30 天，关联 job
  仍为 `pending` 或 `running` 时继续保留。job 行清理后仍可通过保留的映射轮询或删除对应
  episode。清理在任务结束、取消以及租约续期心跳中周期性触发。
- **轮询来源**：`GET /graph/episodes/{uuid}` 先查 SQLite 的占位 UUID 和写入状态，
  再按真实 UUID 查询 Neo4j。所有 API 进程从同一个持久化状态读取。

队列可调参数（`.env`）：

```env
GRAPH_INGEST_POLL_INTERVAL_SECONDS=0.2   # 无任务时 worker 的轮询间隔
GRAPH_INGEST_RETRY_BACKOFF_SECONDS=5     # 重试退避基数，按尝试次数线性增长
GRAPH_INGEST_JOB_TIMEOUT_SECONDS=300     # 单个 handler 的超时上限
GRAPH_INGEST_DRAIN_TIMEOUT_SECONDS=60    # 破坏性操作等待 ingest 排空的上限（超时 409）
GRAPH_MAX_BATCH_SIZE=500                 # 单次 /graph-batch 或单个 batch 的最大 item 数
```

batch item 的内容长度与 `/graph` 一样受 `MAX_DATA_SIZE`（10000 字符）限制，超限在
`POST /batches/{id}/items` 返回 **422**。仅 `type == "graph_episode"` 的 item 会被执行；
其他类型在 `/process` 时标记为 `failed`。

分页参数（`/graph/search`、node/edge 列表、`/graph/list-all`、batches 列表）统一策略：
`limit` 静默 clamp 到 `1..1000`（负数按 1），超出范围不会返回 422；`cursor` / `offset`
负数按 0 处理。

交互式 API 文档：`http://localhost:8000/docs`

---

## Configuration

所有配置通过环境变量（`.env` 文件）控制：

```env
# LLM（必填）
LLM_API_KEY=your-api-key
LLM_BASE_URL=https://api.siliconflow.cn/v1
LLM_MODEL=Qwen/Qwen2.5-72B-Instruct
LLM_SMALL_MODEL=Qwen/Qwen2.5-7B-Instruct    # 可选，用于轻量任务

# Embedder（可选，留空则复用 LLM 配置）
# EMBEDDER_API_KEY=
# EMBEDDER_BASE_URL=
EMBEDDER_MODEL=BAAI/bge-m3

# Neo4j
NEO4J_URI=bolt://neo4j:7687
NEO4J_USER=neo4j
NEO4J_PASSWORD=your-password

# OpenZep API Key（可选，留空则禁用认证）
API_KEY=your-openzep-api-key

# 摄入队列 / Neo4j 压力（可选）
GRAPH_MAX_CONCURRENT_INGEST=2      # 跨进程同时运行的 ingest job 数
GRAPH_MAX_COROUTINES=4             # 单个 job 内 graphiti 的协程并发上限
GRAPH_MAX_CONCURRENT_READS=4       # 每个 API 进程的直连 Neo4j 读并发上限
GRAPH_BULK_CHUNK_SIZE=50           # 单个 bulk 块的最大 episode 数
GRAPH_MAX_SESSION_MESSAGES=200    # 单次 session memory 请求的消息数上限
GRAPH_SESSION_MEMORY_CHUNK_SIZE=20 # 每个 session memory 分片的消息数上限
GRAPH_INGEST_MAX_PENDING=5000      # 活跃 job 数 + episode 数，超过返回 429
GRAPH_MAX_BATCH_SIZE=500           # 单次 batch 的最大 episode/item 数（超过 422）
GRAPH_INGEST_MAX_ATTEMPTS=3        # 每任务最大尝试次数（限流、超时、已识别的 Neo4j 瞬态错误）
GRAPH_INGEST_POLL_INTERVAL_SECONDS=0.2   # 无任务时 worker 的轮询间隔
GRAPH_INGEST_RETRY_BACKOFF_SECONDS=5     # 重试退避基数（按尝试次数线性增长）
GRAPH_INGEST_JOB_TIMEOUT_SECONDS=300     # 单个 handler 执行上限，超时按可重试错误处理
GRAPH_INGEST_DRAIN_TIMEOUT_SECONDS=60    # 破坏性操作等待在途写入排空的上限（超时 409）
GRAPH_SHUTDOWN_GRACE_SECONDS=15    # 关停时等待在途写入完成的时间
```

> Neo4j 驱动连接池沿用 graphiti-core / Neo4j driver 的默认值：写入压力由上面的
> 全局 ingest 并发预算控制，覆盖 `driver.client` 私有属性反而会泄漏连接池并增加升级风险。

### 常见 LLM 提供商配置示例

**SiliconFlow（推荐，支持 embedding）**
```env
LLM_API_KEY=sk-xxx
LLM_BASE_URL=https://api.siliconflow.cn/v1
LLM_MODEL=Qwen/Qwen2.5-72B-Instruct
EMBEDDER_MODEL=BAAI/bge-m3
```

**OpenAI**
```env
LLM_API_KEY=sk-xxx
LLM_BASE_URL=https://api.openai.com/v1
LLM_MODEL=gpt-4o
EMBEDDER_MODEL=text-embedding-3-small
```

**本地 Ollama**
```env
LLM_API_KEY=ollama
LLM_BASE_URL=http://localhost:11434/v1
LLM_MODEL=llama3.1:8b
EMBEDDER_MODEL=nomic-embed-text
```

**Anthropic / 不支持 embedding 的 LLM**

如果你的 LLM 端点不提供 embedding（如 Anthropic 官方 API、部分本地代理），需单独配置 Embedder：

```env
# LLM 用 Anthropic 兼容代理
LLM_API_KEY=your-llm-key
LLM_BASE_URL=http://your-proxy/v1
LLM_MODEL=anthropic/claude-sonnet-4.6

# Embedder 单独指向支持 embedding 的服务（SiliconFlow / OpenAI 均可）
EMBEDDER_API_KEY=sk-xxx
EMBEDDER_BASE_URL=https://api.siliconflow.cn/v1
EMBEDDER_MODEL=BAAI/bge-m3
```

### 常见问题排查

**构建图谱时报 401 unauthorized**

两类根因，逐条排查：

1. 客户端的 `ZEP_API_KEY` 与 `openzep/.env` 里的 `API_KEY` 不完全一致。两边 key 必须逐字符相同（注意前后空格、换行）。最稳的做法是两边都留空（`API_KEY=`），即可关闭鉴权。
2. 客户端连到的不是你的 OpenZep，而是官方 Zep Cloud。症状是 `server: cloudflare`、`status_code: 401`。
   - MiroFish 在 Docker 里跑时，`ZEP_BASE_URL` **不能**写 `http://localhost:8000/api/v2`（容器里的 localhost 指向容器自己），要写成宿主机可达地址，例如 `http://host.docker.internal:8000/api/v2` 或宿主机局域网 IP `http://192.168.x.x:8000/api/v2`。
   - 地址末尾必须带 `/api/v2`。

改完 `.env` 后必须重建容器，否则不会重新加载环境变量：

```bash
docker compose up -d --force-recreate
# MiroFish 侧确认它真正读到的值：
docker exec -it mirofish sh -lc 'env | grep ^ZEP_'
```

直接用 curl 验证 OpenZep 本身是否正常（替换 KEY 和 IP）：

```bash
curl -i -H "Authorization: Bearer YOUR_KEY" -H "Content-Type: application/json" \
  -d '{"graph_id":"test","name":"test"}' http://NAS_IP:8000/api/v2/graph/create
# 200 = OpenZep 正常，问题在客户端配置；401 = 两边 key 不一致；连不上 = 地址或网络问题
```

> 自 v0.x 起，401 错误体已包含上述排查指引，无需翻文档。

**构建图谱时 `批量发送到Zep失败 ... timed out`（issue #4）**

上游 LLM 太慢（大模型、高延迟代理）导致单个 episode 超时。OpenZep 默认 bulk=90s / single=60s，可在 `openzep/.env` 调大：

```env
GRAPH_BULK_TIMEOUT_SECONDS=300
GRAPH_SINGLE_TIMEOUT_SECONDS=120
```

超时只是某条 episode 写入失败，不影响整体流程；调大窗口通常能消除告警。


**Neo4j CPU 打满 / 反复 100%（写入把 Neo4j 压死）**

一次 `add_episode` 会发出多条 Cypher 并执行向量索引检索。摄入请求进入持久化队列，可以通过
队列水位和并发配置排查 Neo4j CPU 饱和问题：

```bash
# 1. 看队列水位：pending 长期增长说明消费跟不上，running 长期等于上限说明 Neo4j 是瓶颈
curl -s http://127.0.0.1:8000/healthz

# 2. 压低并发（默认 2，Neo4j 弱就设 1；多进程共享同一预算）
GRAPH_MAX_CONCURRENT_INGEST=1

# 3. 看失败任务的具体错误
docker exec -it openzep sqlite3 /app/openzep.db \
  "select id,graph_id,attempts,status,substr(last_error,1,200) from ingest_jobs where status='failed' order by id desc limit 20;"
```

队列并发=1 时，单个 graph 的写入严格串行，Neo4j CPU 曲线会变成平稳的锯齿而不是尖峰。

**图谱为空（Nodes: 0, Edges: 0）**

通常是上游 LLM 解析失败或返回格式不符合 schema。检查 OpenZep 日志 `docker compose logs -f openzep`，确认模型确实有输出。换一个更强的模型或更稳定的端点通常能解决。

---

## 本地开发

```bash
# 1. 启动 Neo4j
docker run -d --name neo4j --restart unless-stopped \
  -p 7687:7687 -p 7474:7474 \
  -e NEO4J_AUTH=neo4j/password123 neo4j:5

# 2. 配置环境变量
cp .env.example .env
vim .env  # 填入 LLM_API_KEY / LLM_BASE_URL / LLM_MODEL

# 3. 安装依赖
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 4. 启动开发服务器
uvicorn main:app --reload

# 或后台运行
nohup .venv/bin/uvicorn main:app --host 0.0.0.0 --port 8000 > openzep.log 2>&1 &
```

> **启动时的索引报错**：首次启动或 Neo4j 容器已存在数据时，日志中会出现 `EquivalentSchemaRuleAlreadyExists` 错误，这是 graphiti-core 在 Neo4j 5 上重复创建索引时的已知行为，**不影响服务正常运行**，可忽略。

> **uvicorn 找不到**：如果直接运行 `uvicorn` 提示 command not found，请确保已激活 venv（`source .venv/bin/activate`），或使用完整路径 `.venv/bin/uvicorn`。

### 真实 HTTP 契约测试

使用 `zep-cloud==3.13.0` 对运行中的 OpenZep 测试实例执行 13 步契约测试。脚本创建测试图后，先用 `graph.set_ontology` 设置本体，再验证同一图的写入、搜索、分页和维护接口。先安装 `requirements-dev.txt`，并在当前终端设置 `OPENZEP_API_KEY`。

```bash
python -m pip install -r requirements-dev.txt
read -rsp 'OpenZep API Key: ' OPENZEP_API_KEY
export OPENZEP_API_KEY
python scripts/http_contract_test.py --base-url http://127.0.0.1:8000/api/v2 --verbose
```

脚本默认创建随机测试图并在结束时清理。可用 `--graph-id` 指定全新的测试图 ID，用 `--timeout` 设置摄入轮询时限（默认 180 秒），或用 `--keep-graph` 保留测试图排查。密钥按 `--api-key`、`OPENZEP_API_KEY`、`ZEP_API_KEY` 的顺序取值。


---

## Star History

[![Star History Chart](https://api.star-history.com/image?repos=N1nEmAn/openzep&type=date&legend=top-left)](https://www.star-history.com/?repos=N1nEmAn%2Fopenzep&type=date&legend=top-left)

---

## License

Copyright © 2026 [N1nEmAn](https://github.com/N1nEmAn). All rights reserved.

This software is licensed under the **OpenZep Proprietary License**. See [LICENSE](./LICENSE) for full terms.

**Summary:**
- The original author (N1nEmAn) retains exclusive commercial rights
- You may use this software for personal, non-commercial purposes
- Any redistribution, fork, or derivative work must clearly credit the original author
- Commercial use by third parties requires written permission from the author
- See [LICENSE](./LICENSE) for complete terms

---

<div align="center">

Made with by [N1nEmAn](https://github.com/N1nEmAn)

**OpenZep** — *Memory that thinks, not just remembers.*

</div>

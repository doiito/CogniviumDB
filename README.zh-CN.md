# CogniviumDB · 知维数据库

<div align="center">

**面向 Agent 的证据优先知识数据库**\
**Verifiable Memory and Evolving Knowledge for Agents**

[![Star on GitHub](https://img.shields.io/github/stars/doiito/CogniviumDB?style=flat)](https://github.com/doiito/CogniviumDB)
[![Rust](https://img.shields.io/badge/Rust-1.98.1-orange.svg)](https://www.rust-lang.org/)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
![Status](https://img.shields.io/badge/status-Production%20Preview-yellow.svg)
![API](https://img.shields.io/badge/API-HTTP%2FJSON%20%2B%20gRPC-green.svg)
![MCP](https://img.shields.io/badge/MCP-stdio-purple.svg)

[**English**](README.md) · [**简体中文**](README.zh-CN.md) · [**日本語**](README.ja.md) · [**更新日志**](CHANGELOG.md)

![CogniviumDB 知维数据库，金色路径连接不同时间的证据与知识](assets/CogniviumDB.png)

</div>

---

## 🌟 什么是 CogniviumDB？

**CogniviumDB（知维数据库）** 是一个运行时中立、Agent 框架中立的**通用 Agent Knowledge Database（AKDB）**。

它把实体、原子事实（Claim）、证据（Evidence）、来源（Provenance）、双时态（有效时间 + 系统时间）、Agent Memory 和检索轨迹放进**同一条单调提交序列**，为 Agent、RAG 平台与企业知识库提供可恢复、可审计、可复现的知识读写服务。

> **“我们不只给 Agent 一个向量库，而是给 Agent 一份可验证、可追溯、可演化的长期记忆与知识底座。”**

### 为什么需要它？

今天的 Agent 并不缺一次性的检索结果，缺的是在长期运行中仍然可信的记忆。

一个运维 Agent 昨天根据日志判断某台服务器磁盘压力异常，今天新的监控数据证明它已经恢复；一个研究 Agent 上周采纳了某篇论文的结论，本周又发现了反驳它的实验。如果所有内容只是向量块、图边或聊天记录，我们很难回答：

- 这个结论**从何而来**，由哪段原文、字节区间或时间码支撑？
- 它在**什么时间**为真，系统又是在**什么时候**记录了它？
- 新证据与旧结论冲突时，谁被替代、谁被撤销、谁仍待验证？
- 模型升级、来源更新或规则变化后，哪些知识需要重算？
- 图、全文、向量、时态与权限，能否在**同一个快照**里被联合查询？

CogniviumDB 的回答是：**把知识建模为带证据的 Claim，把变化记录为可恢复的提交序列，让每一路检索都回到权威状态复核。** 它不替 Agent 思考；它负责让 Agent 的记忆有据可查、有时可循、有路可退，并随证据演进而更新。

---

## 🧭 名字里的故事：CogniviumDB 与“知维”

| 名字 | 含义 |
|---|---|
| **Cogni** | 取意 **Cognition / Context**：认知与上下文，是 Agent 理解世界、形成判断的起点 |
| **vium** | 取意知识在**时间、版本、模型与 Agent 之间持续演进**，不是一次写入后静止不变的记录 |
| **知维** | 知识不是一条扁平记录，而是由**语义、时间、证据与表示**等多个维度共同定义；“知维”即知识的维度 |
| **数据库** | 不是提示词模板，也不是临时缓存，而是具备事务、恢复、备份、权限、审计与长期演进能力的数据库 |

**品牌口号：**

> **CogniviumDB — Verifiable Memory and Evolving Knowledge for Agents.**\
> **为 Agent 提供可验证记忆与可演化知识。**

它不是一个通用向量数据库，也不是完整的 OLTP/OLAP SQL 数据库。它定义并专注一个新的产品类别：**Agent Knowledge Database（AKDB）**。

### 与相邻系统的边界

| 类别 | 通常解决的问题 | CogniviumDB 的不同之处 |
|---|---|---|
| 向量数据库 | 语义相似召回 | 向量只是内容的派生表示，不是知识真相；结果必须回到 Claim 与 Evidence 复核 |
| 图数据库 | 关系、遍历与模式匹配 | 在关系之上增加证据、双时态、Agent 记忆、混合检索与知识演化 |
| RDF / 三元组库 | 开放语义与本体 | 使用规范语义层与类型化高性能投影的双层模型，兼顾互操作与执行效率 |
| 全文搜索引擎 | 词项、短语与排序 | 全文候选与图、向量、时间和权限共享同一查询预算与快照 |
| Agent Memory 产品 | 对话与长期记忆 | 提供事务、来源、冲突、版本、查询接口与数据库运维能力 |
| Agent / Agent OS | 任务、模型、Prompt、Skill、工具与工作流运行时 | CogniviumDB 只负责知识、记忆、证据与查询，不内嵌编排运行时；`cognivium-mcp` 是可选适配层 |

---

## 🎯 定位与设计目标

**定位：** 面向 Agent 的通用知识数据库，既可嵌入 Rust 应用，也可作为单机服务运行；向上服务 Agent OS、单 Agent 应用、RAG 平台、企业知识库与需要长期可审计记忆的业务系统。核心数据库**不是 Agent，也不是 Agent OS**；数据库内核不执行 LLM 推理、OCR/ASR、Workflow 调度或工具执行。

以下是从第一性原理出发的设计目标，也是各项功能演进与验收的方向：

| 目标 | 含义 |
|---|---|
| **正确性** | 已确认的提交不丢失；查询结果绑定知识、索引、模型与策略版本 |
| **统一性** | 图、全文、向量、时态、来源与权限共享 canonical ID 和 `commit_seq` |
| **可解释** | 返回的每条事实都能回到证据、来源、时间与冲突记录 |
| **可演化** | 支持提出、验证、冲突、替代、过期、撤销、重算与历史追踪 |
| **可预算的低延迟** | 为检索与 GraphRAG 设置候选、I/O、内存和 deadline 预算；高级索引默认保守启用 |
| **超内存与持续写入** | 面向大于内存的单一知识空间设计，增量写入与后台维护不阻塞查询 |
| **安全与可运维** | 多租户、权限与字段/对象策略、审计、加密、备份、恢复演练与只读副本 |

> 这些目标是工程方向，不代表所有条目都已达到生产认证；当前完成度、验证证据与开放门禁见下文“当前状态”。

---

## ✨ 核心亮点

### 1. Evidence-first：事实不是字符串，而是可追溯的 Claim
外部观测以 `ExternalObservation` 进入系统，经审查/晋升成为 Claim；支持替代、撤销、批量状态转换、结构化矛盾关系（Contradiction / support / refute Evidence）与解决记录。没有可定位证据或约束不满足的观测不会进入 Verified current view。

### 2. 一条单调提交序列，统一知识、记忆、审计与 CDC
知识、资源、Agent Memory、审计事件、Outbox/CDC 与执行回执共享单调递增的 `commit_seq`。配合分段 WAL、列式 MVCC、检查点、备份、恢复包与只读副本种子，既支持增量消费，也支持一致恢复与校验。

### 3. 双时态与历史快照
区分业务**有效时间**与系统**记录时间**，支持当前视图、历史视图和固定提交快照读取；新证据可以修正当前结论，同时保留“当时为什么那样判断”的完整上下文。

### 4. 多路检索与图分析统一治理
全文（eager/分页 BM25）、向量（精确 oracle/ANN/量化重排）、学习稀疏、声明图与图分析（PageRank/PPR、WCC、社区、中心性、相似度）、标量/范围与时态统计，以及 RRF 融合，共享租户、权限、快照与资源预算。持久索引是可重建的派生物，默认保留精确/权威回退路径。

### 5. GraphRAG 与答案验证：先给证据，再给结论
图遍历、证据约束与 `verify-answer` 共同工作：面对缺失证据、相互冲突或降级结果，返回结构化说明，而不是把相似度最高的片段直接包装成事实。

### 6. Agent Memory 与语义层
支持 Working / Episodic / Procedural / Reflective 记忆、TTL、事件时间、来源、版本与 tombstone、反馈、审查与巩固；语义层提供租户 Context、Shape/Ontology、ProjectionSet 与 JSON-LD / N-Quads 导出（标准全覆盖仍为 Partial）。

### 7. 为真实运行而设计：安全、治理与部署
内建租户隔离、策略与字段/对象控制、TLS 1.3/mTLS、SPIFFE、OIDC、签名能力令牌、审计与查询追踪，以及加密与 Retention 能力（部分仍为 Partial）。提供单二进制服务端 `cogniviumd`、非 root 容器镜像、Compose 配置、systemd 单元、Rust/Go/Java/Python/TypeScript 五语言 SDK、C ABI、`cognivium-mcp` 与 gRPC 流式查询。

### 8. 严格工程约束
`unsafe_code = "forbid"`、单文件不超过 3,000 行、端口—适配器架构、Engine 为唯一组合根；存储、API、鉴权或时间语义的变更必须附 ADR 与恢复测试。公开仓库保留了部分 ADR，完整设计档案位于开发仓库。

---

## 🏗️ 架构一览

| 层 | 关键组成 | 职责 |
|---|---|---|
| **知识语义** | Claim / Evidence / Provenance / Contradiction / 双时态 / Agent Memory / JSON-LD | 定义“什么算事实、如何演进、如何解释” |
| **存储内核** | 分段 WAL、Columnar MVCC、Delta Run、Manifest、Checkpoint、Backup、Replica Seed、加密实例 | 持久化、恢复、快照、空间回收与副本管理 |
| **检索与图** | BM25、向量精确与 ANN、量化重排、学习稀疏、CSR/CSC Claim 图、图分析、GraphRAG | 在统一预算、权限与快照下完成多路候选召回与复核 |
| **接口与工具** | HTTP/JSON v1、gRPC `QueryService.StreamPages`、`cognivium-mcp`、五语言 SDK、嵌入式与 C ABI | 让 Agent、应用与服务以一致契约接入 |
| **治理与可观测** | 租户与策略、TLS/mTLS/OIDC、审计、指标 `/metrics`、retained-memory 父池与 I/O governor | 让系统在真实部署中可管、可控、可追踪 |

核心不变量：

1. 客户端收到严格成功响应前，完整事务帧已写入并同步到稳定介质。
2. WAL 中只有校验和正确且带提交标记的完整帧可见；尾部半帧安全忽略，中部损坏使启动失败。
3. 租户来自鉴权上下文，不来自请求体；跨租户对象永不进入候选集。
4. 返回的每个事实至少关联一个可定位 Evidence；向量相似度与文本命中只负责召回。
5. 索引是 WAL 状态的派生物，可丢弃并从头重建；tombstone、TTL 与 consumer cursor 由权威状态复核。

---

## 📊 当前状态

**当前阶段：Production Preview，不是 GA，也不是开箱即用的生产认证版本。**

下表概括公开版本的功能状态和已知限制。

| 领域 | 状态 | 说明 |
|---|---|---|
| Claim / Evidence / Observation 账本 | **Complete** | 持久事务、状态迁移、证据回读与恢复测试 |
| 双时态当前与历史读 | **Complete** | 有效时间区间与固定快照语义 |
| EvidenceBundle / 答案验证 | **Complete** | 严格证据关联、冲突/缺失/降级与 `verify-answer` |
| CDC / Transactional Outbox | **Complete** | 与业务事务共提交、持久游标、幂等 ack |
| 存储引擎（WAL/列式/MVCC/compaction/备份） | **Partial** | 软件功能与验证广泛；物理 HDD、真实断电/ENOSPC、全链路内存与长稳门禁未闭环 |
| 索引与检索（全文/向量/图/图分析/标量/时态） | **Partial** | 持久 generation、分页/外排构建与回退已实现；默认保持精确/权威路径，高级索引显式启用 |
| 安全与治理 | **Partial** | 认证/授权、TLS 1.3/mTLS/SPIFFE、OIDC、签名令牌、策略与审计已分项实现；部分入口与强制消费仍在接线，独立安全审计未完成 |
| 加密 / Retention / 复制 | **Partial** | AWS KMS 加密 daemon、Retention 生命周期与备份恢复、只读副本、可恢复镜像、scrub/repair 工具存在；完整加密复制/Retention 生命周期与自动故障转移未完成 |
| Agent Memory 与语义层 | **Partial** | 持久 Memory、TTL、反馈/巩固、JSON-LD 导出已有；完整 typed 响应、标准全覆盖与长稳仍开放 |
| SDK / C ABI / MCP / gRPC | **Partial** | 五语言 SDK、C ABI、MCP stdio 与 gRPC 流式查询均有实现与分层门禁；完整 typed 覆盖与长期兼容矩阵仍在扩展 |
| 分布式与高可用 | **未提供** | 当前没有分布式分片、共识、自动故障转移或多写集群 |

### 验证与规模快照（2026-12-21）

- 开发仓库本批次（2026-12-21）默认工作区 **7102 通过 / 194 忽略**，全特性 **7432 通过 / 209 忽略**，两轮均 0 失败。物理介质、规模及长期运行证据按独立门禁记录。
- CI 工作流定义了 x86-64 与原生 ARM64 的 quality jobs，以及跨架构备份/图/scrub 制品的互换验证；各领域在真实 ARM64、性能与介质上的认证仍按需求矩阵逐项跟踪。

### 性能与测试记录

[下载脱敏后的性能报告和测试记录](docs/performance-reports-and-evidence.tar.gz)。解压后可在 `docs/performance-reports/` 和 `docs/evidence/` 中查看指标。公开副本只含 JSON 和 CSV，已隐去本机路径、原始文本和身份信息。记录中的历史摘要对应原始输入，不能用来验证脱敏后的文件。

### 尚未关闭的主要门禁

- 目标**物理 HDD** 的冷/热读、写入、维护与混合负载 30 样本认证（现有大量性能数据来自持久虚拟盘或共享宿主，不能外推）。
- 全组件**原生 ARM64** 运行、性能、跨架构互换与故障证据。
- **24 小时 / 7 天 / 30 天长稳**、真实断电、设备写回失败/ENOSPC 与硬件故障矩阵。
- 完整 Engine State 与剩余内存 owner 纳入父预算；受控 cgroup/RSS 超内存证明。
- 完整 typed columnar projection、JSON-LD/RDF 标准全覆盖、对象策略在全部入口的强制消费。
- 加密复制的完整 inventory/retention/ack/reclaim、Retention 全生命周期、外部备份证明与 KMS 运维边界。
- 独立安全审计/渗透测试、供应链 SBOM/签名与发布认证；外部不可变审计/WORM。

### 已知边界与非目标

- 项目提供原生 Query Language 和可选的 DataFusion 只读 SQL 接口，支持受控快照、显式预算、结构化过滤和检索下推。SQL 支持范围见 SDK 指南。
- 当前不提供分布式分片、共识、自动 failover 或跨节点多写（静态单进程多库最多 32 个私有 catalog，且每个库独立监听器/配置）。
- 内存治理覆盖许多关键 owner，但**不等于完整进程 RSS 硬上限**；部分临时集合、socket/TLS 与客户端缓冲仍可能位于父池之外。
- 默认保守配置：Raw 页编码、精确向量 oracle、点查过滤默认关闭、高级持久索引需显式 build/activate、学习稀疏离线模型默认关闭。
- 物理介质、真实模型质量与尾延迟、性能 SLA 和长期稳定性仍需独立验证。

---

## 🚀 快速开始

环境要求：Linux、Rust 工具链 **1.98.1**（由 [`rust-toolchain.toml`](rust-toolchain.toml) 固定；CI 通过 `./scripts/check-rust-toolchain.sh` 校验）。持久测试与生产数据请使用独立持久卷，不要使用 `/tmp`。

### 1. 构建并启动本地实例

```bash
git clone https://github.com/doiito/CogniviumDB.git
cd CogniviumDB

cargo build --release

# 仅用于本地评估：生产环境必须使用 TLS/mTLS、私有权限文件注入密钥与独立系统用户
COGNIVIUM_API_KEYS='demo-key=tenant-a' \
  cargo run --release --bin cogniviumd -- serve --data-dir ./data --listen 127.0.0.1:8080
```

健康检查：

```bash
curl http://127.0.0.1:8080/health/live
curl http://127.0.0.1:8080/health/ready
```

生产最小权限配置推荐使用权限为 `0400`/`0600` 的非符号链接私有文件；生产构建可使用 `cargo build --locked --profile production --bin cogniviumd`：

```bash
cogniviumd serve \
  --data-dir /srv/cognivium/data \
  --api-keys-file /run/secrets/cognivium-api-keys \
  --api-keys-reload-interval-ms 1000
```

### 2. 写入观测并检索

```bash
curl -X POST http://127.0.0.1:8080/v1/knowledge/external-observations \
  -H 'content-type: application/json' -H 'authorization: Bearer demo-key' \
  -H 'idempotency-key: example-001' \
  -d '{
    "subject":"entity:server-1",
    "predicate":"status",
    "object":{"type":"string","value":"degraded"},
    "valid_from":0,
    "valid_to":null,
    "confidence":0.98,
    "evidence":{"artifact_uri":"urn:log:incident-42","content_hash":"sha256:abc","locator":"line:17","trust":0.95},
    "embedding":[0.8,0.2,0.1],
    "text":"server-1 degraded because disk pressure"
  }'

curl -X POST http://127.0.0.1:8080/v1/retrieval/graph-rag \
  -H 'content-type: application/json' -H 'authorization: Bearer demo-key' \
  -d '{"query":"disk pressure","query_vector":[0.8,0.2,0.1],"max_hops":2,"max_candidates":50,"max_evidence":20}'
```

### 3. 校验、检查点与备份

```bash
cargo run --release --bin cogniviumd -- verify --data-dir ./data
cargo run --release --bin cogniviumd -- checkpoint --data-dir ./data
cargo run --release --bin cogniviumd -- backup --data-dir ./data --output ./backups/snapshot-1
cargo run --release --bin cogniviumd -- verify-backup --directory ./backups/snapshot-1
```

`verify-backup` 只读核对清单与文件，不打开数据库；恢复演练仍需在新目录执行常规 `verify` 与业务核对。

### 4. 使用 MCP（stdio）

```bash
cargo build --release --locked --bin cognivium-mcp
export COGNIVIUM_API_TOKEN='replace-with-a-scoped-token'

./target/release/cognivium-mcp \
  --base-url http://127.0.0.1:8080 \
  --allow-insecure-loopback
```

默认工具全部只读；写工具与治理/Retention 管理工具必须通过 `--tools` 显式 allowlist 启用，写操作按各自契约携带调用方生成的稳定 `idempotency_key`（部分只读管理工具不接受幂等键）。生产环境使用 HTTPS、显式 CA/mTLS 材料，不要传 `--allow-insecure-loopback`。

### 可选只读 SQL 构建

默认发布程序与公开 Docker 镜像使用项目原生查询。需要 SQL 时，在仓库的固定 GCC 14.2.0、Rust 1.98.1 构建环境启用 `sql` 特性。

```bash
cargo build --locked --profile production --features sql --bin cogniviumd
```

启用后支持 `POST /v1/query/sql` 和 gRPC `SqlService.Execute`，应用按原权限提交 SQL、`max_rows`、`max_scan_rows` 及 `deadline_ms`。调用样例见 [五语言 SDK 指南](sdk/README.md) 和 [SQL gRPC 合同](proto/cognivium/query/v1/sql.proto)。

### 5. 通过 Docker 运行

[GitHub Releases](https://github.com/doiito/CogniviumDB/releases) 提供 Linux x64 和 ARM64 的服务程序与 `SHA256SUMS`。下载两份压缩包和校验文件后，运行 `sha256sum -c SHA256SUMS`。使用 Docker 时会自动选择主机架构。以下示例适用于 Linux Docker Engine，需要 OpenSSL 和 curl。端口 8080 应保持空闲。

```bash
export COGNIVIUM_TOKEN="$(openssl rand -hex 32)"
export COGNIVIUM_API_KEYS="${COGNIVIUM_TOKEN}=tenant-a"
image=ghcr.io/doiito/cogniviumdb:preview
docker pull "$image"
docker run -d --name cogniviumdb --network host \
  --read-only --cap-drop ALL --security-opt no-new-privileges:true \
  --tmpfs /tmp:size=64m,mode=1777 \
  -e COGNIVIUM_API_KEYS \
  --mount type=volume,source=cognivium-data,target=/var/lib/cognivium \
  "$image"
curl --fail --retry 10 --retry-connrefused --retry-delay 1 http://localhost:8080/health/ready
```

就绪后，在上面的写入和检索示例中将授权请求头改为 `-H "Authorization: Bearer $COGNIVIUM_TOKEN"`。使用 `docker logs cogniviumdb` 查看启动情况。运行 `docker stop cogniviumdb && docker rm cogniviumdb` 可移除容器，数据保留在 `cognivium-data` 卷。重新运行时复用该卷和原密钥。

也可在仓库根目录保留上述密钥环境变量，用 `docker compose up -d` 和 `docker compose down` 管理[独立的 Compose 实例](compose.yaml)。两种方式使用同一端口，一次启动一个。Compose 跟随 `preview` 标签，正式部署建议固定版本或镜像摘要。

镜像以 UID 10001 运行。示例使用主机网络，服务按默认设置只监听本机回环地址。跨主机访问或使用桥接网络时，需要挂载 TLS 配置和证书，并设置 `COGNIVIUM_TLS_CONFIG_FILE` 与 `COGNIVIUM_LISTEN`。生产环境请改用只读的 `COGNIVIUM_API_KEYS_FILE`，移除密钥环境变量，并为每个实例准备独立数据卷。

---

## 🔌 集成示例

仓库提供 [Codex、OpenCode、DeepSeek Harness、Dify、n8n 的可运行示例](integrations/README.md)。先将发布版 `cogniviumd` 加入 `PATH`，在仓库根目录启动临时数据库。需要 Python 3.11+，端口 18432 保持空闲。

`v0.1.0-preview.2` 和 `v0.1.0-preview.3` 的 x64 GNU 程序需要 glibc 2.39。更新后的 x64 发布流程会在发布前验证 glibc 2.34 兼容性。ARM64 程序和外部模型库的运行环境要求需单独确认。Docker 镜像自带服务端运行库。

```bash
mkdir -p target/integration-demo
export TMPDIR="$PWD/target/integration-demo"
python3 -B integrations/demo.py --check
python3 -B integrations/demo.py
```

在第二个终端执行启动器输出的 `. …/env.sh` 命令，再运行 `python3 -B integrations/codex/check.py` 或 `python3 -B integrations/opencode/check.py`，可验证真实客户端的工具调用。Dify 导入 [`search.yml`](integrations/dify/search.yml)，n8n 导入 [`search.json`](integrations/n8n/search.json)，配置生成的只读凭据后执行工作流。查询 `aurora`、`comet` 分别返回一条开发记忆，`nebula` 返回空集合。所有请求都显式传入检索预算，写入凭据仅由临时启动器持有。完整的依赖、隔离运行、反例验证和清理步骤见集成说明。自动检查无需外部模型；交互式 Agent 对话需自行配置模型。

**DeepSeek Harness** 使用 Node 24.22.3 和 `@deepseek-ai/dsh@0.3.0-rc.4`，在上述第二个终端运行 `python3 -B integrations/deepseek-harness/check.py`。安装及加载生成 MCP 配置的 `dsh web` 命令见[Harness 接入说明](integrations/README.md#deepseek-harness)。检查会经过真实 Harness 工具执行管线，无需外部模型。

`main` 的完整 CI 通过后自动发布双架构预发布包及公开 GHCR 镜像，并更新 `preview` 标签。正式版本仍由版本标签触发。

---

## 🗺️ 路线图（方向性，不构成承诺）

以下方向基于当前仓库状态以及开发仓库中的需求追踪矩阵与 `proposal/` 设计文档；优先级与时间可能调整。**设计文档或分支存在不代表能力已交付。**

### 近期：关闭 Production Preview → GA 的硬门禁

- 完成物理 HDD 冷/热读、写入、维护、混合负载与 30 样本配对认证，并在未通过前保持 Raw/精确/兼容默认值。
- 完成各组件原生 ARM64 运行、性能、跨架构互换与故障证据。
- 完成 24h / 7d / 30d 长稳、真实断电/ENOSPC/硬件故障矩阵与独立安全审计。
- 收口加密复制与 Retention 全生命周期（完整 retained inventory、retention/ack/reclaim、外部备份证明、KMS 运维边界）。
- 继续把 Engine State 与剩余 owner 纳入统一父内存预算，推进完整 typed columnar projection 与 JSON-LD/RDF 标准覆盖。
- 继续优化冷读、首次时间桶、精确回退、SQL/分析下推与混合负载的长尾延迟，扩大真实物理介质与规模验收。

### 中期：检索、图分析与知识演化效率

- 围绕大规模知识图谱的分层混合索引与统计加速方案（开发仓库 `proposal/` 中的 **KG-PathBWT** 技术方案：路径索引、统计物化、动态更新与查询路由）进行独立原型与门禁验证。
- 探索多向量字段、多模态扩展与图—向量融合存储等提案方向；任何候选优化都必须先通过正确性 oracle、资源守恒、物理介质与双架构门禁，才能成为默认路径。
- 持续验证公开实现中的普通库查询分析、命名图、原生接口与会话，以及中文稠密/稀疏/全文多路检索。

### 长期：生态与多节点能力

- 多节点分布式分片、共识、自动故障转移与在线多写复制目前**尚未交付**，需要单独设计与认证；当前复制与副本管理定位为受管、显式的运维流程。
- 完善 SDK 的完整 typed API/管理 API 覆盖、跨版本兼容矩阵、发布包签名/SBOM 与供应链验证。
- 扩充示例、部署模板、多语言文档与社区集成；欢迎围绕真实部署场景提出需求与验证数据。

---

## 📚 文档导航

| 文档 | 内容 |
|---|---|
| [架构概要](docs/wiki/ARCHITECTURE_OVERVIEW.md) | 仓库内 Wiki，介绍分层架构、数据模型和读写路径 |
| [集成示例](integrations/README.md) | Codex、OpenCode、Dify、n8n 的配置、运行和验证方法 |
| [`CHANGELOG.md`](CHANGELOG.md) | 原 README 迁移保留的历史状态、验证与发布追踪记录 |
| [`docs/performance-reports-and-evidence.tar.gz`](docs/performance-reports-and-evidence.tar.gz) | 脱敏的性能报告和测试记录 |
| [`sdk/README.md`](sdk/README.md) | 五语言 SDK 指南、TLS 字段与协议契约 |
| [`proto/cognivium/query/v1/query.proto`](proto/cognivium/query/v1/query.proto) | gRPC 流式查询契约 |

开发仓库还包含 `docs/SQL_AND_ORDINARY_OPERATIONS.md`、`docs/PRODUCTION_COMPLETION_PLAN.md` 与 `proposal/` 等完整文档；公开源码导出不包含这些文档。

---

## 🤝 参与与支持

CogniviumDB 仍在预览阶段，真实的试用反馈、跨平台验证与高质量贡献都非常重要。

- **试用与报告问题**：提交可复现的 issue，包含提交版本、操作系统/架构、命令与配置、预期与实际结果、最小复现数据；请勿附带真实密钥或客户数据。
- **贡献代码或文档**：先阅读 [`CONTRIBUTING.md`](CONTRIBUTING.md)。涉及存储格式、API、鉴权或时间语义的变更必须附 ADR、兼容性说明与恢复测试；提交前运行相关门禁与 `./scripts/verify.sh`。
- **性能改动**：必须提供正确性差分、数据规模、延迟分位数与硬件/介质说明；不能用共享宿主或虚拟盘结果冒充物理 HDD/原生 ARM64 结论。
- **补齐 Partial 项**。欢迎补充物理 HDD、ARM64、长时间运行、SDK 示例、翻译与文档方面的验证。
- **安全披露**：请勿在公开 issue 中披露漏洞；按 [`SECURITY.md`](SECURITY.md) 通过 GitHub Security Advisories 私密报告复现步骤、影响版本与建议修复。
- **支持项目**：如果它对你的 Agent/RAG 或可审计知识库场景有帮助，欢迎 Star、分享给同事、在真实硬件上参与验证，或提交 issue 与设计讨论帮助项目把 Preview 门禁逐项关闭。

---

## 📄 许可证

本项目采用 [Apache License 2.0](LICENSE)。

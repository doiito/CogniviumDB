# CogniviumDB

[简体中文](README.md) | [English](README.en.md) | [日本語](README.ja.md)

> **面向 Agent 的证据优先知识数据库**  
> Evidence-first knowledge database for agents

**状态：** Production Preview（尚未 GA） · **许可证：** Apache-2.0 · **语言：** Rust（工具链固定 1.98.1）

> **仓库说明**：本 GitHub 公开仓库是基于开发版本 `dd66054b` 导出的源码交付，包含数据库、服务端、SDK、协议和构建依赖；完整测试套件、基准数据与设计档案保留在开发仓库。本文中的仓库规模与测试数据来自开发仓库，公开仓库内的文档、测试与设计档案可能对应各自的历史版本。

CogniviumDB 把实体、原子事实（Claim）、证据（Evidence）、来源（Provenance）、双时态（有效时间 + 系统时间）和检索轨迹放在**同一条单调提交序列**中，为 Agent、RAG 平台与企业知识库提供可恢复、可审计、可复现的知识读写服务。

它不是一个通用向量数据库，也不是完整的 OLTP/OLAP SQL 数据库。它的重点在于：**每个被采信的事实都能追溯证据，每次变更都有确定顺序与恢复路径，每路检索都必须回到权威状态复核。**

> 项目仍在积极开发中，当前为 **Production Preview**。部分能力已完整交付并通过专项验证，部分仍处于 Partial/开放门禁状态。逐项状态、验证证据与剩余门禁以开发仓库的最新需求追踪矩阵和原始验证记录为准；公开仓库内的[需求追踪矩阵](docs/REQUIREMENTS_TRACEABILITY.md)可能为历史快照。请不要将本项目视为已完成 GA 认证的生产系统。

---

## 为什么是 CogniviumDB

- **证据先于结论**：事实需要可定位的 Evidence 支撑；向量相似度与文本命中只负责候选召回，不直接成为“事实”。
- **统一提交序列**：知识、资源、Agent Memory、审计、Outbox/CDC 与执行回执共享单调递增的 `commit_seq`，便于快照、恢复与增量消费。
- **双时态与历史快照**：区分业务有效时间与系统记录时间，支持当前视图、历史视图和固定提交快照读取。
- **可恢复与可校验**：分段 WAL、检查点、列式 MVCC 存储、备份校验、恢复包与只读副本种子；持久索引是可重建的派生物，默认保留精确/权威回退路径。
- **多路检索统一治理**：全文、向量、学习稀疏、声明图、图分析、标量与时态查询，以及 RRF 融合、GraphRAG 和答案验证，共享租户、权限、快照与资源边界。
- **保守而显式的默认值**：高级持久索引、页/恢复包压缩算法与离线稀疏模型均需显式配置或启用；未通过正确性与介质门禁的能力不会自动成为默认。

---

## 核心能力

### 证据优先的知识模型

- **Observation → Evidence → Claim**：外部观测经审查/晋升为 Claim；支持替代、撤销、批量状态转换、矛盾关系（Contradiction / support / refute Evidence）与解决记录。
- **Verified current view**：当前视图同时校验状态、系统快照与有效时间；未携带可定位证据或约束不满足的观测不会进入已验证视图。
- **结构化矛盾与终态**：持久化 Contradiction 关系、多开放关系保护、TTL 与终态清理，以及证据绑定版本的精确校验。
- **EvidenceBundle 与答案验证**：`verify-answer` 对缺失证据、冲突与降级给出结构化结果。
- **ExternalProvenanceRef / ExecutionReceipt**：不透明外部来源引用、摘要、时间与快照绑定及执行回执。
- **Agent Memory**：Working / Episodic / Procedural / Reflective 记忆、TTL、事件时间、来源与版本/tombstone、反馈、审查与巩固（consolidation）。
- **语义层**：租户 Context 编译、Shape/Ontology、ProjectionSet 与 JSON-LD / N-Quads 导出（标准全覆盖仍为 Partial）。
- **资源与生命周期**：Resource / Entity / Artifact / Chunk 持久对象、乐观版本、tombstone、历史快照、保留期限（Retention）、删除意图与 legal hold（生命周期部分为 Partial）。

### 持久化、恢复与复制

- **预写日志（WAL）**：分段 WAL v2/v3，带 magic/version/length/CRC/提交标记与连续提交序号；只有校验通过且带提交标记的完整帧可见，中部损坏使启动失败。
- **列式 MVCC 存储**：Columnar v3 multi-Base、Delta Run、Manifest 多 Base 范围目录、MVCC 快照、流式 compaction、局部 range checkpoint 与暂存/两阶段回收。
- **检查点、备份与验证**：`verify`、`checkpoint`、`backup`、`verify-backup`、恢复包（checkpoint recovery pack）与 WAL 保留；备份可跨 x86-64 / ARM64 交换（受 CI 门禁约束）。
- **一致性恢复与副本**：`replica-seed` 从一致备份创建只读副本 generation；提供复制镜像（可恢复 spool）、离线副本管理与修复工具、Merkle 版本化完整性树与渐进 scrub（默认仍保持 V1，等待物理介质与双架构门禁）。
- **加密与 Retention（Partial）**：提供基于 AWS KMS 信封加密的 `serve-encrypted` / 多库静态实例、索引 generation、Key 轮换与 Retention 制品；完整加密复制与 Retention 全生命周期、外部备份证明仍开放。
- **事务 Outbox / CDC**：与业务提交共享 `commit_seq`，提供 tenant + consumer 持久游标、幂等 ack 与 lag 指标。

### 多路检索、图与统计

- **全文检索**：内存 eager BM25 与分页 BM25（分页目录、双 CRC、Raw/LZ4/Zstandard 可选编码、外部构建与增量追平）。
- **向量检索**：精确向量扫描作为正确性 oracle；可显式启用分页精确层、ANN/图索引、RaBitQ、PQ/OPQ 等量化与重排路径。
- **学习稀疏检索**：provider-neutral producer SPI、离线 SPLADE 模型适配与分页 artifact；需显式配置模型与运行时（默认关闭）。
- **声明图与 GraphRAG**：持久 CSR/CSC Claim 图、带过滤的图遍历、证据约束的 GraphRAG 结果与回退路径。
- **图分析**：PageRank/PPR、WCC、Louvain/Leiden、中心性、相似度等；支持持久分页 generation 与分析作业边界。
- **标量、范围与时态统计**：精确十进制/数值范围、前缀范围、有效时间有序聚合与精确存量统计。
- **融合与验证**：RRF 融合、候选预算/截止时间、权限与快照复核、权威状态二次检查与 `verify-answer`。

> 多数高级索引不会自动替换默认路径：它们需要通过显式 build / activate 发布 generation，并在正确性、资源与介质门禁满足后才启用。

### 资源治理、安全与可审计

- **内存与 I/O 治理**：进程级 retained-memory 父池与子池（memtable、WAL 恢复、codec、cache、索引 Provider、查询 wire 等），以及按设备共享的 I/O governor、deadline 调度、有界队列与背压。
- **身份与授权**：Bearer token、作用域与策略版本、角色/显式 allow/deny、能力（capability）、purpose / workspace / resource domain 约束，以及字段级与对象级策略；策略热更新采用不可变快照，失败关闭。
- **外部身份与传输安全**：有界远程 OIDC Discovery/JWKS、短期签名能力令牌与双人审批（scoped）、入站 TLS 1.3 / mandatory mTLS + SPIFFE 工作负载身份、CRL 与联合轮换；客户端 SDK 与 MCP 支持统一 mTLS 配置。
- **可观测性与审计**：结构化 trace、低基数指标、`/metrics`、查询审计、Outbox/CDC、故障与性能证据报告；日志不记录 token、原文或向量。
- **严格工程约束**：`unsafe_code = "forbid"`、≤3000 行/文件、端口—适配器架构、Engine 为唯一组合根；存储/API/鉴权/时间语义变化必须附 ADR 与恢复测试。

### 接口、SDK 与部署

- **嵌入式**：Rust crate `cogniviumdb` 与 C ABI（C11/C++17 头文件、shared/static 与 sanitizer 门禁）。
- **服务端**：`cogniviumd` 单二进制，提供 HTTP/JSON v1（OpenAPI 见 [`docs/openapi.yaml`](docs/openapi.yaml)）、健康检查 `/health/live` 与 `/health/ready`、gRPC `QueryService.StreamPages`（[`proto/cognivium/query/v1/query.proto`](proto/cognivium/query/v1/query.proto)）。
- **Agent 工具**：`cognivium-mcp` 通过 stdio 暴露受限 MCP 工具与资源；默认工具只读，写工具与管理工具需显式 allowlist 启用，写操作按各自契约携带调用方生成的幂等键。
- **客户端 SDK**：Rust、Go 1.22+、Java 8、Python 3.10+（sync/async）、Node.js 20+ TypeScript；统一 `X-Cognivium-Protocol-Version: 1`、默认 HTTPS、禁重定向与自动重试、请求/响应/deadline 上限与凭据脱敏。
- **部署**：单二进制、非 root 容器镜像（[`Dockerfile`](Dockerfile)）、[`compose.yaml`](compose.yaml) 与 systemd 单元（[`deploy/cogniviumdb.service`](deploy/cogniviumdb.service)）；生产部署要求 TLS/mTLS、私有权限文件注入密钥与独立数据目录。

---

## 架构与核心不变量

CogniviumDB 采用**端口与适配器（Ports & Adapters）**架构：事务、知识语义、查询与安全策略位于稳定内核，磁盘布局、索引算法、协议与后台执行器通过窄接口注入；`engine` 是唯一组合根。完整模块边界见 [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) 与 [`docs/DESIGN.md`](docs/DESIGN.md)。

核心不变量包括：

1. 客户端收到严格成功响应前，完整事务帧已写入并同步到稳定介质。
2. WAL 中只有校验和正确且带提交标记的完整帧可见；尾部半帧被安全忽略，中部损坏使启动失败。
3. `commit_seq` 单调递增，主数据、Outbox 与审计事件共享同一序列。
4. 租户来自鉴权上下文，不来自请求体；跨租户对象永不进入候选集。
5. Verified current view 同时满足状态、系统快照与有效时间约束。
6. 返回的每个事实至少关联一个可定位 Evidence；向量相似度与文本命中只负责召回。
7. 索引是 WAL 状态的派生物，可丢弃并从头重建。
8. tombstone、TTL 与 consumer cursor 都由权威状态复核，不依赖派生索引的即时回收。

---

## 当前状态（重要）

**当前阶段：Production Preview，不是 GA，也不是开箱即用的生产认证版本。**

下表概括各领域状态；逐项状态、证据与剩余门禁以开发仓库的最新需求追踪矩阵为准，公开仓库中的 [`docs/REQUIREMENTS_TRACEABILITY.md`](docs/REQUIREMENTS_TRACEABILITY.md) 可能为历史快照。

| 领域 | 状态 | 说明 |
|---|---|---|
| Claim / Evidence / Observation 账本 | **Complete** | 持久事务、状态迁移、证据回读与恢复测试 |
| 双时态当前与历史读 | **Complete** | 有效时间区间与固定快照语义 |
| EvidenceBundle / 答案验证 | **Complete** | 严格证据关联、冲突/缺失/降级与 `verify-answer` |
| CDC / Transactional Outbox | **Complete** | 与业务事务共提交、持久游标、幂等 ack |
| 存储引擎（WAL/列式/MVCC/compaction/备份） | **Partial** | 软件功能与验证记录广泛；物理 HDD、真实断电/ENOSPC、全链路内存与长稳等门禁未闭环 |
| 索引与检索（全文/向量/图/图分析/标量/时态） | **Partial** | 多类持久 generation、分页/外排构建与回退已实现；默认保持精确/权威路径，高级索引显式启用 |
| 安全与治理 | **Partial** | 认证/授权、TLS 1.3/mTLS/SPIFFE、OIDC、签名令牌、策略与审计已分项实现；部分入口与强制消费仍在接线，独立安全审计未完成 |
| 加密 / Retention / 复制 | **Partial** | AWS KMS 加密 daemon、Retention 生命周期与备份恢复、只读副本、可恢复镜像、scrub/repair 工具存在；完整加密复制/Retention 生命周期与自动故障转移未完成 |
| Agent Memory 与语义层 | **Partial** | 持久 Memory、TTL、反馈/巩固、JSON-LD 导出已有；完整 typed 响应、标准全覆盖与长稳仍开放 |
| SDK / C ABI / MCP / gRPC | **Partial** | 五语言 SDK、C ABI、MCP stdio 与 gRPC 流式查询均有实现与分层门禁；完整 typed 覆盖与长期兼容矩阵仍在扩展 |
| 分布式与高可用 | **未提供** | 当前没有分布式分片、共识、自动故障转移或多写集群 |

### 验证与规模快照（2026-12-18）

- 开发仓库最新记录的测试基线（提交 `2e81aba6`）：默认工作区 **6,962 通过 / 183 忽略**；全特性 **7,283 通过 / 198 忽略**，均无失败。测试记录不等于生产认证。
- 开发仓库规模统计：workspace 共 **96 个成员**（95 个 crates 目录 + 根包）；`src/` 与 `crates/` 下 **3,259 个 `.rs` 文件、约 102 万行 Rust**；`docs/adr/` 下 **1,058 篇 ADR**；`docs/` 下 **1,565 个 Markdown 文档**（以上均为当日静态统计；公开仓库为部分导出）。
- CI 工作流定义了 x86-64 与原生 ARM64 的 quality jobs，以及跨架构备份/图/scrub 制品的互换验证；但各领域在真实 ARM64 运行、性能与介质上的认证仍按需求矩阵逐项跟踪。

### 尚未关闭的主要门禁

- 目标**物理 HDD** 的冷/热读、写入、维护与混合负载 30 样本认证（当前大量性能数据来自持久虚拟盘或共享宿主，不能外推）。
- 全组件**原生 ARM64** 运行、性能、跨架构互换与故障证据。
- **24 小时 / 7 天 / 30 天长稳**、真实断电、设备写回失败/ENOSPC 与硬件故障矩阵。
- 完整 Engine State 与其他剩余内存 owner 纳入父预算；受控 cgroup/RSS 超内存证明。
- 完整 typed columnar projection、JSON-LD/RDF 标准全覆盖、对象策略在全部入口的强制消费。
- 加密复制的完整 inventory/retention/ack/reclaim、Retention 全生命周期、外部备份证明与 KMS 运维边界。
- 独立安全审计/渗透测试、供应链 SBOM/签名与发布认证；外部不可变审计/WORM。

### 已知边界与非目标

- 不提供通用 SQL、Cypher 或 GQL 兼容；查询语言为项目自有 Query Language。
- 当前不提供分布式分片、共识、自动 failover 或跨节点多写（静态单进程多库最多 32 个私有 catalog，且每个库独立监听器/配置）。
- 内存治理覆盖许多关键 owner，但**不等于完整进程 RSS 硬上限**；部分临时集合、socket/TLS 与客户端缓冲仍可能位于父池之外。
- 默认保守配置：Raw 页编码、精确向量 oracle、点查过滤默认关闭、高级持久索引需显式 build/activate、学习稀疏离线模型默认关闭。
- 物理介质、真实模型质量/尾延迟、性能 SLA 与长期稳定性仍需独立验证；详见 [`docs/PERFORMANCE.md`](docs/PERFORMANCE.md) 与 `performance-reports/`。

---

## 快速开始

环境要求：Linux、Rust 工具链 **1.98.1**（由 `rust-toolchain.toml` 固定；CI 通过 `./scripts/check-rust-toolchain.sh` 校验）。持久测试与生产数据请使用独立持久卷，不要使用 `/tmp`。

### 1. 构建并启动本地实例

```bash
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

生产最小权限配置推荐使用权限为 `0400`/`0600` 的非符号链接私有文件：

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

`verify-backup` 只读核对清单与文件，不打开数据库；恢复演练仍需在新目录执行常规 `verify` 与业务核对。完整命令与配置见 [`docs/OPERATIONS.md`](docs/OPERATIONS.md)。

### 4. 使用 MCP（stdio）

```bash
cargo build --release --locked --bin cognivium-mcp
export COGNIVIUM_API_TOKEN='replace-with-a-scoped-token'

./target/release/cognivium-mcp \
  --base-url http://127.0.0.1:8080 \
  --allow-insecure-loopback
```

默认工具全部只读；写工具与治理/Retention 管理工具必须通过 `--tools` 显式 allowlist 启用，写操作按各自契约携带调用方生成的稳定 `idempotency_key`（部分只读管理工具不接受幂等键）。生产环境使用 HTTPS、显式 CA/mTLS 材料，不要传 `--allow-insecure-loopback`。详见 [`docs/MCP_SERVER.md`](docs/MCP_SERVER.md)。

### 5. 容器评估

```bash
# 本地容器评估（Compose 配置见 compose.yaml）
COGNIVIUM_API_KEYS='demo-key=tenant-a' docker compose up --build
```

公开仓库提供单二进制、非 root 容器镜像（[`Dockerfile`](Dockerfile)）与 [`compose.yaml`](compose.yaml) 供本地评估；生产环境仍需按 [`docs/OPERATIONS.md`](docs/OPERATIONS.md) 配置 TLS/mTLS、密钥文件与独立数据目录。

---

## 文档导航

| 文档 | 内容 |
|---|---|
| [`docs/REQUIREMENTS_TRACEABILITY.md`](docs/REQUIREMENTS_TRACEABILITY.md) | 公开仓库内的历史需求追踪快照；逐项完成层级、开放门禁与验证记录（最新状态以开发仓库为准） |
| [`CHANGELOG.md`](CHANGELOG.md) | 原 README 迁移保留的历史状态、验证与发布追踪记录 |
| [`docs/ASSESSMENT.md`](docs/ASSESSMENT.md) | 公开仓库内的 Preview 验收边界与未完成项历史评估快照 |
| [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) / [`docs/DESIGN.md`](docs/DESIGN.md) | 架构、不变量、组件边界与端口适配器规则 |
| [`docs/OPERATIONS.md`](docs/OPERATIONS.md) | 启停、密钥/证书/策略文件、恢复、复制与运维限制 |
| [`docs/TESTING.md`](docs/TESTING.md) | 测试层级、门禁命令、交叉架构与性能/故障验证规则 |
| [`docs/MCP_SERVER.md`](docs/MCP_SERVER.md) | MCP 工具、资源、TLS/mTLS 与私有审批 |
| [`sdk/README.md`](sdk/README.md) | 五语言 SDK 指南、TLS 字段与协议契约 |
| [`docs/openapi.yaml`](docs/openapi.yaml) | HTTP/JSON v1 OpenAPI 描述 |
| [`proto/cognivium/query/v1/query.proto`](proto/cognivium/query/v1/query.proto) | gRPC 流式查询契约 |
| [`docs/adr/`](docs/adr/) | 架构决策记录与设计依据（开发仓库累计 1,058 篇，公开仓库保留部分） |

开发仓库还包含 `docs/SQL_AND_ORDINARY_OPERATIONS.md`、`docs/PRODUCTION_COMPLETION_PLAN.md` 与 `proposal/` 等完整文档；公开源码导出不包含这些文档。

---

## 路线图（方向性，不构成承诺）

以下方向基于当前仓库状态以及开发仓库中的需求追踪矩阵与 `proposal/` 设计文档；优先级与时间可能调整。**设计文档或分支存在不代表能力已交付。**

### 近期：关闭 Production Preview → GA 的硬门禁

- 完成**物理 HDD** 冷/热读、写入、维护、混合负载与 30 样本配对认证，并在未通过前保持 Raw/精确/兼容默认值。
- 完成各组件**原生 ARM64** 运行、性能、跨架构互换与故障证据。
- 完成 **24h / 7d / 30d 长稳**、真实断电/ENOSPC/硬件故障矩阵与独立安全审计。
- 收口**加密复制与 Retention 全生命周期**（完整 retained inventory、retention/ack/reclaim、外部备份证明、KMS 运维边界）。
- 继续把 Engine State 与剩余 owner 纳入统一父内存预算，推进完整 typed columnar projection 与 JSON-LD/RDF 标准覆盖。
- 在开发分支继续推进冷读、首次时间桶、精确回退、SQL/分析下推与混合负载长尾优化等方向（相关实现与专项记录位于开发仓库，不在本次公开源码导出中；未做端到端普遍提速承诺）。

### 中期：检索与图分析效率

- 围绕大规模知识图谱的分层混合索引与统计加速方案（`proposal/` 中的 **KG-PathBWT** 技术方案：路径索引、统计物化、动态更新与查询路由）进行独立原型与门禁验证。
- 探索多向量字段、多模态扩展与图—向量融合存储等提案方向；任何候选优化都必须先通过正确性 oracle、资源守恒、物理介质与双架构门禁，才能成为默认路径。
- 在开发分支继续完善普通库检索分析、命名图、原生接口与会话能力等方向（不在本次公开源码导出中）。

### 长期：生态与多节点能力

- 多节点分布式分片、共识、自动故障转移与在线多写复制目前**尚未交付**，需要单独设计与认证；当前复制与副本管理定位为受管、显式的运维流程。
- 完善 SDK 的完整 typed API/管理 API 覆盖、跨版本兼容矩阵、发布包签名/SBOM 与供应链验证。
- 扩充示例、部署模板、多语言文档与社区集成；欢迎围绕真实部署场景提出需求与验证数据。

---

## 参与与支持

CogniviumDB 仍在预览阶段，真实的试用反馈、跨平台验证与高质量贡献都非常重要。

- **试用与报告问题**：提交可复现的 issue，包含提交版本、操作系统/架构、命令与配置、预期与实际结果、最小复现数据；请勿附带真实密钥或客户数据。
- **贡献代码或文档**：先阅读 [`CONTRIBUTING.md`](CONTRIBUTING.md) 与 [`AGENTS.md`](AGENTS.md)。涉及存储格式、API、鉴权或时间语义的变更必须附 ADR、兼容性说明与恢复测试；提交前运行相关门禁与 `./scripts/verify.sh`。
- **性能改动**：必须提供正确性差分、数据规模、延迟分位数与硬件/介质说明；不能用共享宿主或虚拟盘结果冒充物理 HDD/原生 ARM64 结论。
- **补齐 Partial 项**：可从[`docs/REQUIREMENTS_TRACEABILITY.md`](docs/REQUIREMENTS_TRACEABILITY.md)中选择开放门禁或 Partial 条目；也欢迎补充物理 HDD、ARM64、长稳、SDK 示例、翻译与文档。
- **安全披露**：请勿在公开 issue 中披露漏洞；按 [`SECURITY.md`](SECURITY.md) 通过 GitHub Security Advisories 私密报告复现步骤、影响版本与建议修复。
- **支持项目**：如果它对你的 Agent/RAG 或可审计知识库场景有帮助，欢迎 Star、分享给同事、在真实硬件上参与验证，或提交 issue 与设计讨论帮助项目把 Preview 门禁逐项关闭。

---

## 许可证

本项目采用 [Apache License 2.0](LICENSE)。

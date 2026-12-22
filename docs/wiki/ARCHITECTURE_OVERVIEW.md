# CogniviumDB 架构设计概览

> **简体中文** · [**English**](ARCHITECTURE_OVERVIEW.en.md)
>
> 面向 Agent 的证据优先知识数据库（Agent Knowledge Database, AKDB）
>
> 本文从代码结构与设计文档出发，概要说明 CogniviumDB 的分层架构、核心数据流、
> 关键机制与核心特点。文中所述模块、trait 与路径均可在当前仓库中找到对应实现；
> 项目处于 **Production Preview** 阶段，能力完成度与验证状态以第 9 节及
> `README.md`、`docs/REQUIREMENTS_TRACEABILITY.md` 为准。

---

## 1. 设计背景与定位

### 1.1 为什么不是“又一个向量库”

RAG 与 Agent 系统真正稀缺的不是一次相似度检索，而是**长期可验证、可追溯、可演化的记忆**。
当 Agent 依据昨天的日志做出判断、今天又被新监控数据推翻时，系统需要回答：

- 结论**从何而来**：由哪段原文、字节区间或时间码支撑？
- 它在**什么时间为真**：业务有效时间与系统记录时间分别是多少？
- 冲突时**谁替代了谁**：哪些被撤销、哪些仍待验证？
- 模型、来源或规则变化后，哪些派生结果**需要重算**？
- 图、全文、向量、时态与权限，能否在**同一个快照**中联合查询？

CogniviumDB 的回答是把这些问题收敛为数据库级抽象：**把知识建模为带证据的 Claim，
把变化记录为单调、可恢复的提交序列，让每一路检索都回到权威状态复核。**
它不替 Agent 推理，也不内嵌工作流运行时，而是提供“可验证记忆与演化知识”的底座。

### 1.2 三种交付形态

| 形态 | 入口 | 说明 |
|---|---|---|
| 嵌入式库 | Rust crate `cogniviumdb`、C ABI（`crates/ffi`） | 直接嵌入应用进程 |
| 守护进程 | `cogniviumd` | HTTP/JSON v1 + gRPC `QueryService.StreamPages`，TLS/mTLS |
| Agent 工具服务 | `cognivium-mcp` | stdio MCP Server，默认只读工具，写/治理需显式 allowlist |

此外提供 Rust / Go / Java / Python / TypeScript 五语言 SDK、OpenAPI 契约与
protobuf 查询契约，使 Agent、RAG 平台与企业知识库以一致语义接入。

### 1.3 设计目标

- **正确性**：已确认提交不丢失；查询结果绑定知识、索引、模型与策略版本。
- **统一性**：图、全文、向量、时态、来源与权限共享 canonical ID 和 `commit_seq`。
- **可解释**：每个事实至少关联一个可定位 Evidence，能回到来源、时间与冲突记录。
- **可演化**：支持提出、验证、冲突、替代、过期、撤销、重算与历史追踪。
- **可预算**：候选数、I/O、内存与 deadline 都有硬边界，高级索引默认保守启用。
- **超内存与持续写入**：面向大于内存的单一知识空间，后台维护不阻塞查询。
- **安全与可运维**：多租户、策略、审计、加密、备份、恢复与只读副本。

---

## 2. 总体架构

CogniviumDB 采用**端口—适配器（Ports & Adapters）**架构：`server`/API 与存储、
索引算法之间由稳定 SPI 隔离；`engine` 是唯一组合根，通过注册表注入实现。
整个 workspace 按职责拆分为多个单一职责的 crate，依赖方向由 CI 校验禁止环与反向依赖。

```mermaid
flowchart TB
  subgraph ACCESS["接入与工具层"]
    HTTP["HTTP/JSON v1 (openapi.yaml)"]
    SQL["受限只读 SQL (POST /v1/query/sql, 可选 feature)"]
    GRPC["gRPC QueryService.StreamPages"]
    MCP["cognivium-mcp (stdio)"]
    SDK["Rust / Go / Java / Python / TypeScript SDK"]
    CFFI["C ABI (crates/ffi)"]
  end

  subgraph SERVICE["服务与组合根"]
    API["api: 鉴权 / 限流 / 路由 / 错误 envelope"]
    ENGINE["engine: 唯一组合根 / 单提交器 / 查询协调"]
    DAEMON["cogniviumd: serve / verify / checkpoint / backup"]
  end

  subgraph DOMAIN["语义与治理层"]
    KNOW["knowledge: Claim / Evidence / Observation / 双时态 / 冲突"]
    MEMORY["Agent Memory: Working / Episodic / Procedural / Reflective"]
    SEMANTIC["semantic: Context / Shape / Ontology / ProjectionSet"]
    POLICY["policy / policy-floor / auth-token / transport-tls / audit"]
  end

  subgraph RETRIEVAL["检索与图层"]
    QUERY["query: bind / plan / optimize / execute / output verify"]
    FUSION["retrieval + ranking: 多路召回与确定性 RRF"]
    IDX["BM25 / 向量 ANN+量化 / 学习稀疏 / 图 / 图分析 / 标量时态"]
    IDXRUNTIME["index-runtime + index-catalog + index-artifact-local"]
  end

  subgraph STORAGE["存储内核"]
    WAL["wal: 分段帧 / 校验 / 恢复 / archive"]
    STAPI["storage-api: prepare / publish / snapshot / checkpoint"]
    COL["storage-columnar / storage-delta / storage-local"]
    DUR["checkpoint / backup / recovery-pack / replication / retention / 加密"]
  end

  subgraph FOUNDATION["资源治理与基础"]
    GOV["resource-governor: 父子内存账本 / 设备 I/O 准入与 deadline 调度"]
    BASE["common / types / scalar / integer-codec / interval / ordered-statistics / graph-topology"]
  end

  ACCESS --> API
  API --> ENGINE
  GRPC --> ENGINE
  MCP --> API
  SDK --> API
  CFFI --> ENGINE
  DAEMON --> ENGINE
  ENGINE --> DOMAIN
  ENGINE --> RETRIEVAL
  ENGINE --> WAL
  ENGINE --> STAPI
  ENGINE --> DUR
  STAPI --> COL
  RETRIEVAL --> IDXRUNTIME
  IDXRUNTIME --> STAPI
  DOMAIN --> GOV
  RETRIEVAL --> GOV
  STORAGE --> GOV
  WAL --> BASE
  STAPI --> BASE
  DOMAIN --> BASE
```

### 2.1 核心 SPI 与边界

| 端口 / SPI | 位置 | 职责与边界 |
|---|---|---|
| `StorageEngine` | `crates/storage-api` | `snapshot` / `prepare` / `publish` / `checkpoint` / `checkpoint_range`；prepare 返回不可见的 `PreparedWrite`，只有 WAL durable 回执产生后才能 publish |
| `DurableLog`（WAL） | `src/wal`、`crates/wal` | 版本化提交帧、分段 seal、帧链与恢复；只理解 commit envelope，不理解业务语义 |
| `IndexProvider` | `crates/index-api` | 提供 `provider_id` / `capabilities` / `validate` / 内存峰值合同与构建打开接口；索引只返回候选，不决定事务可见性 |
| `Analyzer` / `VectorAlgorithm` / `VectorQuantizer` / 分区 SPI | `crates/index-api`、`analyzer-unicode`、`vector-*` | 文本分析、距离计算、量化与粗分区均可替换，经不可替换 registry 装配 |
| `IndexCatalog` + `index-runtime` | `crates/index-catalog`、`crates/index-runtime` | generation 状态机（building / ready / active / retired / failed）、水位门禁、乐观激活与安全回滚；Provider 内存准入与常驻合同 |
| `AuthorizationProvider` / `PolicyEvaluator` | `crates/policy`、`crates/policy-floor`、`crates/auth-token` | 鉴权与授权策略；`authorize_pair` 将双审批绑定到同一不可变 provider lease 与 policy generation |
| `resource-governor` | `crates/resource-governor` | 进程父子 retained-memory 账本、按物理设备的 I/O 准入与公平调度、RAII 预留 |
| `transport-tls` | `crates/transport-tls` | TLS 1.3、强制 mTLS、SPIFFE URI SAN 提取与基于不可变绑定表的 identity×tenant×subject×action 交集 |
| 受限只读 SQL 适配器 | `crates/sql-datafusion`、`src/api/sql_route.rs` | 可选 `sql` feature；单条只读 `SELECT`、隔离 catalog 与内存池、宿主每语句硬限额，复用同一鉴权、租户与快照可见性边界 |

其结构约束包括：

- `common` 不依赖其他产品 crate；`types` 只依赖 `common` 与序列化基础库。
- `query` 与 `engine` 不直接依赖具体索引实现；`server`/`api` 不读取存储文件或直接操作索引。
- 索引运行态由 `IndexRuntime` 统一管理，`Engine` 不感知文件、页、codec 或具体算法布局。
- Workspace 默认 `unsafe_code = "forbid"`；仅 `crates/ffi`（C ABI）与
  `crates/vector-rabitq-kernel`（受架构门禁约束的 SIMD intrinsic）显式允许经审计的 `unsafe`。
- 跨架构 canonical 字节、公开结果与恢复语义保持一致；不满足门禁的加速实现不进入默认路径。

---

## 3. 核心数据模型与不变量

### 3.1 知识模型

- **ExternalObservation**：外部观测先进入摄取/隔离区，带来源与可信度。
- **Evidence**：可定位证据（Artifact、URI、内容摘要、字节/行区间、时间码等），可绑定确切版本。
- **Claim**：原子事实（subject / predicate / object、置信度、状态），只能关联可定位 Evidence；
  状态流转覆盖提出、验证、争议、替代、过期与撤销。
- **Contradiction**：结构化的矛盾关系与解决记录（support / refute Evidence）。
- **Agent Memory**：Working / Episodic / Procedural / Reflective 记忆，支持 TTL、
  来源、版本、tombstone、反馈、审查与巩固。
- **Semantic 层**：租户 Context、Shape / Ontology、ProjectionSet 与导出能力。

### 3.2 关键不变量

CogniviumDB 将正确性约束显式写成跨组件不变量，而非散落在各模块中的检查：

1. 客户端收到严格成功前，完整事务帧已写入并同步到稳定介质。
2. WAL 中只有校验和正确且带提交标记的完整帧可见；尾部半帧被安全忽略，中部或 sealed 段损坏使启动失败。
3. `commit_seq` 单调递增，主数据、Agent Memory、审计、Outbox 与执行回执共享同一序列。
4. 租户来自鉴权上下文，不来自请求体；跨租户对象永远不会进入候选集。
5. verified current view 同时满足 Claim 状态、系统快照与有效时间约束。
6. 返回的每个事实至少关联一个可定位 Evidence；向量相似度与文本命中只负责候选召回。
7. 索引是 WAL 状态的可重建派生物，可以丢弃并从权威状态重建；默认保留精确/权威回退路径。
8. tombstone、TTL、consumer cursor 与权限过滤都由权威状态复核，不依赖派生索引的即时回收。
9. 带 Artifact ID 的 Evidence 在提交前绑定同租户 Artifact 的确切版本与系统起点，后续生命周期不能改写历史引用。

---

## 4. 写路径与崩溃恢复

写入采用“单提交器 + 预分配凭证”的模型：验证、序列分配、WAL 追加与发布顺序由单提交锁保证一致。

```mermaid
sequenceDiagram
  participant C as Client
  participant A as API / Auth
  participant E as Engine
  participant S as StorageEngine
  participant W as WAL
  participant I as IndexCoordinator

  C->>A: HTTP / gRPC / MCP / C ABI
  A->>A: 鉴权、租户上下文、大小与复杂度限制
  A->>E: 请求
  E->>E: 字段/置信度/证据/向量校验 + 幂等键 (tenant, key)
  E->>S: prepare(MutationBatch) 预留完整 delta 候选
  S-->>E: PreparedWrite（不可见、绑定实例与提交序号）
  E->>W: append 事务帧（含审计与 outbox）并 sync
  W-->>E: durable receipt + commit_seq
  E->>S: publish(PreparedWrite, receipt)
  E->>I: 记录 IndexDelta 与水位（异步同步派生索引）
  E-->>A: commit_seq / 结果
  A-->>C: 成功响应
```

要点：

- **门禁不通过的请求不会污染 verified view**：以 rejected / review 响应返回。
- **幂等键作用域为 `(tenant, key)`**：重放返回原始结果，不产生新的 commit。
- **WAL 帧格式**：`magic | version | flags | payload_len | payload(JSON) | crc32 | commit_marker`，
  整数为 little-endian；Manifest 通过临时文件 + sync + rename + 目录 sync 原子发布。
- **恢复**：先校验 sealed segment 链与 checkpoint，再从 watermark 之后重放 WAL；
  只容忍 current segment 末尾的不完整帧。
- **存储发布**：不可变 segment staging、Manifest 原子切换与启动 seal 都经过设备 governor；
  索引制品由独立 staging 目录发布不可变 generation，并在打开前校验身份、摘要、长度与目录集合。
- **备份、恢复包、复制、加密与 Retention**：复用同一 commit sequence 与设备容量账本，
  恢复包采用流式两遍协调协议，Retention 以外部排序与受治理 workspace 构建派生投影。

---

## 5. 读路径与检索

### 5.1 固定快照多路检索

查询固定一个 `snapshot_seq`，在同一快照、权限与预算下完成多路候选召回、融合与权威复核。

```mermaid
flowchart LR
  Q["查询请求"] --> P["Parser / Binder / Policy Rewrite"]
  P --> PLAN["Logical & Physical Plan"]
  PLAN --> RECALL["多路候选召回"]
  RECALL --> BM25["BM25 全文"]
  RECALL --> VEC["向量 exact / ANN + 量化重排"]
  RECALL --> SPARSE["学习稀疏 SPLADE"]
  RECALL --> GRAPH["图邻接 / 图分析"]
  RECALL --> SCALAR["标量 / 范围 / 时态"]
  BM25 --> FUSE["确定性 RRF 融合 (ranking)"]
  VEC --> FUSE
  SPARSE --> FUSE
  GRAPH --> FUSE
  SCALAR --> FUSE
  FUSE --> CHECK["权威复核: 租户/权限/状态/双时态/证据"]
  CHECK --> OUT["输出校验 + 分页 / 流式编码"]
  OUT --> ANS["verify-answer / GraphRAG 证据包"]
```

- **固定快照**：所有候选与最终结果都绑定同一 `snapshot_seq`，新写入不会污染当前查询。
- **通道只排 rank，不混加原始分**：BM25、dense、learned-sparse、graph proximity 等通道由
  `crates/ranking` 执行确定性 RRF；精确实体规则在有界、显式 provenance 下补充。
- **索引即派生**：分页 BM25、分页/量化向量、学习稀疏与图分析制品均以 generation 管理；
  激活需通过水位同步、强摘要校验与 `FullArtifact` scrub，失败可回滚。
- **精确回退**：默认保持 Raw 页、精确向量 oracle 与权威回退路径；高级 ANN/量化索引显式构建并激活。
- **降级透明**：预算触发返回 `truncated` 与降级原因；可选通道在 `strict` 模式下缺失即整体失败，
  仅在显式 `best_effort` 下允许带原因继续，但绝不绕过权限与证据检查。
- **答案验证**：`verify-answer` 与 GraphRAG 证据包在输出前复核证据缺失、冲突或降级，
  返回结构化说明而不是把相似度最高的片段直接包装成事实。

### 5.2 受限只读 SQL 查询

系统通过可选 `sql` feature 提供受控的分析查询入口 `POST /v1/query/sql`（以及嵌入式
`Database::query_sql`），复用原有 `query.execute` 鉴权、租户上下文与快照可见性：

- **只读与隔离**：只接受单条 `SELECT`；拒绝 DDL/DML、`SET`、`COPY`、`INTO`、文件与表函数、
  `information_schema`、多语句与外部交叉连接。每条语句使用全新 catalog、单分区执行与隔离内存池，不启用磁盘溢写。
- **仅访问已授权关系**：调用者只能查询已登记且已按租户/权限裁剪的快照表（`claims`、`resources`，
  以及显式授权时的 `graph_edges`、`retrieval_hits`、`claim_evidence`）与白名单聚合函数、时态统计表函数；
  不能通过 SQL 切库、切租户、读文件或改会话参数。
- **宿主硬限额**：SQL 文本、输入 Arrow 字节、执行内存池、输出数组/JSON、返回行数、候选数、
  连接数（有限等值连接）与超时均由宿主每语句约束；超限失败而不是返回部分结果，也不把前几页冒充全量统计。
- **下推与权威复核**：等值点查、集合/范围/前缀候选、计数与有序身份目录等可由原生索引/目录提供提示，
  SQL 谓词、租户、版本、双时态与对象策略仍在交付前复核；无法证明等价或不支持的历史版本自动回退通用计划。
- **可选依赖**：默认构建不加载 DataFusion；启用后仍受同一鉴权、审计与资源治理边界约束。

### 5.3 紧凑与简洁数据结构优化

为控制索引体积、页数、I/O 放大与常驻内存，系统在存储、索引与基础算法层采用多种紧凑/简洁数据结构技术：

- **位打包与整数块编码**：`integer-codec` 提供 128 值 FOR-BitPack/Raw64 块、逐块双 CRC 与
  类型化适配器；大量定宽/单调整数列无需按机器字膨胀存储。
- **有序编码与增量表示**：分页倒排使用 delta 编码的位置表与有界 overlay；
  全文/稀疏/向量页均采用固定宽、版本化容器，减少解码分配与重复物化。
- **向量量化与位平面**：FP16/BF16/SQ8、PQ8/OPQ8 以及 RaBitQ 1/4/7-bit（含扩展位平面与图）
  将高维向量压缩为紧凑候选码；量化码只用于候选召回，最终距离仍由 FP32 authority 精排。
- **压缩邻接与拓扑**：图与图分析以 CSR/CSC 连续 slice 保存边表，配合确定性稠密 ordinal；
  只需遍历与局部性访问时避免哈希表与指针开销。
- **路径压缩与增广结构**：`authenticated-map` 采用压缩二进制基数树；`ordered-statistics`
  与 `interval` 使用带子树聚合/最大端点的增广 AVL，使前缀、范围与时态区间查询保持 `O(log N + K)`；
  `membership` 的 12-bit blocked Bloom 仅作快速否定，不作为权威。
- **简洁数据结构的系统性优化**：仓库将有序键、单调序列、位图与受治理页访问视为可共用基础能力，
  用于行组目录、页位置、向量路由、图邻接边界与倒排 ID 等单调/有序数据。当前性能分支按实测热点
  分阶段验证：常驻不可变列式段的紧凑行组目录（重启点完整键 + 前缀压缩、定宽/局部 FOR 与分块
  Elias-Fano、按块择优并保留原表示）、向量路由与分区目录、CSR/CSC 邻接边界、BM25/学习稀疏长倒排，
  以及 LOUDS、Wavelet Matrix 等按具体负载裁剪的结构；只有完整成本、正确性与介质收益通过门禁的
  实现才进入默认路径，持久格式与公开语义保持不变。

---

## 6. 资源治理、安全与可运维

### 6.1 资源治理是一等架构

- **父子内存账本**：`crates/resource-governor` 为进程建立 retained-memory 父池，
  Engine、Storage、WAL 恢复、索引运行时、流式分页会话、编码器与客户端响应等派生各自子池；
  预留与不可复制凭证同生命周期，Release 时归还。
- **准入先于分配**：内存峰值、索引构建/打开、解码 extent 与页面编码都在分配前完成检查与预留，
  背压与内容损坏保持不同错误语义。
- **设备 I/O 准入与调度**：按物理设备共享 I/O 队列，commit/recovery、交互读取、维护与批量任务
  采用有界加权轮转；最早 deadline 加 slack 形成 eligible 窗口，状态结构保持低开销选择。
- **绝对 deadline 与取消**：所有算子、扫描、扫描式分页会话、备份与恢复共享同一 deadline 与资源预算。

### 6.2 运行时安全

- 租户上下文来自鉴权结果；`policy` / `policy-floor` 提供策略评估与当前策略来源；
  `auth-token` 支持签名能力令牌；`transport-tls` 提供 TLS 1.3、mTLS、SPIFFE 身份绑定，
  并在热更新时通过 generation 门禁防止旧长连接绕过撤销。
- 审计、Outbox/CDC 与留存投影共享提交序列；敏感字段默认脱敏，错误与日志不泄漏密钥或路径。
- `private-file` 统一私有文件权限、符号链接与稳定身份校验；相关安全边界由专项验证约束。
- MCP 默认只暴露只读工具，写入与治理工具需显式 allowlist，并通过不可变审批快照与幂等键约束。

---

## 7. 核心特点

### 7.1 证据优先的知识语义闭环

Claim、Evidence、Observation、Contradiction、双时态与答案验证构成完整的语义约束：
每条事实必须可定位、可回溯时间、可解释冲突，`verify-answer` 与 GraphRAG 在输出前复核证据。
这使数据库能够承载“当时为什么这样判断”的审计型记忆，而不只是一次检索排序。

### 7.2 单一单调提交序列统一知识与运维

知识变更、Agent Memory、审计事件、Outbox/CDC、执行回执与资源发布共享 `commit_seq`。
配合分段 WAL、检查点、备份、恢复包、加密与只读副本种子，具备数据库级恢复与增量消费能力。

### 7.3 双时态与固定快照

业务有效时间与系统记录时间分离，支持当前视图、历史视图与固定提交快照读取；
新证据修正当前结论时，仍能还原过去某次判断的完整上下文。

### 7.4 多路检索统一治理，索引为可重建派生物

全文（eager/分页 BM25）、向量（精确 oracle / ANN / 量化重排 / 学习稀疏）、声明图与图分析、
标量/范围与时态统计在同一租户、权限、快照与资源预算下协同；任何索引都可按 generation
重建、激活、回滚与 scrub，默认保留精确权威路径，失败不会伪装成正确结果。

### 7.5 受限只读 SQL 分析接口

可选的只读 SQL 入口把关系投影、过滤、聚合、有限连接与多时点统计带到同一快照和权限边界上；
单条 `SELECT`、隔离执行环境、宿主硬限额与原生候选下推使其既能服务分析型查询，
又不绕过租户隔离、双时态与证据复核。

### 7.6 简洁/紧凑数据结构驱动的空间与访问效率

位打包整数块、delta 编码位置表、量化码与位平面、CSR/CSC 邻接、压缩基数树、
增广有序树与 blocked Bloom 等紧凑结构覆盖存储页、倒排、向量、图与基础索引，
在保持 canonical 语义与可验证性的前提下降低驻留内存与 I/O 放大。

### 7.7 可验证的存储内核

WAL 帧校验与帧链、列式 MVCC、增量 run、Manifest 原子发布、不可变索引制品、
强摘要与完整性树、恢复证明内存上限、备份与恢复包流式协调、加密复制与 Retention 生命周期，
共同构成“可验证的持久化”而非尽力而为的落盘。

### 7.8 内建的资源与 I/O 治理

不是外挂限流器：父子内存账本、设备级 I/O 准入、deadline 索引调度、RAII 预留与
索引运行时峰值合同贯穿引擎、存储、WAL 与客户端响应编码，使超内存与持续写入场景可被显式预算。

### 7.9 端口—适配器与清晰的模块边界

按职责拆分的 workspace crate、端口—适配器依赖方向、不可替换的算法/量化/分区注册表、
默认 `unsafe_code = "forbid"`（仅受审计例外）、跨架构 canonical 字节约束与
可替换的存储/索引/协议适配层，使演进速度与系统边界清晰度可以共存。

### 7.10 多形态接入与完整交付面

单二进制 `cogniviumd`、非 root 容器镜像、Compose 与 systemd 部署、HTTP/JSON 与 gRPC 流式查询、
五语言 SDK、C ABI、MCP stdio，以及 TLS/mTLS/OIDC/SPIFFE、策略、审计、指标与查询追踪，
覆盖从嵌入式到独立服务的多种接入方式。

### 与相邻系统的定位对比

| 类别 | 通常解决的问题 | CogniviumDB 的不同 |
|---|---|---|
| 向量数据库 | 语义相似召回 | 向量只是派生表示；结果回到 Claim 与 Evidence 复核 |
| 图数据库 | 关系、遍历与模式匹配 | 在关系之上增加证据、双时态、记忆、混合检索与演化 |
| 全文搜索引擎 | 词项、短语与排序 | 全文候选与图、向量、时间、权限共享预算与快照 |
| RDF / 三元组库 | 开放语义与本体 | 双层模型兼顾互操作与高性能投影 |
| Agent Memory 产品 | 对话与长期记忆 | 提供事务、来源、冲突、版本、查询与数据库运维 |
| Agent / Agent OS | 任务、模型与工作流运行时 | 只负责知识、记忆、证据与查询，不内嵌编排运行时 |

---

## 8. 典型请求与数据流

1. **摄取与晋升**：`POST /v1/knowledge/external-observations` 写入观测，经审查/晋升产生
   Claim 与 Evidence，写入前校验租户、Artifact 版本绑定与证据定位。
2. **检索与 GraphRAG**：查询或 `POST /v1/retrieval/graph-rag` 在固定快照上执行多通道召回、
   RRF 融合、图扩展与证据打包。
3. **验证**：`POST /v1/knowledge/verify-answer` 对候选答案做证据约束复核并返回结构化结论。
4. **受限 SQL 分析**：`POST /v1/query/sql`（启用 `sql` feature 时）在已授权快照表与检索关系上
   执行只读聚合、有限连接与多时点统计。
5. **索引运维**：`/v1/indexes/...` 提供 generation 构建、激活、回滚与回收；
   `/v1/retention/...` 管理留存投影生命周期。
6. **恢复与校验**：`cogniviumd verify / checkpoint / backup / verify-backup` 与恢复包、只读副本。

---

## 9. 当前状态与边界

CogniviumDB 当前是 **Production Preview，尚未 GA，也不是开箱即用的生产认证版本**。
已交付并经过专项验证的部分与仍开放的边界应当分开看待：

- **已完成 / 较成熟**：Claim/Evidence/Observation 账本、双时态读、EvidenceBundle 与答案验证、
  CDC/Outbox、核心存储与恢复机制、多路检索与索引 generation 生命周期、鉴权与 TLS/mTLS/SPIFFE、
  加密与 Retention 的基础设施、五语言 SDK/C ABI/MCP/gRPC、可选只读 SQL 基础能力。
- **仍为 Partial 或开放门禁**：物理 HDD 30 样本认证、原生 ARM64 全矩阵、24h/7d/30d 长稳、
  真实断电/ENOSPC/硬件故障矩阵、Engine State 等剩余内存 owner 的完整父池收口、
  完整 typed columnar projection 与 JSON-LD/RDF 全覆盖、加密复制与 Retention 全生命周期、
  独立安全审计与供应链发布认证；只读 SQL 的对象策略受控入口、审计证据与部分类型/索引下推仍有限制；
  简洁数据结构优化（紧凑行组目录、分块 EF 等）与 RLBWT 路径索引等方向仍处于性能分支或提案验证阶段，尚未进入默认路径与持久格式。
- **明确非目标**：通用 SQL/Cypher/GQL 兼容、分布式分片与共识、自动故障转移、跨节点多写集群；
  当前单进程静态多库（最多 32 个私有 catalog），复制与副本管理定位为受管的显式运维流程。

因此，本文描述的是**架构设计及其核心特点**，不代表所有条目均已完成生产认证；
任何性能、介质或可靠性结论都必须以对应门禁证据为准。默认配置保持保守：
Raw 页、精确向量 oracle、高级持久索引需显式构建与激活、学习稀疏模型默认关闭。

---

*本文为架构概览性技术文章，具体格式、常量与门禁条件以对应设计文档、专项验证文档和源码为准。*

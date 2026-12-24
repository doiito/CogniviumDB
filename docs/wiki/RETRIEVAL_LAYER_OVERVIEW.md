# CogniviumDB 检索与图层技术文档

> **简体中文** · [**English**](RETRIEVAL_LAYER_OVERVIEW.en.md)
>
> 可配合 [架构设计概览](ARCHITECTURE_OVERVIEW.md) 与 [Engine 技术文档](ENGINE_OVERVIEW.md) 阅读。
> 本文聚焦查询语言与规划（`crates/query`、`src/engine/query/`）、多路检索与融合
> （`src/retrieval.rs`、`src/engine/retrieval_authority.rs`、`src/engine/hybrid_claims.rs`、
> `crates/ranking`）、索引与图提供方（`crates/index-*`、`crates/vector-*`、`crates/graph-*`）
> 以及可选的受限只读 SQL（`crates/sql-datafusion`）。项目处于 **Production Preview**，
> 部分能力仍在验证或性能分支中，详见第 10 节。

---

## 1. 检索与图层的定位与边界

在 CogniviumDB 中，检索与图层位于语义领域与存储内核之间，负责把只读查询转换成固定
快照上的候选召回、关系展开、排序融合与证据打包。它不是一个独立数据库，也不是新的事实
来源，其职责可以概括为：

- **只读查询**：在统一 `QueryContext` 下完成解析、绑定、策略改写、逻辑/物理规划、
  访问路径选择、执行与输出复核；支持原生 `MATCH` 子集、检索 GraphRAG 与可选只读 SQL。
- **多路候选召回**：在固定快照、租户与预算内协调全文（BM25）、向量（精确 oracle /
  ANN / 量化重排）、学习稀疏、标量/范围/时态、关系端点 seek 与图邻近等路径。
- **确定性融合与证据包**：由 `crates/ranking` 执行有界、仅依赖名次的 RRF 融合，再回到
  权威状态复核可见性、双时态、状态、删除、TTL、权限与证据，输出 `EvidenceBundle`。
- **索引作为可重建派生物**：通过 Index SPI 管理 generation 的构建、激活、回滚、回收、
  自愈重建与精确回退；索引只产生候选，不决定事务可见性或最终答案。
- **图扩展与图分析**：Claim 图索引提供有界关系展开；图分析以独立 SPI 和命名 job 生成
  Node 域派生代际，不进入 Claim 写路径。
- **受限只读 SQL**：可选 `sql` feature 把已授权快照关系投影为 Arrow 表，在同一租户、
  快照、鉴权与资源边界内执行单条 `SELECT`。

它刻意不承担的职责包括：

- 不是通用图数据库或完整查询语言实现；不支持写子句、无界路径、动态 label/type、
  用户函数、子查询，也不以 Cypher/GQL/SPARQL 全兼容为目标。
- 不把 ANN 候选图当作知识关系图；向量邻近、BM25 排名、图分析分数都不是 Claim 事实。
- 不执行 DDL/DML、跨租户查询、文件读取或会话参数修改；SQL 只接受单条只读 `SELECT`。
- 不实现具体页格式、WAL、存储发布、传输鉴权或策略评估；这些由存储、Engine、API 与
  策略/身份层负责。
- 不把图分析结果写回 Claim 或绕过 staging 生成 Claim；图分析代际只保存派生 Node 行。

---

## 2. 代码结构与模块地图

检索与图层由查询内核、Engine 协调、融合排序、索引提供方、索引生命周期与基础紧凑结构
共同组成。`crates/query` 不依赖 Engine、WAL、HTTP 或具体索引实现；`src/engine/query/`
与检索模块只通过算法无关的 SPI、候选集、统计与 `AuthorityReadSnapshot` 访问数据。

```mermaid
flowchart TB
  subgraph SURFACE["查询入口与查询内核"]
    NATIVE["原生查询: Database::query / query_batch / 分页与流式"]
    RAG["GraphRAG 检索: Database::retrieve / POST /v1/retrieval/graph-rag"]
    SQLAPI["可选只读 SQL: POST /v1/query/sql / Database::query_sql"]
    PARSER["crates/query: tokenizer / parser / binder / 逻辑算子 / 统计 SPI / explain"]
  end

  subgraph COORD["Engine 查询与检索协调"]
    QENG["engine/query: planning / access / scalar_access / temporal / relationship_access"]
    QOUT["query::page / streaming / secured / result_memory / query_audit / query_observation"]
    RAUTH["retrieval_authority / indexed_candidates / frozen_claim_index"]
    HYBRID["hybrid_claims: 多通道候选 / 过滤器 / 冻结代际 / 可选精排"]
    AUTHORITY["AuthorityReadSnapshot 固定快照权威复核"]
  end

  subgraph FUSION["融合与排序"]
    RANK["crates/ranking: bounded deterministic RRF"]
    EVID["EvidenceBundle / 冲突 / 缺失证据 / 降级原因"]
  end

  subgraph PROVIDERS["索引提供方与图"]
    IAPI["index-api: IndexProvider / Index / MutableIndex / Analyzer / 量化与分区 SPI"]
    FT["index-bm25 / index-bm25-core / index-bm25-paged"]
    VEC["index-ann / index-vector-paged / vector-metric / vector-quantized / vector-rabitq"]
    SPARSE["index-sparse-core / index-sparse-paged / 学习稀疏运行时"]
    SCALAR["index-scalar / index-ordered / ordered-statistics / interval"]
    GRAPH["index-graph / graph-topology: Claim CSR/CSC 图展开"]
    GAN["graph-analytics-api / graph-analytics-native / index-graph-analytics"]
    SQL["sql-datafusion: 隔离 catalog / 宿主限额 / 原生候选下推"]
  end

  subgraph LIFECYCLE["生命周期与基础"]
    CAT["index-catalog: generation 状态机 / watermark / CAS 激活"]
    RUNTIME["index-runtime / index-artifact-local / index-memory"]
    BASE["resource-governor / integer-codec / authenticated-map / membership"]
  end

  NATIVE --> PARSER
  RAG --> RAUTH
  SQLAPI --> SQL
  SQL --> QOUT
  PARSER --> QENG
  QENG --> QOUT
  QENG --> AUTHORITY
  RAUTH --> HYBRID
  RAUTH --> RANK
  HYBRID --> RANK
  RANK --> AUTHORITY
  AUTHORITY --> EVID
  QENG --> IAPI
  RAUTH --> IAPI
  HYBRID --> IAPI
  IAPI --> FT
  IAPI --> VEC
  IAPI --> SPARSE
  IAPI --> SCALAR
  IAPI --> GRAPH
  IAPI --> GAN
  FT --> CAT
  VEC --> CAT
  SPARSE --> CAT
  SCALAR --> CAT
  GRAPH --> CAT
  GAN --> CAT
  CAT --> RUNTIME
  RUNTIME --> BASE
```

主要模块分工：

| 模块 | 主要职责 |
|---|---|
| `crates/query` | 查询 AST、词法与语法解析、类型/字段/关系绑定、逻辑与物理计划表示、`StatisticsProvider`/`PhysicalPlanner` 扩展点、`EXPLAIN` 结构与稳定计划摘要 |
| `src/engine/query/` | 将 `QueryContext` 映射为固定租户/快照的物理计划；标量/范围/前缀/数值范围/时态/关系端点访问、组合候选交集、安全查询、分页与流式会话、结果内存与审计观测 |
| `src/retrieval.rs` | 固定快照上的文本、向量、稀疏与图通道召回；精确回退、候选截断、RRF 融合、证据与冲突装载、降级原因记录 |
| `src/engine/retrieval_authority.rs` | 以 `AuthorityReadSnapshot` 读取可见 Claim、Evidence 与冲突关系，计费输入/结果内存与 I/O 预算，保证输出属于请求快照 |
| `src/engine/hybrid_claims.rs` 及子模块 | 原生三通道混合检索（全量/向量/学习稀疏）；过滤器、业务资格回调、冻结 generation 句柄、可选基于实测成本的通道选择与受预算精排 |
| `src/engine/indexed_candidates.rs` | 带分数、有界的原生 Claim 候选接口；不隐藏权威扫描或回退；返回每通道 generation、watermark 与近似标记 |
| `crates/ranking` | 与规模无关的 RRF 原语：仅使用名次与权重，固定通道数/候选数上限，确定性排序与平局处理 |
| `crates/index-api` | `IndexProvider`、`IndexBuilder`、`Index`、`MutableIndex`、`Analyzer`、`VectorAlgorithm`/`VectorQuantizer`/分区 SPI、能力与内存合同、ArtifactStore 契约 |
| `crates/index-bm25*`、`index-sparse-*` | 内存 oracle 与分页 BM25/学习稀疏实现；不可变基座、有界 delta overlay、页式读取与外部构建 |
| `crates/index-ann`、`index-vector-paged`、`vector-*` | 确定性 ANN 图、精确重排与 Recall 审计；分页向量 1.3 的分区、点路由、候选量化与 FP32 权威精排 |
| `crates/index-scalar`、`index-ordered` | 标量/范围/前缀/时态索引；逻辑身份与关系目标的有序目录 SPI |
| `crates/index-graph`、`graph-topology` | Claim 边的持久 CSR/CSC 邻接、delta overlay、有界遍历与拓扑不变量验证 |
| `crates/graph-analytics-api`、`graph-analytics-native`、`index-graph-analytics` | 图分析内核 SPI 与原生算法；按租户投影、命名 job、派生代际制品与分页读取 |
| `crates/sql-datafusion`、`src/api/sql_route.rs` | 可选只读 SQL 适配器与 HTTP/gRPC 路由；隔离执行环境、宿主硬限额、原生候选下推与结果编码 |
| `index-catalog`、`index-runtime`、`index-artifact-local`、`index-memory` | generation 状态机与水位、内存准入与常驻计费、不可变制品发布/校验/隔离/回收 |
| `resource-governor` 与 `integer-codec`、`authenticated-map`、`ordered-statistics`、`interval`、`membership` | 父子内存账本与设备 I/O 准入；位打包整数块、认证压缩树、增广有序树、区间树与 blocked Bloom 等紧凑基础能力 |

---

## 3. 查询入口、QueryContext 与受限只读 SQL

### 3.1 统一查询上下文与原生查询

所有查询入口都先形成统一 `QueryContext`，再经过 parser、binder、policy rewrite、逻辑规划
与物理执行。`QueryContext` 至少包含：租户、固定 `snapshot_seq`、`valid_time`、绝对 deadline、
`max_rows`、扫描行与 join build 行预算、一致性模式、策略代际、当前索引 generation 与
trace 模式。HTTP 租户只能来自认证映射，查询文本或参数不能覆盖租户或切库。

原生查询入口包括 `Database::query` / `query_with_receipt`、`query_batch` 以及分页/流式
入口。当前支持的受控语言子集包括：

- 单节点或二节点关系模式：`Claim`、`Resource`，以及仅通过 Claim 关系进入的 `Evidence`；
- 显式方向关系：`Claim-[:SUBJECT|OBJECT]->Resource`、`Claim-[:EVIDENCED_BY]->Evidence`、
  Claim 间 `RELATED*1..N` 有界路径（`N` 上限为 8）；
- 双时态子句（`FOR VALID TIME AS OF`、`AS OF SYSTEM TIME`）、参数化谓词、等值/范围/
  排序/前缀/`IN` 成员过滤；
- `RETURN` 投影、`COUNT(*)`、多键 `ORDER BY`、`SKIP`、`LIMIT` 与流式 `COUNT(*)`；
- `EXPLAIN` 与 `EXPLAIN ANALYZE`：前者不访问数据，后者返回脱敏后的实际算子统计、行数、
  耗时、水位与过滤计数，不包含被过滤行内容。

默认快照是请求开始时的 durable head；高于 durable head 的快照或系统时间被拒绝。未知关系、
未知字段、写语句、无界路径、动态 label/type 与未声明过程以稳定 `UNSUPPORTED_QUERY` 或
绑定错误拒绝，不能忽略后继续执行。参数始终保持值绑定，不拼接回查询文本；`LIMIT` 默认
100、上限 10,000，且不得超过 `QueryContext.max_rows`。

### 3.2 可选受限只读 SQL

系统通过可选 `sql` feature 提供 `POST /v1/query/sql`（以及 gRPC 与嵌入式
`Database::query_sql`）。默认构建保留原生查询入口，不加载 DataFusion。SQL 入口复用同一
`query.execute` 鉴权、租户上下文、快照可见性与对象策略边界：

- **只读与隔离**：只接受单条 `SELECT`；拒绝 DDL/DML、`SET`、`COPY`、`INTO`、多语句、
  递归 CTE、文件读取与表函数、`information_schema`。每条语句使用全新 catalog、单分区
  执行、独立内存池，并禁用磁盘溢写；支持受控的投影、过滤、聚合、排序、`DISTINCT`、
  有限连接与白名单函数。
- **仅访问已授权关系**：可查询登记的快照表 `claims`、`resources`，以及调用者显式授权时的
  `graph_edges`、`retrieval_hits`、`claim_evidence`；对象策略模式只允许单一数据源，且
  检索绑定与图绑定受限。不能通过 SQL 切库、切租户、读文件、修改数据或设置会话参数。
- **宿主硬限额**：SQL 文本上限 16 KiB；Arrow 输入累计 32 MiB；执行内存池 32 MiB；
  输出数组与 JSON 正文各 4 MiB；返回行数上限 10,000；每语句至多两次有限等值连接
  （对象策略模式为零连接、单源）；候选默认 1,000,000、上限 10,000,000；默认超时
  1,000 ms、上限 30,000 ms，超时为协作式且不能伪装成部分成功。超限失败，不把前几页
  冒充全量统计。
- **下推与权威复核**：`id` 等值/`IN` 点读、声明字段的等值/集合/范围/前缀、单一聚合
  `COUNT(*)`、有序身份目录的 `ORDER BY id LIMIT/OFFSET`、`graph_edges` 的文档/IRI 过滤、
  `retrieval_hits`/`claim_evidence` 与 `claims` 的有限键连接，可由原生索引/目录提供候选
  提示；SQL 原条件、租户、版本、双时态与对象策略仍在交付前复核。类型混杂、历史版本、
  复杂表达式或无法证明等价时自动回退通用计划。
- **时态统计与检索关系**：普通库无对象策略时可使用表函数 `cdb_visible_counts`
  在固定提交下按多个有效时点统计可见存量；`retrieval` 绑定复用 GraphRAG 的文本、向量、
  稀疏与图邻近通道，仅支持 `strict`，且外层 SQL 过滤与 `LIMIT` 不改变原生召回范围。

---

## 4. 绑定、规划与访问路径

查询内核把逻辑语义与物理算法分开。`crates/query` 完成 AST、参数绑定、字段白名单、
关系两端类型、时态边界、聚合规则与预算验证，并把结构、字段、关系、方向、hop、排序、
`LIMIT`、快照、有效时间、planner profile 与参数规范摘要绑定到稳定 plan digest。Engine
的 `query/planning.rs` 注入当前租户/快照统计、索引能力与水位，生成物理计划并驱动执行。

```mermaid
flowchart LR
  REQ["请求: 原生查询 / GraphRAG / 只读 SQL"] --> CTX["QueryContext 校验: tenant / snapshot / valid_time / deadline / 预算"]
  CTX --> PARSE["tokenizer / parser / binder / plan digest"]
  PARSE --> SEC["强制安全算子: TenantFilter -> TemporalAsOf -> PolicyFilter -> PredicateFilter"]
  SEC --> PLAN["统计与成本规划: 物理算子 / 访问路径 / family generation"]
  PLAN --> IDX["索引候选: exact / range / prefix / temporal / relationship seek"]
  PLAN --> SCAN["权威扫描 / 已知路径"]
  PLAN --> RECALL["多路检索: BM25 / vector / sparse / graph"]
  IDX --> VERIFY["AuthorityReadSnapshot 固定快照复核"]
  SCAN --> VERIFY
  RECALL --> RRF["确定性 RRF / 可选精排 / 图扩展"]
  RRF --> VERIFY
  VERIFY --> EXEC["关系展开 / 聚合 / 排序 / 分页 / 流式"]
  EXEC --> OUT["结果内存计费 + 输出编码 + 脱敏 trace"]
  OUT --> ADDED["EvidenceBundle / QueryResponse / SQL Response"]
```

规划与访问路径的要点：

- **逻辑与物理分离**：逻辑计划表达扫描、时态、关系扩展、证据连接、连接、聚合、排序、
  分页与投影；物理计划分别表达 `IdLookup`、标量索引扫描、关系端点 seek、有界邻接展开、
  哈希/嵌套循环连接、流式计数与有界 Top-K 排序，避免把语义绑定到某个索引算法。
- **安全算子先行**：每个扫描分支在任何 join/path 之前都必须执行租户、时态、策略与谓词
  过滤；关系两侧分别执行过滤，一侧通过授权的 ID 永远不能作为另一侧的授权证明；最终
  投影前再次验证行内对象属于同一查询租户。
- **组合访问路径**：同一 alias/field/type 的多个范围谓词先规范为最严格的上下界，再以一次
  有界 lookup 执行；前缀使用共用 Unicode 词法边界；同一 ID 域的不同约束可稳定枚举最多
  三路候选交集。只有 descriptor 同时声明相应能力且 watermark 覆盖目标快照的索引才参与
  成本比较。执行器先完整收集全部候选再交集，任一分支陈旧、错误或超预算都丢弃整个组合并
  回退权威扫描。
- **关系端点 seek**：`RelationshipAccessPlan` 独立表达 Claim/Resource 驱动策略、0..3 路
  驱动候选与动态端点 seek；`SUBJECT`/`OBJECT` 可按 Resource ID 或 Entity canonical ID
  双向定位；只有同时声明 `Exact` 与 `RelationshipSeek` 且水位覆盖当前快照时才参与规划，
  历史查询继续使用权威 join。
- **统计与成本模型**：统计目录提供可见基数、受上限约束的频率、平均/P95 度、索引条目与
  水位、谓词选择率估计；成本为 checked 整数评分，相同成本使用稳定枚举顺序，保证相同
  快照与 profile 产生相同 plan digest。Explain 只暴露估算行数与算子，小基数使用固定粒度
  模糊化，不返回 tenant 名、频率 key 或直方图边界。统计过期或水位不足时选择权威扫描并标记
  降级原因，统计只影响成本，不能替代权威过滤。
- **预算、deadline 与确定性**：执行上下文传递单一绝对 deadline，并限制扫描行、join build
  行、路径 frontier、访问边、输出行、排序行与估算 JSON 字节；所有乘加使用 checked
  运算。关系 BFS 以 `(claim_id, depth)` 或边 ID 记录 visited，邻接按规范顺序输出，达到
  frontier/边/deadline 预算时 strict 查询返回错误。稳定排序以 canonical row digest 断平，
  `LIMIT` 使用有界堆，`COUNT(*)` 流式计数不物化完整结果。
- **分页与流式**：`query::page` 及其 `streaming` 子模块管理物化/流式页会话、目录根与
  游标状态、HTTP/gRPC 分批输出；结果内存与线格式编码分别从父内存池派生子池，逐批计费。
- **安全查询上下文**：`query::secured` 在对象策略控制下绑定身份、策略代际与交付复核，
  限制部分跨域关系、SQL 绑定与连接能力；SQL 在无法提供绑定审计证据时 fail closed。

---

## 5. 多路检索、RRF 与证据包

### 5.1 检索入口与固定快照

检索入口包括 `Database::retrieve`（HTTP 对应 `POST /v1/retrieval/graph-rag`）、原生
`Database::hybrid_claim_candidates*`、`Database::indexed_claim_candidates*`，以及 SQL 中的
`retrieval` 绑定。`retrieve` 校验请求边界（`max_hops <= 8`、候选上限 100,000、索引工作/
扫描工作/物化字节/deadline 均有上限），固定 `snapshot_seq` 与 `valid_time`，捕获同一
durable head 的 `AuthorityReadSnapshot`。当前快照可使用活动索引通道；历史快照走精确检索
路径，并在结果中记录降级原因。所有读取共享 `IndexWorkBudget`、扫描/物化预算与一个
绝对 deadline。

### 5.2 候选通道

- **全文通道**：兼容索引经 Analyzer 产生词项，BM25 候选按索引声明的短语/Any/All 模式
  与固定参数评分；精确回退使用同一分词规则在权威可见 Claim 上计算文本匹配。
- **向量通道**：精确 oracle 或持久 ANN/分页向量代际产生候选，量化和 ANN 图只用于候选
  召回，最终距离由 FP32 权威向量精排；维度、metric 与 embedding generation 在绑定/
  应用阶段固定，维度不一致不能静默切换语义不同的 provider。
- **学习稀疏通道**：只有存在活动且与运行时模型身份/配置摘要匹配的 generation 时才参与；
  `strict` 模式下预期通道缺失、失败或历史快照不可用会失败，`best_effort` 允许带原因继续。
- **精确实体规则**：主题或对象 Resource ID 与查询精确相等的 Claim 作为有界 provenance
  通道补充，不以原始分数覆盖 RRF 结果。
- **图邻近通道**：首轮融合结果经排序与截断后作为图 seed；图扩展是独立通道，不继承或
  改写 seed 分数，图索引不可用或水位不满足时回退权威图遍历并记录降级原因。

各通道返回候选 ID 与通道内顺序，而不是未经治理的原始分数。候选被 `max_candidates`、
每通道 limit、索引工作与 I/O 预算共同约束；结果只声明“本次候选”而不是全库命中数，满页
或近似结果带有 `at_candidate_limit` / `approximate` 语义，不能据此推断不存在其他匹配。

### 5.3 确定性融合

`crates/ranking` 实现有界、与规模无关的 reciprocal rank fusion：

- 输入是 `RankedChannel`：唯一通道名、有限正权重和按最佳到最差排列的候选 ID；原始通道
  分数不参与计算。
- 默认 `rank_constant = 60`，最多 8 个通道、每通道最多 10,000 项、最多 50,000 个唯一
  候选；空通道、重复通道名、重复候选、非法权重、非有限累计值或超限均返回稳定
  `RRF_CONTRACT` 错误，不截断后继续。
- 累计贡献按 `(rank, id)` 稳定计算，最终按分数降序、ID 升序输出；通道输入顺序不影响
  结果，贡献记录保留通道名、名次与单项分值，供脱敏解释使用。
- 原生混合检索入口还可施加不可变字段/属性过滤、业务资格回调、冻结 generation 句柄
  （`FrozenHybridClaims`，受容量与查询结果内存约束）、基于实测通道成本的可选优化器与
  受预算精排；精排只处理融合后前若干项，必须为每个输入返回有限分数并共享原预算，
  不读取索引或文本缓存来扩张预算。

### 5.4 权威复核与证据包

融合结果必须回到 `AuthorityReadSnapshot` 完成最终过滤与证据装配：

- 逐项复核租户、Claim 状态、有效/系统时间、tombstone、删除证明、TTL、对象策略与全部
  业务谓词；候选 ID 不能跳过权威读取。图 seed 已通过一次权威检查，但图扩展的新候选仍需
  再次复核。
- 装配冲突关系（仅当前 open 且属于返回 Claim 的矛盾关系，受上限约束）、Evidence 列表
  （校验 tenant 与 `commit_seq <= snapshot`）、`missing_evidence`、`truncated` 与
  `degradation` 原因；冲突或证据装载超限只标记截断，不返回未经检查的对象。
- 检索开始时记录的租户策略代际在返回前再次核对；若策略已变化则拒绝，避免长查询在策略
  撤销后泄漏已计算内容。
- `strict` 为默认模式：预期可选通道不可用或水位不满足时失败；一般索引失败回退精确路径
  并显式记录降级，只有 `best_effort` 允许带原因继续。无论哪种模式，权限、租户、双时态与
  证据复核都不绕过。
- `indexed_claim_candidates` 是“不做隐藏回退”的原生候选面：拒绝非当前 durable 快照，
  失败时不返回部分响应，由调用方在保留的 `snapshot_seq` 上自行做有界权威复核；它不把
  索引分数包装成事实。

---

## 6. 索引 SPI 与索引族

### 6.1 Index SPI 与能力协商

索引是带生命周期的候选加速器，不是平行数据库。主数据、MVCC、ACL、双时态、Claim 状态
与证据由权威存储决定，所有 provider 都实现同一组稳定契约：

- `IndexProvider` 提供 `provider_id`、`capabilities`、`validate`、`build_memory`、
  `open_memory`、`create` 与 `open`；`IndexBuilder` 负责 `ingest`/`finish`；
  `Index` 提供 `descriptor`、`watermark`、`search`、`statistics`、`verify` 与
  `resident_memory_bytes`；`MutableIndex` 增加 `apply_memory`、`apply` 与 `flush`。
- `IndexDescriptor` 固定索引身份、domain、能力集、格式版本、generation 与配置摘要；
  `CapabilitySet` 描述查询能力（`Exact`、`Range`、`NumericRange`、`Prefix`、`FullText`、
  `Phrase`、`VectorKnn`、`VectorRerank`、`GraphExpand`、`GraphAnalytics`、`Temporal`、
  `RelationshipSeek`、`LearnedSparse`）、一致性、预过滤与删除支持。查询只能使用
  descriptor 明确声明且通过 schema 校验的能力。
- `IndexWatermark` 绑定 `base_seq`、`delta_seq`、schema generation 与 policy generation；
  目标快照为 S 时，delta 等于 S 可直接候选后复核，delta 小于 S 且支持 `DeltaAware`
  时与缺口 delta 精确补扫合并，`Strict` 且不可补扫时等待至 deadline 后精确降级或失败，
  `EventuallyConsistent` 可在旧水位服务但删除/ACL/租户仍按 S 复核，delta 大于 durable
  head 立即隔离。
- **内存合同**：`IndexMemoryEstimate { peak_bytes, retained_bytes }` 是 checked 的
  allocation ownership 上界而非 RSS；`index-runtime` 在 create/open/apply 之前向调用方
  父池准入，验证操作后实际 charge，并把不可复制 reservation 与 handle 的最后一个
  `Arc` owner 绑定。缺失合同返回 `INDEX_MEMORY_CONTRACT`，不能用零值默认绕过。
- **制品契约**：`ArtifactStore` 以字节接口工作，不理解 BM25/ANN 内容；发布先写临时
  generation、逐文件 sync、生成 canonical manifest 与强摘要、目录 sync，再原子发布，
  已发布 generation 不可覆盖。文件名只允许受限相对 component，拒绝绝对路径、`..`、
  链接与重复名；未知类型或版本返回 `UNSUPPORTED_CAPABILITY` 并失败关闭。
- **子 SPI**：`Analyzer`、`VectorAlgorithm`、`VectorQuantizer`、向量分区器、图分析
  `GraphAnalyticsKernel` 均经不可替换 registry 装配；Analyzer 输出词项、位置与字节偏移，
  绑定 provider 版本与配置摘要，并声明/校验输出 shape 与内存上界。

### 6.2 索引族

| 索引族 | 实现模块 | 主要能力与约束 |
|---|---|---|
| 内存全文 BM25 | `index-bm25`、`index-bm25-core` | 不可变词典/倒排/文档表与有界 delta overlay；固定 `k1`/`b`/IDF；Analyzer 负责中文 unigram+bigram 与 Latin 归一化；稳定 tie-break；更新/删除先移除旧 delta 再应用，超阈值触发 shadow rebuild |
| 分页全文 BM25 | `index-bm25-paged` | 版本化 meta/directory/data 文件与增量编码位置；按页有界读取，查询内存单独准入；支持外部构建、页核对、语义 scrub 与完整制品校验 |
| 内存 ANN 向量 | `index-ann` | 确定性分层邻接图、精确向量表、有界 delta 精确扫描、精确重排与 Recall 审计；每租户独立入口，禁止跨租户邻接；delete bitmap 与权威复核双保险 |
| 分页向量 | `index-vector-paged`、`vector-*` | 1.3 格式的点路由、分区目录、候选量化（FP16/BF16/SQ8、PQ8/OPQ8、RaBitQ）与 FP32 权威精排；固定维度、metric、曲率与量化身份，支持 L2/Cosine/IP/Poincaré/Lorentz 能力协商 |
| 学习稀疏 | `index-sparse-core`、`index-sparse-paged` | 不负责分词或模型推理，只索引已验证的 vocabulary ordinal 与权重；分页 meta/terms/postings/documents；模型身份/配置摘要绑定；默认关闭，需要兼容运行时 |
| 标量与时态 | `index-scalar`、`ordered-statistics`、`interval`、`index-ordered` | 类型隔离的字符串/数值等值、范围、前缀与时间索引；有序身份目录使用更窄的 `OrderedIdentityProvider` SPI（无持久 generation、稳定 `id@version`、进程内重建与水位核对），不能冒充持久制品格式 |
| Claim 图 | `index-graph`、`graph-topology` | 持久 CSR/CSC 双向邻接、delta overlay、有界多跳遍历与完整权威回退；不保存 Claim 文本、Evidence 或 ACL 内容 |
| 图分析 | `graph-analytics-api`、`graph-analytics-native`、`index-graph-analytics` | 独立于 `GraphExpand` 的 `GraphAnalytics` 能力；命名 job 输出派生 Node 行；V1 eager 与 V2 paged 六文件制品 |
| 受限 SQL | `sql-datafusion` | 隔离 catalog/内存池、白名单函数、有限连接、宿主硬限额、原生候选下推与最终权威/SQL 谓词复核 |

---

## 7. Claim 图、图展开与图分析

### 7.1 Claim 图的逻辑映射与物理格式

Claim 图把当前可见的 Verified/Contested Claim 映射为有向边：

```text
edge_id           = claim.id
tenant            = claim.tenant_id
source            = claim.subject
destination       = claim.object.resource_id() or none
relationship_type = claim.predicate
valid interval    = [claim.valid_from, claim.valid_to)
source_commit     = claim.system_from or fixed shadow snapshot
```

source 与 destination 使用租户限定的顶点键，防止不同租户中相同 canonical identity 连边；
同一 source/destination/predicate 的多个 Claim 以不同 edge ID 独立保存；没有目标 Resource
的文字值 Claim 仍进入 source CSR，使同 subject 的 Claim 可互相发现。图制品只保存边行、
拓扑与邻接，不保存原始 Claim 文本、Evidence 或 ACL 内容。

物理格式包含：

- **边行与 CSR/CSC**：边行按 `(tenant, edge_id)` 严格升序，包含 source vertex ordinal、
  可选 destination ordinal、关系类型、有效区间与来源提交；顶点字典按 tenant 与 ID 排序。
  CSR offsets 给出每个 source 的边切片，CSC offsets 给出每个 destination 的边切片；方向内
  按 edge key 排序，source-only 边只进入 CSR，self-loop 在 CSR/CSC 各出现一次，多重边保留
  各自 edge ordinal。磁盘 count/offset 使用固定宽度小端，Claim 图在常驻内存使用 u32
  compact 偏移、磁盘保留 u64；读取先核对计数与剩余字节，再检查 u32 可表示性与边界，
  未知版本、非规范顺序、尾随数据、不完整文件或越界偏移一律拒绝。
- **拓扑验证**：验证先核对偏移覆盖整个方向，每行序号严格递增且端点匹配行号，CSR 恰有
  全部边、CSC 恰有所有带目标的边；该检查只需常量额外空间，可发现遗漏、重复与越界。
- **Delta overlay**：只保存 base watermark 之后的最终 edge override（`Some(EdgeDocument)`
  或 tombstone）以及按租户限定的 out/in delta posting 有序边 ID。更新先移除旧 overlay
  posting 再插入新 posting；查询 base slice 时跳过被 override 的 edge，再合并 delta slice，
  避免同一边同时从 base 与 overlay 返回；delete 保留 tombstone 直到下一个 base generation，
  防止 base edge 复活。整批 apply 先验证唯一受影响 key、最终 live edge 数、最终 overlay
  key 数与全部 payload，再原地提交；watermark 允许同 sequence 批内多 edge，不允许跨批
  倒退，noop 只推进 watermark。

### 7.2 有界图展开

图扩展使用提交的 seed edge 集合作为第一层 frontier：

1. 对 seed 去重排序；seed 只作为起点，不自动进入返回集合；
2. 每个 hop 读取 frontier edge 的 current overlay-or-base 行得到端点集合；
3. 按序读取 base CSR、base CSC、out delta、in delta，应用 override/tombstone、tenant、
   关系类型、有效区间与 visited 过滤；
4. 形成稳定的下一层 edge ID，按 `(hop, edge ID)` 顺序输出分数（如 `1 / hop`）与候选，
   达到 `limit` 后不再进入更深层；
5. 环由 visited edge 集终止；每 256 次 row/ordinal 访问检查 absolute deadline，读取邻接
   按固定字节模型消耗 I/O budget；若 `limit` 大于剩余 candidate budget，仅在实际唯一
   输出超过预算时失败，成功时在出口一次性消费实际候选数。

`CandidateSet.authoritative_acl_checked = false`。Engine 必须在返回前按请求快照与有效
时间再次验证 Claim 的 tenant、状态、系统/有效区间与删除状态；GraphRAG 的最终
`EvidenceBundle` 还要检查 Evidence 归属与快照。以下任一情况禁止使用候选并回退权威图
遍历或失败关闭：查询快照超过 runtime watermark、descriptor 未声明 `GraphExpand`、制品/
拓扑/边行/overlay verify 失败、overlay 超过准入上限、deadline/candidate/I/O 预算不足、
provider 返回非法 domain/snapshot/ID/score。通用查询中的 `RELATED*1..8` 与检索中的
`max_hops <= 8` 都保持有界、显式方向与确定性输出，不提供无界路径或通用图模式匹配。

### 7.3 图分析派生代际

图分析不是 `GraphExpand` 候选，也不伪装成关系遍历。`graph-analytics-api` 提供不依赖
Engine 或文件系统的可验证 `GraphProjection`、`GraphAccess`、`GraphReadBudget`/
`GraphReadReceipt`、object-safe `GraphAnalyticsKernel` SPI 与注册表；`graph-analytics-native`
实现 PageRank/PPR、Weakly Connected Components、Louvain、带社区内连通 refinement 的
Leiden、in/out/total degree、harmonic closeness、exact/sampled Brandes betweenness，
以及 Jaccard/Cosine/Adamic-Adar similarity。浮点非有限值、非法配置、越界 ordinal、
deadline 与候选预算均失败关闭。

`index-graph-analytics` 在固定 authority snapshot 把 Verified/Contested Claim 边按租户投影，
避免不同租户共享 PageRank teleport mass；配置以稳定 Resource ID 表达 PPR seed 与
similarity pair，构建时才解析 ordinal。每个命名 job 保存 source snapshot/generation、
算法版本、规范配置摘要、seed、实际 iteration、converged 与 approximate 标记；输出是
派生 Node 行，不进入 Claim 写路径。任一可见 Claim 边变化只设置 `stale_since` 并排入
统一重建队列，current 查询 fail closed；maintenance 从新固定快照构建并 CAS 激活。V2
分页制品包含 metadata、vertices、topology、scores、memberships、checksums 六个文件，
数据文件按有界页以 Raw/LZ4/Zstandard 编码，每页校验 encoded CRC 与 decoded CRC，文件
另有 CRC 与 BLAKE3，统一 manifest 绑定 descriptor/config/watermark，支持分页读取、
verified range-open、整文件 FullArtifact scrub、restart/backup/restore 与代际回收。

---

## 8. 紧凑与简洁数据结构优化

检索与图层在多个基础算法上采用紧凑/简洁数据结构，目标是在不改变 canonical 语义、
可验证性与公开合同的前提下，降低常驻内存、页面数量、解码分配与 I/O 放大。这些结构
既服务于当前正确性基线，也为机械盘与超内存场景的性能分支提供共用基础：

- **位打包整数块**：`integer-codec` 把整数列按 128 值分块，在 Raw64 与 FOR-BitPack
  之间选择表示，携带逐块双 CRC、头部/尾部与限额检查；常用于时间戳、邻接边界、ordinal
  等单调或定宽序列。它提供类型化适配器与 checked 读写，不通过减少校验换取体积。
- **倒排与位置编码**：分页 BM25 使用 delta 编码的位置表、增量 varint 与有界页容器；
  非短语查询在完整校验后只保留词频而省去占位位置数组；学习稀疏 posting 页保留 `f32`
  权重原始比特，避免量化丢失排序语义；全文/稀疏/向量页都采用固定宽、版本化容器与
  页级 CRC，长倒排按有界窗口消费。
- **向量量化与位平面**：FP16/BF16/分段 SQ8、PQ8/OPQ8 与 RaBitQ 1/4/7-bit（含扩展
  位平面、确定性 FHT/Kac 旋转、中心化符号码与每向量距离/误差因子）把高维向量压缩为
  紧凑候选码；量化码只用于候选召回，最终距离由 FP32 权威向量精排，Recall 门禁与固定
  metric/曲率/维度身份防止语义漂移。
- **连续邻接与拓扑**：Claim 图与图分析使用 CSR/CSC 连续 slice 和确定性稠密 vertex
  ordinal；构建时原地统计与逆序填充，避免逐行临时数组头；Claim 图磁盘保留 u64 偏移、
  常驻使用 u32 偏移以降低驻留占用；ANN 候选图与知识关系图保持独立语义域与独立校验。
- **压缩映射与增广有序结构**：`authenticated-map` 采用压缩二进制基数树，节点编码规范、
  带摘要/证明与有界 node visit，适合不可变认证键值目录；`ordered-statistics` 使用带子树
  权重/键数的增广 AVL，支持对数级前缀与范围累计；`interval` 使用带 `max_end` 的增广
  AVL 查询半开区间重叠；`membership` 的 12-bit blocked Bloom 仅作快速否定，假阳性只
  增加读取，绝不作为权威或跳过已证明缺失范围之外的判断依据。
- **简洁数据结构的系统性优化分支**：性能分支把有序键、单调序列、位图与受治理页访问视为
  共用基础能力，覆盖不可变列式段/行组目录（重启点完整键 + 前缀压缩、定宽/局部 FOR 与
  分块 Elias-Fano、按块择优并保留原表示）、向量路由/分区目录、图邻接边界、BM25/学习
  稀疏长倒排，以及按具体负载裁剪的 LOUDS、Wavelet Matrix、RLBWT 等方向。只有完整成本、
  正确性对拍、跨架构与介质收益通过门禁的实现才进入默认路径；持久格式与公开语义保持
  不变，当前大量优化仍为默认关闭或提案/验证状态。

紧凑表示同样受资源治理：构建、打开与切换阶段的候选表示、必要常驻描述、scratch 与旧新
代际叠加字节都纳入峰值准入；优先按真实成本选择表示，避免全段传统表示与紧凑表示同时
长期驻留。资源不足沿用稳定错误与重试语义，不把压缩失败转化为静默降级。

---

## 9. 生命周期、降级、安全与资源

### 9.1 索引代际与维护

- **构建与发布**：Index 以固定快照执行 shadow build，写入不可变 staging artifact，完成后
  执行 manifest 校验、重开、结构/摘要验证、exact 抽样与 Recall 门禁；持久 provider 必须
  重新 open 验证后的 handle，不能把未验证 build handle 当成 active generation。
- **激活、回滚与回收**：激活是 Catalog 单一事务的 CAS 切换；旧 generation 进入 retired，
  在仍有 reader `Arc` lease、固定快照、备份引用或保留期时不被回收；满足回收条件后由
  artifact store 迁移隔离并延迟清理。回滚同样通过 Catalog 状态机完成，不原地改写不可变
  制品。
- **启动与校验**：打开时重新验证 active generation 的 manifest、结构、摘要与目录集合，
  校验失败进入 quarantine 并排队重建或回退精确路径；`verify` 与 `index scrub` 覆盖活动
  索引制品，`FullArtifact scrub` 可逐页检查全量数据路由而不复制整个文件或图。
- **增量同步与自愈**：提交成功后 `synchronize_indexes_after_commit` 将 Claim/Resource/
  Memory 等变更投影为索引 delta，并按 generation 独立应用；单个 provider 失败只影响自身
  健康与精确回退，不阻止其他索引前进。overlay 超限、维度变化、结构错误或持续写入使
  delta 无法应用时，通道切换到 `degraded_exact`、记录结构化健康状态并排队 shadow
  rebuild；同一逻辑索引最多一个 pending rebuild，更晚失败只推进触发水位。只有权威提交或
  精确回退本身失败才使数据库不可就绪，派生失败不会回滚已成功提交。

### 9.2 降级语义与失败关闭

降级必须显式且可追溯，不能把陈旧候选当成当前结果：

- 查询快照落后于索引 watermark 时，按 provider 一致性能力补扫、等待至 deadline 或回退
  权威扫描；`strict` 查询在无法满足时返回稳定错误或带原因的精确降级，绝不静默返回
  不完整结果。
- 检索中文本/向量/图索引失败时记录 `index fallback` 或 `graph index fallback` 原因并
  使用权威回退；学习稀疏预期通道不可用时按 `strict`/`best_effort` 区分失败与继续。
- `degradation`、`truncated`、`at_candidate_limit`、`approximate` 与重建队列原因进入
  `EvidenceBundle.trace`、查询响应或健康视图；Explain 不暴露被过滤内容、原始向量或
  敏感字段。
- 制品缺失/损坏、catalog 与 artifact 不匹配、overlay 超限、provider 返回非法结果、
  RRF 合同违例与预算耗尽一律 fail closed；回退只能回到同一快照的权威路径，不能猜测或
  跨租户补全。

### 9.3 安全边界、资源与可观测性

- **身份与租户**：租户来自 API 鉴权结果；每个扫描分支强制 `TenantFilter`，关系两侧
  独立过滤，最终投影前再次核对对象归属；SQL 不能切库/切租户/读文件/改会话参数，对象
  策略模式限制数据源、连接与检索绑定，并要求逐批授权与交付复核；缺少绑定审计证据时
  拒绝。
- **查询上下文与策略代际**：`QueryContext` 固定 policy generation，检索返回前再次核对
  策略 epoch；`Explain`/`query_observation`/`query_audit` 只记录算子、估计/实际行数、
  耗时、水位、过滤计数与降级原因，不包含行值、tenant 名、原始查询向量或证据正文。
- **内存与 I/O**：查询结果内存（`query_result_memory`）、线格式内存（`query_wire_memory`）、
  `IndexMemoryRuntime`、分页全文/向量/稀疏查询内存、流式页会话与冻结 generation 句柄
  都从父池派生子池并按 RAII 预留计费；索引构建/打开/应用前的 `peak_bytes`/
  `retained_bytes` 准入与实际 charge 独立核对；图分析、外部构建与 SQL 执行池各有显式
  预算，不以 RSS 估计替代 ownership 合同。
- **预算与 deadline**：每个算子、扫描、join build、图 hop、倒排页、向量重排、分页与
  输出编码共享绝对 deadline；`IndexWorkBudget`、候选数、I/O 字节、扫描行与物化字节都
  是硬约束；超限返回结构化错误或显式降级，不返回未声明的部分结果。
- **可观测性**：健康与查询 trace 暴露逻辑索引、runtime/catalog generation、base/delta
  watermark、artifact 字节、edge/vertex/adjacency/overlay 计数、requested/actual hops、
  visited adjacency、候选数、权威过滤数、实际后端与降级原因；指标避免 tenant/term/
  Resource ID 等高基数标签；图分析与 SQL 另提供受控的解析/扫描统计。
- **提交后同步边界**：派生同步与 Retention 在提交锁释放后的协调仍需遵循 Engine 的
  readiness 与背压语义；派生失败不会回滚成功提交，但可能关闭就绪标志并触发重建队列。

---

## 10. 测试支撑与当前边界

### 10.1 测试与验证支撑

- **契约与故障注入**：`index-testkit` 及各 provider 测试覆盖 descriptor/config 校验、
  build/open/apply 内存合同、制品发布、损坏/截断/尾随数据、crash/restart、
  quarantine/rebuild 与精确回退；ArtifactStore 测试覆盖路径穿越、重复发布、partial
  file、fsync/rename 故障与容量保护。
- **对拍与差分**：Query parser/binder/planner 覆盖关键字、转义、参数、未知字段/关系、
  聚合混用、未来快照与 plan digest 稳定性；执行器以朴素 oracle 对拍 hash/nested-loop、
  关系路径与重复边/环；Claim 图使用独立 `BTreeMap<endpoint, edges>` oracle 对拍 CSR/CSC
  遍历与 delta 更新；向量以精确 FP32 oracle 检查 Recall、删除、过滤与重排；SQL 对拍
  原生候选计划与通用计划，覆盖可见性、双时态、残余谓词、图关系与检索关系。
- **资源与边界**：预算/deadline 测试覆盖候选、扫描、join build、图 frontier/边、
  postings/向量页、结果内存与输出编码；图分析覆盖七类算法、双租户、分页、六文件
  FullArtifact scrub、备份恢复与跨架构门禁；SQL 测试覆盖只读拒绝、对象策略限制、审计
  拒绝与脱敏观测。

### 10.2 当前边界

项目处于 **Production Preview**，以下边界应与已实现能力分开看待：

- **语言与 SQL 范围**：原生查询是受控的只读子集，不是完整 Cypher/GQL；不提供写子句、
  无界路径、动态 label/type、用户函数、子查询或无 group key 的混合聚合。只读 SQL 是
  可选 feature，仅支持单条 `SELECT`、有限等值连接、白名单函数与已授权关系；对象策略
  受控入口、绑定审计证据、部分类型/索引下推与历史版本仍有限制；对象策略模式连接/检索
  绑定受限，超时是协作式的，不能视为完整 SQL 兼容或生产级通用分析引擎认证。
- **默认配置保守**：默认保持 Raw 页、精确向量 oracle 与权威回退；高级持久 BM25/向量/
  分页、学习稀疏、Claim 图与图分析代际需要显式构建与激活，学习稀疏模型默认关闭且需要
  兼容运行时。ANN、量化和图分析结果只提供候选或派生 Node 行，最终可见性、FP32 距离与
  Evidence 始终回到权威状态复核。
- **图分析的开放门禁**：持久软件门禁已覆盖七类算法、双租户、分页、六文件校验与
  lifecycle，但物理 HDD 多编解码性能/尾延迟、大规模冷读、并发读写与后台重建干扰、
  原生 ARM64 完整矩阵、远端跨架构 producer/consumer 互认等仍按验证记录保持开放；
  当前部分 warm/虚拟盘结果不能等同于生产介质认证。
- **紧凑结构尚未全面默认化**：`integer-codec`、u32 常驻偏移、压缩基数树、增广有序树
  与 blocked Bloom 等已服务基础路径，但重启点前缀压缩、分块 Elias-Fano、LOUDS、
  Wavelet Matrix、RLBWT、局部 FOR 等系统性优化仍处于性能分支、实测选型或提案验证阶段；
  它们不改变默认持久格式与公开语义，收益必须由正确性、资源与真实介质证据单独证明。
- **范围外能力**：分布式分片、共识、自动故障转移、跨节点多写集群、通用 SPARQL/Cypher/
  GQL 兼容与通用 SQL 分析引擎不属于当前范围；复制与副本管理是受管显式运维流程。
  性能与可靠性结论必须参考对应门禁与验证记录，不能由单次 warm 或虚拟盘结果外推。

---

*本文聚焦检索与图层的职责、实现机制与当前边界；具体配置项、错误码、门禁与性能证据以源码、
相关设计/验证文档以及 `docs/wiki/ARCHITECTURE_OVERVIEW.md`、`docs/wiki/ENGINE_OVERVIEW.md`
为准。*

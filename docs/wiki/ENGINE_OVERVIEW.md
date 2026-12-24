# CogniviumDB Engine 技术文档

> **简体中文** · [**English**](ENGINE_OVERVIEW.en.md)
>
> 可配合 [架构设计概览](ARCHITECTURE_OVERVIEW.md) 阅读。本文聚焦 `src/engine.rs` 与
> `src/engine/` 子模块，说明 Engine 在整体架构中的职责、代码组织、启动与状态管理、
> 读写路径、索引生命周期、恢复运维与资源安全机制。项目处于 **Production Preview**，
> 部分能力仍在迁移或验证中，详见第 10 节。

---

## 1. Engine 的定位与边界

在 CogniviumDB 的端口—适配器架构中，**Engine 是唯一组合根（composition root）**，
也是嵌入式使用方直接接触的门面（`Database` 与显式加密的 `EncryptedDatabase`）。

Engine 的职责可以概括为：

- **装配与生命周期**：创建并持有 `StorageEngine`（`OnlineStorage` / `LocalStorage`）、
  `Wal`、`LocalArtifactStore`、`ResourceGovernor`、`PageCodecRuntime`、索引运行时、
  Retention 运行时、复制运行时与可选学习稀疏运行时；校验配置与策略，完成打开、恢复、
  就绪判定与退出时的资源收尾。
- **事务协调**：以单提交锁与提交准入门组织验证、幂等重放、状态变更、存储 `prepare`、
  WAL 持久化、存储 `publish`、内存状态发布、索引与 Retention 同步，以及审计/Outbox/
  执行回执的共同提交。
- **领域语义**：维护 Claim / Evidence / Observation 生命周期与冲突、双时态读、
  Agent Memory（TTL、反馈、巩固）、Resource / Artifact 与语义层（Context / Shape /
  Ontology / ProjectionSet），以及删除账本与对象策略等治理状态。
- **查询协调**：把查询请求映射为固定租户/快照的权威访问，选择并执行物理计划、
  索引候选、时态与关系访问、分页/流式结果，输出前完成权限、状态、时间与证据复核；
  并提供受限只读 SQL 的引擎入口。
- **派生与运维**：管理索引 generation 的构建、激活、回滚、回收与自愈重建；
  执行 checkpoint、verify、scrub、backup/restore、恢复包、Retention、复制、
  加密密钥依赖审计与存储重加密。

Engine 刻意不承担的职责包括：

- 不解析 HTTP/gRPC/MCP 协议与传输认证；这些位于 `src/api`、`transport-tls` 等层。
- 不实现具体索引算法、向量量化/距离内核或存储页格式；它们分别由
  `crates/index-*`、`crates/vector-*`、`crates/storage-*` 提供。
- 不实现 Web 编排或 Agent 推理；它只维护知识、记忆、证据与可查询状态。
- 不把派生索引作为事实真相：索引只提供候选，最终可见性与证据复核始终回到权威状态。

---

## 2. 代码结构与模块地图

`src/engine.rs` 定义核心数据结构 `Database`、`DatabaseConfig`、打开入口 `open` /
`open_with_runtime` / `open_encrypted`，以及大量跨模块协作方法与内部类型；
具体功能按职责拆入 `src/engine/` 子模块，避免单文件膨胀。

```mermaid
flowchart TB
  subgraph ENTRY["入口与装配"]
    DB["engine.rs: Database / DatabaseConfig / open"]
    INIT["initialization: 锁 / 根目录 / 格式与元数据发布"]
    VERIFY["verification: 配置与策略校验 / verify / scrub 报告"]
    ENC["encrypted_database: EncryptedDatabase / 加密注册表"]
  end

  subgraph WRITE["写入与领域"]
    KNOW["knowledge: ingest / promote / idempotency / replay"]
    RES["resources: Resource / Artifact / point / range / 写入能力"]
    SEM["semantic: Context / Shape / Ontology / ProjectionSet / export"]
    MEM["memory / memory_ttl / memory_feedback / memory_consolidation"]
    GOV["contradiction / claim_lifecycle / claim_batch_transition / hook_rules / object_policy"]
  end

  subgraph READ["读取与查询"]
    QUERY["query: planning / access / scalar_access / temporal / relationship / secured"]
    PAGE["query::page / query_wire / query_batch / query_audit / query_observation"]
    STATS["statistics / authority_scan / ordered_identity / result_memory"]
    RETR["retrieval / hybrid_claims / indexed_candidates / frozen_claim_index"]
  end

  subgraph INDEX["索引与派生"]
    IDX["indexes: registry / build / activate / rollback / reclaim / maintenance"]
    IDXSUB["indexes::sync / external_source / rebuild_state / learned_sparse / graph_analytics"]
    RUNTIME["index_memory / artifact_store / artifact_debt / artifact_purge / artifact_reclamation"]
  end

  subgraph PERSIST["持久化与运维"]
    STATE["state: Knowledge / Resource / Semantic / Delivery / Catalog"]
    AUTH["authority: Repository / ReadSnapshot / durable points / migration / coverage"]
    PERS["persistence / recovery / backup / recovery_pack / checkpoint"]
    ASYNC["retention_runtime / retention_control / replication / encrypted_* / deletion_ledger"]
  end

  DB --> INIT
  DB --> VERIFY
  DB --> ENC
  DB --> WRITE
  DB --> READ
  DB --> INDEX
  DB --> PERSIST
  KNOW --> STATE
  RES --> STATE
  SEM --> STATE
  QUERY --> STATE
  QUERY --> IDX
  QUERY --> STATS
  WRITE --> AUTH
  PERS --> AUTH
  INDEX --> RUNTIME
  INDEX --> IDXSUB
```

主要子模块分工：

| 模块 | 主要职责 |
|---|---|
| `knowledge`、`knowledge_batch` | 观测摄取与晋升、幂等记录与重放、批量知识事务、证据/Claim 构造与门禁 |
| `resources`、`resource_points`、`resource_catalog_memory` | Resource / Artifact 点查与搜索、身份范围、写能力与目录内存治理 |
| `semantic`、`semantic_page`、`semantic_projection_build`、`ontology_*`、`shape_set_*`、`projection_set_*` | 语义文档、Context、Shape/Ontology、ProjectionSet 注册/激活、导出与分页 |
| `memory`、`memory_ttl`、`memory_feedback`、`memory_consolidation`、`memory_authority` | Agent Memory CRUD/搜索、TTL 回收、反馈裁决、巩固流水线与权威读取 |
| `contradiction`、`claim_lifecycle`、`claim_batch_transition`、`claim_fields` | 矛盾关系与解决、Claim 状态迁移、批量转换、字段投影维护 |
| `query` 及其子目录 | 查询规划、访问路径、时态/标量/关系读取、分页、流式、结果内存、安全查询 |
| `indexes` 及其子目录 | 索引注册表与内置 provider 装配、generation 构建/激活/回滚/回收、增量同步、自愈、外部构建源与学习稀疏 |
| `authority` | WAL 派生的逻辑对象、`AuthorityRepository` / `AuthorityReadSnapshot`、持久点读、覆盖证明与历史迁移 |
| `persistence`、`recovery`、`recovery_pack`、`backup` | 记录批构造与发布、WAL/恢复包协调、恢复证明内存、checkpoint、备份与安装 |
| `operations`、`verification`、`metrics` 相关 | 查询辅助接口、`verify`、`checkpoint`、`checkpoint_range`、运行指标与健康快照 |
| `admission`、`resource_governor` 交互 | 提交准入与争用统计、资源预算和 I/O 上下文注入 |
| `hook_rules`、`hook_trust`、`object_policy`、`object_labels` | 数据库 Hook 规则与信任根、对象级策略与标签、控制查询绑定 |
| `retention_runtime`、`retention_control`、`retention_projection`、`retention_catalog` | Retention 运行态、构建/追平/激活/回滚/清理与权威投影 |
| `replication`、`encrypted_replication` | 只读副本/受管副本、源状态、包导出、镜像安装与保留策略 |
| `encrypted_database`、`encrypted_index_commit`、`encrypted_memory`、`encrypted_resource_write`、`encrypted_semantic` | 显式加密数据库的公开操作面、加密提交回执与索引/记忆/资源/语义写入 |
| `deletion_ledger`、`artifact_debt`、`artifact_purge`、`artifact_reclamation`、`index_reencryption`、`storage_reencryption` | 删除义务与清扫、制品债务/清理/回收、索引与存储重加密 |
| `statistics`、`wire_json`、`query_wire` | 统计目录、结构化 JSON 装配与查询响应线格式编码 |

---

## 3. 配置、启动与就绪

`Database::open(config)` 委托 `open_with_runtime(config, runtime)`，后者接受可注入的
`DatabaseRuntime`（设备身份解析与 I/O 目标目录）；`open_encrypted` 返回独立的
`EncryptedDatabase` 所有者边界，不扩大明文 `Database` 的操作面。

启动与就绪的主流程如下：

```mermaid
flowchart TB
  A["Database::open / open_with_runtime"] --> B["校验配置、打开策略、Hook 信任快照"]
  B --> C["解析设备身份，建立 ResourceGovernor 与目录 I/O 目标"]
  C --> D["获取数据库锁与根目录租约（独占写 / 只读副本）"]
  D --> E["打开 WAL / Storage / Manifest，校验恢复链与覆盖证明"]
  E --> F["重建 State（WAL tail + checkpoint + 恢复包）"]
  F --> G["按需执行投影迁移（external-sort，epoch-2 coverage）"]
  G --> H["装配索引注册表与持久 generation，缺失/失败回退精确路径并排队重建"]
  H --> I["打开 Retention / Replication / 加密与可选学习稀疏运行时"]
  I --> J["就绪判定：readiness 与指标可用"]
```

要点：

- **配置与策略先验证**：`verification::validate_config` 与打开策略校验在产生目录副作用前执行；
  加密配置若处于待定打开状态会被拒绝。
- **访问模式**：`DatabaseAccessMode` 区分可写所有者与只读副本地打开；只读模式要求既有副本目录，
  写入入口统一返回只读冲突。
- **锁与根租约**：`initialization` 管理独占文件锁、根目录租约与根 FORMAT 元数据发布，
  确保同一数据目录不被多写者并发打开。
- **恢复与证明**：恢复先校验 WAL manifest/segment 链、checkpoint 与恢复包锚点，
  恢复证明内存由父级账本治理；业务 `State` 与解码对象属于独立所有权域。
- **索引启动**：持久 generation 通过 artifact store 打开并校验；缺失、损坏或未就绪时
  按 provider 能力切换精确/权威回退，写入重建队列，而不是把派生失败当作事实损坏。
- **就绪标志**：当索引同步或 Retention 同步失败等派生问题发生时，就绪状态可被置为 false，
  新写与受控读入口据此拒绝或降级。

---

## 4. 状态组织与磁盘权威

### 4.1 领域拆分的引擎状态

`Database` 持有 `RwLock<State>`。`state/` 将其按一致性与生命周期拆为独立数据所有权模块：

- `knowledge`：Claim、Observation、Evidence、幂等与历史上下文；
- `resource`：Resource / Artifact / Memory 当前视图与目录；
- `semantic`：语义 Context / Shape / Ontology / ProjectionSet 与投影行；
- `delivery`：Outbox、审计、执行回执等投递状态；
- `catalog`：索引目录、Retention 目录、Hook 与统计目录；
- 以及 `evidence_directory`、`observation_directory`、`history_memory` 等有界目录。

提交路径通过 `RwLock` 写锁应用状态；查询在固定 `commit_seq` / `snapshot_seq` 下读取，
不会观察到半提交状态。快照只读并不会长期阻塞写者。

### 4.2 Authority 端口与磁盘权威

`authority/` 定义 Engine 面向持久化权威的对象安全视图：

- `AuthorityRepository` 与 `AuthorityReadSnapshot` 暴露带 tenant、snapshot、范围、行/字节预算与
  deadline 的窄接口；不向调用方泄漏文件、页、容器或 codec 布局。
- 点读、批量读、历史扫描与类型化读取由本地 adapter 在固定快照 capability 上完成，
  逐行核对物理提交号、类型、schema、闭包与 payload 身份；存储落后或损坏不得回退到内存猜测。
- 新知识写入在 WAL durable 前，基于与 storage head 一致的权威快照校验前任，
  并把 `DurableRecord`、Observation、Evidence/Claim 与闭包作为同一存储 prepare batch 发布。
- 覆盖证明以按 head 隔离的固定二进制行记录 domain digest 与增量链；恢复时独立重算并比对，
  校验失败按损坏处理而不是静默忽略。
- 历史迁移在启动流程中通过受治理的 external-sort 与临时 workspace 完成：
  event 阶段重建身份历史，physical 阶段按物理键增补历史并发布 coverage 与对象。

当前 `state/` 中的兼容内存视图仍承担部分查询与恢复职责；Authority 端口已覆盖 Resource/Claim
等域的在线原子投影与点读/历史读取，其余域（Memory、语义文档、审计、Outbox、部分控制目录等）
仍在持续迁移。该边界是超内存生产部署的关键前提，详见第 10 节。

---

## 5. 写路径与单提交器

所有变更类操作（知识摄取/晋升、Resource 写入、Memory、语义注册、索引生命周期、
冲突/治理、批量迁移、Retention 控制等）遵循统一的单提交器模型：

```mermaid
sequenceDiagram
  participant C as 调用方（API / 嵌入式 / SQL 管理）
  participant E as Engine
  participant A as Authority ReadSnapshot
  participant S as StorageEngine
  participant W as WAL
  participant I as IndexSync / RetentionSync
  participant M as State (RwLock)

  C->>E: 请求（已通过鉴权与租户上下文）
  E->>E: 校验输入、策略、幂等键 (tenant, key)
  E->>E: 获取提交锁与提交准入（CommitActivity）
  E->>A: 捕获与 storage head 一致的快照校验前任
  E->>S: prepare(MutationBatch) 预留 delta 与所有权
  E->>W: 追加事务帧并 sync
  W-->>E: durable receipt / commit_seq
  E->>S: publish(PreparedWrite, receipt)
  E->>M: 取得写锁，apply_record 发布状态与幂等结果
  E->>I: 同步派生索引与 Retention；失败转精确回退/重建队列
  E-->>C: 结果（成功或结构化失败）
```

关键机制：

- **提交准入**：`admission` 提供有界等待、超时的提交锁入口与独立统计（`CommitActivity` /
  `CommitWait`），分别记录 bounded writes、blocking commit 与一致读栅栏的等待时间、
  最长等待、超时与拒绝数；无争用路径不读取时钟，维护与控制入口可使用非排队 try-lock
  并返回带重试语义的背压错误。
- **幂等与重放**：幂等键作用域为 `(tenant, key)`；提交锁内先查重放结果，命中后返回原始响应，
  不产生新提交。重放检查与状态应用使用同一份持久化记录语义。
- **预分配与所有权**：候选变更与资源预留（内存、存储 delta）在 WAL durable 前完成并绑定
  `PreparedWrite`；`prepare_storage_record` 生成持久记录与存储变更，`append_wal_record`
  持久化后 `publish_prepared_record` 消费同一凭证，避免二次准入与状态不一致。
- **内存状态发布**：`apply_record` 在写锁下更新领域状态、幂等入口、Outbox、审计与回执；
  `knowledge::ingest` 等路径在发布后读取持久化响应并核对存在性，缺失视为损坏。
- **派生同步**：`synchronize_indexes_after_commit` 将同一次提交投影为 Claim / Resource /
  Memory 等索引 delta，并驱动各 generation 独立应用；单个 provider 失败只影响自身健康与
  精确回退，不阻止其他索引前进。Retention 同步在状态锁释放后执行，失败会关闭就绪标志。
- **决策与拒绝**：未通过字段/置信度/证据定位/向量/策略/Hook 门禁的请求返回 rejected 或
  review 响应，不进入 verified view；失败不会产生部分可见状态。
- **显式加密路径**：`EncryptedDatabase` 对资源写、知识提交、索引、记忆与语义操作提供独立
  加密提交回执与所有权链；明文 `Database` 不暴露这些 widened 操作面。

---

## 6. 读路径与查询协调

`Database::query` / `query_with_receipt` 是原生查询入口，`retrieve` 提供证据包检索，
`verify_answer` 对答案做证据约束复核；启用 `sql` feature 时还提供 `query_sql`。
查询结果可包装为带失败回执的 `QueryFailure`，并产生不泄漏被过滤内容的 `PlanTrace`。

```mermaid
flowchart LR
  Q["请求: tenant / snapshot / valid_time / deadline / 预算"] --> VAL["请求校验与查询观测"]
  VAL --> PLAN["planning: 绑定字段/参数/标签 -> 统计与成本规划"]
  PLAN --> ACCESS["访问路径选择"]
  ACCESS --> IDX["索引候选（精确/范围/前缀/时态/关系端点）"]
  ACCESS --> SCAN["权威存储已知路径"]
  ACCESS --> SEC["安全查询 / 对象策略上下文"]
  IDX --> CHECK["权威复核: tenant / 状态 / 双时态 / 删除 / TTL / 证据 / 全部谓词"]
  SCAN --> CHECK
  SEC --> CHECK
  CHECK --> EXEC["执行 / 聚合 / 关系展开 / 分页"]
  EXEC --> WIRE["result_memory 计费 + wire_json / query_wire 编码"]
  WIRE --> OUT["QueryResponse / Page / 流式批次 / SQL Response"]
```

模块职责与设计要点：

- **规划与访问路径**：`query/planning.rs` 将请求准备为绑定后的查询与物理计划；
  `access.rs`、`scalar_access.rs`、`temporal.rs`、`relationship_access.rs`、`evidence.rs`、
  `ordered_identity.rs`、`authority_scan.rs` 分别处理标量/范围/前缀/时态、关系端点 seek、
  证据关联与有序身份目录等访问方式。
- **固定快照与权威复核**：所有候选都必须回到固定 `snapshot_seq` 的权威状态重新验证租户、
  Claim 状态、有效/系统时间、tombstone、删除证明、TTL 与所有谓词；索引候选或已授权的一侧
  不等于另一侧的授权证明。陈旧水位、损坏或超预算的索引分支整体回退权威扫描，
  不会返回未经复核的部分结果。
- **预算、截止时间与降级**：每个算子、扫描、连接构建、分页与线编码共享绝对 deadline 与
  scan/join/result memory 预算；预算耗尽返回明确错误或带原因的降级信息，
  不把前几页当作全量结果。
- **确定性与解释**：稳定排序、确定性 tie-break、计划/策略/generation 摘要进入执行轨迹；
  `EXPLAIN` 不访问数据，`EXPLAIN ANALYZE` 返回脱敏后的实际算子统计与水位。
- **分页与流式**：`query::page` 及其 `streaming` 子模块支持物化与流式页会话、
  目录根与游标状态管理，以及面向 HTTP/gRPC 的流式分批输出；`query_batch` 提供批量查询入口。
- **安全上下文**：`query::secured` 与对象策略控制下执行受限查询，逐对象校验身份、
  策略代际与交付复核；对象策略模式限制部分跨域关系与 SQL 绑定能力。
- **受限只读 SQL**：启用 `sql` feature 时，Engine 通过 `cognivium-sql-datafusion` 在已授权的
  Arrow 快照表、图边和检索结果上执行单条只读 `SELECT`，受宿主每语句输入/内存/输出/行数/
  连接数/超时限额约束，并保留谓词、租户、双时态与策略复核；默认构建不加载 SQL 引擎。
- **检索与答案验证**：`retrieval` / `hybrid_claims` / `indexed_candidates` 协调文本、向量、
  稀疏与图邻近等多路候选，在统一预算下融合并返回结构化证据包；`operations::verify_answer`
  检查证据缺失、冲突与降级。

---

## 7. 索引生命周期、派生同步与自愈

Engine 持有 `index_registry` 与一组当前活动的 `MutableIndex` 句柄，以及可选的
分页全文/向量、学习稀疏、图分析与结构化 Hybrid 句柄。

- **注册与内置 provider**：启动时按配置装配 BM25/分页 BM25、向量精确/ANN/分页量化、
  学习稀疏、图/图分析与标量/时态等 provider；注册表只负责能力与身份分派，
  具体布局、量化与距离内核仍由独立 crate 提供。
- **generation 状态机**：`index-catalog` 记录 building / ready / active / retired / failed；
  Engine 的 `build_index_generation`、`activate_index_generation`、`rollback_index_generation`、
  `reclaim_index_generations` 与 `index_generations` / `index_health` / `run_index_maintenance`
  负责持久构建、CAS 激活、回滚、回收与健康视图。激活前需通过 reopen、强摘要/语义校验、
  scrub 与召回门槛，失败代际不可见。
- **可持续增量与外部构建**：`indexes::sync` 把提交投影为各索引 delta 并逐 generation 应用；
  `external_source` / `authority_external_source` 支持超内存的外部构建源、受治理 workspace 与
  多遍归并；构建与打开前的内存峰值由 `index-runtime` 与 `IndexMemoryRuntime` 准入。
- **自愈与降级**：提交成功后若某索引因 overlay 上限、维度变化或结构错误无法应用 delta，
  Engine 将失败 channel 切换为精确回退（`degraded_exact`），记录结构化健康状态并排队
  shadow rebuild；同一逻辑索引最多一个 pending rebuild，更晚失败只推进触发水位。
  只有权威提交或精确回退本身失败才使数据库不可就绪，派生失败不会回滚已成功的提交。
- **制品生命周期**：`artifact_store` 管理不可变 generation 的 staging、manifest 发布与校验；
  `artifact_debt` / `artifact_purge` / `artifact_reclamation` 与 `deletion_ledger` 协调未引用
  制品的债务记录、延迟回收与删除义务；`index_reencryption` 处理加密索引重加密提交。
- **统计协同**：`statistics` 目录与 `query/planning` 共享水位与提交序列；统计只影响成本估算，
  不能替代任何权威过滤；历史或不一致水位回退到安全扫描。

---

## 8. 恢复、备份与持久化运维

- **Checkpoint 与 Verify**：`operations::checkpoint` / `checkpoint_range` 协调存储与 WAL 锚点，
  触发在线合并或范围检查点；`operations::verify` 返回 `VerificationReport` 与索引 scrub 验证，
  覆盖 WAL、恢复记录、存储与活动索引制品。
- **恢复与恢复包**：`recovery` 校验 WAL 链、checkpoint 与恢复包锚点，管理恢复证明内存与
  增量记录访问；`recovery_pack` 与 `recovery-pack-local` 协作实现流式两遍协调、容量账本与
  临时命名空间清理，恢复失败不会留下可见部分状态。
- **备份与安装**：`backup::backup` 以快照协调方式生成 `BackupManifest`，文件发布由
  `backup-local` 完成；`install_backup` 支持按模式安装备份，并由 `verification` 提供
  verify-backup 的只读核对能力。
- **Retention**：`retention_runtime`、`retention_control`、`retention_projection` 与
  `retention_catalog` 管理 retention generation 的登记、构建、追平、激活、回滚、scrub 与
  回收；运行态只持有已验证 handle 与重建 delta，持久生命周期真值保留在 catalog。
- **复制与只读副本**：`replication` 与 `replication-local` / `replication-http` /
  `replication-mirror` / `encrypted_replication` 协作，支持源启用、包导出与分页读取、
  副本注册与确认、受管副本安装/刷新/修复/scrub 以及保留状态查询；`DatabaseAccessMode`
  支持以只读副本身份打开数据目录。
- **显式加密数据库**：`EncryptedDatabase` 统一封装 KMS 信封加密、加密存储/索引/语义/记忆/
  复制与备份安装；`encryption_profile`、`storage_reencryption`、`index_reencryption` 与
  `key_dependency_audit` 提供历史密钥依赖审计、存储与索引重加密，以及跨 owner 的只读密钥
  依赖快照；`encrypted_database_registry` 管理静态多库注册与资源声明。
- **删除与回收**：`deletion_ledger` 记录删除义务、hold/释放、按序选择到期项并执行清扫；
  `artifact_*` 配合回收物理制品；相关操作受提交准入与设备容量账本约束。
- **只读与维护模式**：`operation_readonly`、`read_only_tests` 与访问模式门禁保证只读副本
  不执行写入、重加密或破坏性维护；后台维护通过统一的 `run_index_maintenance`、
  `run_background_maintenance`（加密库）等入口在调度器下按预算运行。

---

## 9. 资源治理、安全与可观测性

- **内存与 I/O 治理**：`Database` 持有进程级 `ResourceGovernor`、`PageCodecRuntime` 与
  `DatabaseRuntime` 注入的设备 I/O 上下文；查询结果内存（`query_result_memory`）、
  线格式内存（`query_wire_memory`）、索引内存运行时、分页向量/全文查询内存、
  Retention 读取与巩固内存等均从父池派生子池，并在准入后以 RAII 预留计费。
- **页面 codec 与设备调度**：列式页 codec 会话与恢复包/外排/存储发布共用受治理会话；
  所有持久化读写携带 workload/class 与绝对 deadline，经设备 I/O 调度器准入。
- **提交安全边界**：鉴权、租户与角色由 API 层建立后传入；Engine 内部仍校验租户隔离、
  对象策略、Hook 规则、数据库锁与就绪状态；对象级策略通过 `object_policy` /
  `ActiveObjectSecurityLease` 在查询与写入时强制消费。
- **Hook 与审批**：`hook_rules` / `hook_trust` 维护 Hook 目录、规则 IR 与信任快照，
  写入前验证并产生提交回执；Hook 公钥配置在打开时固定，不热重载；管理变更具有容量与
  代际约束。
- **审计与可观测**：`query_audit`、`query_observation`、`delivery_log`、`outbox_page` 与
  `metrics` 提供查询审计意图、脱敏观测、投递日志、Outbox 分页与低基数指标；
  `write_activity` / `metrics` 对外暴露提交活动、恢复统计、索引健康与资源快照。
- **错误模型**：统一使用稳定错误码与结构化错误（如 `Backpressure`、`RecoveryRequired`、
  `Conflict`、`DeadlineExceeded`、只读冲突等），区分可重试、需恢复、并发冲突与输入错误，
  不向调用方泄漏敏感对象内容。

---

## 10. 测试支撑与当前边界

Engine 内部提供可复用的测试与故障注入设施：

- `commit_test_hooks` 与 `#[cfg(feature = "fault-injection")]` 下的 `hook_commit_faults`、
  `hook_trust_faults` 等控制器，可在存储 prepared、WAL 发布、Hook 提交、密钥依赖审计等
  边界注入错误、panic 或独立进程退出，用于恢复与幂等验证。
- `test_*` 辅助模块与 `tests` 子目录覆盖时钟、临时目录、原生准入/阶段/等待、故障注入探针，
  配套大量测试断言提交序列、资源守恒、恢复一致性与自有错误语义。

当前仍开放或处于迁移中的边界（与整体 Production Preview 状态一致）：

- **磁盘权威迁移**：`state/` 仍保留兼容内存视图；Resource/Claim 等域已接入
  `AuthorityRepository` / 权威投影与历史迁移，但 Memory、语义文档/派生行、审计、Outbox、
  控制 Catalog 与部分查询复核/TTL/索引构建/verify 仍需继续脱离全历史 Engine 集合，
  才能支撑完整的超内存部署。
- **内存准入与持久化覆盖**：部分临时转换数组、编译后的 generation 常驻与 allocator/RSS
  仍不完全处于父池账本内；记录 codec 的解码前峰值计划仍在补齐。
- **恢复与性能门禁**：物理 HDD 的 30 样本性能/尾延迟认证、原生 ARM64 完整矩阵、长稳与
  真实断电/ENOSPC/硬件故障矩阵、加密复制/Retention 全生命周期与独立安全审计仍开放；
  当前大量功能验证使用持久虚拟盘，不能等同于生产介质认证。
- **能力状态**：只读 SQL 为可选 feature 并对对象策略与审计入口有限制；简洁数据结构优化
  与部分性能分支尚在验证，不改变默认持久格式与语义；分布式分片、共识与自动故障转移
  不属于当前 Engine 范围。

---

*本文聚焦 Engine 的职责与实现机制；具体配置项、错误码与门禁状态以源码、相关设计/验证文档及
`docs/wiki/ARCHITECTURE_OVERVIEW.md` 为准。*

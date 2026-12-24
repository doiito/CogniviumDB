# CogniviumDB 语义与治理层技术文档

> **简体中文** · [**English**](SEMANTIC_GOVERNANCE_OVERVIEW.en.md)
>
> 可配合 [架构设计概览](ARCHITECTURE_OVERVIEW.md)、[Engine 技术文档](ENGINE_OVERVIEW.md) 与
> [检索与图层技术文档](RETRIEVAL_LAYER_OVERVIEW.md) 阅读。本文聚焦知识模型与 Claim 生命周期
> （`src/model.rs`、`src/engine/knowledge.rs`、`src/engine/claim_lifecycle.rs`）、Agent Memory
> （`crates/resource-api`、`src/engine/memory*.rs`）、语义层（`crates/semantic`、
> `src/engine/semantic*.rs` 及 schema catalog）、身份与策略（`src/api/authorization.rs`、
> `crates/policy`、`crates/policy-floor`、`crates/auth-token`、`crates/transport-tls`）、
> Hook 与信任（`crates/hook-ir`、`src/engine/hook_rules.rs`、`hook_trust.rs`）、删除与留存
> （`crates/deletion-api`、`src/engine/deletion_ledger/`、`crates/retention-*`）以及审计与
> Outbox（`src/engine/query_audit.rs`、`crates/audit-archive*`）。项目处于 **Production
> Preview**，已实现能力与开放门禁见第 10 节。

---

## 1. 语义与治理层的定位与边界

### 1.1 在架构中的位置

在 CogniviumDB 中，语义与治理层位于接入层（HTTP/JSON、gRPC、SDK、C ABI、MCP）与存储内核之间，
与检索和图层并列。它回答的不是“如何更快地召回候选”，而是更基础的一组问题：

- 一条知识从哪段原始材料、哪个字节区间或时间码得来？
- 它何时在业务时间上有效，何时被系统记录，何时被替代或过期？
- Agent 的四类记忆如何区分来源、时效、反馈与巩固？
- 外部 JSON-LD 文档如何变成确定、可验证、可版本化的 canonical truth？
- 谁在什么租户、什么工作区、什么目的下可以读取或修改哪个对象与字段？
- 删除、法定保留、留存、Hook 路由与审计能否在同一次提交中留下可恢复的证据？

这一层把知识、记忆、语义模式、身份策略和治理动作收敛到统一的提交与恢复语义下：领域对象带有
租户、版本、时间与证明；变更经过鉴权、策略与 Hook 决策；提交时同时写入审计与 Outbox；恢复时
重新验证持久证明，而不是信任进程内状态。

### 1.2 主要职责

- **证据优先的知识模型**：以 `Observation` 接收带来源的观察，以 `Evidence` 保留可定位证据，
  以 `Claim` 表达可验证结论；支持双时态可见性、冲突关系与显式生命周期转换。
- **Agent Memory**：维护 Working、Episodic、Procedural、Reflective 四类记忆，区分来源摘要与
  来源引用，支持 TTL、反馈、反馈裁决与显式巩固。
- **受限语义层**：在本地、无网络、无脚本的安全 profile 内编译 Context、Shape、Ontology 与
  Projection，按租户隔离并保留 generation 与证明。
- **身份与授权**：从已认证主体映射租户与能力，提供可替换的 `AuthorizationProvider`、有界策略
  内核、短期能力校验、mTLS/SPIFFE 会话身份、独立策略下限与对象安全锚。
- **治理与审计**：通过签名 Hook IR 与信任链控制写前/查询/事件阶段，通过删除账本、法定保留、
  留存与证明提供方管理清理，通过同事务审计、Outbox、Query 审计页与归档保留可追溯记录。

### 1.3 明确边界

- **不是完整标准实现**：语义层实现的是有界安全 profile，并非完整 JSON-LD 1.1、Shape Core、
  SPARQL 或通用 RDF dataset canonicalization。远程 Context、脚本、blank node 等保持拒绝或
  开放状态；Ontology 派生数据不静默混入 canonical truth。
- **不是完整策略认证**：策略内核、策略下限、对象安全锚与部分入口的强制接入已经实现，但完整
  全入口 ABAC、可信标签写路径与标签撤销、独立 schema-admin/RBAC 仍是开放门禁。验证记录中的
  局部通过不等于全产品安全认证。
- **不是外部合规系统**：删除外部工单、监管签章、WORM 存储、KMS/HSM 与真实云桶验收不在本地
  数据库可证明边界内；S3 Object Lock 交付是部署合同，本地暂存也明确不是 WORM。
- **不是无边界信任**：策略下限依赖可信 host/operator 独立刷新，不能防御 operator/root 同时
  回滚数据库与外部策略源；Hook 规则与信任转换以签名和持久代际为边界，不替代外部身份系统。
- **不替代检索与存储**：本层定义权威对象、模式与治理约束；索引构建、查询规划、快照读取与
  存储回收由检索图层和存储内核完成，最终读取仍需回到权威状态复核。

### 1.4 设计取向

- **证据与证明优先**：结论、派生、投影、授权与删除都以可回读的证明或回执绑定，不只依赖内存
  中的布尔结果。
- **租户隔离与默认拒绝**：租户来自已认证主体；跨租户对象按不可见处理；策略、语义 catalog、
  记忆与删除账本均以租户为边界。
- **不可变与代际化**：Context、Shape、Ontology、Projection、策略与信任链使用内容寻址、只增
  不改或带 CAS 的 generation，激活和回滚是显式事务。
- **失败关闭**：畸形输入、未知字段、预算耗尽、摘要不一致、策略下限过期、Hook 规则过期或签名
  不符均返回稳定错误，不猜测、不静默降级、不产生部分发布。
- **有界执行**：解析深度、节点数、schema 大小、规则数、闭包与投影行数、截止时间、内存与 I/O
  预算都有显式上限，并在提交或输出前检查。

---

## 2. 代码结构与模块地图

语义与治理层横跨 foundation crate 与 Engine 组合根。`crates/semantic`、`crates/policy`、
`crates/hook-ir`、`crates/auth-token`、`crates/transport-tls` 等保持相对独立，不反向依赖具体
存储或 HTTP 实现；Engine（`src/engine/`）持有事务状态、租户 catalog、active generation、
持久证明与提交协调；API（`src/api/`）负责认证提取、动作映射与错误 envelope。

```mermaid
flowchart TB
  subgraph ACCESS["接入、身份与传输"]
    AUTHAPI["src/api/authorization.rs: Action / AuthorizationProvider / 双主体审批"]
    TOKEN["crates/auth-token: VerifiedCapability / TrustSnapshot"]
    TLS["crates/transport-tls: TLS 1.3 / SPIFFE / ReloadableTls"]
    CRED["crates/credentials"]
  end

  subgraph DOMAIN["知识与 Agent Memory"]
    MODEL["src/model.rs: Observation / Evidence / Claim / Contradiction / AuditEvent / OutboxEvent"]
    KNOW["src/engine/knowledge.rs / knowledge/ / claim_lifecycle.rs / claim_batch_transition.rs"]
    OBSQ["src/engine/observation_quarantine/"]
    CONTRA["src/engine/contradiction/"]
    MEMAPI["crates/resource-api: Memory* DTO / MemoryWriteRequest"]
    MEMENG["src/engine/memory.rs / memory_ttl.rs / memory_feedback*.rs / memory_consolidation*.rs"]
  end

  subgraph SEMANTIC["语义层"]
    SEMK["crates/semantic: Context / Shape / Ontology / Projection / export"]
    SEMENG["src/engine/semantic*.rs / shape_set_* / ontology_* / projection_set_* / semantic_projection_build.rs"]
  end

  subgraph GOVERN["治理、策略与留存"]
    POLICY["crates/policy: PolicySnapshot / ObjectGrant / EvaluationBudget"]
    FLOOR["crates/policy-floor: PolicyFloorProvider / PrivateFilePolicyFloors"]
    SEC["src/engine/object_policy/ + object_labels/"]
    HOOK["crates/hook-ir + src/engine/hook_rules.rs / hook_trust.rs"]
    DEL["crates/deletion-api + src/engine/deletion_ledger/ + deletion_ledger.rs"]
    RET["crates/retention-* + src/engine/retention_* / artifact_retention*"]
    AUDIT["src/engine/query_audit.rs / delivery_log/ / outbox_page.rs + crates/audit-archive*"]
  end

  AUTHAPI --> TOKEN
  AUTHAPI --> TLS
  AUTHAPI --> POLICY
  AUTHAPI --> SEC
  TOKEN --> CRED
  POLICY --> SEC
  FLOOR --> SEC
  HOOK --> KNOW
  HOOK --> MEMENG
  HOOK --> SEMENG
  HOOK --> DEL
  MODEL --> KNOW
  OBSQ --> MODEL
  CONTRA --> MODEL
  MEMAPI --> MEMENG
  MEMENG --> MODEL
  SEMK --> SEMENG
  SEMENG --> MODEL
  DEL --> MODEL
  RET --> DEL
  AUDIT --> MODEL
```

主要模块分工：

| 模块 | 主要职责 |
|---|---|
| `src/model.rs` | 定义 `Observation`、`Evidence`、`Claim`、`ContradictionRelation`、`AuditEvent`、`OutboxEvent`、`TransactionRecord`、`ManagementRecord` 及记忆/删除/语义相关 DTO |
| `src/engine/knowledge.rs`、`knowledge/` | 观察摄取、校验与提升、Claim 查询与转换入口、证据与权威状态协调 |
| `src/engine/claim_lifecycle.rs`、`claim_batch_transition.rs` | Claim 状态转换矩阵、替代校验、带 `expected_system_from` 的批量转换与持久应用 |
| `src/engine/observation_quarantine/` | 隔离观察的 TTL 配置、状态形状校验、到期转换、分页选择与有界回收 |
| `src/engine/contradiction/` | 冲突关系打开/解决、证据极性、Claim 转换计划、持久 envelope 校验与分页查询 |
| `crates/resource-api`、`src/engine/memory*.rs` | Agent Memory DTO 与校验、版本/删除/TTL、反馈与裁决、显式巩固及证明 |
| `crates/semantic` | 安全 JSON-LD 处理、canonical JSON、Shape 编译与验证、Ontology 闭包、Projection 规则与导出内核 |
| `src/engine/semantic*.rs`、`shape_set_*`、`ontology_*`、`projection_set_*` | 租户 catalog 注册、代际状态机、CAS 激活、语义文档事务、shadow build 与历史读取 |
| `crates/policy` | 不可变租户本地策略快照、规则匹配、字段/整对象/关系授权、评估预算与稳定摘要 |
| `crates/policy-floor` | 数据库备份生命周期之外的独立策略下限来源、私有文件/目录提供方、代际与新鲜度校验 |
| `src/engine/object_policy/` | 对象策略发布与激活、安全锚 bootstrap/activate、安全状态 head、策略租约、继承切换与历史维护 |
| `src/api/authorization.rs` | 30 项 `Action`、`AuthorizationProvider`、`AuthorizedPrincipal`、请求上下文头、双主体审批与拒绝映射 |
| `crates/auth-token` | JWT/JWS 能力校验、issuer/audience/时间/约束校验与 `TrustSnapshot` |
| `crates/transport-tls` | 有界 TLS 1.3 材料、SPIFFE 工作负载身份、会话代际、热重载快照、撤销与准入策略 |
| `crates/hook-ir`、`src/engine/hook_rules.rs`、`hook_trust.rs` | 签名、有界、确定性的 Hook IR；五阶段规则校验、信任快照、信任转换与审计/Outbox 路由 |
| `crates/deletion-api`、`src/engine/deletion_ledger/`、`deletion_ledger.rs` | 删除意图、目标摘要、修订、法定保留、域证明、调度、重试与有界清理 |
| `crates/retention-*`、`src/engine/retention_*`、`artifact_retention*` | 制品留存期限/类别、留存 catalog 与代际、投影、回收与控制面接口 |
| `src/engine/query_audit.rs`、`delivery_log/`、`outbox_page.rs`、`crates/audit-archive*` | Query 审计页回放与历史分页、Outbox 分页/投递记录、本地归档暂存与 S3 Object Lock 交付 |

---

## 3. 知识模型：Claim、Evidence、Observation、双时态与冲突

### 3.1 观察、证据与结论

知识入口以 `Observation` 记录一次带来源的观察。`ObservationInput` 包含：

- `subject`、`predicate`、`object`（`TypedValue`）；
- 业务有效时间 `valid_from` / `valid_to`；
- `confidence`，以及可选的 `text`、`embedding`、`context_hash` 与 `attributes`；
- 一个 `EvidenceInput`：`artifact_uri`、`content_hash`、`locator`、可选 `artifact_id` 与 `trust`。

持久化的 `Observation` 绑定租户、幂等键、状态、校验违反项、创建时间、`commit_seq`、可选的
`artifact_ref`（精确到 artifact 版本与 `system_from`）以及隔离信息。`Evidence` 保存可定位的
来源证据与版本，`Claim` 通过 `evidence_ids` 关联一个或多个证据，并保留 `observation_id`、
置信度、文本/向量与水合属性。

`ObservationStatus` 区分 `Committed`、`ReviewRequired`、`Rejected` 与 `Expired`。隔离策略由
`ObservationQuarantineConfig` 控制：默认对 `ReviewRequired` 保留 30 天、对 `Rejected` 保留
7 天，TTL 允许为 1 秒到 10 年或显式禁用。隔离记录包含 `retention_class`、`expires_at` 与
`policy_version`；状态与隔离形状不一致、期限非法或策略版本不符会在读取/恢复时判定为损坏。
到期由 `observation_quarantine` 的 reaper 以幂等批次推进，批次选择、读取工作、deadline 与
内存均受预算约束，不因整库扫描阻塞主路径。

### 3.2 Claim 的双时态可见性

`Claim` 同时携带两套时间轴：

- **业务有效时间**：`valid_from` / `valid_to`；
- **系统记录时间**：`system_from` / `system_to`（与单调提交序号对应）。

`Claim::visible_at(snapshot, valid_time)` 只有在系统时间区间包含 `snapshot`、业务时间区间包含
`valid_time`，且状态为 `Verified` 或 `Contested` 时才返回可见。这样，历史查询可以固定在某个
提交快照和某个业务时点，既能回看“当时知道什么”，也能区分“当时事实上何时成立”。替代或
版本关闭通过写入 `system_to` 形成新的历史版本，而不是原地覆盖旧记录。

### 3.3 冲突关系与证据极性

`ContradictionRelation` 表示两个 Claim 之间的冲突关系，包含左/右 Claim、状态（`Open` /
`Resolved`）、`ContradictionEvidenceLink` 列表（每条绑定 `claim_id`、`evidence_id` 与
`Support` / `Refute` 极性）、原因码/原因、创建与打开提交序号以及系统时间区间。关系解决时
记录 `ContradictionResolution`：

- 解决类型：`DominantClaim`、`ContextDependent` 或 `FalsePositive`；
- 解决者：`Reviewer` 或 `Policy`，带 id 与可选版本；
- 原因码、原因、主导 Claim（适用时）及解决提交序号。

冲突的打开与解决不是单表更新：`contradiction/transaction.rs` 校验关系形状、两个端点 Claim 的
租户与版本、证据链接、关系前任版本以及显式 Claim 转换计划，并在同一持久管理记录中写入关系、
Claim 转换、`AuditEvent` 与 `OutboxEvent`。持久 envelope 会重新核对记录 ID、租户、提交序号、
审计对象列表、事件类型与格式版本，恢复时按同一规则重放。查询侧通过固定快照的分页接口读取
关系，受最大行数、物化字节与 deadline 约束，并返回存储读取回执。

---

## 4. Claim 生命周期与替代约束

### 4.1 状态与允许转换

`ClaimStatus` 共有六种状态：`Proposed`、`Verified`、`Contested`、`Rejected`、`Superseded`、
`Expired`。`claim_lifecycle.rs` 明确实现以下十条允许边：

| 起始状态 | 允许到达状态 |
|---|---|
| `Proposed` | `Verified`、`Rejected` |
| `Verified` | `Contested`、`Rejected`、`Superseded`、`Expired` |
| `Contested` | `Verified`、`Rejected`、`Superseded`、`Expired` |

其余转换一律拒绝；已经处于 `Rejected`、`Superseded` 或 `Expired` 的 Claim 不能通过状态转换
“复活”。转换入口要求调用方提供 `expected_system_from`，与当前系统版本比较，形成乐观并发控制；
批量转换与冲突事务也复用同一验证和持久应用路径，避免多个调用方基于旧版本覆盖彼此结果。

### 4.2 替代约束

`Superseded` 是唯一要求 `superseded_by` 的目标状态，且其他目标状态携带 `superseded_by` 会被
拒绝。替代校验同时要求：

- 替代 Claim 不能是自身；
- 必须属于同一租户；
- 必须是当前开放版本（`system_to` 为空）；
- 状态必须是 `Verified` 或 `Contested`；
- 主语与谓词必须与被替代 Claim 相同，即处于同一事实槽位。

这些检查防止跨租户引用、指向已关闭历史版本、用尚未验证的提议替换已成立结论，或用另一个
事实槽位悄悄改变语义。转换成功后，旧 Claim 的系统时间由新提交关闭，历史仍可按快照读取。

### 4.3 提升与提交边界

观察提升为 Claim 前需要经过观察状态、目标/形状与 Hook 等校验；`KnowledgePromotion` 阶段的
Hook 可以返回允许、拒绝或隔离等决策。需要拒绝的输入在提交前返回稳定错误，不推进权威状态，
也不产生可见的 Claim 或误导性的审计成功记录。成功提交则以同一提交序号持久化观察、证据、
Claim、审计与 Outbox，并在恢复时重新核对格式版本与审计/Outbox 形状。

---

## 5. Agent Memory：四类记忆、TTL、反馈与巩固

### 5.1 四类记忆与写入约束

`MemoryKind` 包含 `Working`、`Episodic`、`Procedural` 与 `Reflective`。`MemoryWriteRequest`
支持可选 ID、`agent_id`、JSON `content`、文本、`source_digest`、`provenance_ids`、`event_time`、
`expires_at` 与 `expected_version`。`MemoryWriteRequest::validate` 的关键约束包括：

- 内容不能为空；文本长度上限为 1 MiB；
- `Working` 记忆必须提供未来的 `expires_at`；
- 非 `Working` 记忆必须具备 `source_digest` 或至少一个 `provenance_ids` 引用；
- `source_digest` 须为合法摘要，ID 列表与标识符有界。

持久化的 `MemoryRecord` 绑定租户、类型、Agent、内容、文本、来源摘要/引用、事件时间、过期时间、
`version`、`system_from` / `system_to`、`deleted` 标记以及可选 `MemoryDerivation`。记忆更新
按版本推进并支持幂等键重放；读取 `memories` 时过滤已删除与已过期记录，搜索在固定快照或
`effective_at` 下执行，带文本分析、候选预算与 deadline 约束，失败时返回明确错误而不是部分
结果。

### 5.2 记忆 TTL 与回收

`Working` 记忆的 `expires_at` 是写入硬约束；其他类型也可带过期时间。Engine 的
`memory_ttl.rs` 与相关工作以有界、原子的批次推进到期清理，和观察隔离回收一样遵守等待期限、
候选与内存预算。读取路径按当前时间或请求的 `effective_at` 过滤过期记录，使“过期”既体现在
读取语义中，也能在维护路径中被持久化处理，不把清理责任留给调用方。

### 5.3 反馈、主体绑定与追加式裁决

记忆反馈由 `MemoryFeedbackWriteRequest` 表达，目标可以是：

- `Memory`（固定 `memory_id` 与 `version`）；
- `Claim`（固定 `claim_id` 与 `system_from`）；
- `Evidence`（固定 `evidence_id` 与 `commit_seq`）；
- `QueryAnswer`（固定 `query_digest`、`answer_digest` 与 `snapshot_seq`）。

信号包括 `Helpful`、`Unhelpful`、`Correct`、`Incorrect`、`TaskSucceeded`、`TaskFailed`、
`Harmful` 与 `Duplicate`。普通写入要求 `memory.write`，reviewed 写入要求 `memory.manage`。
反馈主体由 `MemoryFeedbackPrincipal` 从已认证 principal 构造，记录 actor subject、authority、
`policy_generation` 与 `security_context_digest`；请求体没有这些可提权字段。每个
`(tenant, target, subject)` 只允许一条记录，每个目标最多 256 条，目录按有序游标有界读取。

原反馈不可变。`memory_feedback_adjudication.rs` 在不修改原记录的前提下追加 reviewed 裁决：
每条反馈最多 64 个 revision，以 revision 与前序提交双 CAS 防止丢失更新和 ABA；reviewer
必须不同于原 actor，Evidence 必须唯一、同租户且在固定提交头存在。`active` 恢复原信号，
`invalidated` 排除正负信号，`revoked` 只撤销正向支持并继续保留负向阻断；current 是 O(1)
最新投影，历史按 exclusive revision 游标读取，原记录与裁决历史永不原位覆盖。

### 5.4 显式巩固与证明

`memory_consolidation.rs` 与 `memory_consolidation_plan.rs` 将“从记忆中形成新记忆”限定为显式
巩固，而不是后台自动改写真值。已实现的两种入口有不同证据要求：

- **`derive_lesson`**：只接受至少两个属于同一 Agent、当前、未删除且未过期的 `Episodic` 版本，
  要求独立的正面反馈，并拒绝任何来源上的负面反馈；目标类型为 `Reflective`。
- **`reinforce_procedure`**：还要求来源为 `Procedural`，至少两个独立正面主体、reviewed 正面
  反馈、成功 `ExecutionReceipt` 以及 reviewed Evidence。

巩固内核从有序目录读取完整反馈集合，调用方不能通过省略 ID 隐藏不利记录。巩固结果绑定精确的
来源记忆、完整反馈集合、策略 ID/版本与证明摘要（`MemoryDerivation`），并可通过重放/receipt
核验；它不改变原始记忆，不把一次反馈或单条来源直接提升为结论。

---

## 6. 语义层：Context、Shape、Ontology、ProjectionSet

### 6.1 安全 profile 与 canonical truth

语义层把外部 JSON-LD 文档转换为确定、可验证、可版本化的 canonical truth，再通过 generation
化投影产生类型化行。它不在事务路径访问网络、不执行脚本或任意规则；Context、Shape、Ontology、
Projection 均按租户隔离、内容寻址且只增不改。当前公开 profile 常量为：

- `SEMANTIC_PROFILE = "cognivium-jsonld-safe-1"`；
- `ONTOLOGY_PROFILE = "cognivium-ontology-safe-1"`；
- `PROJECTION_PROFILE = "cognivium-projection-safe-1"`。

Context 处理 profile 从 safe-1 演进到 safe-6，并通过 `ProcessingProfile` 固定历史行为：
safe-2 至 safe-6 支持单一 `@graph`/`@language` 容器；safe-3 起按图归并节点；safe-4 起处理文字
方向；safe-5 起区分 term 语言清除；safe-6 起支持类型化字面量。Shape 文档则保留 core-1 至
core-5 的编译器版本，新登记使用当前版本，历史 active 规则按登记代次重放，不自动改写旧规则。

默认 `SemanticLimits` 为：文档最大 1 MiB、最大深度 64、最大节点数 100,000、最大 term 数
4,096、最大 value 数 100,000；所有检查使用 checked arithmetic，超限、畸形输入、未知字段与
无法无损表达的结构均失败关闭。当前安全 profile 拒绝远程 Context、`@import`、递归定义、
blank node、reverse/list/set/index 容器及未知关键字；canonical dataset 以排序后的 expanded
named-node JSON 表示。

### 6.2 Context 与 schema catalog

Context 注册会校验大小/深度/节点/term 上限，禁止远程引用与安全字段重定义，编译 term
definition（IRI、类型映射、语言、语言清除、方向、容器、prefix、protected），检测重复 IRI、
alias 冲突与递归，并保存 canonical document、编译摘要与内容摘要。同一 `context_id` 的新内容
产生新 generation，不覆盖历史；文档摄取必须显式引用已注册的 hash，文档内联或远程
`@context` 不被当作授权来源。输出包含 expanded/flattened 表示、canonical 字节、dataset
摘要、Context 代次与处理 profile。

Engine 的 `context_registration_memory.rs`、`shape_set_registration.rs`、
`shape_set_activation.rs`、`ontology_registration.rs`、`ontology_activation.rs`、
`projection_set_registration.rs`、`projection_set_activation.rs` 等模块把注册、编译证明、
generation、激活事实与 outbox 记录纳入持久提交。激活使用 `expected_active_generation` 的
CAS；回切旧代次同样是一次显式 CAS 激活，不能静默改写历史文档的已提交代次。

### 6.3 Shape、Ontology 与 Projection

**Shape** 以稳定 JSON DTO 表达 node shape 与直接 property path，支持 `minCount`、`maxCount`、
`datatype`、`nodeKind`、`minLength`、`maxLength`、`minInclusive`、`maxInclusive`、`in`、
`hasValue`、`closed` 等约束，所有约束在同一 focus node 上合取；验证报告逐项给出 shape、path、
constraint、severity 与安全消息。旧 core 版本的宽松字段或比较行为按原编译器恢复，恢复时若
编译版本未知或编译证明不匹配则失败关闭。

**Ontology** 只允许 named IRI 上的 `subClassOf`、`subPropertyOf`、`domain`、`range` 与显式
alias，注册时检测环、限制边数并生成确定性传递闭包与摘要。支持上限为最多 10,000 axioms、
100,000 closure edges、1,024 inference depth、100,000 derived statements；推理结果记录推导
规则、前提 ID、Ontology generation 与提交序号，属于可重建派生数据，不能覆盖原始 Claim，也
不静默混入 canonical 导出。

**Projection** 将 canonical IRI 映射到目标 kind/field/datatype/cardinality，支持最多 1,024 条
规则、每条规则 256 个字段、每文档及单次 shadow generation 最多 10,000 行、100,000 个提取值，
durable build payload 受 WAL 帧上限约束。新规则先在固定快照上做 shadow build；构建验证失败
不修改 canonical truth，失败 generation 不能激活。激活与回滚复用 generation catalog 状态机，
typed rows 可读取 active 或显式 A/B generation，原始 canonical node 与 Context/Shape/Ontology/
Projection 代次、dataset digest 始终可回读。

### 6.4 文档事务、读取与导出

`POST /v1/semantic/documents` 在提交前按已注册 Context 与 active Shape/Ontology/Projection
校验；Shape/推理失败发生在 WAL 之前，Projection 失败不破坏 canonical truth。成功写入持久化
canonical truth、派生证明与 projection 状态；读取接口返回 canonical 表示与 generation proof，
`/derived` 返回固定快照可见的本体派生，`/projections/{id}/rows` 返回 active 或指定 generation
的 typed rows。

导出入口 `semantic_export.rs` 先固定历史 document、snapshot 与其提交时的 Context hash/
generation，再在锁外执行转换，输出 compacted JSON-LD 或排序后的 N-Quads。导出会重算 stored
expanded canonical JSON、dataset digest、processing profile 与输出摘要，并用同一 Context 反向
展开校验，canonical 字节或摘要不一致即失败；N-Quads 只接受可无损映射的 named node，遇到
anonymous、null、非法 language 或复合 datatype 稳定拒绝，不丢弃事实。HTTP 响应带精确
Content-Length、`private, no-store` 与 proof headers；默认输出上限 4 MiB，可请求 1–64 MiB，
绝对 deadline 为 1–30,000 ms，上限拒绝返回可重试错误且不产生部分格式响应。当前文档中的
schema 管理仍是租户级能力，独立 schema-admin/RBAC 尚未实现，不能把 tenant key 当成职责分离
证明。

---

## 7. 身份、租户与授权模型

### 7.1 API Action 与可替换授权 SPI

API 层定义 30 项动作能力（`Action::ALL`），覆盖 metrics、knowledge、schema、semantic、
resource、memory、provenance、receipt、event、query、retrieval、index、audit、deletion、
replication、retention 与 security policy 等域。每项 Action 有稳定字符串名、位标记与资源域；
例如 `knowledge.read`、`schema.manage`、`memory.manage`、`query.execute`、`deletion.govern`、
`retention.manage`、`security.policy.manage`。

`AuthorizationProvider` 是 object-safe、`Send + Sync` 的注入 SPI，`router_with_authorizer`
不绑定具体 token 格式；`AuthorizedPrincipal` 至少承载租户、主体、有效能力、约束与策略代次。
每个业务 handler 在解析唯一 JSON body 之前使用 `FromRequestParts` 提取对应 Action；认证失败、
动作不匹配或上下文约束不满足时，即使请求携带非法或超限 body 也先返回 401/403，避免通过错误
差异探测正文解析。错误响应带 `WWW-Authenticate: Bearer`（401 时）与 `Cache-Control: no-store`，
不回显 provider 内部原因。请求可通过规范化 header 传递 purpose 与 workspace（有界长度），
tenant 只能来自 principal，不能由 body、查询参数或路径覆盖。

### 7.2 短期能力与信任快照

`crates/auth-token` 的 `VerifiedCapability` 表示已通过 framing、签名、issuer、audience 与时间
校验的短期能力，包含 issuer、subject、tenant、audiences、capabilities、resources、workspaces、
purposes、签发/生效/过期时间、`policy_generation`、workspace/purpose 必需标记与 trust digest。
`VerifiedCapability::authorize(capability, resource, workspace, purpose)` 检查能力集合、资源
约束、workspace 与 purpose 约束；API 专用动作与资源词表由调用方映射，crate 保持依赖中立。
`TrustSnapshot` 管理 issuer 策略，支持 `verify_at` 与 `revalidate_at`，在时间边界、时钟偏差、
最小签发时间与 audience 等条件下校验；私密约束在 `Debug` 中脱敏。

### 7.3 对象策略内核

`crates/policy` 提供不可变、租户本地、默认拒绝且 deny 优先的策略内核。`PolicySnapshot` 绑定
租户、代次与配置摘要；`RequestContext` 与 `ResourceView` 被显式设计为不可从不可信 HTTP
payload 反序列化，身份、能力、`policy_generation` 以及资源 kind/workspace/owner/classification/
source/labels 必须由可信适配器提供。

- **对象类型**：`ObjectKind` 包含 `SecurityPolicy`、`Claim`、`Evidence`、`Observation`、
  `Resource`、`Entity`、`Artifact`、`Chunk`、`Memory`、`Relationship`、`Provenance` 与
  `ExecutionReceipt`。
- **匹配与拒绝**：规则按租户、主体/Agent、purpose、workspace、action、资源属性与标签精确
  匹配，缺少必需属性不能匹配；任一匹配 deny 立即拒绝，allow 不能覆盖 deny。
- **字段与整对象**：行级 grant 与字段/整对象授权分离；`authorize_field` 检查单个字段，
  `authorize_entire_object` 要求匹配的 allow-all 且不存在任何匹配 deny（包括单字段 deny）；
  部分写必须检查每个变更字段并由原子适配器保留其余字段。
- **关系授权**：关系对象除自身 grant 外，还必须证明实际两端点的授权与 `(kind, id)` 身份，
  不能用另一个可读对象替换不可读端点；方向由 `RelationshipView` 显式描述。
- **预算与错误**：`EvaluationBudget` 共享绝对单调 deadline 与剩余 steps，规则、字段、标签
  选择集和评估工作量都能耗尽预算并拒绝部分 allow；求值路径无分配、网络或 I/O。`PolicyError`
  是封闭错误集合，`Debug` 不暴露身份、标签值或策略正文。

### 7.4 双主体审批与职责分离

高风险治理动作使用双主体审批：`AuthorizationProvider::authorize_pair` 同时验证发起者与审批者。
删除法定保留/解除要求主 `Authorization` 与敏感审批 header；两者独立鉴权，必须属于同一租户、
同一 `policy_generation` 且 subject 不同。`writer`、`operator`、旧式 owner shortcut 不自动获得
`deletion.govern`，需要显式 allow、`deletion_governor` 或新版扩展 owner。审批上下文生成
canonical digest，绑定到持久审计主体与删除账本操作；请求体中的 reason 只用于 BLAKE3 摘要，
在请求 `Debug`、客户端 Transport `Debug`、审计、Outbox 与响应中均不输出明文。

---

## 8. 传输、策略下限与对象安全锚

### 8.1 TLS 1.3、mTLS 与 SPIFFE 会话身份

`crates/transport-tls` 提供有界 TLS 1.3 材料、连接/握手/证书链/CRL/私钥与配置上限、热重载
快照、准入策略与撤销处理。`TransportSession` 记录材料 generation、可选的 `SpiffeId` 与叶子
证书指纹；`server_authenticated` 表示只有服务器认证，存在客户端身份时 `is_mutual_tls()` 为真。
`SpiffeId::parse` 校验 `spiffe://` 前缀、trust domain 与路径段，拒绝空段、`.`/`..` 和非法
字符，长度有上限，`Debug` 脱敏。

`extract_workload_identity` 从叶子证书与允许的 trust domain 集合解析工作负载身份并生成会话；
`ReloadableTls` 以不可变快照发布并可租约读取当前材料代次，`TransportPolicy` 与撤销逻辑控制
准入。API 的数据查询与资源点授权路径可将传输会话绑定到请求授权（例如
`authorize_data_query_with_transport`），使会话身份、策略代次与对象授权相互约束；未配置或
不满足绑定时拒绝，而不是回退到更宽松模式。当前传输 crate 的完整生产入口接入与部署认证仍
以对应验证记录为准。

### 8.2 独立策略下限

`crates/policy-floor` 定义独立于数据库数据与备份生命周期的 operator 策略权威。请求路径只读取
不可变、无锁发布的缓存快照并执行有界查找，不在请求内 stat/read/network 或等待 writer；可信
host 负责单独刷新来源。`PolicyFloorProvider` 提供当前 `PolicyFloor`（catalog generation、
catalog digest、逐 tenant 高水位与安全状态下限等）及过期/失败语义；`PrivateFilePolicyFloors`
等实现复用稳定身份、私有权限与有界读取。

来源受 1 MiB 大小、租户数上限 4096 与 30 秒最大 freshness 约束；整体代际与逐 tenant 高水位
单调，禁止回退、摘要漂移与旧 receipt 复活。来源过期、刷新失败、poison、缺失 tenant、代际
不一致或 successor 校验失败均失败关闭；旧/新 catalog 与 reader 暂存期同时计入共享预算。
策略下限只绑定策略文档，后续标签撤销还必须绑定当前安全状态代际/承诺，不能把“策略未变”误当
“授权未变”。该来源信任 operator，不冒充远程签名服务、KMS/HSM 或硬件不可回滚证明，也不能
防御 operator/root 同时回滚数据库与外部策略源。

### 8.3 对象安全锚、租约与继承

`src/engine/object_policy/` 实现对象策略的持久发布与激活、安全锚 bootstrap/activate、对象安全
状态 head、活动策略/安全租约、维护与继承切换。`ObjectSecurityState` 暴露 generation、digest、
labels root 与 commit seq；`ObjectSecurityAnchorAuthority`、`ObjectPolicyPrincipal` 与
`ObjectSecurityAnchorBootstrapAuthority` 限定可信 host 的初始化和绑定入口，普通用户主体不能
自造锚或能力。

`ActiveObjectPolicyLease` / `ActiveObjectSecurityLease` 在读取对象策略或安全状态时复核当前
generation/digest、数据库 instance、来源 epoch 与期限；`verify_current` 与 `security_state`
在发布结果前再次核对。策略/身份/安全/控制 catalog 各自有代际语义，安全 head 以版本域摘要
绑定租户、前链、提交、策略摘要与标签承诺；恢复、checkpoint 与 backup 重算同一转换，不依赖
旁路状态。`succession` 模块准备并验证对象安全继承证明，历史维护以分块游标、字节与 I/O 预算
读取/发布历史片段，完成切换前旧代仍需满足租约与证明约束。

**当前开放项**：完整可信标签写路径、真实标签撤销的 WAL 操作、所有管理/数据/查询/字段/关系/
分页与网络入口的强制策略接入，以及严格安全租约的全面消费仍未完成；相关验证记录明确标记
完整 ABAC 与全产品 `execution_ready=false`。因此本节的实现描述应与对应开放门禁一起理解，
不能把策略内核或局部对象策略通过表述为全产品强制实施完成。

---

## 9. Hook、信任、删除与留存治理

### 9.1 签名 Hook IR 与五阶段决策

`crates/hook-ir` 定义签名、有界、确定性的数据库 Hook 表达式 IR，不提供数据库、文件系统、
网络或回调访问。规则大小上限 16 KiB、最多 64 个 clause、值字节上限 256、信任根上限 128、
key id/route/audit tag/derived id prefix 均 64 字节、query id prefix 128 字节。规则包含租户、
key id、generation、可选前一 generation/摘要、阶段、过期时间、失败策略、条件与动作，并以域
分隔签名验证；`Revoke` 动作支持规则撤销。

五个阶段为：

- `ResourceWrite`：资源写入允许/拒绝、派生资源 ID、规范化资源列表字段；
- `ResourceTrigger`：资源触发事件、审计标记与 Outbox 路由；
- `KnowledgePromotion`：知识提升允许/拒绝/隔离；
- `Query`：查询执行/必须审计决策、行上限收紧、主 ID 前缀与查询审计；
- `Event`：Outbox 路由。

`FailurePolicy` 区分 `Reject`、`Quarantine`（仅适用于知识提升）与 `FailClosed`。规则校验
检查阶段与动作匹配、格式、租户、过期时间、代次与前序摘要、解析预算与字段边界；过期或撤销
规则不能继续放行。审计与 Outbox 记录携带 `RuleStamp`，历史重放按记录时的提交时间与规则
代次重新验证，而不是用当前规则重写历史解释。

### 9.2 信任快照与转换

`hook_trust.rs` 与 `crates/hook-ir/src/trust_transition.rs` 维护 Hook 信任权威：`TrustedKeys`
保存 operator 根与租户 key，`TrustSnapshot`/`HookTrustSnapshotV2` 绑定代际与摘要，
`TrustLineage` 与 `TrustHead` 记录可接受头部及前链，`TrustTransitionDocument`（上限 4 KiB）
以域分隔签名描述 previous key、next key、next key 摘要、catalog 摘要与代次转换。支持迁移、
准备与加固等计划（`HookTrustSnapshotPlan`），转换须满足代次单调、前链可验证、权限/信任域
符合预期且无降级；无法验证或目标已过期时拒绝发布。数据库侧负责持久发布、授权与恢复 fencing，
IR crate 自身只校验 operator 提供的根与签名，不越权宣称已完成持久发布。

### 9.3 治理提交与删除/留存的协作路径

下图概括一个受治理请求从鉴权到持久化、清理与归档的主要路径；具体入口可按资源、知识、记忆、
语义或管理操作裁剪，但“提交前决策、同事务证据、恢复后重放”的边界保持一致。

```mermaid
flowchart LR
  REQ["业务或管理请求"] --> AUTH["Action extractor + AuthorizationProvider"]
  AUTH --> CAP{"能力/租户/上下文约束"}
  CAP -->|拒绝| DENY["401/403 或稳定治理错误"]
  CAP -->|允许| POL{"对象策略 / 安全锚 / 策略下限"}
  POL -->|拒绝或过期| DENY
  POL -->|允许| HOOK{"对应阶段 Hook 规则"}
  HOOK -->|拒绝/隔离| STOP["提交前拒绝或进入隔离/审查状态"]
  HOOK -->|允许/路由/标记| TX["事务提交: 领域变更 + AuditEvent + OutboxEvent"]
  TX --> STATE["WAL / 持久权威 / 恢复重放"]
  STATE --> DEL["删除账本 / 法定保留 / 留存义务"]
  DEL --> SWEEP["有界清理 + 注册证明提供方核对"]
  SWEEP --> PROOF["域证明 / 修订提交 / 重试调度"]
  STATE --> QA["Query 审计页 / Outbox 分页"]
  QA --> ARC["本地归档暂存 -> S3 Object Lock 交付"]
```

### 9.4 删除账本、法定保留与清理证明

`crates/deletion-api` 定义删除意图、删除目标引用（`Artifact`、`Chunk`、`Claim`）、目标摘要、
修订、域义务、证明请求/回执与提供方注册表；格式版本、未知字段与目标数量（上限 100,001）均
校验。删除记录不是单条删除标志，而是带租户、删除 ID、精确目标版本/系统时间与修订的持久
账本；修订推进要求匹配前序版本，防止并发清理绕过保留或复用旧证明。

法定保留与解除（`deletion_ledger/hold.rs`）针对精确账本修订和提交序号提交，要求
`DeletionGovernanceApproval`：发起者与审批者不同、属于同一租户与 `policy_generation`，并
绑定 canonical 上下文摘要。请求带 `expected_revision` / `expected_revision_commit_seq`，
幂等键由请求摘要派生；reason 仅保存摘要，不进入 Debug、审计、Outbox 或响应明文。保留建立
与解除都是可恢复的账本修订，不能由旧版本或未审批请求覆盖。

物理清理采用两级协作：`deletion_ledger/reconcile.rs` 在固定权威快照上调用已注册的
`DeletionProofProvider`，验证证明后仅当权威 head 未变时以 CAS 提交通知；若期间有新提交则
拒绝旧证明。`deletion_ledger/worker.rs` 运行有界的 `run_deletion_sweep`：按删除域、截止时间
与分页选择到期义务，受最大页数（262,144）、动作数（65,536）、重试次数、字节、候选与
deadline（最大 300,000 ms）约束，失败时按退避重排并保留 `DeletionSweepReceipt`，不把部分
清理当作完成。证明提供方由部署方注册，内置逻辑证明与物理域证明的边界由提供方合同决定；
本地数据库不虚构外部存储擦除或合规签章。

### 9.5 留存治理

留存与删除/法定保留相邻但职责不同：制品可携带 `retention_until` 与 `retention_class`，
`retention_catalog`、`retention_runtime`、`retention_projection`、`retention_control` 及
`artifact_retention*` 负责留存记录、代际、投影、控制面与有界 worker；保留期未到、仍被引用
或被 hold/备份/读者引用的制品不会仅因清理扫描而消失。`retention.read` / `retention.manage`
等 Action 控制留存查询与管理；留存 catalog 有大小、条目、分页与预算限制，恢复/升级按代际
格式校验。删除账本与留存都在同一租户与提交序号空间内记录修订，但外部留存政策、工单和
WORM 证明仍属于部署与合规边界。

---

## 10. 审计、Outbox 与当前边界

### 10.1 同事务审计与 Outbox

`AuditEvent` 记录 ID、租户、动作、主体、对象 ID 列表、结果、时间戳、`commit_seq` 以及可选
`AuditHookTag`（规则 stamp 与可选 tag）。`OutboxEvent` 记录 ID、租户、事件类型、聚合 ID、
提交序号、创建时间与可选 `OutboxHookRoute`（规则 stamp 与可选 route）。知识、冲突、记忆反馈、
语义 catalog 激活、删除与安全策略等管理/业务记录在持久 envelope 中绑定领域变更、审计与
Outbox；恢复代码会校验它们的租户、提交序号、动作/事件类型、对象身份与格式版本，防止
“业务成功但审计丢失”或“重放出不同事件”。

Hook 的 `ResourceTrigger`/`Event` 阶段可对审计加 tag、决定 Outbox route；`RuleStamp` 使历史
记录知道自己由哪条规则在何时裁决。Outbox 分页/读取与确认通过有界游标与 `event.read` /
`event.ack` 控制；`delivery_log` 保存投递相关记录。对外投递失败不会回滚已提交业务数据，
但会保留可重放事件与明确失败状态，交由重试/运维流程处理。

### 10.2 Query 审计页与归档

Query Hook 的审计动作要求内容无关的审计页。`src/engine/query_audit.rs` 定义
`QueryAuditBasis`、原子或流式页面、页序号与执行 ID 绑定、审计规则代次校验与持久回放；提交
时检查规则是否在提交时刻有效且仍为 Query 审计动作，并验证租户、主体、动作、页面身份与提交
序号一致。历史查询 `query_audit_history` 受最大 256 行、16 MiB 物化字节与 30,000 ms deadline
约束，按有序游标分页读取，不把查询正文或结果行值写入审计。

`crates/audit-archive` 在本地暂存 Query 审计页批次，`export_once` 从 durable archive cursor
继续导出，页数限制为 1–1024，输出报告包含已处理序号与是否还有更多；其文档明确本地暂存不是
WORM 存储，也不是来源真实性证明。`crates/audit-archive-s3` 在本地暂存之上提供 S3 Object Lock
交付与投递账本，部署合同要求 bucket 启用 Object Lock/版本化与 Compliance 保留、SSE-KMS 与
受限 IAM、校验和以及精确键版本复核。归档对象当前只包含 Query 审计页摘要元数据，其他审计
类别仍未全部接入；本地验证不等于真实云桶验收。

### 10.3 测试支撑

- **领域状态机**：Claim 生命周期/批量转换、替代约束、冲突打开/解决 envelope、观察隔离与到期
  批次、删除账本修订/保留/清理调度都有正向、非法边、期望版本冲突、幂等重放与持久恢复用例。
- **语义与模式**：canonical JSON/Context/Shape/Ontology/Projection 覆盖排序、重复/环、边界
  膨胀、预算/递归、历史 profile 恢复、跨租户不可见、shadow build 失败不发布、CAS 激活/回滚、
  WAL/checkpoint/backup 后证明一致，以及 compacted JSON-LD/N-Quads 的逐字节导出与 1 字节短缺
  防护。
- **身份与策略**：策略内核覆盖 allow/deny、字段真值组合、整对象与关系端点授权、评估预算、
  malformed/unknown 配置拒绝；API 授权覆盖 action/body 顺序、purpose/workspace、401/403
  header、策略代次与双主体审批；策略下限覆盖 source 缺省/过期/刷新失败/poison、代际与
  安全状态绑定及并发快照。
- **Hook/删除/审计**：Hook IR 覆盖签名、过期、撤销、阶段/动作不匹配、预算与历史重放；删除
  覆盖双主体审批先于 body、reason 脱敏、保留修订 CAS、提供方竞态与失败调度；Query 审计与
  归档覆盖原子/流式页、replay 校验、cursor 续传与归档合同。

### 10.4 当前边界与开放门禁

项目处于 **Production Preview**，以下边界应与已实现能力分开看待：

- **语义标准范围**：当前只实现有界 JSON-LD/Shape/Ontology/Projection 安全 profile；远程
  Context、blank node、任意容器、完整 JSON-LD 1.1/Shape Core 一致性与通用 RDF dataset
  canonicalization 不在已实现范围。N-Quads 仅支持可无损映射的 named node；Ontology 派生不
  静默进入 canonical truth，独立 provenance graph 导出尚未提供。导出有精确输出/期限上限，
  但中间 JSON 树、HTTP/TLS 缓冲与客户端复制尚未接入独立共享内存 owner，不能宣称全进程 RSS
  有界或物理 HDD/原生 ARM64 性能已认证。
- **授权与对象策略**：完整 ABAC、所有入口强制接入、可信标签写路径与标签撤销 WAL、严格安全
  租约的全面消费、独立 schema-admin/RBAC 与外部审批/工单集成仍是开放门禁；当前验证记录
  不把局部策略内核通过等同于全产品安全认证。schema 管理在当前 bearer 模型下只是租户能力，
  不能作为职责分离证明。
- **策略下限与信任边界**：独立源需要可信 host 持续刷新，30 秒 freshness 内过期或刷新失败
  即关闭；它不防 operator/root 同时回滚数据库与外部源，也不替代 KMS/HSM、远程签名或硬件
  不可回滚证明。Hook 信任转换的持久发布、授权与恢复 fencing 由数据库和部署流程共同承担；
  部分查询 Hook/重写能力仍按进度文档推进，不能把已有签名 IR 等同于所有查询入口已完整接入。
- **删除与留存**：本地删除账本、双主体审批、保留、留存与有界清理/证明核对已经实现，但
  外部工单、监管签章、WORM 审计、真实物理介质擦除与所有部署环境的云桶验收不在本地数据库
  可证明边界内；提供方未注册或证明不匹配时清理不能完成。保留期与容量/运维约束仍需按部署
  配置评估。
- **验证范围**：局部 L1/L2、跨架构交叉与生产构建记录不能替代完整 L3、全客户端/配置矩阵、
  真实云桶与物理介质认证；失败、未执行或被忽略的条目按各自验证记录保留，不得改记为通过。
  具体状态以 `README.md`、`docs/REQUIREMENTS_TRACEABILITY.md`、相关设计与验证文档以及
  当前仓库实现为准。

---

*本文聚焦语义与治理层的职责、实现机制与当前边界；具体配置项、错误码、门禁与验证证据以源码、
相关设计/验证文档以及 `docs/wiki/ARCHITECTURE_OVERVIEW.md`、`docs/wiki/ENGINE_OVERVIEW.md`、
`docs/wiki/RETRIEVAL_LAYER_OVERVIEW.md` 为准。*

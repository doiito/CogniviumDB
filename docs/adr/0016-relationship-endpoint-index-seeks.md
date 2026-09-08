# ADR-0016：关系端点索引 Seek 与整组回退

状态：Accepted（Implemented）

## 背景

`SUBJECT` 与 `OBJECT` 查询已有 `ClaimThenIdentityLookup` 和 `ResourceThenClaimAdjacency` 两种稳定物理策略，但当前两者都会扫描 Claim 与 Resource 权威集合，再临时构建关系映射。物理算子名称中的 lookup/adjacency 因此尚不是真正索引访问。在 Claim 或 Resource 一侧高选择时，这会不必要地扫描另一侧全集，也无法将 ADR-0014 的组合候选协议扩展到 join。

关系访问不能因引入索引而改变 tenant、snapshot、valid-time、Claim status、Resource tombstone、Entity canonical identity 或 Evidence 授权语义。任何候选结果都不是权威真相。

## 决策

### 1. 结构化关系访问计划

`PhysicalPlan` 增加可选 `RelationshipAccessPlan`，不用字符串解析物理算子：

- `strategy`：`ClaimDriven` 或 `ResourceDriven`；
- `driver_paths`：驱动端 0..3 个 provider-neutral `SelectedAccessPath`，只能属于同 entity/alias/ID 域；
- `seek`：关系种类、source/target alias、target entity、所需 `Exact` capability、watermark 与量化成本；
- `relationship_seek` 和 `driver_paths` 一起进入 physical digest。

`AccessPathCandidate` 仍只表达用户谓词或 valid-time 约束。动态 join key 不伪装成 bound predicate，而是独立 `RelationshipSeekCandidate`，从而避免在执行前虚构不存在的 value。候选只声明逻辑能力，不包含 provider ID 或算法配置。

### 2. 定向 Seek 编码

current Claim 索引使用 `subject`，并增加只在 Claim object 是 typed Resource 引用时存在的 `object_resource_id`。current Resource 索引增加 `id`，并复用 Entity 的 `canonical_id`。

Claim-driven `SUBJECT`/`OBJECT` 以每个可见 Claim 的 relationship identity 对 Resource `id` 与 `canonical_id` 求并集。Resource-driven `SUBJECT` 以 ResourceID 和 canonical identity 查 Claim `subject`；Resource-driven `OBJECT` 查 `object_resource_id`。所有 ID 集按规范 ResourceID 排序去重。

### 3. 成本与选择

StatisticsProvider 为 current `SUBJECT`/`OBJECT` 计划产生两个 relationship seek candidate，前提是目标索引同时声明 `Exact` 与 `RelationshipSeek`、watermark 覆盖 snapshot，且字段 codec 已启用。`RelationshipSeek` 也是字段 schema 能力证明：旧 generation 没有该 capability 时必须安全回退，不能假定旧 artifact 已包含新字段。Planner 分别枚举：

- Claim-driven：Claim 权威扫描或 Claim 谓词候选交集 + 每个驱动行的 Resource exact seek + 预估候选权威复核；
- Resource-driven：Resource 权威扫描或 Resource 谓词/temporal 候选交集 + 每个驱动行的 Claim exact seek + 按 identity degree 预估的权威复核。

同时保留两个全 authority join 计划作为基线。只有索引计划的饱和总成本严格更低才能选中；平局使用 authority。两个计划成本相同时使用稳定 strategy/alias/method/constraint 序，不依赖 provider 注册顺序。统计 stale 或历史 snapshot 不产生 relationship seek。

### 4. 统一执行和降级协议

执行器在 `engine/query/access.rs` 提供单一候选获取原语；`engine/query/relationship_access.rs` 只编排驱动端和 seek，不实现 provider 特例。每次查询 clone 已选 generation 的 `Arc` reader lease，使用同一 deadline 和 candidate budget。

在产生任何输出前，必须完整完成驱动候选和全部动态 seek。任一条路径的 descriptor domain/capability 不符、watermark 落后、provider 错误、非法 ID、错误 snapshot/domain、超预算或候选集不完整，都必须丢弃整个索引 join 的中间状态，从头执行已有 authority join。

deadline 到期不伪装成降级，直接返回稳定超时。索引故障回退后若 authority scan 也超预算，返回稳定预算错误，不返回部分 join 结果。

### 5. 权威复核与 Trace

每个驱动行和 seek 候选在 join 前重新验证同 tenant、current system snapshot、valid-time、Claim 可见 status、Resource 非 tombstone、两端全部 typed predicate，以及 `SUBJECT`/`OBJECT` identity 确实连接该 Claim/Resource。Entity canonical identity 映射后以 `(claim_id, resource_id)` 去重。

`COUNT`、`ORDER BY`、`SKIP`、`LIMIT` 在完整权威 join 之后执行。Trace 记录 planned relationship strategy、驱动路径候选数、动态 seek 总候选数、权威复核数、join probe 数、actual operator 与稳定 degradation code，不公开 provider 内部错误文本。

### 6. 模块边界

本轮实现前先将候选获取与关系编排分别放入 `engine/query/access.rs` 和 `engine/query/relationship_access.rs`。`engine/query.rs` 保留 facade、通用 evaluator 和 authority executor。所有新文件继续受单文件 3,000 行门禁约束，不通过 `include!` 或无语义分片规避。

## 首轮范围

- current-snapshot `Claim-[:SUBJECT|OBJECT]->Resource`；
- Claim-driven 和 Resource-driven exact endpoint seek；
- 驱动端 0..3 路 typed predicate/valid-time candidate；
- Entity `canonical_id` 和 ResourceID 的去重并集；
- 租户污染、陈旧水位、provider 失败、候选超预算的整组回退；
- authority oracle、checkpoint/backup/restart HTTP E2E 与偏斜 join 性能基线。

`EVIDENCED_BY` 继续使用 Claim 自有引用授权协议，不与普通 exact endpoint seek 合并。`RELATED*1..N` 在持久双向邻接接口完成前继续使用有界 authority BFS。历史 snapshot 继续 authority join。

## 验收门禁

- Planner 稳定选择两种 seek strategy，stale/historical/成本平局不走索引；
- `SUBJECT`/`OBJECT` 分别覆盖 ResourceID、Entity canonical ID、无 Resource object、重复 identity 和空集；
- 每种索引 join 与两个 authority strategy 做结果/顺序/COUNT/排序/分页差分；
- 跨 tenant 候选、删除 Resource、不可见 Claim、valid-time 边界不得进入结果；
- 每个 seek 分支的错误、水位、domain、snapshot、非法 ID 和预算故障注入覆盖整组回退；
- restart 仍使用关系 seek，historical 仍使用 authority；
- 10k 偏斜数据记录 P50/P95/P99、驱动行、seek candidate、权威复核行和 authority 对照；
- `fmt`、`clippy -D warnings`、workspace tests、源码行数门禁与 HTTP E2E 全部通过。

## 被拒绝方案

- 继续每次构建两侧全量 map：物理算子名义与实际行为不符，选择性不能转化为 I/O 减少。
- 把 dynamic join key 写成虚构 predicate ordinal：会污染 AST/digest，并且执行前没有可绑定的 value。
- provider 返回的候选直接输出：无法证明 tenant、时态、status、tombstone 和 canonical identity。
- 某一个 seek 失败后保留已完成结果：会漏行。
- 在关系循环中不受控地发出 provider 请求：会绕过 candidate/deadline/memory 预算。

## 后果

关系查询将复用统一 IndexProvider capability、watermark、CandidateSet 和 authority recheck 协议，新的 hash/B-tree/bitmap 实现可替换默认 exact provider，不修改关系语义。代价是物理计划和 trace 需要显式表达驱动端与 seek，并且每个新关系必须提供完整性、授权、回退和性能证明，不能只注册一个字段名。

## 实施证据

- `engine/query/access.rs` 提供共享候选会话，`engine/query/relationship_access.rs` 编排双向驱动、请求内 exact cache、整组回退和权威复核。
- query crate 的结构化 relationship candidate/plan/operator 进入稳定 physical digest；旧 generation 未声明 `RelationshipSeek` 时安全回退。
- 单元/集成测试覆盖双向策略、ResourceID/canonical identity、历史回退、跨租户、预算、故障注入、restart 和 authority oracle；HTTP E2E 覆盖两个关系方向与重启。
- 10k Resource + 10k Claim、100 轮 production 基准中，两种索引计划均只产生 `[1,1]` 候选并复核 2 行；对应 historical authority 路径扫描 20,000 行。完整分位见 `PERFORMANCE.md`。

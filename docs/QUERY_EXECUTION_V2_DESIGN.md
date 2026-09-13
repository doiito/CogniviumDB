# 关系查询、聚合、有界路径与成本规划设计

状态：Approved for implementation

## 目标与兼容边界

现有查询内核只支持单个 `Claim` 或 `Resource` 节点、等值谓词和投影。本设计把它扩展为可验证的只读关系子集：二节点关系模式、受限多跳路径、`COUNT` 聚合、排序/分页和基于 tenant-safe 统计的物理选择。已有单节点语法、参数、双时态和 plan digest 保持兼容。

这不是宣称完整语言兼容。未实现的写语句、无界路径、动态 label/type、用户函数和子查询必须以稳定 `UNSUPPORTED_QUERY` 拒绝，不能静默改写为语义不同的扫描。

## 查询模型

首个 v2 支持以下逻辑实体：

- `Claim`：原子事实及其 status、valid/system interval；
- `Resource`：Entity/Artifact/Chunk/Policy 等类型化资源；
- `Evidence`：Claim 的证据记录，只能从 Claim 关系进入，不能跨 tenant 独立枚举。

受支持关系：

- `(c:Claim)-[:SUBJECT]->(r:Resource)`：`c.subject` 等于 Resource ID，或等于 Entity 的 canonical ID；
- `(c:Claim)-[:OBJECT]->(r:Resource)`：Claim object 为匹配 Resource ID/canonical ID；
- `(c:Claim)-[:EVIDENCED_BY]->(e:Evidence)`：Evidence ID 位于 Claim evidence IDs；
- `(c:Claim)-[:RELATED*min..max]->(n:Claim)`：通过共享 subject/object Resource 标识做有界事实图扩展。

方向必须显式；首版不接受无向或可变关系类型。`RELATED` 的 `min` 为 1，`max` 为 1..8；缺少上界一律拒绝。

## AST、绑定与类型系统

```text
QueryAst
├── NodePattern(alias, label)
├── optional RelationshipPattern(type, direction, min_hops, max_hops)
├── optional NodePattern(alias, label)
├── temporal clauses
├── typed boolean predicates
├── ProjectionExpr(alias.field | alias | COUNT(...))
├── ORDER BY projection ASC|DESC
├── SKIP
└── LIMIT
```

Binder 建立 alias→entity type 映射，并在生成计划前完成：字段白名单、关系两端类型、参数存在性、数值类型、聚合规则、时间范围和预算验证。禁止 alias shadow、未知字段、投影外排序、聚合与非聚合无 group key 混用。所有外部参数保持值绑定，绝不拼接回 query text。

Bound plan 使用稳定、可序列化的 typed expression，不把 parser token 或原始敏感值写入 trace。plan digest 绑定结构、字段、关系、方向、hop、排序、limit、snapshot、valid time 和 planner profile；参数值仅绑定影响结果的规范 JSON digest。

## 强制安全算子

每个扫描分支在任何 join/path 前都必须包含：

```text
TenantFilter -> TemporalAsOf -> PolicyFilter -> PredicateFilter
```

Evidence 分支额外验证 Evidence tenant、commit sequence 和 Claim 引用。关系连接不能把一侧通过过滤的 ID 当作另一侧已授权证明；两侧分别过滤。最终投影前再次验证 row 中所有对象属于 QueryContext tenant。

## 逻辑与物理算子

新增逻辑算子：`RelationshipExpand`、`EvidenceJoin`、`HashJoin`、`NestedLoopJoin`、`Aggregate`、`Sort`、`Skip`。物理计划单独表示访问路径，避免把逻辑语义和算法选择混为一体：

- `IdLookup`：唯一 ID/canonical ID；
- `ScalarIndexScan`：Resource exact/prefix/range/time；
- `ClaimCurrentScan`：权威当前或历史版本；
- `AdjacencyExpand`：内存 adjacency map 的有界 BFS；
- `HashJoin`：较小已过滤侧构建 bounded hash table；
- `NestedLoopJoin`：小 outer + 唯一 lookup；
- `StreamingCount`：不物化完整结果；
- `TopKSort`：有 LIMIT 时保持 bounded heap，否则受 max_rows 限制。

## 统计与成本模型

统计来自当前权威 snapshot，按 logical domain 汇总，不暴露 tenant 名或敏感值：

- visible Claim/Resource/Evidence cardinality；
- Claim status/predicate 的 capped frequency；
- Resource kind cardinality和 canonical ID uniqueness；
- subject/object 平均与 P95 degree；
- scalar index entries/watermark；
- estimated predicate selectivity。

首版成本为 checked integer score：`estimated_rows × per_row_cost + lookup_cost + materialization_cost`。候选物理计划至少比较 `filtered Claim -> Resource lookup` 与 `filtered Resource -> Claim adjacency`。相同成本使用稳定枚举顺序，保证相同 snapshot/profile 产生相同 plan digest。统计过期或索引水位不足时选择权威扫描并在 Explain 标记 degradation。

统计必须 tenant-safe：API 只返回估算行数和选择的算子，不返回频率 key、其他 tenant 数量或直方图边界。小基数结果可做固定粒度模糊化，防止 Explain 成为侧信道。

## 执行与资源预算

ExecutionContext 传递单一绝对 deadline，并限制：扫描行、join build rows、path frontier、visited edges、输出行、排序行和估算 JSON bytes。所有乘加使用 checked arithmetic。执行顺序：

1. 获取固定 state read snapshot；
2. 创建两侧 tenant/time/policy 可见迭代器；
3. 按物理计划执行 lookup/join/expand；
4. 每个循环检查 deadline 与预算；
5. 聚合或投影；
6. 稳定排序（相同 key 以 canonical row digest 断平）；
7. SKIP/LIMIT；
8. 生成不含敏感值的 Analyze 统计。

路径 BFS 的 visited key 为 `(claim_id, depth)`，邻接按 ResourceID/ClaimID 排序，结果确定。达到 frontier/edge/deadline 预算时 strict 查询返回错误；GraphRAG 的部分结果语义不自动套用到通用查询。

## Explain/Analyze

QueryPlanTrace 增加：planner profile、physical operators、estimated cost、join order、scanned rows、join build/probe rows、expanded edges、sort rows、是否使用 stale/fallback index。`EXPLAIN` 不执行且 `actual_*` 为空；`EXPLAIN ANALYZE` 执行并填充实际计数。字段值、tenant、原始 query vector 和证据正文不进入 trace。

## 模块化结构

```text
cognivium-query
├── lexer/parser
├── typed AST + binder
├── logical rewrite
├── StatisticsProvider contract
├── cost planner
└── immutable logical/physical plan

engine/query-executor
├── authority-safe scans
├── relationship adapters
├── join/aggregate/path operators
├── budget/deadline
└── execution counters
```

查询 crate 不依赖 Engine 模型；通过 schema/field/relationship catalog 和统计 contract 注入能力。新增 join、path 或 index 算法不得修改 parser 的安全边界。

## 验收门禁

- parser：大小写、转义、参数、关系方向、hop 边界、写语句/无界路径拒绝；
- binder：alias/type/field、聚合混用、排序投影、future snapshot、预算；
- planner：统计改变 join order、相同输入稳定 digest、stale index 回退；
- executor：SUBJECT/OBJECT/EVIDENCED_BY、COUNT、排序分页、1..8 hop；
- 安全：两侧 tenant、valid/system time、deleted/status/policy、Explain 侧信道；
- 正确性：hash/nested-loop 与朴素 oracle 差分，重复边和环；
- 非功能：10k/100k 行 join/path，P50/P95/P99、峰值 build rows、deadline；
- E2E：写入 Resource/Claim/Evidence→关系查询→历史查询→aggregate→Explain Analyze→重启。

## EvidenceJoin 实施决策

`EVIDENCED_BY` 的右端只允许 `Evidence`，左端只允许 `Claim`。Evidence 是创建后不可变的账本对象，没有独立 valid interval；其可见条件为 tenant 相同、`commit_seq <= snapshot` 且 Evidence ID 出现在当前查询可见 Claim 的 `evidence_ids` 中。即使 Evidence map 中存在对象，也不能绕过 Claim 引用单独进入关系结果。

Evidence 可过滤/投影字段固定为 `id, artifact_id, artifact_version, artifact_system_from, artifact_uri, content_hash, locator, trust, commit_seq`；后三个 Artifact 绑定字段在兼容旧记录中可缺失。Binder 拒绝 Resource 字段套用、反向/无向关系、Evidence 单节点扫描和未知 alias。物理执行先只收集已经通过 Claim tenant/双时态/policy/predicate 的引用 ID，再对 Evidence 做 tenant/snapshot/predicate 二次校验；join build 与 probe 共用显式预算并逐循环检查同一个 deadline。

结果按 Claim ID、Evidence ID 稳定排序。`COUNT(*)` 统计通过两侧校验的关系行，不因 `LIMIT` 截断输入；普通投影最多物化 `LIMIT` 行。Analyze 只暴露扫描、build/probe 行数，不暴露 evidence locator/content hash 的频率或被拒绝 ID。

## RELATED 有界路径实施决策

唯一接受的路径语法为 `(c:Claim)-[:RELATED*<min>..<max>]->(n:Claim)`，其中 `min` 必须为 1，`max` 必须处于 1..8。省略范围、仅写 `*`、反向/无向、动态 hop 参数以及非 Claim 端点均 fail-closed。BoundRelationship 必须携带规范化的 `min_hops/max_hops`，并纳入 plan digest。

两个可见 Claim 在其资源标识集合有交集时相邻；集合由 `subject` 与 Resource typed `object` 组成，空值忽略。所有起点、终点和中间节点都必须分别通过 tenant、snapshot、valid-time 与 Claim status policy。WHERE 中起点 alias 的谓词只筛起点，终点 alias 的谓词只筛最终输出节点，不用于剪掉中间节点。

执行器先按资源标识构建有序 adjacency，再以每个已过滤起点执行 BFS。frontier 的扩展顺序为 `(depth, claim_id)`；每个起点的 visited key 是 `(claim_id, depth)`，不返回零跳自身行。同一 `(start_id, end_id)` 即使有多条路径也只输出一次，采用最短深度；结果稳定顺序为 `(start_id, shortest_depth, end_id)`。这使当前只投影端点的语法不会因未返回的 path identity 产生重复行。

QueryContext 新增 `max_path_frontier` 与 `max_expanded_edges`，默认分别为 100,000 和 1,000,000，并设置硬上限。构建 adjacency 计入 scan/build，检查每次邻接访问的 edge budget、每次入队的 frontier budget和统一 deadline；任一耗尽时 strict 查询整体失败。Analyze 增加 `expanded_edges` 与 `path_frontier_rows`，不输出 adjacency key 或不可见节点信息。`COUNT(*)` 遍历完整的受预算结果集，普通投影仍只物化 `LIMIT` 行。

## ORDER BY、SKIP 与统一结果终结器

支持语法为 `ORDER BY <alias>.<projected-field> [ASC|DESC] [, ...] [SKIP <integer|$parameter>] [LIMIT ...]`。排序字段必须以完全相同的 alias/field 出现在 RETURN 中；entity projection、`COUNT(*)` 排序、表达式、collation 和未投影字段均 fail-closed。SKIP 默认为 0，上限 1,000,000；`SKIP + LIMIT` 使用 checked arithmetic。参数只在 binder 中解析，plan digest 绑定规范化 sort keys、direction 和 skip。

所有单节点、关系、Evidence 和路径执行器输出内部 `CandidateRow(stable_key, projected_json)`，不得自行应用用户可见分页。统一 result finalizer 按以下顺序执行：aggregate→sort→stable tie-break→skip→limit。无 ORDER BY 时 stable_key 就是既有规范 ID 顺序；有 ORDER BY 时 JSON 标量采用固定全序：missing/null、boolean、number、string、array/object canonical bytes，同类数值用有限 `f64::total_cmp`，最终以 stable_key 断平。

QueryContext 增加 `max_sort_rows`，默认 100,000、硬上限 1,000,000。有排序时每个候选进入 bounded top-window，窗口大小为 `SKIP + LIMIT`，但仍对所有候选计数并在候选超过 `max_sort_rows` 时 strict 失败；不得以 LIMIT 提前停止输入。Analyze 暴露 `sort_rows`，不暴露排序值。无排序时执行器可在已保证 stable_key 单调的情况下只保留 `SKIP + LIMIT` 行。

## StatisticsProvider 与成本物理规划实施决策

`cognivium-query` 定义只读 `StatisticsProvider`、`QueryStatistics`、`PhysicalPlanner`、`PhysicalPlan` 和 versioned `planner_profile`。接口只接受逻辑 domain、snapshot freshness、水位和量化 cardinality/degree，不依赖 Engine 模型或具体 provider。内置 planner 是一种实现；未来注册新 join/index 算法不修改 parser、binder 或逻辑语义。

Engine 在固定 read snapshot 内按当前 tenant 生成统计：可见 Claim/Resource/Evidence 数、关系右侧候选数、subject/object degree 和 index watermark。进入 trace 前 cardinality 向上量化到 16 的桶；成本选择可以使用租户内部精确统计，但 trace 只公开量化估算。统计 snapshot 不等于查询 snapshot或所需 index 水位落后时，计划标记 stale 并选择 authority scan。

首批物理候选为：`ClaimThenIdentityLookup`、`ResourceThenClaimAdjacency`、`EvidenceReferenceLookup`、`BoundedAdjacencyBfs`、`StreamingCount` 与 `StableTopWindow`。成本全部用 checked `u64` 饱和失败；公式版本写入 planner profile。相同成本按固定 operator enum 顺序选择。PhysicalPlan digest 绑定逻辑 digest、profile、统计 snapshot/bucket、水位、所选 operator 和 estimated cost，不绑定 tenant ID 或统计频率 key。

执行器必须按 PhysicalPlan 分派；不能只在 Explain 中声称选择而始终运行同一算法。两种 Resource join 策略用朴素 nested-loop oracle 做随机差分，并分别验证双侧 tenant/time/policy。Explain 增加 `physical_plan_digest`、`planner_profile`、`physical_operators`、`estimated_cost`、`statistics_snapshot`、`statistics_stale`；Analyze 再加入实际 scan/build/probe/sort/path counters。

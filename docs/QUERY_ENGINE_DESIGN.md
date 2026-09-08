# 查询语言、Binder、Planner 与 Explain 设计

状态：Implemented v1 + v2 typed 关系、排序分页、组合 access path 与关系端点物理规划纵向切片；其余兼容和规模认证按需求矩阵推进

## 目标与兼容边界

所有查询入口必须先形成统一 `QueryContext`，再经过 parser、binder、policy rewrite、logical planner 和 executor。v1 提供只读、参数化的单节点 `MATCH`；v2 已增加 `Claim-[:SUBJECT|OBJECT]->Resource`、`Claim-[:EVIDENCED_BY]->Evidence`、Claim 间 `RELATED*1..N` 有界路径、多键 `ORDER BY` 和 `SKIP`，以及双侧谓词/安全过滤、稳定投影和 streaming `COUNT(*)`。它们都支持显式 system/valid time、limit、`EXPLAIN` 和 `EXPLAIN ANALYZE`。未声明支持的关系、写子句、无界路径或 procedure 必须稳定拒绝，不能忽略后继续执行。

## 模块边界

```text
HTTP / embedded caller
        │ authenticated tenant + budgets
        ▼
query-parser ── AST（不接触数据与身份）
        ▼
query-binder ── BoundQuery（参数类型、字段白名单、时间边界）
        ▼
policy rewrite ── TenantFilter + 状态/删除/TTL 权威过滤
        ▼
logical planner ── Scan → TemporalAsOf → Filter → [Expand/Join] → [Aggregate] → Project → Limit
        ▼
engine executor ── snapshot-pinned authoritative state
        ▼
rows + sanitized PlanTrace
```

独立 `query` crate 拥有 AST、tokenizer/parser、参数绑定、逻辑算子、StatisticsProvider/PhysicalPlanner SPI 和 explain 数据结构，不依赖 Engine、WAL、HTTP 或具体 index provider。Engine 负责提供固定 tenant/snapshot 统计、把权威 State 映射为行并执行策略过滤。新物理后端通过 stable physical operator 与统计接口扩展，不把 parser 绑定到某个索引算法。

## 已实现语法

```text
[EXPLAIN [ANALYZE]]
MATCH (<alias>:Claim|Resource)
[ -[:SUBJECT|OBJECT]->(<related-alias>:Resource) | -[:EVIDENCED_BY]->(<related-alias>:Evidence) | -[:RELATED*1..<1..8>]->(<related-alias>:Claim) ]
[FOR VALID TIME AS OF <integer|$parameter>]
[AS OF SYSTEM TIME <integer|$parameter>]
[WHERE <predicate> [AND <predicate> ...]]
RETURN <alias>|<alias>.<field> [, ...]|COUNT(*)
[LIMIT <integer|$parameter>]
```

谓词为 `<alias>.<field> = <literal|$parameter>`。字符串只允许单引号并处理反斜杠转义；所有关键字大小写不敏感。默认 snapshot 是请求开始时的 durable head，默认 valid time 是请求中显式值或当前时间。`LIMIT` 默认 100、上限 10,000，且不能超过 QueryContext 的 `max_rows`。聚合只接受单独的 `COUNT(*)`，不允许无 group key 的混合投影。

`SUBJECT` 用 Claim subject 匹配 Resource ID 或 Entity canonical ID；`OBJECT` 仅在 Claim object 是 Resource typed value 时做相同匹配。`EVIDENCED_BY` 只允许 Claim 自有 evidence ID，并再次验证 Evidence tenant 与 `commit_seq <= snapshot`。方向、端点 label 和 alias 都由 binder 验证。关系投影字段使用 `<alias>.<field>` 键，结果按 Claim ID、右端 ID 确定性输出。

Claim 字段：`id, subject, predicate, object, status, valid_from, valid_to, system_from, system_to`。Resource 字段：`id, kind, version, system_from, system_to, deleted`，以及 `attr.<name>`。字段名与 alias 必须在 binder 中解析，禁止运行时拼接路径。

## QueryContext 与权限

QueryContext 至少包含 tenant、snapshot、valid time、deadline、max rows、max scan rows、max join build rows、consistency、policy generation、当前 index generations 和 trace mode。HTTP tenant 只能来自认证映射，查询文本或 parameters 不能覆盖。Planner 无条件插入 `TenantFilter`；Claim 追加允许状态和双时态过滤，Resource 追加 tombstone、valid/system-time 过滤。关系两侧独立执行这些过滤，索引候选或已授权的一侧永远不等价于另一侧的授权证明。

错误消息不得泄露其他 tenant 的对象是否存在。Explain 只显示算子、估计/实际行数、耗时、水位和过滤计数，不包含被过滤行内容。

## 一致性、预算和确定性

- 整个执行固定一个 snapshot；高于 durable head 的 system time 拒绝。
- 权威扫描提供 strict 语义；所有物理索引必须声明 watermark，落后时回退、补扫或等待。
- executor 在每个 operator 检查 deadline、scan 和 join-build budget；超过预算返回错误，不返回未声明的部分结果。
- 行按资源 ID 稳定排序后应用 limit；参数、plan、policy和 generation 摘要进入 trace。
- `EXPLAIN` 不执行数据访问；`EXPLAIN ANALYZE` 执行并返回 sanitized actual rows/timing。

## 可扩展 Planner

LogicalPlan 使用枚举树表达语义算子，PhysicalPlan 独立表达访问与 join 算法。内置成本 planner 接收 tenant/snapshot cardinality、degree 和 watermark，在 Claim-first identity lookup 与 Resource-first Claim adjacency 中稳定选择；Engine 按选择真实分派，两者通过同数据 oracle 差分。统计过期回退 authority-safe Claim-first，Explain 只公开 16 行桶估算。后续可替换为 scalar、hash 或列式实现，但必须保持 snapshot 与 policy proof，且不能依赖 provider 注册顺序。

Provider-neutral index access path 采用 [ADR-0012](adr/0012-provider-neutral-index-access-paths.md)、[ADR-0021](adr/0021-merged-range-access-constraints.md) 和 [ADR-0025](adr/0025-prefix-range-seek-and-candidate-collector.md)：query crate 只接收算法无关的候选能力、constraint、成本与水位，Engine 才持有具体 index handle。已实现 current-snapshot Claim exact 与 Resource exact/string-range/numeric-range/prefix/temporal lookup；同 alias/field/type 的多个范围谓词先规范为最严格 lower/upper，再以一次 bounded lookup 执行；prefix 以共用 Unicode lexical bound 在 tenant/field typed posting 上范围 seek；不同约束仍可稳定枚举最多三路同 ID 域交集。选择写入 physical digest。执行器完整取得所有分支候选后才交集，再回到权威 State 复核 tenant、双时态、删除和全部 predicate；任一分支陈旧、错误或过预算都丢弃整个组合并回退 authority scan。trace 分离 planned/actual operator、每路候选数、交集后候选数和 degradation reason。

关系访问采用 [ADR-0016](adr/0016-relationship-endpoint-index-seeks.md)：`RelationshipAccessPlan` 独立表达 Claim/Resource 驱动策略、0..3 路驱动候选与动态端点 seek。`SUBJECT`/`OBJECT` 可按 Resource ID 或 Entity canonical identity 双向定位；只有 descriptor 同时声明 `Exact` 与 `RelationshipSeek` 且 watermark 覆盖 current snapshot 时才参与成本比较。执行器在发出结果前完成全部 seek 和权威复核，任一分支失败丢弃整组中间状态；历史查询继续使用 authority join。

热路径统计目录采用 [ADR-0013](adr/0013-versioned-incremental-statistics-catalog.md)、[ADR-0017](adr/0017-atomic-in-place-statistics-deltas.md)、[ADR-0019](adr/0019-indexed-statistics-reads.md)、[ADR-0022](adr/0022-exact-valid-time-statistics.md) 与 [ADR-0024](adr/0024-typed-scalar-ordered-statistics.md)：durable record 的 before/after mutation 被规范化为 checked delta，全部 preflight 成功后只原地提交受影响计数；canonical exact frequency 通过 `(domain, field, value)` 范围读取，Claim degree 使用可重建聚合。typed string/number field 与 Claim/Resource valid-time start/end 分别维护在可复用带权有序树，range/prefix 和半开时间输出基数以 `O(log NDV)` 精确累计；旧字段使用覆盖标记安全回退并在首次修改时惰性补建。authority scan 输入成本仍使用 system-current 行数。watermark 与 commit sequence 同步推进；历史或不一致水位回退 snapshot scan。统计只影响成本，不能替代任何权威过滤。

Typed comparison 与 access path 组合采用 [ADR-0014](adr/0014-typed-predicates-and-composable-access-paths.md) 和 [ADR-0020](adr/0020-typed-numeric-range-codec.md)：公共谓词冻结等值、有序比较和 string prefix 语义；算法无关 constraint 表达 predicate/bounded-range/valid-time；Planner 已能稳定选择单路径、同字段 bounded range、同 ID 域候选交集或关系端点 seek。number range 的 query bound、provider key、统计估算和权威 evaluator 共用精确十进制 `OrderedNumber`，不经 `f64`；string/number 类型域隔离，只有 descriptor 同时声明 `Range` 与 `NumericRange` 才能产生数值候选。Engine 的 `scalar_access` 子模块集中边界规范化与能力选择，执行、关系 seek 保持独立。

## 验收门禁

- tokenizer/parser：大小写、空白、转义、参数、非法 token、尾随语句、深度和长度限制。
- binder：未知 label/alias/field、参数缺失/类型错误、future snapshot、limit 上限。
- planner：tenant filter 永远存在，双时态算子顺序固定，单路/交集/双向关系 seek 成本选择与 plan digest 稳定。
- executor：Claim/Resource 单节点与 `SUBJECT`/`OBJECT`/`EVIDENCED_BY`、`COUNT(*)`，跨租户 canonical ID/Evidence、历史 snapshot、tombstone、状态过滤、关系 seek 整组回退、稳定 limit、scan/join 超预算。
- explain：非 ANALYZE 不读数据；ANALYZE 的 actual rows 与返回结果一致且不泄漏行。
- HTTP E2E：鉴权、参数化查询、time travel、relationship/count、explain、checkpoint/backup/重启后结果一致。

## 后续兼容层

group 聚合、GraphRAG/verify procedure、写查询、gRPC/Arrow 和完整兼容测试必须逐项进入支持矩阵。在对应 parser、binder、planner、权限和 oracle 测试完成前保持 Unsupported，不使用字符串替换或隐式 REST 转发冒充查询语言实现。

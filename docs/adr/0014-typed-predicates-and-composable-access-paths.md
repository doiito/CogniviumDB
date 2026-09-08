# ADR-0014：Typed predicate 与可组合访问路径

状态：Accepted（typed predicate、current Claim exact、Resource exact/range/prefix/temporal、最多三路同 ID 域交集与关系端点 seek 已实现；typed number ordered codec 待实现）

## 背景

查询 Binder 当前只表达等值谓词，物理计划只选择一个 Resource exact candidate。底层 SPI 已声明 Exact、Range、Prefix 和 Temporal 能力，Claim current 索引也可提供 subject/predicate/status 等值候选，但这些能力无法由统一 Planner 组合。继续为每个 provider 写执行器分支会把算法配置泄漏到 AST，并使关系查询、时态查询和候选交集产生不同的安全协议。

## 决策

### 1. 冻结 typed predicate 语义

公共 AST/BoundQuery 新增版本化 `PredicateOperator`：`Equal`、`LessThan`、`LessThanOrEqual`、`GreaterThan`、`GreaterThanOrEqual`、`StartsWith`。语法分别为 `=`、`<`、`<=`、`>`、`>=` 和 `STARTS WITH`，继续只允许参数或受限 literal，不接受表达式求值、函数、正则或隐式类型转换。

- Equal 使用 JSON typed equality；number、string、bool、null 不互转。
- 有序比较只允许双方同为 number 或同为 string；number 使用有限数值全序，string 使用 UTF-8 code point 顺序。
- StartsWith 只接受 string。
- object/array/null 的有序比较、非有限 number、类型不匹配在 bind 阶段失败。
- `AND` 保持确定性合取；尚不引入 `OR`/`NOT`，避免候选并集和三值逻辑在没有完整 TCK 前进入公共兼容面。

Logical/physical digest 必须包含 operator，防止同参数值的不同语义共享计划。

### 2. Provider-neutral 约束

把单个 `predicate_ordinal` 提升为算法无关 `AccessConstraint`：

- `Predicate { ordinal }`：由一个 bound predicate 产生；
- `Range { field, lower, upper }`：Planner 可合并同 alias/field 的上下界；
- `ValidTime`：来自 QueryContext，不伪装成用户字段谓词。

`AccessMethod` 扩展为 ExactLookup、RangeLookup、PrefixLookup、TemporalLookup。Candidate 声明 entity/alias、constraint、量化 cardinality/cost、watermark 和逻辑 index role，不携带 provider ID 或算法配置。Engine 只为 descriptor domain、capability、字段 codec 和 snapshot 一致性均满足的 handle 提供 candidate。

### 3. 候选组合与稳定成本

PhysicalPlan 将单个可选 access path 改为有序 `access_paths`：

- 比较 authority scan、每个单路径，以及最多三个互不重复约束的 `CandidateIntersect`；
- 只在估算总成本严格更低时选择索引，平局选择 authority scan；
- 路径按 method、alias、field/ordinal、logical role 稳定排序，选择不依赖注册顺序；
- 合并 range 不得放宽任一原始谓词；矛盾边界可直接生成 EmptyResult，但仍记录 tenant/snapshot proof；
- 统计目录提供 exact frequency、ordered min/max/NDV 与 bounded range/prefix estimate；缺失统计使用保守成本，不凭固定选择率强行走索引。

初版交集只处理同一 entity row ID 域。跨 Claim/Resource 的关系不是 candidate set 交集，而是 join 端点 access：Planner 可为 Claim 或 Resource build/probe 端选择候选，再执行既有 authority-safe join。

### 4. 执行协议

统一 IndexAccessExecutor 将 SelectedAccessPath 翻译为 IndexQuery，逐路径完整取得候选，并以排序 ID set 做交集。任一路径 stale、domain/snapshot 不符、返回重复/非法 ID、失败或超预算时，丢弃整个组合并回退对应 entity authority scan/join；禁止保留部分交集。

对 Claim candidate 回到 `state.claims`，复核 tenant、current snapshot、valid time、可见状态和全部 predicate；对 Resource candidate 使用现有完整复核。关系端点候选在 join 前复核，Evidence 引用授权不受候选影响。COUNT、ORDER BY、SKIP、LIMIT 永远位于权威复核之后。

每个查询 clone 所选 logical index role 对应的 Arc handle 作为 reader lease。generation 切换不改变进行中的查询，实际 watermark 再验证。Trace 记录 selected methods、`CandidateIntersect`、每一路径候选数、交集后数量、actual operator 和单一稳定 degradation code，不公开 provider 内部错误。

### 5. 首轮实现范围

首轮纵向切片必须完整交付：

- Resource string Range/Prefix、ValidTime，以及多路径交集；
- Claim subject/predicate/status ExactLookup；
- 单节点与 SUBJECT/OBJECT 关系 Resource 端点候选下推；
- number 比较的 authority 执行语义；在 typed ordered codec 完成前不得用字符串编码的 range provider 加速 number；
- current snapshot 索引路径，历史 snapshot 明确 authority scan；
- 参数化语法、Explain/Analyze、restart 与 HTTP E2E。

后续 typed scalar codec 扩展 number/time range 时复用同一 AccessMethod，不修改查询语义。

## 被拒绝方案

- 为 Range/Prefix 增加新的 REST-only filter：无法参与 Cypher join 和统一优化。
- 把 number 转十进制字符串后使用字典序 range：会漏候选并返回错误结果。
- 对每个 predicate 固定选择率：在偏斜分布上会持续选错计划。
- 允许部分候选组合失败后继续：交集会漏行。
- 将 valid time 作为普通 attribute：无法证明系统级双时态语义。
- 在首轮同时加入 OR/NOT：需要候选并集、NULL 三值逻辑和更大的兼容测试面。

## 验收门禁

- Lexer/parser/binder 覆盖全部 operator、参数类型、转义、非法组合和 digest 区分；
- 每种 access method 与 authority scan 做 string/number/bool、边界、空集、排序、分页、COUNT 差分；
- CandidateIntersect 覆盖输入顺序无关、重复抑制、一个分支失败整组回退和预算；
- Claim/Resource 跨 tenant 污染不能进入结果；关系下推与未下推 join oracle 一致；
- current/restart 使用索引，historical 使用 authority；
- 10k 偏斜数据报告 exact/range/prefix/temporal/intersection 与错误计划回退的 P50/P95/P99；
- 完整 clippy、workspace tests、架构检查和 HTTP E2E 通过。

## 实现进度

- 已完成：typed predicate 语义；current-snapshot Claim exact 与 Resource exact/range/prefix/temporal candidate；1..3 路同 entity/alias/domain 约束的稳定成本枚举与 `CandidateIntersect`；每路候选数 trace；任一分支失败整组 authority fallback；tenant/snapshot/valid-time/tombstone/全谓词权威复核；restart 与 HTTP E2E；10k 性能基线。
- 待完成：`SUBJECT`/`OBJECT` 关系两端 access path 与 join 成本组合；同字段上下界合并；typed number ordered codec；100k/并发/冷缓存认证。

## 后果

查询语义、候选能力、成本选择和具体算法保持四层分离，新索引可以通过 capability 与 codec 接入。代价是 BoundPredicate、统计目录和执行 trace 发生版本化扩展，所有现有 executor 必须共享 typed predicate evaluator；范围统计与候选交集需要独立预算，不能复用单路径扫描计数掩盖内存成本。

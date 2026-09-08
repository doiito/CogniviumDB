# ADR 0021：同字段范围约束合并

- 状态：Implemented
- 日期：2026-09-08

## 背景

Planner 当前把每个 `<`、`<=`、`>`、`>=` 谓词分别建模为单侧 `Predicate` access constraint。对于 `rank >= 7 AND rank < 10`，它只能选择一个单侧范围后权威过滤，或执行两次 lookup、把两个较大的 ID 集拉回 Engine 再求交。底层 typed Range envelope 已能同时表达上下界，因此这两种计划都做了不必要的 provider 调用、候选复制和交集工作。

合并必须是语义保持的 provider-neutral 优化：不能让 Planner 携带具体 B-tree 配置，不能把统计估算当作正确性证明，也不能因某个 generation 缺能力而漏行。

## 决策

### 1. 版本化 bounded constraint

公共查询计划增加：

```text
AccessConstraint::Range {
  field,
  lower_ordinal?,
  upper_ordinal?
}
```

ordinal 引用 `BoundQuery.predicates`，值、类型和开闭语义仍只有一份真相；`>`/`>=` 只能作为 lower，`<`/`<=` 只能作为 upper。约束至少有一个边界，字段、alias、entity 和 string/number 类型域必须一致。Physical digest 已包含 logical digest 和 constraint，因此参数值与所选边界都进入可复现计划身份。

### 2. 规范化算法

Engine 在生成统计候选前，按 `(entity, alias, field, scalar_type)` 对可索引范围谓词分组：

- lower 选择值最大的边界；值相等时 exclusive 比 inclusive 更严格；再以较小 ordinal 稳定决胜；
- upper 选择值最小的边界；值相等时 exclusive 比 inclusive 更严格；再以较小 ordinal 稳定决胜；
- 同组多个同向谓词折叠为最严格的一个；同时存在 lower/upper 时生成一个 bounded `Range` constraint；
- number 与 string 不合并；Exact、Prefix、Temporal 和不同字段继续作为独立 candidate；
- 若 capability/watermark 不满足，整个范围组不产生索引候选，查询继续走 authority path。

最严格边界蕴含被折叠的同向边界；Engine 返回前仍复核全部原始谓词。矛盾区间的 bounded provider 查询确定返回空集，统计估算为零；本轮不新增独立 `EmptyResult` 算子，避免绕过 tenant/snapshot/capability proof。

### 3. 共享 access-spec 模块

新增 `src/engine/query/scalar_access.rs`，集中负责：

- predicate → capability/watermark access spec；
- typed range 分组、边界严格度比较和 constraint 规范化；
- scan/catalog 两条统计路径共享的 constraint → predicate ordinal 展开。

`query.rs` 只编排统计与执行，不再复制两遍逐谓词 candidate 构造循环。实际 provider 调用仍在既有 `access.rs` session 中，关系端点逻辑仍在 `relationship_access.rs`，避免把规划、执行和 join 职责重新揉进单文件。所有 Rust 文件继续受 3,000 行门禁约束。

### 4. 成本与统计

authority-scan 统计用合并约束引用的全部边界直接过滤可见 Resource。增量目录对同一字段执行一次同时带 lower/upper 的 typed range frequency；number 继续复用精确 `OrderedNumber`，string 继续复用稳定字符串序。候选成本按 bounded 估算计算，不再把两个相关谓词按独立分布相乘。

Planner 在接受 candidate 时重新验证 ordinal、方向、alias、field、类型和 method。Executor 把两个 ordinal 编码成一条 `IndexQuery::Range`，根据类型要求 `Range` 或 `Range + NumericRange` capability。provider 返回后仍执行 tenant、current snapshot、valid time、tombstone 与全部 predicate 权威复核；任何 stale、错误、预算或 candidate contract 失败仍整组回退。

## 被拒绝方案

- 在 scalar provider 内观察连续两次请求并自行合并：provider 看不到逻辑合取，也会破坏请求隔离。
- 保留两个单侧 lookup，只优化 Engine 交集容器：仍复制大候选集，且成本模型继续误判相关谓词。
- 把 typed bound 值复制进 physical constraint：造成 BoundQuery 与计划两份值真相，增加参数和 digest 漂移风险。
- 不做 capability 检查，仅因当前二进制支持 bounded range 就使用旧 generation：旧代际可能没有对应 typed posting。
- 看到矛盾谓词直接无条件返回空：缺少完整 binder/TCK 前，不能绕过 tenant、snapshot 和类型证明。

## 验证

- 规范化单元测试：多 lower、多 upper、相等值开闭、输入顺序、string/number 隔离、不同 alias/field、ordinal 越界和非法方向。
- Planner 测试：bounded candidate 可选且 digest 稳定；恶意/损坏 constraint 被拒绝；不同字段仍可 `CandidateIntersect`。
- Engine oracle：string/number 的开闭边界、等值空区间、矛盾区间、大整数、COUNT、排序/分页、跨租户、候选预算、故障整组回退、historical authority 和 restart。
- HTTP E2E 明确检查一条 bounded 查询只产生一次 `RangeIndexLookup`，候选数等于最终窄区间，不出现 `CandidateIntersect`。
- 10k production 基准记录 bounded string/number 的 planned/actual operator、每路候选、权威复核和 P50/P95/P99，并与单侧及 authority 路径对照。
- `fmt`、Clippy、workspace tests、locked production build、架构/禁词门禁全部通过。

实现验收中，`rank >= 7 AND rank < 10` 从单侧 10 个候选收窄为一条 bounded lookup 和 3 个候选；闭区间单点得到 1 个候选，矛盾区间得到 0 个候选。10k production 基准中，bounded string 与 bounded number 均为一次 lookup、1 个候选、1 行权威复核，P50 分别为 5 µs 和 1,923 µs。完整发布门禁的可复现命令和结果保存在测试与性能文档中。

## 后果

同字段范围成为一个算法无关、可校验、可估算的 access unit；未来持久 B-tree、bitmap range、learned range 或远程索引可直接接收同一 envelope。公共 `AccessConstraint` 增加一个序列化 variant，所有 Planner/Executor 必须 fail-closed 处理；统计依赖仍可能受高 NDV 解码成本影响，但不会改变结果语义。

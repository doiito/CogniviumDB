# ADR 0019：统计目录的字段范围读取与关系度聚合

- 状态：Accepted
- 日期：2026-09-08

## 背景

ADR 0017 消除了统计写入的全量克隆，ADR 0018 将 Claim exact 变为真实倒排查找。复测后，10k 关系索引计划仍有约 3.5 ms P50。剖析数据结构可知，瓶颈已转移到规划统计读取：

- frequency 的键已经按 `(domain, field, value)` 存在 `BTreeMap`，但 prefix/range/temporal 估算仍从映射起点遍历所有字段再过滤；
- `average_claim_degree_milli` 每次规划都遍历全部 identity degree 求和。

这使一个只访问 2 条权威记录的索引查询，在执行前仍做与租户高基数统计规模相关的工作。

## 决策

1. frequency 读取使用现有复合键的有序前缀。迭代器从 `(domain, field, "")` 做 B-tree range seek，并在 domain 或 field 改变时停止；prefix/range/temporal 的公开语义保持不变。
2. `TenantStatistics` 增加可选的 `identity_degree_total`。新目录从 `Some(0)` 开始；Claim identity delta 在 ADR 0017 的 preflight 中根据受影响键的旧值与新值 checked 计算总量，和单键计数在同一次原子提交中更新。
3. 为兼容旧 checkpoint，持久字段使用缺省 `None`。读取 `None` 时从现有 map 求和；第一次实际 identity 变更后写回 `Some(total)`。因此不提升统计 schema version，也不要求离线迁移。
4. degree map 继续保留，既用于 distinct identity 数，也用于精确增量与校验；聚合值只是可重建的规划加速数据。

## 复杂度

- 单字段 frequency 枚举：从 O(tenant frequency keys) 变为 O(log keys + distinct values for field)。
- average degree：新数据为 O(1)，旧 checkpoint 首次读取最坏 O(identity keys)。
- Claim 统计更新：仍为 O(changed identities × log keys)，只增加常数级 checked aggregate 运算。

## 验证

- 测试覆盖字段范围不跨 tenant/domain/field、聚合增删替换、旧 checkpoint 的 `None` 回退，以及失败不改变 aggregate/digest。
- 全量 workspace、Clippy、架构、E2E 通过后，再以相同 10k+10k、100 轮 production 基准记录最终分位。

## 后果

统计目录的读写复杂度都与本次查询或变更涉及的键相关。可选聚合引入一个可重建字段；若未来增加更多统计摘要，应沿用“权威明细 + 可校验聚合”的模式，而不是在规划器中重新全量遍历。

# ADR 0017：增量统计的原子原地更新

- 状态：Accepted
- 日期：2026-09-08

## 背景

查询规划依赖按 tenant、domain、field/value 和关系 identity 维护的精确增量统计。既有 `replace` 为了保证失败不留下部分更新，会在每次写入前克隆该 tenant 的全部统计映射。10k 高基数关系数据基线中，Resource 写入 10,000 条耗时 6.466 秒，而随后 Claim 写入 10,000 条耗时 294.203 秒；Claim 同时引入多个高基数字段与 identity degree，使全量克隆退化为随租户基数平方增长的写放大。

统计仍必须满足以下约束：任一计数器不得下溢或溢出；一次 replace 要么完整生效，要么完全不改变目录；tenant/domain 隔离、确定性摘要、恢复序列化格式和现有查询估算语义不得改变。

## 决策

`StatisticsCatalog::replace` 改为两阶段的 O(变更字段数) 更新：

1. 将 before/after 规范化为一个 `StatisticsDelta`，分别聚合 row、field/value frequency 和 Claim identity degree 的有符号变化；相同键的删除与新增在 delta 中抵消。
2. preflight 只读当前 tenant 统计，对 delta 涉及的每个计数执行 checked arithmetic。任何缺失、下溢或溢出立即返回稳定错误，此时目录没有发生写入。
3. 仅当全部 preflight 成功后取得 tenant 的可变 entry，以预计算的新计数原地提交。frequency 与 identity 的零计数继续删除；domain row 的零计数继续保留，从而维持既有序列化与摘要语义。

提交阶段不包含可失败算术，不调用 provider、存储或序列化边界，因此 preflight 成功后不会出现部分提交。目录 schema version 不变，旧 checkpoint 可直接恢复。

## 模块边界

- `StatisticsDelta` 只负责从文档构造规范化变化集，不读取目录。
- `PreparedStatisticsDelta` 只保存 preflight 后的新计数，是提交阶段的唯一输入。
- `StatisticsCatalog` 保留公开查询与持久化边界；优化不会泄漏到查询规划器或写事务编排层。
- 实现继续保留在独立 `statistics.rs` 模块，并受单文件 3,000 行门禁约束。

## 验证

- 单元测试覆盖新增、替换、删除、同值抵消、缺失计数下溢，以及失败前后 digest 完全一致。
- 全量 workspace 测试、Clippy、格式、架构门禁和 E2E 必须通过。
- 使用相同 production 构建、10,000 Resource + 10,000 Claim 数据与 100 次双向关系查询重跑基准；报告优化前后写入耗时，并保留索引结果对 historical authority oracle 的逐轮相等校验。

## 后果

写入复杂度不再随该 tenant 的历史唯一值数量线性放大。代价是实现需要显式维护 delta/preflight/commit 三个小型结构，并为所有计数类型保持相同的 checked arithmetic 规则；这由集中辅助函数与原子性测试约束。

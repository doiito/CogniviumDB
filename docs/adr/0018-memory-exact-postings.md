# ADR 0018：内存 Claim provider 的精确倒排表

- 状态：Accepted
- 日期：2026-09-08

## 背景

关系端点计划需要在 current Claim 上按 `subject` 或 `object_resource_id` 精确定位。provider 虽声明 `Exact` 能力，但既有实现通过遍历全部 document 并比较 field/value 完成查询。10k 双向关系基准中，每个结果只需复核 2 行，但 Claim 端 exact 仍遍历 10,000 条记录：SUBJECT 索引计划 P50 为 6.673 ms，对应 authority oracle 为 7.213 ms；OBJECT 索引计划 P50 为 5.462 ms，对应 authority oracle 为 8.362 ms。访问路径在语义上正确，但复杂度与 capability 名称及生产扩展目标不匹配。

## 决策

内存 Claim provider 增加 provider 内部的精确倒排表：

```text
(tenant, field, value) -> ordered set<ResourceID>
```

- builder 与增量 apply 共用同一维护路径；Upsert 先移除旧 document 的全部 posting，再添加新 posting，Delete 只移除旧 posting。
- Exact 查询在读锁持有期间进行单键查找，只复制命中的 ResourceID；CandidateSet 仍拥有独立、排序且去重的 ID 集，不把锁或 provider 内部引用泄漏到 SPI 边界。
- FullText 与 VectorKnn 保持既有实现和排序语义；本决策不伪装成它们的算法优化。
- apply 在取得写锁后先验证整个 delta batch 的 watermark 单调性，再执行不再失败的 document/posting 变更，避免 batch 后段错误造成部分写入。
- verify 同时检查 document 到 posting、posting 到 document 两个方向及空 posting，防止 Upsert/Delete 漂移。

这是 provider 私有数据结构，不改变 `Index`/`MutableIndex` SPI、descriptor、format version 或持久恢复格式。内存 generation 会从 authority state 重建，因此无需制品迁移。

## 复杂度与资源

- Exact：由 O(tenant documents) 降为 O(log posting keys + matches)。
- Upsert/Delete：O(document fields × (log posting keys + log IDs))。
- 内存：增加每个可索引 scalar field 的 posting key 与 ResourceID 引用；`IndexStatistics.bytes` 将把 field 和 posting 的估算字节纳入报告。
- 并发：查询继续持有共享读锁，增量维护持有独占写锁；CandidateSet 构造前释放读锁，避免下游权威复核延长锁生命周期。

## 验证

- provider 单元测试覆盖 tenant 隔离、exact 命中、覆盖写移除旧 posting、Delete 和双向 verify。
- 非单调 batch 必须失败且前后 watermark、document、posting 均不变化。
- 全量 workspace 测试、Clippy、架构门禁与 E2E 必须通过。
- 在 ADR 0017 优化后的相同 production 构建与 10k+10k 数据上重跑 100 轮双向关系基准；结果继续逐轮等于 historical authority oracle，并记录 P50/P95/P99、candidate、扫描和 join 行数。

## 后果

内存开销增加，但把 production current Claim 的精确查询从伪精确全扫变成真实 access path，也使任何后续 provider 能在不改变查询执行器的前提下替换该算法。范围、前缀、全文与向量的独立优化仍由各自 capability/provider 决定。

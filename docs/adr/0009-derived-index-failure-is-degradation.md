# ADR-0009：派生索引同步失败进入精确降级与自动重建

状态：Accepted

## 背景

WAL 和权威存储提交后，派生索引可能因 delta overlay 上限或局部损坏拒绝更新。把数据库整体设为 not-ready 会错误地将可重建加速结构故障提升为事实不可用；继续使用落后索引则会产生静默 false negative。

## 决策

对每个索引独立收集 delta apply 结果。持久派生索引失败时立即从 runtime 读路径移除，使用当前权威 snapshot 构建的精确 oracle 替换，并合并进入有界 rebuild queue。maintenance runner 通过正常 durable generation build 和 CAS activation 自愈。只有精确 fallback、WAL 或权威存储失败才降低数据库 readiness。

自动维护使用确定性 idempotency key，可在任意崩溃点重试。配置与数据不兼容进入显式 blocked 状态，不进行无上限重试。

## 结果

查询正确性和 durable write availability 优先于派生索引可用性。代价是降级期间 CPU 成本提高、需要维护队列和额外观测；容量型 backpressure 必须基于真实规模与磁盘探测逐步启用，不能用不可验证的阈值替代。


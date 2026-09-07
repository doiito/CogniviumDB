# ADR-0008：索引制品采用 catalog 先行的两阶段回收

状态：Accepted

## 背景

索引 catalog 与文件系统无法组成单一原子事务。若先删除文件再提交 catalog，崩溃会留下仍标记为 retained、实际却无法回滚的 generation；若立即删除 retired 文件，并发 reader 也可能失去正在使用的底层资源。

## 决策

回收分为两个阶段：先在 WAL 中把满足策略且无 `Arc` reader lease 的 generation 持久化为 `reclaimed`，提交成功后再把不可变制品原子移动到 quarantine。quarantine 达到独立 grace 后才受限 purge。backup、activation、rollback 和 reclaim 由同一个 management commit lock 串行化。

`reclaimed` 是不可回滚终态。catalog 提交后的文件移动失败视为物理清理待办，而不是事务回滚；恢复或后续 maintenance 可安全重试。这样所有崩溃点都优先保证查询和回滚语义不被虚假承诺。

## 结果

代价是短期 orphan/quarantine 空间和额外 maintenance 状态。收益是无需分布式事务即可得到 fail-closed 生命周期：活跃查询不失效，catalog 不引用已删除的可回滚制品，物理删除具有 grace、预算和审计边界。


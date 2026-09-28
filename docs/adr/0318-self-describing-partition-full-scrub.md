# ADR 0318：自描述六文件 FullArtifact Scrub

- 状态：Implemented
- 日期：2026-09-28
- 关联：ADR-0314、ADR-0316、ADR-0317

## 决策

FullArtifact证明不得依赖构建进程遗留的`PartitionedGenerationPlan`。双data range cursor改持各自ReadPlan；Point Route
反向验证器同样只持FP32 ReadPlan。兼容构建路径可额外复核BuildPlan中的总decoded bytes，自描述路径则通过逐页wire、
page CRC、完整pages digest、文件长度、页数、记录数和layout digest证明全覆盖，不猜测未持久化的构建统计。

模型阶段分别从partition model envelope及规范配置重开provider；目录和路由使用ADR-0317的自描述reader。组合scrub
在任何可查询对象发布前验证Manifest六文件集合与强摘要、双data逐记录等势、partition assignment、directory双向覆盖、
Point Route到FP32等势单射以及全部跨文件identity。

## 激活约束

Engine只能消费返回`full_artifact=true`的类型化收据。预算计划必须由文件header、Manifest元数据与配置上限重建，并在
payload读取前准入；失败不得降级为跳过assignment、route或hash证明。完成本ADR仍不自动打开format 1.3，必须继续覆盖
Provider build/open、restart和backup restore。

## 实现结果

`PartitionedSelfScrubConfig::memory`只读取固定header并以配置上限计算hash、双模型打开、双data+directory及
route反向验证各阶段峰值，retained为零。执行器按阶段释放量化模型和partition model，并在payload前预扣完整双data
读取预算。真实六文件快照的自描述报告与构建plan报告在data、directory、Point Route证明上完全相同；Manifest seed
错误在payload前拒绝，data预算少1返回`BUDGET_EXCEEDED`。

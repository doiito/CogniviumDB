# ADR-0184：与 Runner 容量无关的恢复包故障门禁

- 状态：Accepted
- 日期：2026-09-15

## 问题

恢复包容量故障测试固定声明 32 GiB emergency reserve，并要求测试卷先有超过 24 GiB 可用空间。全
workspace/all-features 构建会消耗 runner 的同一卷，导致测试在故障注入之前因环境容量断言失败；即使初始
空间位于 24～32 GiB，释放模拟 reservation 后也仍不足以完成预期重试。该测试没有稳定证明目标状态机。

## 决策

测试先在尚未创建数据库的临时父目录读取本次文件系统可用量，并以其一半作为 recovery emergency reserve、
四分之一作为注入后的剩余 headroom。数据库写入后重新读取可用量，要求它仍大于动态 emergency，再用共享
device capacity ledger 保留 `available - headroom`：

测试同时把 Columnar 单文件与 Base 目标上限收紧到 16 MiB；这仍远大于单行夹具，却使前置 Storage 输出
容量准入明确小于动态 headroom。否则默认 16 GiB 单文件安全包络会先触发 Storage 拒绝，无法隔离要验证的
recovery-pack 拒绝计数。

- reservation 存活时，可见 headroom 严格小于 emergency，checkpoint 必须在 recovery-pack namespace
  mutation 前返回 `DEVICE_CAPACITY`，WAL anchor、业务 head 和指标保持不变；
- reservation drop 后，真实可用量仍大于 emergency，同一数据库实例 checkpoint 必须成功且所有容量额度
  归零。

测试保留最低可用空间前提，避免极端满盘环境把正常成功分支误判为实现故障。阈值只存在于测试，不改变生产
默认值、持久格式、错误码或容量算法。

## 门禁

单项测试必须独立通过；随后必须在已经生成完整 all-features target 的状态下重跑全 workspace，证明测试不再
依赖先清空构建缓存。真实 near-full/ENOSPC、延迟分配、物理 HDD、断电和双原生架构仍是独立发布门禁。

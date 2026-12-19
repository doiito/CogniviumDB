# ADR-0184：与 Runner 容量无关的容量与持久化门禁

- 状态：Implemented（物理 near-full/ENOSPC、物理 HDD、断电与原生 ARM64 门禁仍开放）
- 日期：2026-09-15

## 问题

恢复包容量故障测试固定声明 32 GiB emergency reserve，并要求测试卷先有超过 24 GiB 可用空间。全
workspace/all-features 构建会消耗 runner 的同一卷，导致测试在故障注入之前因环境容量断言失败；即使初始
空间位于 24～32 GiB，释放模拟 reservation 后也仍不足以完成预期重试。该测试没有稳定证明目标状态机。

同一根因还会影响并不验证容量策略的 checkpoint、旧格式迁移和备份恢复夹具：生产默认的 16 GiB Columnar
单文件上限会被 Storage 输出准入当作真实最坏情况，而测试记录只有 KiB 量级。测试卷剩余空间变化会使这些
功能测试在业务断言之前返回 `DEVICE_CAPACITY`，造成 runner 容量与测试语义耦合。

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

另外提供 Engine 测试模块私有、可复用的 `bounded_storage_fixture` 配置器，把 Columnar 单文件、缓存行组、
行组、列和 Base 单段上限统一收紧到 16 MiB，并把 Base 目标设为 8 MiB。所有会真实生成 Storage 输出、但
测试目标不是“大文件容量上限”的夹具必须显式使用它；直接打开 `LocalStorage` 的旧格式构造器也使用同一
配置。该配置器仍经过完整生产配置校验和真实容量准入，只缩小测试数据模型声明的最坏输出，不禁用保护、
不注入虚假可用空间，也不改变被测持久化路径。

## 门禁

恢复包故障、catalog checkpoint/backup 和 epoch-2 迁移单项测试必须独立通过；随后必须在已经生成完整
all-features 与 production target、同卷可用空间低于生产默认单文件包络的状态下重跑总体验证，证明测试不再
依赖先清空构建缓存。真实 near-full/ENOSPC、延迟分配、物理 HDD、断电和双原生架构仍是独立发布门禁。

## 实现证据

- `engine::test_config` 提供唯一的 16 MiB Storage 输出夹具配置器，恢复包容量故障、catalog
  checkpoint/backup 和 epoch-2 旧格式构造路径复用同一配置；生产代码与默认配置无变化。
- 三项测试在 `${TEST_BLOCK_DEVICE}` ext4 可用空间约 8.7 GiB、明显小于生产默认 16 GiB 单文件包络时独立通过；随后
  在清理可重建构建缓存后完整 `scripts/verify.sh` 通过，覆盖 production 构建、全功能测试、故障/进程退出、
  ABI/SDK 和多组真实 HTTP E2E。
- 物理 near-full/ENOSPC、延迟分配、物理 HDD、断电以及原生 ARM64 证据未在当前 WSL2 虚拟磁盘环境关闭。

# ADR-0183：Typed Pack 合并读取的同进程因果消融

- 状态：Implemented；clean revision 的 30 对同进程持久 ext4 A/B 通过，物理 HDD 与双原生认证开放
- 日期：2026-09-15
- 前置：ADR-0182

## 问题

ADR-0181 与 ADR-0182 的 Engine 报告分别绑定优化前后提交，能够证明端到端正确性、实际调用数和绝对延迟，
但两次运行的 authority baseline 明显漂移。跨进程、跨时间的 P95 差值会混入共享主机和虚拟块设备噪声，不能
单独证明延迟变化由 typed-pack 合并读取导致。

## 决策

增加一个只在显式 ignored performance test 中执行的持久文件 A/B：

- 使用同一规范 segment、同一持久文件系统和两个独立 `ByteSource`/`SegmentReader`；
- A 臂把 `max_read_extent_bytes` 限制在 128 bytes，强制生产 fragmented 路径；
- B 臂使用 64 KiB 合并上限，强制生产 coalesced 路径；
- pack 大小必须严格位于 `(128, 64 KiB]`，两个 reader 的投影结果、行数和完整性结果必须相同；
- 每个样本内循环固定次数，每对样本交替先后顺序，至少 30 对；fixture 生成、`sync_all`、reader open、
  收据提取和 oracle 检查不计入 timed scope；
- 分别记录 wall、线程执行时间、进程 read syscall、物理读取字节、`ByteSource` 调用/字节以及 bootstrap
  95% paired interval。

该方法不增加生产全局开关，也不绕过生产 decoder。A/B 仅通过已校验的 `ColumnarLimits` 选择既有两条策略，
防止测试专用实现与生产路径发生漂移。

## 判定

保留 64 KiB 策略至少要求：

1. coalesced 每次迭代恰好 1 次 pack source/backend 调用，fragmented 恰好 3 次；
2. 结果与完整性语义逐项一致，所有内存 reservation 在结果释放后归零；
3. paired wall interval 的上界小于 0，或者在目标盘上明确证明 seek 降低收益覆盖读取放大；
4. 报告绑定 clean implementation revision，并声明 filesystem、mount、cache protocol、CRC dispatch 与
   非认证范围。

若共享持久盘不满足第 3 项，策略仍不得宣传为性能优化：应降级为实验性，重新设计阈值或按介质能力选择。
共享虚拟盘报告不能替代真实 CMR/SMR HDD、cold/warm、QD 1/2/4、原生 x86-64 和 ARM64 的发布硬门禁。

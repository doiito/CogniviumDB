# ADR-0402：容量观测按单次采样验证，不假设跨调用稳定

- 日期：2026-10-08
- 状态：按e25f6f7c先行设计以4a2ab512实现；220项专项和严格/交叉门禁通过，新完整组合待验
- 基线：3dc95d0c；INTEGRATION_0400新组合首轮workspace终止

原失败、实际源码/产物与逐阶段结果见[容量观测验证](../FILESYSTEM_CAPACITY_OBSERVATION_VERIFICATION.md)。

## 1. 原失败与实际语义

software.FZQxelF0于03:47:02 UTC开始，静态/工具/严格Clippy及全workspace测试编译
通过；04:10:48 UTC workspace与runner均退出101。失败在resource-governor::filesystem
测试：两个独立statvfs返回144834453504与144834449408，相差4096字节。
该组件66通过、1失败、4忽略；主库、soak/660场Core矩阵和后续交叉/production/SDK/
ABI/MCP/E2E未执行。原日志及受测源码摘要复核保留，不冒充ADR-0400在线测试再次失败。

filesystem_available_bytes调用filesystem_capacity，确实发起新的statvfs。共享磁盘写入/
删除、journal及后台回收可以改变f_bavail；不同时间两个合法样本不应被要求完全相等。
容量观测不是磁盘配额或未来空间保证，不能通过缓存旧样本让该错误断言通过。

## 2. 实现设计及边界

在现有小模块内提取唯一checked capacity_from_blocks纯转换。生产statvfs仍每次实际
读取，使用该样本同一对f_bavail与f_frsize；公开类型、签名、错误code及retryable不变。
filesystem_available_bytes继续委托并只投影该新样本available_bytes，不新增缓存、
重复内核采样、第二套计算、trait选择、环境开关或独立资源根。

allocation unit为0、乘法溢出仍以DEVICE_CAPACITY_OBSERVATION失败关闭；合法0剩余
空间必须返回0，而不是被观测层当成错误。真实容量拒绝仍由原reservation/emergency/
8 GiB验收保护决定，不降低阈值、不放宽数据库near-full或ENOSPC门禁。

## 3. 验证计划

固定样本证明exact bytes=blocks×unit及完整单样本返回值，覆盖0 blocks、非零非二次幂
unit、u64边界、零unit和乘法溢出；两个不同合法样本可以不同，不能混用一个样本的
blocks和另一个样本unit。纯算法只一份，不在测试重写实现oracle。

真实持久目录分别调用两个公开API，每个独立返回合法样本；验证非零unit、bytes对本
次unit整除和两个API各自失败关闭的absent path，而非删除测试或重试到两次相等。
真实共享reservation精准容量边界/并发/回滚及所有resource-governor组件回归；再做
Engine实际容量/资源和制品内存专项、严格/静态/原GCC ARM64交叉及工具门禁。
保存每阶段命令、真实源码及Cargo产物SHA；先提交报告再冻结新HEAD完整重验。

本次是观测合同和夹具纠正，不声称提高磁盘性能、预留空间或修复ENOSPC；原生双架构/
物理HDD/安全/真实模型与长稳门禁不变。ADR-0401仍在独立分支，未合入且未验收。

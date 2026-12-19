# Index Artifact Range I/O 验证记录

- 日期：2026-09-13
- 总账本实现：`c062a8a`
- 开销门禁实现：`dde595f`
- 叶设备证据实现：`9219beb`
- 设计：ADR-0125～ADR-0127
- 原始报告：`performance-reports/2026-09-13-artifact-range-ledger-overhead-ab.json`
- 叶设备报告：`performance-reports/2026-09-13-artifact-range-ledger-leaf-evidence.json`

## 正确性与集成

`index-artifact-local::range_metrics` 为 LocalArtifactStore 创建的 verified-range 与 External scratch
source 保存进程级单调总账本。定向测试覆盖：

- 4 KiB logical read 被 1 KiB governor request 分为四次 backend call，三层 bytes 守恒；
- source 固定长度越界只增加 logical error，不产生 backend call/failure；
- governor 被既有 permit 占满并超时时只增加 logical error；
- 打开后文件截断产生一次 backend zero-progress/EOF failure；
- source 释放后 Store 累计保持，计数到 `u64::MAX` 饱和；
- 八线程共 8,000 次调用、256,000 bytes 与 800 次 failure 精确守恒。

Engine 以嵌套 `index_artifact_range_read` 导出七字段快照。production HTTP E2E 先完成分页全文、分页
向量、generation 切换、损坏 fallback 和 restart，再断言 Store backend calls/bytes 非零；随后只命中
active memtable 的当前、历史和 closure 读取不改变该快照。

## 增量开销 A/B

两臂在同一个已打开的 8 MiB 文件上使用完全相同的 ADR-0124 共通 positioned-read 内核、offset、
缓冲和 checksum。candidate 只额外执行一次 logical call 和成功 backend receipt 的 Store 总账本更新。
测试文件及报告位于 `${PERSISTENT_DIR}` 持久 ext4；完整预热后每样本读取 32 MiB，每组 30 对并交替顺序。

| 读取粒度 | 每臂总字节 | wall 配对均值变化 | 95% 区间 | 预设上界 | 结果 |
|---|---:|---:|---:|---:|---:|
| 32 KiB | 960 MiB | -0.240% | -2.407% ～ +1.727% | +5% | 通过 |
| 1 MiB | 960 MiB | -1.329% | -4.572% ～ +0.755% | +3% | 通过 |

两臂 backend 收据完全相同。candidate 最终为 31,680 logical/backend calls、2,013,265,920 bytes、
零 logical/backend error、零 interrupt、零 short-progress。报告进程 `read_syscalls` 为 63,844，
`read_storage_bytes` 为 0。

本机 schedstat 对部分短样本产生零 execution delta，CPU 相对区间按预设规则保存为 unavailable，
原始 execution/run-delay 样本仍保留；没有以其他时钟替代或对零分母计算。

## 叶块设备证据复测

ADR-0127 将 mount、partition-parent、RAID/LVM slave、leaf 属性和 Linux block stat 统一收口到
testkit 小模块。绑定 `9219beb` 且相关实现路径干净的复测仍使用相同 30 对协议，并在全部计时 arm
之外捕获 suite 级 leaf stat：

| 读取粒度 | wall 配对均值变化 | 95% 区间 | 预设上界 | 结果 |
|---|---:|---:|---:|---:|
| 32 KiB | -0.295% | -3.024% ～ +1.887% | +5% | 通过 |
| 1 MiB | +0.273% | -1.501% ～ +1.837% | +3% | 通过 |

工具从 `${PERSISTENT_DIR}` mount 的 `MAJ:MIN=8:49` 先解析分区 `sdd1`，再绑定父 leaf `sdd`；记录
`rotational=true`、logical block 512 bytes 和 model `Virtual Disk`。suite 的 leaf reads/sectors/
read-ms/io-ms 均为零，进程 `read_storage_bytes` 也为零，但逻辑/backend 工作仍为每臂每组
960 MiB。`ROTA=1` 没有被单独用于认证：工具因 Virtual model 与宿主非独占输出两项稳定拒绝原因，
`physical_hdd_certified=false`。

## 工程门禁

- workspace all-feature 测试通过；根库 173 passed、2 个显式性能项 ignored；
- Index artifact 38 passed、3 个显式性能项 ignored；
- production profile E2E、workspace all-target/all-feature strict Clippy、格式、正式文档和架构检查通过；
- range metrics、range benchmark 与共通 leaf 证据模块分别 166/287/550 行，现有源码均保持
  3,000 行以内；
- 本次共通模块全部 target 通过 `aarch64-unknown-linux-musl` 交叉检查；本机缺少 AArch64 musl C
  sysroot，故全 workspace 原生 ARM64 门禁仍开放，未用局部检查冒充完整认证。

## 结论与边界

零增量快路避免成功请求对 interrupt/short/failure counter 做无意义 CAS；持久 warm 消融在预设门槛内，
因此保留精确共享账本。当前 mount 为 `${TEST_BLOCK_DEVICE}` ext4，设备模型是 Virtual Disk，主机不独占且计时
段物理读取为零。本记录不证明物理 HDD 延迟/吞吐，不授权 `io_uring`、Direct I/O 或压缩默认切换。
完整裁决仍需独占旋转盘 cold/warm/mixed、P95/P99 和原生 x86-64/ARM64 结果。

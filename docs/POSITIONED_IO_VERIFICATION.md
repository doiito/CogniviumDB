# Positioned I/O 共通内核验证记录

- 日期：2026-09-13
- 实现提交：`6cd088f`
- 设计：ADR-0124
- 原始报告：`performance-reports/2026-09-13-positioned-io-kernel-ab.json`

## 验证对象

候选为 `common::positioned_io::read_exact_at`，基线为本次收口前等价的 inline
`FileExt::read_at` 完整读取循环。两臂共享同一个已打开文件、相同 offset 序列、相同输出缓冲和
校验和；候选另外生成 backend call/bytes/interrupt/short-progress 收据。测试文件和报告均位于
`${PERSISTENT_DIR}` 持久 ext4，不使用 `/tmp` 或 tmpfs。

测试在显式完整预热后，分别以 32 KiB 和 1 MiB 读取粒度，每个样本读取 32 MiB，每组执行 30 对，
样本内基线/候选顺序交替。报告保存原始 wall、当前线程 schedstat、进程 I/O、环境与全部候选收据。

## 结果

| 读取粒度 | 每臂总字节 | 基线 wall P95 | 候选 wall P95 | 配对均值相对变化 | 95% 区间 |
|---|---:|---:|---:|---:|---:|
| 32 KiB | 960 MiB | 865.5 µs | 907.5 µs | -0.940% | -3.412% ～ +1.033% |
| 1 MiB | 960 MiB | 777.0 µs | 794.8 µs | +0.055% | -1.741% ～ +1.661% |

32 KiB 候选累计 30,720 次 backend call 和 1,006,632,960 bytes；1 MiB 候选累计 960 次 call
和相同字节数。两组 `interrupts`、`short_progress` 均为零，结果 checksum 完全相同。全报告进程
`read_syscalls` 为 63,844，`read_storage_bytes` 为 0。

本机 schedstat 对部分短样本返回零 execution delta；严格统计器因此将 CPU 相对区间保存为
`null` 并附原因，而不是以零分母计算或替换成进程 CPU。原始 execution/run-delay 分布仍保留。

## 功能与集成门禁

- 共通状态机 seam：完整/空读、短进展、`Interrupted`、零进展、错误前收据与 offset overflow；
- Storage 和 artifact adapter：governor 1 KiB 分块、逻辑/后端/设备三层守恒、截断失败及资源归零；
- artifact usage 旧 JSON 缺少新字段时默认零；
- `cargo test --workspace --all-features` 全通过；根库 173 passed、2 个显式性能项 ignored；
- production profile E2E、正式文档、架构检查、格式检查与 workspace all-target/all-feature strict Clippy
  全通过。

首次全量回归在共享主机负载下使 external-sort 的正确性测试撞到 5 秒测试 deadline。该测试并不
验收 deadline，夹具改为 30 秒后单项与全量回归通过；生产 deadline 和专门 deadline 测试未改动。

## 结论与限制

共通内核在本次 warm 软件消融中没有观察到明确回归，且消除了两份错误处理循环并补齐可归因收据；
因此保留实现。它没有改变生产 backend，也不证明 HDD 吞吐或尾延迟提升。

当前介质由环境报告识别为 `${TEST_BLOCK_DEVICE}` 上的 ext4、设备模型为 Virtual Disk，主机不独占，计时段
物理读取为零。因此该报告不能用于启用 `io_uring`、Direct I/O、改变 read-ahead 或声称物理 HDD
认证。后端选择仍需在独占旋转盘上执行 cold/warm 点查、MultiGet、scan 和 query+maintenance，
采集 leaf block delta，并在原生 x86-64/ARM64 上各完成 30 对与 P95/P99、资源和取消门禁。

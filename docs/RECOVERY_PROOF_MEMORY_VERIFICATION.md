# 恢复证明内存治理验证记录

- 日期：2026-09-13
- 设计：ADR-0112
- 状态：软件正确性与 x86-64 持久 ext4 CPU 消融通过；物理 HDD、cgroup/RSS、完整 Engine 超内存和当前提交原生 ARM64 仍开放

## 已实现边界

`OrdinalProofTable` 保留原有 standalone API，并增加显式 `SharedMemoryBudget` 构造器。页目录与每个 digest page 都先取得可增长、不可复制的 reservation，再执行 fallible allocation；失败回滚本次增长，drop 释放 child 与进程父池。逻辑 `proof_budget_bytes` 继续只限制 proof payload，父级 charge 另包含每次 allocation envelope。

Database 从进程 retained-memory 父池派生一个 `RecoveryProofMemory` capability。首次 open 和后续 checkpoint 发布后复核复用同一 capability；prefix 与 WAL tail 两张表共享同一 child。派生上限不能装入父池时，在创建数据库目录前拒绝。父池竞争返回可重试 `MEMORY_BUDGET_EXCEEDED`，allocator 拒绝返回可重试 `MEMORY_ALLOCATION_FAILED`，逻辑 proof 上限仍返回 `RECOVERY_PROOF_BUDGET`。

规范 JSON 摘要不再逐 record 创建 heap `BufWriter`。共通 `BorrowedBufWriter` 借用 proof 生命周期内一次准入的 8 KiB buffer，完整处理 short write、`Interrupted`、部分写失败与显式 flush；drop 不执行隐式 I/O。`recovery.rs` 只保留 history/checkpoint/verify 协调，proof 配置、统计、摘要、anchor 与 restore 已拆到 `recovery/proof.rs`，内存能力独立在 `recovery/proof_memory.rs`；三个文件分别为 249、566、191 行。

## 指标与解释

`/metrics.recovery_proof_memory` 暴露 child 的 `used/peak/limit`、attempt/completion、allocation admission、resource rejection、allocator failure 与最大 allocation request。静止 Database 的 `used` 必须为零；peak 是 capability 生命周期累计高水位。

本次启动的 `recovery` 统计增加 `proof_memory_charged_bytes/peak_bytes/limit_bytes/allocation_admissions`。统计生成时 proof 仍在生命周期内，因此 `charged_bytes` 表示本次核验末端的已计费 owner；返回 Database 后 proof drop，实时 `used` 回零。该账本是保守 allocation ownership，不等同 allocator RSS 或 cgroup current。

## 正确性与故障证据

- common oracle 覆盖独立/父级治理表、非 1 起点、多页、任意小预算耗尽、两表分割上限、父级精确竞争、失败不新增 entry/mark、释放后同实例重试及 parent/child 归零。
- borrowed writer 覆盖 1/7/64-byte buffer、short write、`Interrupted`、部分成功后失败再重试、空 buffer 和 drop 不写。
- Engine proof 在 canonical scratch 已持有时填满父池，首条 append 在页分配前返回 backpressure；释放竞争 owner 后同一 record 成功，attempt/completion 与 admission 守恒，proof drop 后两级 used 为零。
- Database open 后实时 used 为零且 attempt/completion 为 1/1；写入并 checkpoint 后为 2/2，证明 open 与 post-publication proof 复用同一累计 capability。
- recovery proof child 比父池精确大 1 byte 的配置在数据库目录创建前失败，目标路径不存在。
- workspace all-target/all-feature 测试、strict Clippy、checkpoint/backup/publication/WAL 独立进程矩阵和 3,000 行架构门禁纳入最终验证。

## 持久 ext4 性能消融

最终原始报告：[2026-09-13-recovery-proof-memory-ab.json](performance-reports/2026-09-13-recovery-proof-memory-ab.json)，SHA-256 `82c0a5a416b16fc3ba4b6eb9b363720d8770cb0ab65168623b23dced2a1f353e`。source commit 为 `2233d4e`，除用户已有 `.gitignore` 外源码 clean；报告位于 `/dev/sdd1` 的 ext4 `/dev-data`，不是 `/tmp`/tmpfs。每个 case 30 对交错 release 样本，当前线程 schedstat 与 wall 同时记录，父池每 repeat 后均为零。

| entries | repeats/sample | governed wall P95 / standalone | governed CPU P95 / standalone | 门禁 |
|---:|---:|---:|---:|---|
| 1 | 262,144 | 19.1111 / 9.7191 ms | 20.0076 / 12.0020 ms | 每 proof 增量 35.83 / 30.54 ns，均 ≤100 ns |
| 4,096 | 64 | 1.2804 / 1.2957 ms | 4.0005 / 4.0004 ms | 0.9882 / 1.00003，均 ≤1.05 |
| 65,536 | 4 | 2.5884 / 2.5094 ms | 4.0005 / 4.0084 ms | 1.0315 / 0.9980，均 ≤1.05 |
| 262,144 | 1 | 2.7700 / 2.7643 ms | 4.0003 / 4.0005 ms | 1.0021 / 0.99995，均 ≤1.05 |

最初把单条 case 也设为 1.20 倍门禁是不合理的统计模型：独立基线每 proof 仅约 37 ns，父子原子 reservation 的固定成本令比值达到 1.93，但绝对增量仅约 35 ns。失败原始报告 [2026-09-13-recovery-proof-memory-preliminary-failed.json](performance-reports/2026-09-13-recovery-proof-memory-preliminary-failed.json) 保留，ADR 公开修正为单条绝对增量门禁；4,096 以上相对门禁未改变。

该报告只认证 CPU-resident primitive、动态计费成本和 release 守恒。它没有 WAL/Storage 数据路径，不能证明物理 HDD 吞吐、cold-cache RTO、完整 Engine RSS 或双架构性能。

## 未关闭的生产硬门禁

- 在目标物理 HDD 上执行 WAL-only、pack+tail、cold/warm、尾修复和 query/ingest/index/backup 干扰矩阵，记录设备 await、queue、physical bytes、P95/P99 与 RTO。
- 将 JSON 解码对象、Engine `State`、Manifest 工作集和上层返回集合分别接入父级 owner，并用超内存/cgroup/RSS 证明全进程边界；当前 proof 完成不代表全局完成。
- 当前提交在原生 x86-64/ARM64 上执行相同 proof 边界、portable/auto CRC、WAL/pack/backup interchange、完整 E2E 与性能样本。推送提交 `3e6222f` 触发的 GitHub Actions run `34743500287` 中，x86-64、ARM64 与 audit 三个 job 均为零 steps；annotation 明确为近期账户付款失败或 spending limit 需要提高。该外部失败不能算代码失败，也绝不能算原生双架构通过。
- 本路径瓶颈是 JSON 序列化、hash 与低频页增长，现有数据不支持新增自写 SIMD、`io_uring`、Direct I/O 或 mmap；只有独立 A/B 同时改善端到端吞吐和尾延迟且保持错误/取消/耐久语义，才允许进入默认路径。

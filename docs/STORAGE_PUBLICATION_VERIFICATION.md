# Storage 发布耐久治理验证

日期：2026-09-11

范围：[ADR-0071](adr/0071-governed-storage-publication-durability.md)

实现：`14671ade74eaf9228dd531d6195e27140df66e32`；基准说明与报告绑定：`a269fb19786de18592a93b1b1321d55276f1a4a1`

## 已实现契约

- `publisher/io.rs` 是发布专用、与 segment/Manifest 格式无关的窄适配层。目标预检、exclusive create、file sync、hard-link、rename、owned temporary remove、既有文件 sync 和 directory sync 都在实际系统调用期间持有 metadata permit。
- `StagedImmutable` 必须持有调用方的 `DeviceIoGovernor`；生产代码不存在绕过治理的可选分支。内容读写按 `max_request_bytes` 分块，commit 保持 `flush/file sync -> no-replace link -> temporary remove -> directory sync`。
- Manifest 保持原 publication fence 顺序。rename 前准入或 I/O 失败可重试且保留旧 generation；rename 后不确定性保持 sticky fence。治理器完成只表示软件操作返回，不冒充介质断电证明。
- 启动恢复在 orphan reconcile 前，以 commit-recovery 分类执行活动 Manifest file sync 和目录 sync；history augmentation 与 range checkpoint 明确分类为 maintenance，不计入 interactive。
- 文件格式、CRC、压缩、摘要和同步次数没有变化；本实现没有启用 `io_uring`、Direct I/O 或新的 SIMD 内核。

## 正确性与故障门禁

`storage-local` production/all-features 共发现 96 项测试：87 项通过，9 项必须显式提供持久路径的性能测试按设计忽略。新增门禁覆盖：

- 3-byte request cap 下 9-byte segment 写入/回读各拆成 3 个 data admission，发布六个 metadata admission，最终字节相同且 in-flight 归零；
- 3-byte request cap 下 Manifest 内容完整分块，四个 metadata admission、publication fence 和最终字节一致；
- governor 被占满时，target preflight 在任何 namespace mutation 前返回可重试 `IO_ADMISSION_TIMEOUT`，释放额度后同名操作成功；
- recovery seal 恰好归入两个 commit-recovery metadata 操作；history/range checkpoint 只增加 maintenance data/metadata，interactive 不变；
- 原 existing-final 竞争、旧/新 snapshot、完整历史、并发 reader、Manifest error/unwind 和 recovery-before-GC 用例继续通过。

`./scripts/test-publication-faults.sh` 通过：默认依赖图不包含故障注入；storage、recovery pack、WAL、HTTP 独立进程退出、恢复和内核锁矩阵全部通过。该矩阵模拟 syscall 错误、panic 和进程退出，不等同于物理断电。

最终工作树执行 `./scripts/verify.sh` 通过：格式、全目标/全特性 Clippy、默认 workspace 测试、locked production build、依赖方向、安全核心、正式文档与单文件 3,000 行门禁、完整 publication 故障矩阵、固定旧 writer 兼容，以及六轮真实 HTTP E2E 全部成功。该结果来自本地 x86-64 环境，不替代远端原生 ARM64 job。

## 持久文件 A/B

原始报告：[2026-09-11-storage-publication-governor-ab.json](performance-reports/2026-09-11-storage-publication-governor-ab.json)，SHA-256 `d831ef3e190f7183d65d2fb79486a3c7f9f77cde093d2a4cc3793366d1fdd3e3`。production profile，根目录与 `TMPDIR` 都位于 `/dev/sdd1` ext4 持久卷，不使用 `/tmp`；x86-64、WSL2、非独占宿主机，设备型号是 Virtual Disk。每个大小执行 30 对交替样本。

两侧执行完全相同的目标预检、exclusive create、一次完整写入、一次完整回读、file sync、no-replace hard-link、temporary unlink 和 directory sync。每次都核对相同 payload；进程 read/write call 和 physical write bytes 两侧逐 case 完全相同。read call 计数包含读取 `/proc/self/io` 的观测开销，只能用于同轮比较，不表示 payload syscall 数。

| payload | raw/governed P50 | raw/governed P95 | governor 配对均值与 95% CI | 两侧 physical write |
|---|---:|---:|---:|---:|
| 4 KiB | 33.618 / 33.604 ms | 51.030 / 53.438 ms | +0.02%，[-7.41%, +10.03%] | 122,880 B |
| 1 MiB | 56.758 / 57.907 ms | 108.494 / 116.731 ms | +12.95%，[-8.11%, +40.60%] | 31,457,280 B |

4 KiB 和 1 MiB case 的 governor 均记录 60 个 data 与 180 个 metadata completion，结束后 operation/byte in-flight 为零。两个置信区间都跨过零，结果不能证明稳定收益或稳定回归；1 MiB 上界较宽，仍须在独占目标设备复测。治理层的接受依据是有界排队、公平、错误与可观测契约，同时没有改变 I/O 数量或耐久强度，不是“更快”声明。

复现命令：

```bash
TMPDIR=<persistent-root> \
COGNIVIUM_PUBLICATION_BENCH_ROOT=<persistent-root> \
COGNIVIUM_PUBLICATION_BENCH_REPORT=<new-persistent-report.json> \
cargo test --locked --offline --profile production -p cognivium-storage-local \
  publisher::bench::persistent_immutable_publication_ab -- --ignored --nocapture
```

基准拒绝 `/tmp`、`/dev/shm`、tmpfs/ramfs 和已有报告路径；不执行共享宿主机全局 cache drop。

## 仍未关闭的硬门禁

- 原生 Linux x86-64 与原生 Linux ARM64 的同提交质量/格式互换；当前远端任务在 runner 分配前被账户付款/消费额度阻断，本地没有原生 ARM64 证据；
- 指定型号的独占物理机械 HDD，cold/warm cache、队列深度、并发 interactive/maintenance、P95/P99、介质错误/ENOSPC/断电和长期写债务；
- 普通目录枚举/stat、空间统计和后台 orphan/reclaim 的剩余 metadata 路径。

这些门禁完成前，项目状态仍为 Production Preview；不得据本报告启用 `io_uring`、Direct I/O，或改变页、extent、压缩和同步默认策略。

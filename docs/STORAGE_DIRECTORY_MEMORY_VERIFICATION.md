# Storage 目录内存治理验证记录

本记录验证 ADR-0073 的父级资源治理、流式目录折叠、必须保留集合的计费生命周期及 HDD 热目录成本。它不改变 Manifest、Base、Run、CRC、压缩或 I/O backend，也不把 allocation estimate 冒充 RSS、内核 dentry cache 或物理介质流量。

## 可复现输入

- 设计提交：`bb825a0`；实现提交：`af0d8e986945fcf5d07b024ffa77fc82865c974b`。
- 原始报告：[2026-09-11-storage-directory-stream-memory-ab.json](performance-reports/2026-09-11-storage-directory-stream-memory-ab.json)，SHA-256 `6028cbd0fe94e3182aabfa7b392938baa59e636922d8622cf2a0b73d2030f6ba`。
- production profile，x86-64，Linux 6.18 WSL2；根目录与报告均位于 `/dev/sdd1` 映射的 ext4 持久工作盘。设备报告 `ROTA=1`、型号为 Virtual Disk，宿主不独占。
- 0/64/4,096 个实际文件，各执行 30 对交替 collect/stream warm scan；两臂使用相同 governor、100,000-entry hard bound、64-entry quantum 和顺序无关摘要。
- 文件创建后同步目录但未 drop cache。physical read/write bytes 均为 0，因此结果只裁决应用分配、准入与折叠的热路径成本，不是物理 HDD cold-cache 认证。

## 实现与资源不变量

`metadata_io` 只保存 `OsString name + FileType`，父目录与 name 在消费时临时 join，不再为每个条目保留重复 `PathBuf`。共用 scanner 有两种消费方式：

- `try_fold_directory_bounded` 每次先预留最多 64 个条目的保守 estimate，完成受治理的目录量子后释放 I/O permit，再执行只改变局部 accumulator 的 visitor；capacity、maintenance metrics 与 generation 均走该路径，峰值为 `O(64)`。
- `collect_directory_bounded` 仅用于启动恢复和 quarantine purge 等必须先完整验证、排序再改变 namespace 的路径。不可复制的 reservation 与集合/消费 iterator 同寿命，同时覆盖最大 retained collection 和一个读取量子。

默认 `metadata_scan_memory_hard_bytes=64 MiB`。配置根据 `max_directory_entries`、255-byte 文件名上限、entry slot 和保守 allocator overhead 计算最坏集合+量子需求；不足或 checked arithmetic 溢出在创建数据库目录前返回 `INVALID_STORAGE_CONFIG`。Engine 从全进程 `ResourceGovernor` 派生独立 child，isolated root 也包含该额度；兼容构造器复用相同账户时校验 memtable 与 metadata 组合额度。

内存拒绝统一为可重试 `STORAGE_METADATA_MEMORY`。测试证明释放竞争 reservation 后同一 pool 可重试；visitor 返回错误或 panic、entry limit、分配失败与正常 drop 都不会泄漏 used。`/metrics` 暴露 `storage_metadata_scan_memory.{used,peak,limit}` 和 rejection count；静止后 used 为零。

目录量子内的 I/O permit 在 visitor 前释放，所以 visitor 逐项执行 no-follow metadata 时，即使设备 governor 的 `max_inflight_operations=1` 也不会嵌套自锁。entry limit 在向 visitor 交付第 `limit+1` 项前失败。启动仍先验证主目录及 quarantine 总量，再排序和移动 orphan；rename/unlink 后的双目录/单目录 sync、recovery-seal-before-GC 和部分 purge 报告语义不变。

## 持久工作盘 A/B

| 实际条目 | collect / stream P50 | collect / stream P95 | stream 配对均值变化及 95% 区间 | collect / stream peak reservation |
|---:|---:|---:|---:|---:|
| 0 | 1.9 / 1.8 µs | 8.0 / 1.9 µs | -9.72%，-17.68%～-4.03% | 31,920,464 / 20,416 B |
| 64 | 20.3 / 19.8 µs | 38.6 / 24.3 µs | -6.71%，-12.12%～-1.91% | 31,920,464 / 20,416 B |
| 4,096 | 685.6 / 695.1 µs | 714.4 / 713.2 µs | +0.93%，-0.005%～+1.71% | 31,920,464 / 20,416 B |

流式峰值在三个规模完全相同，collect/stream 比为 1,563.5 倍。4,096 项的区间上界低于 ADR 规定的 5% 回归线；0/64 项首轮 collect 样本有明显预热长尾，完整原始样本保留在报告中，没有删除异常点。两臂每个 case 都累计 120 次进程 read-call、0 次 write-call，metadata operation 数逐项相同，静止后 governor 与内存 used 均为零。

结果支持让派生统计采用流式 fold，并保留完整验证路径的受治理集合；不支持声称物理 HDD 延迟改善，也不支持因此启用 `io_uring`、Direct I/O、mmap、新压缩或新 SIMD。目录枚举不处理数据页 CRC/压缩，既有跨架构 CRC runtime dispatch 不在本变更的 timed scope。

## 功能、故障与架构门禁

- 0/1/64/65/128/129 entry 的 collect/stream name/type oracle、精确量子和 limit 边界；4,096 entry 的 stream peak 固定为一个量子。
- 255-byte name 接受、256-byte policy 拒绝；非 UTF-8、symlink、special/unmanaged entry 和总目录限制继续 fail closed。
- metadata pool 饱和、释放后重试、visitor Error/panic、collection drop/consume、整数溢出和共享父账户组合上限。
- generation 的 130 个 future orphan 仍为单遍；capacity/startup/orphan/quarantine/purge/lease/space admission/backup 和旧格式测试不得减少。
- 全 workspace、all-features Clippy、locked production build、3,000 行、safe-core、正式文档、fault/process、六轮 HTTP E2E、原生 x86-64/ARM64 是发布门禁；本报告只提供本机 x86-64 证据。

2026-09-11 对提交 `67fa640` 执行完整 `./scripts/verify.sh`：固定 gate-tool 自测、fmt、严格 Clippy、workspace all-target tests、locked production build、架构/3,000 行/safe-core/正式文档、Storage/WAL/recovery-pack/backup 的故障与独立进程矩阵、实际旧 writer 兼容以及六轮 HTTP E2E 全部通过。该结果来自本地 x86-64，不能代替原生 ARM64 job。

GitHub Actions [run 34550616456](https://github.com/doiito/CogniviumDB/actions/runs/34550616456) 对提交 `83d224d` 的 `quality-x86-64`、`quality-arm64` 与 `audit` 均在任何 step 启动前结束；三个 job 的 annotation 一致报告近期账户付款失败或 spending limit 需要提高。跨架构 portable job 因上游未运行而 skipped。该远端红灯是外部 billing 阻塞，不解释成源码测试失败，也不把原生 ARM64 或跨架构互换门禁降级为通过。

## 复现

```bash
export COGNIVIUM_METADATA_BENCH_ROOT=/persistent-volume/cognivium-metadata-bench
export COGNIVIUM_METADATA_MEMORY_BENCH_REPORT=$PWD/docs/performance-reports/new-directory-memory-report.json
export TMPDIR=$COGNIVIUM_METADATA_BENCH_ROOT
cargo test --locked --offline --profile production -p cognivium-storage-local \
  metadata_io::bench::persistent_directory_collect_stream_memory_ab -- --ignored --exact --nocapture
```

根目录必须已经存在且位于非 tmpfs/ramfs，报告路径必须尚不存在。真实物理 HDD 的 cold/warm、长目录、并发前台与维护、ENOSPC/介质错误、24h/7d/30d 回收债务和原生双架构性能仍是外部硬门禁。

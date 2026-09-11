# Storage 元数据与生命周期治理验证记录

本记录验证 ADR-0072 的公共元数据 I/O 边界、有界目录量子、工作量分类、单遍 generation 选择和两阶段生命周期语义。它不改变 Manifest、Base、Run 或页格式，也不把软件 metadata completion 当作内核系统调用或物理磁盘寻道。

## 可复现输入

- 设计提交：`695d964`；实现提交：`e1d6620a11273ee909c7ca369b4ab92e304da817`。
- 原始报告：[2026-09-11-storage-metadata-governor-ab.json](performance-reports/2026-09-11-storage-metadata-governor-ab.json)，SHA-256 `e205d1e9e82c85ba9e85af11b5a9d4f1b9ea61bbd8bf32f3ae3fe8d0efca3ca8`。
- production profile，x86-64，Linux 6.18 WSL2；根目录和 `TMPDIR` 都位于 `/dev/sdd1` ext4。设备报告 `ROTA=1`、型号为 Virtual Disk，宿主不独占。
- 每个 case 执行 30 对交替 raw/governed 样本。计时范围包含目录打开、有界迭代及 name/path/file-type 捕获，不包含建档、排序和正确性摘要。
- 文件在建档后同步目录，但未 drop cache；所有计时扫描都是同进程重复 warm scan，不能充当真实机械 HDD cold-cache 结果。

## 实现与不变量

`storage-local::metadata_io` 是不解析业务名称的窄适配层。路径 metadata、只读打开、目录创建、rename、remove 和 directory sync 都要求调用方传入同设备 `DeviceIoGovernor` 与显式 `IoContext`。目录打开单独取得一个 metadata permit，随后每个最多 64 entries 的量子重新准入，最后一个量子确认 EOF；第 `limit + 1` 个条目在进入结果集合前返回 `STORAGE_LIMIT`。

启动的 base root、Manifest/source 验证、recovery seal、orphan/quarantine/purge 统一归入 commit-recovery；checkpoint、freeze、compaction、history、显式回收、generation 与容量扫描归入 maintenance；backup active Manifest 元数据归入 bulk。测试要求这些路径不增加 interactive completion，且静止后 queued/in-flight operation 和 bytes 全为零。

generation 选择只进行一次有界目录扫描，求活动 generation 与所有可能冲突 Base/Run 前缀的最大值再加一。130 个连续 future orphan 的测试从起始值 7 直接得到 138，只完成目录 open 加三个量子的 4 次 maintenance metadata operation；算法从重复扫描收敛为 `O(entries)` I/O 和 `O(1)` generation 状态。

生命周期 mutation 仍保持 rename 后同步 storage 与 quarantine 两个目录、unlink 后同步 quarantine。purge 返回“已成功部分报告 + 可选错误”，因此后续准入或同步失败不会把已经删除的文件/字节从累计指标中抹去；错误仍按原稳定 code 返回。恢复 seal 继续严格早于任何启动 GC。

## 持久工作盘 A/B

| 条目数 | raw / governed P50 | raw / governed P95 | 配对均值变化及 95% 区间 | 每次 governed 软件 metadata operation |
|---:|---:|---:|---:|---:|
| 0 | 1.5 / 1.8 µs | 1.6 / 1.9 µs | +18.21%，+14.61%～+20.83% | 2 |
| 64 | 13.9 / 13.9 µs | 15.5 / 19.1 µs | +1.53%，-0.92%～+4.95% | 3 |
| 4,096 | 816.8 / 822.7 µs | 948.0 / 976.4 µs | +0.85%，-1.80%～+3.59% | 66 |

空目录的两个 permit 产生约 0.3 µs 固定成本，区间稳定但绝对值很小，而且改变 entry quantum 不能消除 directory-open 与 EOF 两次准入。64 与 4,096 条目区间均跨零，没有证明稳定回归或收益，因此保留 64-entry quantum；没有用一个长 permit 包住整个目录，也没有取消治理。

每个 case 的两臂各观察到 120 次进程 read-call 增量、0 次 write-call 增量，physical read/write bytes 都为 0。这些进程计数包含测量本身，且目录遍历不能从 `syscr` 反推出 `getdents/stat` 次数；它们只说明两臂观测一致和样本主要命中缓存。

## 功能与故障门禁

- 0/1/64/65/128/129 entries 的 exact name/path/type oracle、entry limit 和精确量子计数；饱和 operation slot 时创建前返回可重试 `IO_ADMISSION_TIMEOUT`，释放后可重试成功。
- storage root 创建拒绝不产生目录；Manifest/source 保留 no-follow、opened-file metadata、长度/摘要与读取后 recheck；非 UTF-8、symlink、special/unmanaged entry 和总目录超限继续 fail closed。
- 启动归类、维护扫描归类、备份 bulk 归类、generation 单遍、旧/新 Manifest authority、reader/backup lease、grace/file/byte purge、空间 backpressure 与重开测试通过。
- publication Error/unwind/独立进程 exit、WAL/recovery pack/backup fault matrix 和 HTTP E2E 不得因本实现减少；完整门禁由 `./scripts/verify.sh` 执行。

2026-09-11 在 `/dev/sdd1` ext4 工作区对验证文档提交前的完整实现执行 `./scripts/verify.sh`：gate-tool 自测、fmt、严格 Clippy、workspace tests、locked production build、架构/3,000 行/safe-core/正式文档门禁、publication/WAL/recovery-pack/backup 的 fault 与独立进程矩阵、实际旧 writer 兼容及六轮 HTTP E2E 全部通过。该本地结果是 x86-64 证据，不替代原生 ARM64。

GitHub Actions [run 34546166662](https://github.com/doiito/CogniviumDB/actions/runs/34546166662) 对提交 `4100bd3` 的 `quality-x86-64`、`quality-arm64` 和 `audit` 均在 runner 分配前结束，三个 job 的 step 列表为空；平台 annotation 明确指出近期账户付款失败或 spending limit 需要提高。portable 互换 job 因上游未运行而跳过。因此远端红灯记录为外部 billing 阻塞，不解释成代码失败，也不把原生 ARM64/互换门禁降级为通过。

## 复现

```bash
export COGNIVIUM_METADATA_BENCH_ROOT=/persistent-volume/cognivium-metadata-bench
export COGNIVIUM_METADATA_BENCH_REPORT=$PWD/docs/performance-reports/new-metadata-report.json
export TMPDIR=$COGNIVIUM_METADATA_BENCH_ROOT
cargo test --locked --offline --profile production -p cognivium-storage-local \
  metadata_io::bench::persistent_directory_metadata_governor_ab -- --ignored --nocapture
```

根目录必须已经存在且位于非 tmpfs/ramfs，报告路径必须尚不存在。真实物理 HDD 的 cold/warm、并发前台读写与维护、长周期 GC 债务、ENOSPC/介质错误，以及原生 x86-64/ARM64 性能仍是外部硬门禁；当前结果不支持启用 `io_uring`、Direct I/O、mmap、新压缩默认或新 SIMD 算法。

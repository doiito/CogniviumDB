# Storage 有界批量点查验证记录

本记录验证 ADR-0075 的有界批量点查、同 group authority metadata 单读和共享 payload page/extent 物化。它不修改 Base/Run/Manifest/WAL 格式，不改变单点 `get_row`，不默认启用压缩、SIMD、Direct I/O 或异步 I/O backend。

## 实现边界

- 设计提交 `d8379ba`；生产实现与可复现 benchmark 提交 `090ba02`。
- `SnapshotReader::get_rows` 保留输入顺序、重复 ID 和 owned row 语义；默认 provider 仍可使用逐项 fallback。`PointBatchOptions` 支持共通 deadline。
- local snapshot 只排序 borrowed ordinal，以完整 `ResourceId` 去重；`max_point_batch_rows` 和 `max_point_batch_materialized_bytes` 分别限制 planner 行数以及唯一中间 rows、最终展开 rows 和 slots 的保守峰值。
- `FileReadView` 保持 Delta→新到旧 Run→Base 的现有 MVCC/coverage precedence。tombstone 也终止旧 source；Delta/Run/Base winner 继续核对 durable/range watermark。
- `SegmentReader::visible_lazy_batch` 只接受严格递增唯一 ID。filter cache、decoded-group cache、v2 transient decode、v3 authority metadata 与 codec registry 均复用现有权威；v3 同 group 只读取一次 metadata 并创建一个共享 page reader。
- 最终 winner 先按 page reader 分组。相同 page 只读一次，连续请求 page 在 1 MiB 默认 extent 内合并；稀疏未请求 page gap 不做投机预读。source buffer、metadata、extent、page scratch 与 codec session 继续竞争注入的 Columnar 父预算。
- `/metrics` 对应的 storage snapshot 新增 batch requests/input/unique/deduplicated/rejections/result bytes，以及 Columnar batch calls/IDs/groups；已有 source/metadata/page/extent/codec/CRC/memory 指标保留。

## 正确性、资源与集成门禁

storage-api 默认 fallback 测试证明现有 provider 无需实现新 primitive，结果仍同序，过期 deadline 在第一次 `get_row` 前失败。storage-columnar 的 batch 测试覆盖 v2/v3、Raw/压缩、filter、cache 可容纳/不可容纳、同 ID 跨 group 历史、邻居低 commit、tombstone、missing、严格排序、deadline、物化上限和独立完整行 oracle。稠密组断言 metadata 一次、同 payload page 一个 extent；4 KiB page 的 `a,c` 稀疏选择断言只读取两页/两个 extent，不读取中间 `b` 页。

storage-local 集成测试覆盖无序输入与重复位置恢复、Delta tombstone、多 Run/Base、旧 snapshot pin、checkpoint/flush/reopen、精确 materialized-byte boundary 接受与 `-1` 拒绝、rows cap、deadline、指标和零 partial result。8 个同 group 的 4 KiB rows 硬断言一次 metadata read、一个 payload extent 和一个 payload page。

2026-09-11 对实现提交 `090ba02` 执行完整 `./scripts/verify.sh`：gate-tool 自测、fmt、workspace all-target/all-feature strict Clippy、全部默认测试、locked production build、3,000 行/safe-core/正式文档、Storage/WAL/recovery-pack/backup 的 Error/unwind 与独立进程退出矩阵、实际上一版 writer 兼容，以及六轮 HTTP E2E 全部通过。storage-columnar 为 60 passed/2 ignored，storage-local 为 113 passed/13 ignored；本地执行架构是 x86-64，不能替代原生 ARM64 门禁。

最终文档与报告提交 `a088b4a` 的 GitHub Actions run `34554937620` 未进入仓库步骤：`audit`（job `103125472187`）、`quality-x86-64`（job `103125472426`）和 `quality-arm64`（job `103125472496`）均无 steps，并由平台注释明确报告近期账户付款失败或消费额度不足；跨架构制品 job 随之 skipped。该结果是外部 CI 资源阻塞，不是代码测试失败，但也不能计为原生 ARM64、审计或双向制品门禁通过；恢复 Billing 后必须在同一提交重跑。

## 持久 ext4 production A/B

- 原始报告：[2026-09-11-storage-point-batch-ab.json](performance-reports/2026-09-11-storage-point-batch-ab.json)。
- SHA-256：`540b197500392f8b318d7f8ce73c54b03580b24a97cd44bf97f08592dfc32c71`。
- 实现 revision：`090ba02110c3642ab58cb126302060912ce79b2d`。
- x86-64 production profile；数据和报告位于 `/dev/sdd1` 映射的 ext4 持久工作盘。设备报告为 Virtual Disk/ROTA=1，宿主不独占。
- 固定 4,096 rows、512-byte payload、2,048-row group、32 KiB page、1 MiB extent、1-byte decoded cache；1/16/128/1,024 ID 的 dense/sparse 分布各执行 30 对交替样本。
- 两臂均构造同序独立 owned rows，并逐 ID 核对 identity/payload 和全量结果摘要；setup、metrics snapshot 和结果摘要排除在计时外。

下表的变化是 `batch / repeated - 1`；负值表示 batch 更快。

| 分布 | IDs | repeated / batch P50 | 配对均值变化 | 95% 区间 | repeated / batch metadata calls | repeated / batch payload pages |
|---|---:|---:|---:|---:|---:|---:|
| dense | 1 | 44.8 / 49.3 µs | +10.06% | +7.72%～+12.75% | 30 / 30 | 30 / 30 |
| dense | 16 | 731.0 / 56.2 µs | -92.16% | -92.35%～-91.92% | 480 / 30 | 480 / 30 |
| dense | 128 | 5.834 ms / 89.9 µs | -98.41% | -98.44%～-98.37% | 3,840 / 30 | 3,840 / 60 |
| dense | 1,024 | 48.682 ms / 449.4 µs | -99.06% | -99.10%～-99.02% | 30,720 / 30 | 30,720 / 480 |
| sparse | 1 | 44.5 / 49.3 µs | +10.37% | +6.89%～+14.48% | 30 / 30 | 30 / 30 |
| sparse | 16 | 769.5 / 156.8 µs | -79.63% | -79.79%～-79.47% | 480 / 60 | 480 / 480 |
| sparse | 128 | 6.246 ms / 395.5 µs | -93.41% | -93.66%～-93.14% | 3,840 / 60 | 3,840 / 1,920 |
| sparse | 1,024 | 49.791 ms / 828.4 µs | -98.40% | -98.47%～-98.33% | 30,720 / 60 | 30,720 / 1,920 |

稠密 16/128/1,024 的 metadata 从每 ID 一次降为每 group 一次；128/1,024 的区间上界显著小于零，满足预声明门槛。dense 1,024 每操作实际读取 16 个 32 KiB payload page，但只形成一个不超过 1 MiB 的 extent。sparse 16 的每个 ID 位于不连续 page，batch 与 repeated 都精确读取 480 页，没有通过跨 gap read amplification 制造吞吐；收益来自两组 metadata 单读和减少 planner/syscall 固定工作。

单 ID batch 有约 10% 固定开销，因此现有 `get_row` 保持独立单点路径，调用方只应在真实多 ID 请求使用 batch。所有 case 的 process physical read bytes 都为零，说明 OS/宿主页缓存已热；本结果只证明持久文件路径上的用户态、metadata、source-call 与 page-decode 放大被消除，不是物理 HDD cold-cache 或寻道 SLA，也不替代并发 checkpoint/compaction P99、设备队列、超内存、ARM64 和长期稳定性认证。

## 复现

```bash
export COGNIVIUM_POINT_BATCH_ROOT=/persistent-volume/cognivium-point-batch
export COGNIVIUM_POINT_BATCH_REPORT=$PWD/docs/performance-reports/new-point-batch.json
cargo test --locked --offline --profile production -p cognivium-storage-local \
  point_batch_bench::persistent_point_batch_ab -- --ignored --exact --nocapture
```

root 和报告父目录必须位于非 `/tmp`、`/dev/shm`、tmpfs/ramfs 的持久文件系统，报告必须尚不存在。真实物理 HDD 的受控 cold/warm、前台+维护干扰、原生 x86-64/ARM64 分项性能及 24h/7d/30d 债务仍是独立发布硬门禁。

# Storage Manifest-bound 延迟打开验证记录

本记录验证 ADR-0076 的 v3 metadata open、按需 payload CRC、显式全文件 scrub 与持久盘成本。范围是 Columnar Base/Run 和 LocalStorage/Engine 管理校验；不把组件 A/B 冒充完整 Engine 启动 RTO，也不宣称虚拟块设备是物理 HDD。

## 实现与正确性边界

- 设计提交 `283679f`；核心实现/可复现基准 `9e96e97`；组内单调物理偏移修正 `7122a8b`；管理 verify scrub `a9d5136`。
- 通用 `SegmentReader::open` 保持 `FullyVerified`。只有 storage-local 从当前 Manifest 的不可变 binding 构造 v3 `ExpectedSegmentIntegrity` 时使用 `DeferredPayload`；v2 自动回退完整打开并核对 identity。
- metadata open 验证 segment/group header/footer、flat directory、descriptor、八个 authority columns、payload page directory 和可选 membership partition，建立与完整打开相同的 group range/MVCC/type/payload logical routing。payload body 不读、不解压。
- 命中页仍经过共通 checked decoder：Raw 以一次 IEEE CRC 核对相同 encoded/decoded 声明，压缩页分别核对 encoded 与 decoded CRC，并验证 codec version、输出上限与膨胀比。
- Run 外层仍顺序读取全部 bytes 并核对外层 BLAKE3/CRC；同一次遍历同时计算 inner identity，随后对 inner 做 metadata open，消除旧路径第二次 inner payload 读取/解压。Base 才是本报告 source-byte A/B 的直接对象。
- `LocalStorage::verify_active_files()` 固定不可变 FileReadView 后逐 Base/Run 完整校验；`Database::verify()` 在 WAL sync 后先调用它，再验证 recovery pack/WAL 语义流。该路径只读，不修复、不发布、不回收。

损坏矩阵证明 authority metadata 损坏在 open 阶段拒绝；未访问 Raw payload 页翻转不阻止 deferred open，正常页仍可查询，而命中损坏页与 full verify 都返回校验错误。Base+Run checkpoint/flush/drop/reopen 的结果与 full oracle 一致，指标初始只出现 deferred open；显式 Base/Run inner verify 后 full-verification 计数增长。另有 Engine 集成测试在数据库已打开后修改活动 Base payload，管理 `verify` 必须失败。

组内 read offset 由测试逐 group 记录并硬断言非递减，避免先读 group footer 再回跳 authority metadata。segment flat directory 位于尾部，因此每 segment 仍有一次目录定位回转；每 group 的多个小 metadata read 也尚未合并。只有新分级目录格式和目标 HDD 数据才能进一步裁决。

## 完整质量门禁

在包含管理 scrub 的提交 `a9d5136` 及本验证文档上执行 `./scripts/verify.sh` 全部通过：gate-tool、fmt、workspace all-target strict Clippy/默认测试、locked production build、3,000 行/safe-core/正式文档、Storage/WAL/recovery-pack/backup 的 Error/unwind 和独立进程退出矩阵、固定旧 writer 兼容，以及 auto/portable CRC × Raw/adaptive/filter 的六组 HTTP E2E。核心组件结果为 storage-columnar 63 passed/2 ignored、storage-delta 23 passed/1 ignored、storage-local 115 passed/14 ignored、Engine 90 passed/4 ignored；Engine recovery 集成为 3 passed，包含活动 Base payload 损坏的管理 scrub。ignored 项均为显式性能入口。

当前本地执行架构为 x86-64；ARM64 仍须由原生 runner 执行同一门禁，不能用 cross compile 或 QEMU 记为完成。

## 持久 ext4 production A/B

- 原始报告：[2026-09-11-storage-deferred-open-ab.json](performance-reports/2026-09-11-storage-deferred-open-ab.json)。
- SHA-256：`06d5b3c09fc860b0afcbb21f0f41ce17a484dca179e0aa87b9689436a16c1991`。
- benchmark implementation revision：`7122a8bc22936a325b2bcfd870d482feb657177c`。
- x86-64 production profile；数据与报告均位于 `/dev/sdd1` 的 ext4 持久路径，不在 `/tmp`/tmpfs。设备暴露为 Virtual Disk/ROTA=1，宿主不独占，未 drop cache。
- Raw/adaptive 各执行 1/16/128 groups，每 group 8 rows，每 row 16 KiB，page 32 KiB，每项 30 对 full/deferred 交替 warm 样本。每轮核对 row count、range、Manifest identity、integrity state 与末行 payload。
- 计时只含 production positioned source 的 `SegmentReader` open；File open、point oracle 和 metrics 提取排除。process physical read bytes 全为零。

变化是 `deferred / full - 1`，负值表示 deferred 更快。

| codec | groups | 文件 | full/deferred P50 | source bytes 比率 | 配对均值变化 | 95% 区间 | full/deferred calls/次 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Raw | 1 | 132,416 B | 71.6/6.9 µs | 1.05% | -90.21% | -90.64%～-89.69% | 5/10 |
| Raw | 16 | 2,116,556 B | 1.109/0.073 ms | 0.94% | -93.54% | -93.67%～-93.41% | 20/100 |
| Raw | 128 | 16,931,468 B | 9.546/0.568 ms | 0.94% | -93.97% | -94.09%～-93.81% | 132/772 |
| adaptive | 1 | 99,876 B | 141.1/7.7 µs | 1.39% | -94.47% | -94.69%～-94.17% | 5/10 |
| adaptive | 16 | 1,597,256 B | 2.274/0.078 ms | 1.25% | -96.58% | -96.64%～-96.51% | 20/100 |
| adaptive | 128 | 12,786,072 B | 18.580/0.582 ms | 1.24% | -96.89% | -96.93%～-96.84% | 132/772 |

16/128-group 两种 codec 的 source byte ratio 都低于预声明 25% 门槛，配对区间上界均小于零。Raw 128-group 每次约跳过 16 MiB/512 payload pages；adaptive 对应约 12.0 MiB/512 pages。收益来自不读取 payload 和不做全量 CRC/BLAKE3/解压，不是新 SIMD 或异步 I/O。

代价同样保留：metadata open 的 source calls 为 full 的 5～5.85 倍；warm page cache 下这些调用很便宜，但物理 HDD 可能受 syscall、目录回转和 seek 支配。本报告 physical read 为零，因此只证明用户态读取/解压放大下降，不证明 cold HDD、完整 Database open/RTO、并发 checkpoint/backup P99、超内存、原生 ARM64 或 24h/7d/30d 稳定性。

## CRC、压缩、SIMD 与 I/O 裁决

本轮复用现有共通 CRC-32/IEEE 运行时内核：x86-64 在 capability/self-test 通过时选择 PCLMULQDQ，little-endian ARM64 探测 CRC capability，无能力或显式 portable 使用 slicing-by-8；磁盘多项式和字节不变。页压缩继续使用版本化 registry、可复用有界 session 与保守 adaptive level-1 策略。已有分项差分、损坏和跨 kernel 文件测试覆盖这些路径，因此没有证据支持再增加自有 SIMD。

`io_uring`、Direct I/O、默认 adaptive 或新 codec 均未启用。当前瓶颈先从“读完整 payload”降到 `O(groups)` 小 metadata reads；只有在目标 x86-64/ARM64 物理 HDD 上比较 blocking 与可回退 backend，并证明队列深度不会把随机寻道和前台 P99 放大，才可改变 I/O 策略。

## 复现

```bash
export COGNIVIUM_DEFERRED_OPEN_ROOT=/persistent-volume/cognivium-deferred-open
export COGNIVIUM_DEFERRED_OPEN_REPORT=$PWD/docs/performance-reports/new-deferred-open.json
cargo test --locked --offline --profile production -p cognivium-storage-local \
  deferred_open_bench::persistent_manifest_bound_open_ab -- --ignored --exact --nocapture
```

root 与报告父目录必须位于非 `/tmp`、`/dev/shm`、tmpfs/ramfs 的持久文件系统，报告必须不存在。真实物理 HDD 的受控 cold/warm、超内存 working set、完整 Engine RTO、并发前台+维护、双原生架构分项性能和长期 scrub/bit-rot 债务仍是独立发布硬门禁。

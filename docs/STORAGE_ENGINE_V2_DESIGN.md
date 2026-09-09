# Storage Engine v2 模块化详细设计

状态：Phase 1/2/3/4 implemented；Base/Delta有界文件输出、共享region与file-backed random-access reader已实现；Columnar v3可扩展列目录与延迟物化已完成设计，typed property columns待后续generation设计

决策来源：[ADR-0027](adr/0027-columnar-base-and-delta-store.md)

Phase 2 的 run envelope、Manifest v3 连续覆盖、自动 freeze、稳定 k-way merge、分层 compaction 和任意 target checkpoint 协议以 [ADR-0028](adr/0028-persistent-delta-runs-and-tiered-compaction.md) 为准。该阶段先完成设计门禁，再按 foundation、Manifest、maintenance、非功能验证的顺序实现。

Phase 3 的 retired reader lease、启动 orphan 协调、两阶段 quarantine/purge、目录空间 admission、backup maintenance lease 和物理放大指标已按 [ADR-0029](adr/0029-storage-file-leases-quarantine-and-space-admission.md) 完成。多 Base segment streaming checkpoint 与 typed property projection 在该物理回收门禁完成后另行设计。

Phase 4 的 Manifest v4 有序 Base 范围目录、ResourceID 原子分段、可复用物理 merge cursor、二分 point routing、逐段发布/验证/admission 和旧格式迁移协议已按 [ADR-0030](adr/0030-streaming-multi-base-checkpoint.md) 完成。checkpoint 与 compaction 共用 incremental sorted encoder，内存最多保留一个 row group；选择性 point decode、数据库级 decoded cache 所有权和 group 目录 lower-bound 分别由 [ADR-0033](adr/0033-selective-columnar-point-read.md)、[ADR-0036](adr/0036-database-wide-decoded-row-group-cache.md) 与 [ADR-0037](adr/0037-ordered-row-group-directory-seek.md) 约束。

跨 x86-64/ARM64 的 canonical 格式、CPU kernel registry、SIMD runtime dispatch、可选 Linux 异步 I/O、durability 顺序、精细 workload/统计方法和默认启用阈值由 [ADR-0031](adr/0031-cross-architecture-performance-and-io-acceleration.md) 约束。multi-Base scalar/blocking 基线和 profile 先完成；任何硬件 backend 在独立测量通过前不得直接成为生产默认。

首轮 1m multi-Base profile 发现无界 decoded row-group cache 仍使峰值 RSS 随全库增长；局部双维度 limit、LRU 并发协议和 oversized bypass 见 [ADR-0032](adr/0032-bounded-row-group-cache.md)，当前生产所有权已由 ADR-0036 收敛为数据库级 pool 和活动集合整体准入。随后 profile 又定位 compaction 全量 merge/双份逻辑验证，已按 [ADR-0034](adr/0034-streaming-delta-compaction.md) 改为 canonical byte identity、deep reopen 与流式编码。完整输出 Vec 的剩余所有权与原子文件 sink 边界见 [ADR-0039](adr/0039-file-backed-segment-output.md)，Base checkpoint已默认采用；Delta Run非零region及双层envelope见 [ADR-0040](adr/0040-file-backed-delta-run-output.md)，单一outer/inner region所有权见 [ADR-0041](adr/0041-shared-immutable-byte-regions.md)，统一memory/file source、有界positioned read、单次group深验与Manifest校验融合见 [ADR-0042](adr/0042-file-backed-random-access-segment-source.md)。SIMD 与异步 I/O 仍须分别通过真实介质收益门禁。

## 目标与非目标

Storage Engine v2 提供 WAL 派生的列式 base、有序 delta、批量 MVCC merge、原子 checkpoint/compaction、格式迁移和有界维护。它不改变 Engine 的知识语义，不让 storage 判断 ACL/Claim 真值，也不为 DeltaStore 建立独立事务提交。

第一轮纵向实现以通用 `PhysicalRow` 承载现有 durable record payload，替换全量 JSON checkpoint 和全量 snapshot clone。Columnar v3可扩展descriptor、paged payload和MVCC安全延迟物化由 [ADR-0043](adr/0043-extensible-column-directory-and-late-materialization.md) 约束；typed Resource/Claim 属性列在相同segment/codec registry上继续演进，不要求上层WAL record一次性改版。

## Crate 与文件边界

```text
storage-api/
  mutation.rs       稳定 mutation/receipt
  snapshot.rs       point/batch scan envelope
  maintenance.rs    checkpoint/compact/health DTO

storage-columnar/
  model.rs          PhysicalRow、RowGroupMeta、limits
  dictionary.rs     canonical dictionary/ordinal
  codec.rs          header/columns/directory/footer
  reader.rs         point/range/projected batch
  source.rs         ByteSource SPI、memory region、bounded read

storage-delta/
  key.rs            sortable MVCC key
  memtable.rs       admission/preflight/freeze
  run.rs            immutable sorted run
  merge.rs          base+run+memtable batch merge
  compact.rs        stable k-way compaction

storage-local/
  lib.rs            StorageEngine facade 与维护指标
  manifest/         generation model、结构/文件验证与格式兼容
  publisher.rs      file+directory durability
  file_source.rs    Linux positioned file backend与同句柄完整性
  snapshot.rs       pinned ManifestView + captured delta
  checkpoint.rs     streaming materialization
  maintenance.rs    freeze、compaction 与维护 debt
  lifecycle.rs      reader/backup lease、orphan、quarantine/purge 与 admission
```

依赖方向固定为 `storage-columnar <- storage-delta <- storage-local` 和 `storage-api <- storage-local`；两个 foundation crate 不依赖 Engine、WAL、HTTP 或具体文件系统。若实现中单个模块逼近 2,500 行就提前按 codec/reader/verify 等职责拆分，不等待越过 3,000 行硬门禁。

## 数据与快照不变量

1. `head` 是连续 publish 的逻辑水位；`durable_delta_watermark` 仅表示 Manifest 已引用的完整 run 上界。
2. Base 包含 `<= base_watermark` 的所有保留版本；run/memtable 只允许更高 commit，除明确的 migration import。
3. 同一 `(resource_id, commit_seq)` 只有一个 canonical row；同 commit 可修改多个不同 ID。
4. snapshot reader 固定 requested sequence、ManifestView 和当时已发布的 memtable rows；后续 write/checkpoint/compact 不改变其结果。
5. `scan_type` 输出按 ResourceID 稳定排序，每个 ID 至多一个最新可见非 tombstone 行；batch 边界不改变结果。
6. 任何校验失败都不能返回部分行。

## 批量读 API

`SnapshotReader` 增加 bounded batch scan：调用方给出 type URL、projected payload 标志和 batch row limit，reader 返回稳定 `RowBatch` iterator。旧 `scan_type` 作为收集型兼容 helper，内部消费 batch API并执行总行/总字节上限。

point get 对每个有 key range 重叠的 source 做二分查找，再选最大 `commit_seq <= snapshot`；scan 使用 row-group type summary 和 commit min/max 剪枝，k-way merge 相同 ID 的版本。payload 只在最终可见行且调用方请求时解码。

## 编码注册

首个内置 codec：

- dictionary UTF-8：字典按原始 bytes 排序，拒绝重复和非法 ordinal；
- unsigned delta：commit sequence checked delta-varint，拒绝非单调/溢出；
- RLE u32：schema version run length 总和必须等于 row count；
- bitmap：Put=1/Delete=0，高位 padding 必须为零；
- offsets/data：`row_count + 1` 个单调 u64 offset，最后 offset 等于 data length。

codec ID 存在 row-group column descriptor 中。未知 codec 或 required feature fail-closed；后续 bitpack/Zstd/SIMD codec 通过 registry 加入，不改变 PhysicalRow 和 SnapshotReader。

## 发布与恢复状态机

```text
BUILD FILES -> SYNC FILES -> DEEP REOPEN VERIFY
            -> WRITE MANIFEST.tmp -> SYNC -> RENAME -> SYNC DIR
            -> INSTALL VIEW -> RETIRE OLD VIEW -> QUARANTINE -> PURGE
```

恢复只打开 Manifest 明确列出的 regular files，拒绝 symlink、special file、路径穿越、重复文件和 identity/digest/range 不一致。未引用临时文件视为 orphan，由有界 maintenance 处理。Manifest 发布前崩溃使用旧 view；发布后崩溃使用新 view。

Engine 继续逐条比较 storage 覆盖 sequence 与 WAL canonical bytes。storage 落后则重放；领先、缺洞或内容不一致使启动失败。v1 打开产生内存 legacy base，下一次 checkpoint 才发布 v2，不原地迁移。

## Checkpoint、Compaction 与回收

checkpoint 只在 Engine commit lock 下选择 target，但 StorageEngine 本身仍用内部 maintenance mutex 防止嵌入式调用者并行 checkpoint/compact。前台 publish 只在安装 ManifestView 的短临界区阻塞；编码、sync 和 reopen verify 在不可变捕获上执行。

若构建期间出现新 commit，它们保留在新 base target 之后的 memtable。安装前以 generation/base watermark CAS 验证捕获仍有效；失败时丢弃未引用输出并重试，不覆盖更新的 Manifest。

run compaction 按 `(level, min_commit, file_id)` 稳定选取输入，以流式 k-way merge 生成非重叠输出。没有安全 GC watermark 时保留全部版本和 tombstone。旧文件先从新 Manifest 移除，再等 reader lease 释放并 rename 到 quarantine；purge 单独受 grace、文件数与字节预算控制。`StorageBackupLease` 在复制完整活动集合期间持有 maintenance mutex，因此 Manifest 切换和物理回收不能越过进行中的备份。

## Admission 与反压

prepare 在加写锁前验证 mutation count、ID/type/payload/schema、batch bytes 和同批重复 key；publish 再验证 contiguous receipt 和 prepared batch digest。memtable row/byte 硬上限前触发 freeze；L0 run 数、delta/base ratio 或 maintenance error 达硬阈值时返回 `STORAGE_BACKPRESSURE` 和 retryable 分类。

资源计数使用 checked arithmetic。失败 batch、freeze、checkpoint 或 compaction不能修改 head、可见行和活动 Manifest；不允许通过 clone 全量 base 换取事务原子性。

## 验证与性能计划

单元/属性测试以稳定随机 seed 生成 mutation 历史，与 `BTreeMap<ResourceId, Vec<Row>>` oracle 在每个 snapshot 对拍。故障注入覆盖文件 create/write/sync/rename/directory sync 和 Manifest install。集成测试保留旧 storage-api contract，并增加跨 checkpoint snapshot lease、v1->v2、delta freeze/reopen、compaction、backup 和 corruption。

production benchmark 分离：编码吞吐、打开/deep verify、point get、选择性 type scan、全扫描、delta merge、checkpoint 和 compaction；报告 100k/1m rows、不同 payload/更新率、热/冷缓存、单/并发 reader、P50/P95/P99、峰值 RSS、逻辑/物理 bytes 和读写放大。每轮结果必须与 oracle digest 相同，未完成的环境矩阵不得写成 SLA。

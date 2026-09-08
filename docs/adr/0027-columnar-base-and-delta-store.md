# ADR 0027：列式 Base Segment 与 WAL 派生 DeltaStore

- 状态：Implemented phase 1/2/3/4（列式 multi-Base、persistent delta run/streaming compaction、lease-aware 物理回收）；typed property 列继续推进
- 日期：2026-09-08

## 背景

现有本地 StorageEngine 已证明单一 WAL、prepare/publish、MVCC snapshot、checkpoint 与恢复对拍，但 checkpoint 把全部历史 mutation 编码为一个 JSON 对象，打开时物化完整 `BTreeMap`，每次 snapshot 又克隆全部版本。该布局没有 block 级损坏边界、列裁剪、批量扫描、增量 run、压实债务或旧 reader lease，数据量增长后内存、checkpoint 暂停和恢复时间都不可控。

新的物理层必须保持 CogniviumDB WAL 为唯一提交真相。DeltaStore 和 Base Segment 是可由 WAL 重建的权威状态物化，不得引入第二套提交结果；索引仍是其上的可重建候选结构。

## 决策

### 1. 三个稳定模块

- `storage-columnar`：不依赖 Engine/WAL/本地文件系统的不可变列式 segment foundation，负责行规范化、block codec、reader、verify 和批量投影。
- `storage-delta`：不依赖 Engine 的有序 MVCC memtable/run foundation，负责 typed key、最新可见版本合并、freeze/compact 和结果 oracle。
- `storage-local`：唯一接触目录、Manifest、fsync、rename、generation、lease 与恢复的组合适配器，实现 `StorageEngine`。

`storage-api` 只暴露 mutation、snapshot、批量 scan、checkpoint/maintenance 报告和资源上限；不得暴露具体 segment、SST、树或 codec 类型。

### 2. 统一 MVCC 物理行

每个 mutation 规范化为：

```text
PhysicalRow {
  resource_id,
  commit_seq,
  type_url,
  schema_version,
  operation,
  payload
}
```

segment 与 run 都按 `(resource_id, commit_seq)` 严格升序，同一 key 不允许重复。删除保留 typed tombstone；历史版本在没有安全 snapshot/backup 下界前不得回收。外部稳定 ID 不因 checkpoint 或 compaction 改变。

### 3. Base Segment 格式

Base 按固定最大行数切成 row group。每个 row group 独立保存：

- resource ID 和 type URL 字典、ordinal 列；
- delta 编码 commit sequence；
- schema version fixed-width/RLE 列；
- operation bitmap；
- payload offsets/data；
- row count、commit/id min-max、null/tombstone count、未压缩/编码长度和 CRC32。

文件有固定 magic、major/minor、little-endian、feature bitmap、header CRC、row-group directory、footer CRC；Manifest 再绑定文件长度与 BLAKE3。decoder 在分配前用 checked arithmetic 验证 count、offset、最小剩余字节和配置上限，拒绝重叠 section、非规范顺序、未知 required feature、尾随字节和 cross-column row-count 不一致。

第一版 payload 作为 opaque byte column 保持上层格式兼容；后续 typed Resource/Claim property segment 复用相同 row-group/dictionary/validity/codec registry，不复制文件发布协议。

### 4. DeltaStore 与有序 run

已通过 WAL durable receipt 的 mutation 才能进入 memtable。memtable 使用按 MVCC key 有序的受限容器，并跟踪 rows、bytes、最小/最大 commit 和冻结阈值。冻结得到不可变 sorted run；run 使用与 Base 共用的 `PhysicalRow` 和校验原语，但保留独立 magic/format，允许后续替换为新的 DeltaStore provider。

DeltaStore 不拥有事务 WAL。memtable 或 run 丢失时，从 durable WAL 的 base watermark 后重放；run 比 WAL head 更新、sequence 有洞、相同 key/value 与 WAL 不一致或校验失败均使主存储 fail-closed，不按派生索引规则静默忽略。

读时按批次合并：

```text
base row group + overlapping runs + captured memtable
  -> same-key commit order merge
  -> latest version <= snapshot
  -> tombstone/type mask
  -> projected batch
```

禁止逐行执行 base lookup 再查 delta。point get 使用 segment/run sparse key range；type scan 使用 row-group type summary 跳过不可能 block。

### 5. Manifest、checkpoint 与 compaction

Manifest 是唯一活动文件集合，保存 format、generation、base watermark、durable delta watermark、base segments、sorted runs、logical row/version counts、配置摘要和每个文件的 length/digest/commit range。临时文件不参与恢复。

checkpoint 在固定 target 上：

1. 捕获当前 ManifestView 和 memtable 上界；
2. 流式归并 base、runs 与 `<= target` 的 memtable rows；
3. 写多个新 base segment、逐文件 sync 并完整重开校验；
4. 原子发布新 Manifest 并 sync 目录；
5. 安装新 ManifestView，保留 `> target` delta；
6. 旧 view 由 `Arc` reader lease 保活，只有无 snapshot/backup 引用后才进入 quarantine；
7. 物理删除受 grace、文件数和字节预算限制。

delta compaction 只合并 run，不改变 base watermark；base checkpoint 才吸收 delta。二者都必须在发布前与独立 MVCC oracle 对拍。进程崩溃只会看到旧或新完整 Manifest，不能看到混合 generation。

### 6. 兼容和迁移

reader 保留现有 v1 JSON checkpoint 的只读打开能力，并在下一次 checkpoint 写 v2。旧文件绝不原地改写。格式 major 不支持时 fail-closed；minor 仅能增加 reader 已知的 optional feature。

备份固定一个 ManifestView，复制且复核其精确文件集合；备份不得靠扫描目录猜测 generation。恢复继续把 storage 覆盖范围与 WAL 同 sequence payload 逐条对拍，随后只重放未覆盖尾部。

### 7. Backpressure 与可观测性

配置限制 row/payload/dictionary/row-group/segment/run/memtable、L0 run 数、delta/base bytes、snapshot age 和一次 maintenance I/O。达到软阈值产生结构化 compaction debt 并降低后台并发；达到硬阈值时低优先级写返回可重试 backpressure，不允许无界内存增长。

metrics/inspect 至少报告 base generation/watermark/segments/bytes、delta watermark/memtable rows/bytes/run count/bytes、compaction debt、oldest pinned view、checkpoint/compaction 次数与耗时、corruption reason。不得暴露 payload、tenant 内容或 ID 原文。

## 实施顺序

1. 实现 `storage-columnar` format/reader/verify 与 v1 reader compatibility；`storage-local` 改为 base `Arc` + bounded delta，snapshot 不再克隆 base。
2. 按 [ADR-0028](0028-persistent-delta-runs-and-tiered-compaction.md) 实现 `storage-delta` memtable、不可变 run、批量 merge 和自动 freeze；兼容读取 v1/v2，并由 Manifest v3 原子引用 base/runs。
3. 实现 streaming checkpoint、run compaction、lease-aware quarantine、maintenance/backpressure/metrics。
4. 增加 typed Resource/Claim 列投影、列裁剪统计与查询 executor batch 接入。

每一步都先有独立设计状态更新，再实现、差分测试、故障测试、production benchmark、HTTP E2E，且所有源文件低于 3,000 行。

## 验收门禁

- codec：空/单/多 row group、字典/RLE/bitmap/offset 边界、确定性 bytes、随机 round-trip、截断/翻转/count/offset/CRC/尾随/未知 feature 拒绝；
- MVCC：base-only、delta-only、base+delta、put/update/delete、同 commit 多 key、任意 snapshot、type scan、稳定顺序与 BTree oracle；
- 原子性：invalid batch 不变、sequence gap、freeze/checkpoint/compact 每个 publish fault point、旧/新 Manifest 二选一；
- 生命周期：snapshot lease 跨 checkpoint 可读、备份固定 view、旧 generation quarantine/purge、orphan 协调；
- 兼容：v1 fixture 打开、v2 checkpoint 后重开、unsupported major/required feature 拒绝；
- Engine/E2E：WAL overlap 对拍、checkpoint 前后写入、backup/restore、restart、损坏 fail-closed、read-your-writes；
- 性能：100k/1m 版本的 build/open/point/batched scan/checkpoint/compaction P50/P95/P99、峰值 RSS、读写放大和 artifact bytes，逐轮校验结果；
- `fmt`、严格 Clippy、workspace tests、locked production build、架构/禁词/单文件上限和 HTTP E2E 全部通过。

## 后果

该决策把当前 JSON checkpoint 升级为可验证、可批量读取和可压实的物理层，同时保持 WAL 单一真相和 StorageEngine 可替换边界。代价是 Manifest、reader lease、格式兼容和 maintenance 状态机显著复杂，必须按上述纵向切片逐步闭环；在 typed property 列与规模门禁完成前，需求矩阵仍将“列式基座与 compaction”标为 `Partial`。

## Phase 1 实现记录

2026-09-08 已实现 `storage-columnar` 与 `storage-delta` foundation、Storage API bounded batch visitor，以及模块化 `storage-local` v2：确定性 row group、UTF-8 dictionary/ordinal、per-ID commit delta-varint、schema RLE、operation bitmap、payload offsets/data、header/block/footer CRC、文件强摘要、深度重开验证、惰性共享 group cache和 group 内二分点查。Base 使用 `Arc` 固定视图，snapshot 只捕获有界 delta；checkpoint 后旧 snapshot 保持可读。现有 v1 JSON checkpoint 可只读打开并在下一 checkpoint 迁移 v2。

实现测试覆盖随机 MVCC oracle、base/delta update/delete/type merge、批次提前停止、失败 admission 不变、sequence gap、pinned snapshot、Manifest/segment 损坏、v1→v2 与 Engine/图 artifact 备份恢复。100k production 基线已经记录。

Phase 2 已按 [ADR-0028](0028-persistent-delta-runs-and-tiered-compaction.md) 完成 persistent run、自动 freeze、稳定 k-way scan、分层 compaction、hard backpressure、旧格式兼容和 100k/1m oracle。Phase 3 已按 [ADR-0029](0029-storage-file-leases-quarantine-and-space-admission.md) 完成 reader/backup lease、启动 orphan 协调、两阶段有界回收、空间 admission 与物理放大指标。Phase 4 已按 [ADR-0030](0030-streaming-multi-base-checkpoint.md)、[ADR-0032](0032-bounded-row-group-cache.md)、[ADR-0033](0033-selective-columnar-point-read.md) 和 [ADR-0034](0034-streaming-delta-compaction.md) 完成 Manifest v4 multi-Base、范围路由、选择性点查、有界 cache 和单 row-group incremental checkpoint/compaction encoder。typed property 列与 file-backed large-output sink 尚未完成，因此需求矩阵仍标记为 `Partial`。

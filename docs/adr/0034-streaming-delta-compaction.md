# ADR 0034：流式 Delta compaction 与发布验证

- 状态：Phase A/B implemented；Phase C 待目标规模证据
- 日期：2026-09-08
- 关联决策：[ADR-0028](0028-persistent-delta-runs-and-tiered-compaction.md)、[ADR-0030](0030-streaming-multi-base-checkpoint.md)、[ADR-0031](0031-cross-architecture-performance-and-io-acceleration.md)

## 背景与证据

1m production profile 的进程峰值约 1.50 GiB，并在 checkpoint 前的 publish/compaction 期已经出现。当前 compaction 同时保留所有 input bytes、`merge_physical_rows` 产生的全量 `Vec<PhysicalRow>`、完整 output bytes，并在发布后用 `reopened.all_rows() != built.all_rows()` 同时 materialize 两份输出。该验证不增加正确性：immutable published bytes 已有逐 byte 来源，`ImmutableRun::open` 又会完整验证 envelope、digest、CRC、column canonical form、coverage 和排序。

单纯用 SIMD 加速这一流程不会消除对象与 payload 的峰值所有权；`io_uring` 也不能降低全量 Vec。首先改变算法与所有权边界。

## 决策

### Phase A：删除全量验证副本

freeze/compaction 发布后先比较重新读取的 bytes 与准备发布的 canonical bytes，任一差异 fail closed；随后 `ImmutableRun::open` deep reopen。禁止用两份 `all_rows()` 做相等比较。测试必须证明 byte mismatch、deep corruption、coverage/count mismatch 仍被拒绝。

这一步不改变格式、Manifest、durability 顺序或查询结果，独立 profile 后再进入 Phase B。

### Phase B：增量 sorted segment encoder

`storage-columnar` 提供可复用 `SortedSegmentEncoder`：

- `push(PhysicalRow)` 逐行执行行限制、严格 `(ResourceID, CommitSeq)` 顺序、payload/row/segment checked accounting；
- 内存只保留一个 `row_group_rows` group；group sealed 后立即编码到 output sink，并记录固定大小 directory entry；
- `finish` 写 canonical header/directory/footer，产物必须与现有 `SegmentReader::build_sorted` byte-for-byte 相同；
- 空输入、单 ID 超长历史、边界行、错误后的 encoder 均有明确状态，失败后不得继续产出可发布 bytes。

`compact_runs` 直接把 `PhysicalMergeCursor` 喂给 encoder，不再构造全量 merged rows。输出计数必须等于输入计数；duplicate key、source order regression、coverage 与 hard limit继续 fail closed。freeze 可继续使用已受 `freeze_rows/freeze_bytes` 限制的 memtable Vec，但复用相同 encoder，避免两套 canonical 实现。

首版 sink 可以是有界 `Vec<u8>`，将对象峰值从 `O(output rows)` 降为 `O(row_group_rows)`；output byte 上界仍由 `max_compaction_bytes`/`max_segment_bytes` 控制。

### Phase C：大输出文件 sink

当 output byte profile 证明内存中的 canonical bytes 仍是主峰时，将 encoder sink 抽象为 `SegmentSink`，由 portable blocking temp-file backend 实现：先顺序写 group 与 directory，checked seek 回填 header，再顺序校验/计算强 digest并写 footer，最后遵守 DurablePublisher 的 file sync、immutable rename、directory sync、deep reopen 与 Manifest publish 顺序。内存 sink 继续作为 canonical oracle和小文件快路径。

可选 `io_uring` 只能实现 sink 的有界 write/fsync adapter，且必须满足 ADR-0031 的收益、fallback、completion 和双架构门禁；不能改变 encoder 状态机。旋转盘默认单 writer，不并行制造随机 I/O。

### 内存与文件 hard limit

compaction 的可证明上界包括 input immutable bytes、一个 source group/reader、heap 的 `fan_in` 行、一个 output group、directory entries、sink in-flight bytes 和发布/reopen窗口。所有乘法/加法 checked；配置必须防止 output limit 大于可用的 sink/地址空间。未来 multi-file run 需独立格式 ADR，不能用多个相同 commit coverage 的旧 run binding绕过 Manifest 连续性契约。

### 指标与门禁

新增 last/maximum compaction input rows/bytes、output rows/bytes、maximum buffered rows/estimated bytes、elapsed 和 sink/backend 指标。性能基准在 `${PERSISTENT_DIR}` 持久路径记录每阶段 VmRSS/VmHWM；不得用 `/tmp` 数字作结论。

- canonical：旧 builder 与 encoder 对空、随机、边界、多版本输入 byte-for-byte 相同，固定 digest 不变；
- correctness：随机 fan-in 与完整 merge oracle 对拍，duplicate/coverage/limit/corruption错误码稳定；
- failure：short write、read-back mismatch、sync/open失败不发布 Manifest，orphan由既有恢复协议处理；
- architecture：x86-64、原生 ARM64 运行相同测试、digest与 E2E；
- performance：1m publish吞吐/P95 不得回退超过 3%；Phase A/B 分别报告峰值 RSS。进入默认路径至少降低目标阶段峰值 10%，或在内存不增加的情况下改善关键延迟/吞吐 10%。

## 后果

compaction 不再通过同时构造多份逻辑数据库来验证自己，正确性收敛到 canonical byte identity 加 deep reopen。增量 encoder 是 checkpoint、run、backup rewrite 与未来 I/O backend 可复用的边界；其代价是要维护显式 builder 状态和更细的故障测试。

## 实现记录

Phase A 已以 read-back byte identity + deep reopen 替代双份 `all_rows`，1m 峰值 RSS 从 1,576,692 KiB 降至 1,280,908 KiB。Phase B 的可复用 `SortedSegmentEncoder` 已接入 run compaction、freeze 和 multi-Base checkpoint；固定 segment/run digest 不变，失败 encoder 为终态。最终 1m profile 合并过最大 640,000 行/112,096,386 input bytes，但 compaction 与 checkpoint 最大 row buffer 都仅 4,096 行/1,110,272 estimated bytes；publish 为 45.98k/s，峰值 RSS 1,053,812 KiB，相对 1,803,624 KiB 无界 multi-Base profile 下降约 41.6%。

当前最大 output bytes 仍由有界内存 sink 持有。Phase C 只在超内存/大 payload profile 证明 output bytes 成为主峰后实现；在此之前 `max_compaction_bytes`/segment hard limit 是明确容量边界，不能把该路径描述为无限规模。

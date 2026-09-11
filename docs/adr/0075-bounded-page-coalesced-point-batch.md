# ADR 0075：有界批量点查与页合并物化

- 状态：Implemented
- 日期：2026-09-11
- 关联：ADR-0045、0048～0052、0068～0069；HDD 分级读取、全局内存预算、快照权威读

## 背景与问题

当前 `SnapshotReader` 只有单 ID 点查。调用方对一组 ID 循环调用 `get_row` 时，每个 ID 都独立完成 Delta、Run、Base 路由，并在 Columnar v3 group 中独立读取同一组 authority metadata。惰性 payload 已能把相邻 page 合成不超过配置上限的 extent，但每次单点 lookup 都创建新的 page reader；不同 ID 不能共享已经验证和解码的 extent。机械盘上的 seek、metadata 读取和小范围 payload 读取因而随请求 ID 数近似线性放大。

批量点查不能以无界 `Vec`、全段 payload decode 或改变 MVCC 选择规则换取吞吐。它还必须保留输入顺序和重复 ID，确保 tombstone 阻断旧值，维持 range watermark 的唯一物理归属证明，并允许通用 storage provider 继续只实现单点接口。

## 决策

### 向后兼容的 API 与显式执行上下文

`SnapshotReader` 增加对象安全的 `get_rows` 与带 `PointBatchOptions` 的 `get_rows_with_options`。默认实现以单点循环提供兼容语义；local provider 覆盖优化实现。options 可携带共通 `Deadline`，默认无 deadline。空输入返回空结果。

输出严格与输入等长、同序：第 `i` 个槽只对应第 `i` 个 ID。重复 ID 不重复进行物理 lookup，但必须在每个对应槽返回独立 owned row。不存在、在快照前尚未创建及被可见 tombstone 删除均返回 `None`。任何 ID 的 I/O、格式、内存或 deadline 错误使整个调用返回错误，不暴露部分结果。

local provider 增加两个独立硬上限：

- `max_point_batch_rows`：请求 ID 数上限，同时约束排序 ordinal、去重映射、路由状态和结果槽数量；
- `max_point_batch_materialized_bytes`：最终 owned rows 加批内唯一中间物化 rows 的保守峰值上限，包含 ID、type、payload 和固定 row/slot 估算。

上限检查和 checked arithmetic 必须在对应大分配或 payload I/O 前完成。拒绝使用稳定的 `STORAGE_LIMIT`；deadline 使用共通 `DEADLINE_EXCEEDED`。API 输出是调用方所有权，返回后不再计入数据库 cache，但生产实现仍以该批硬上限限制一次调用形成的峰值。

### 三层 planner，职责不穿透

批量点查拆成三个模块化边界：

1. snapshot 层只负责输入 ordinal 排序、完整 key 去重、重复位置映射、最终物化峰值准入和原序恢复；
2. file-view 层只负责 Delta/Run/Base 的 MVCC、coverage 与 range 路由，按物理 reader 收集仍未解析的有序唯一 ID；
3. columnar reader 只负责 segment 内 group 定位、filter、authority metadata decode、page reader 复用和 payload 物化。

不把 Manifest、coverage 或 Delta 规则下沉到列式格式模块；也不让 snapshot 层解析 group/page。批量实现复用单点的 `PointLookup`、filter registry、codec registry、source、read-memory pool 和错误映射，不建立第二套格式权威。

### MVCC 路由与批内去重

snapshot 对输入构造有界 ordinal 数组，以完整 `ResourceId` 稳定排序并折叠相等项，不复制 key 内容。file-view 先对每个唯一 ID 查询不可变 Delta snapshot；Delta 命中包括 tombstone，且继续验证其 commit 必须高于 durable delta watermark。

未命中的 ID 按现有单点规则计算 `eligible_end`、range watermark 和 `covered_end`。Run 仍按新到旧遍历；每个 Run 只接收时间合格、未被 checkpoint coverage 排除、key range 命中且尚未找到版本的 ID。一个 Run 返回可见版本后，该 ID 不再访问更旧 Run/Base；tombstone 同样终止。最后按互不重叠的 Base key range 分组查询，并验证 Base winner 不高于对应 watermark。

这一算法只合并相同物理 source 上可以安全同时执行的工作，不改变单点查询的 source precedence。批量与逐项单点必须对所有 snapshot、重复 ID、跨 group 同 ID 历史、range-local checkpoint 和 pinned old view 得到逐字节相同结果。

### group metadata 单读与可证明选择

`SegmentReader` 增加只接受严格递增唯一 ID 的 lazy batch primitive。它对 group key range 做二分切片，并只处理尚未命中的请求：

- filter partition 通过现有 bounded cache 加载一次，对批内 ID 分别探测；全负时不读 authority metadata；
- cache 中已有完整 decoded group 时复用它；v2 miss 只做一次受治理的 group decode；
- v3 miss 对同一 group 只读取一次连续 authority metadata extent，并创建一个共享 `PayloadPageReader`；
- batch header decoder 单遍验证 ID dictionary、ordered ordinals 和 commit delta，只为请求命中的最新可见 ordinal 解码 type/schema/operation/payload range；不得为批量点查构造全 group payload rows。

group 跨界可能包含同一 ID 的不同版本，因此 group 仍按物理新到旧处理，只有找到 snapshot 可见版本才解析该 ID。所有 canonical order、column length、CRC/digest、payload range 和 row validity 验证保持 fail closed。

### page 去重、连续区间合并与顺序恢复

不同 group/source 的 lazy winner 在最终输出前统一分组到其共享 page reader；组内请求按原始有序 ID 对应的 payload range 递增物化。相同 page 只读取/解码一次，相邻 page 继续合并为不超过 `max_read_extent_bytes` 的 positioned extent。第一版只合并实际连续或已经落入同一 extent 的页，不跨未请求 gap 做投机读取；跨 gap 合并必须先增加显式 read-amplification 上限并由目标 HDD A/B 证明。

物化前先计算唯一 winner bytes 与按重复位置展开后的最终 bytes，再检查两者之和及结果 slot 固定成本。通过后才开始 payload I/O。物化结果先保持唯一 ID 序，再按 ordinal 映射移动/克隆到原请求槽。deadline 在排序完成后、每个 source/group 前和每个 payload extent 前检查；超时不返回部分向量。

### 内存、并发与故障

- batch 行数硬上限使 ordinal、route、winner、reader bucket 与 output slots 为 `O(max_point_batch_rows)`；所有容量计算使用 checked arithmetic 和 `try_reserve`。
- source buffer、authority metadata、v2 transient decode、lazy extent 和 page codec session 继续竞争同一个注入的 Columnar parent memory account；batch primitive 不创建隔离大池。
- page reader 的单槽 extent reservation 在替换前先释放，单 reader 不同时保留两个 extent；多个 winner reader 同时存在时仍受共享父池限制。
- snapshot 与 FileReadView 均不可变，批量读不持有 Engine/storage 写锁或 maintenance mutex；旧 snapshot 继续 pin 原 reader lease。
- 任意 read/decode/materialize/clone allocation/deadline 失败只丢弃局部结果和 reservation，不改变 cache authority、Manifest、Delta 或 namespace。

### 可观测性

storage metrics 增加 batch requests、input IDs、unique IDs、deduplicated IDs、batch rejections 与 result materialized bytes。Columnar lazy usage 增加 batch calls、batch IDs、batch groups 和 batch metadata reuse；已有 metadata calls/bytes、payload pages/extents/cache hits/read/decoded/materialized bytes、codec/CRC 与 parent-memory usage 保留为物理证据。

指标使用饱和计数，不参与正确性。单点 `get_row` 计数语义不变；批量输入的每个位置计入 `point_gets_total`，source touched/pruned 按去重后的实际 lookup 计数，避免把重复 ID 伪装成物理读取。

## 正确性与兼容性

- trait 默认实现保证其他 provider 源码兼容；新增 options 不改变已有 `get`/`get_row`。
- local 优化结果必须与对同一 immutable snapshot 逐项调用 `get_row` 的 oracle 完全一致。
- 重复 commit、跨 source 物理 ownership 重叠、Base 高于 watermark、Delta 低于 durable watermark 均继续作为 corruption 失败，不能由 batch 去重掩盖。
- v2 只读兼容、v3 Raw/任意注册压缩 codec、filter off/on、cache 可容纳/不可容纳和 file/memory source 都使用相同输出契约。
- 文件格式、Manifest、WAL、backup 和跨架构 canonical bytes 不变。

## 验证门禁

- API：空、单个、无序、重复、缺失、tombstone、过大 rows/bytes、已过 deadline 与默认 provider fallback。
- MVCC：Delta/多 Run/Base、同 ID 跨 group 历史、future Run、range watermark、局部 checkpoint、旧 snapshot pin、重开和 Raw/压缩组合，与逐项 oracle 对拍。
- I/O：同 group 多 ID 的 v3 metadata read 从逐项 `N` 次降为一次；同 payload page 只读一次，相邻页形成受 `max_read_extent_bytes` 约束的 extent；稀疏非连续页不投机跨 gap。
- 资源：最小 batch/物化上限 exact boundary 接受、`+1` 拒绝；source、metadata、lazy extent、codec 与 v2 transient 的 parent peak 不超 limit，正常/error/deadline/panic 后 used 归零。
- 损坏：filter、metadata CRC/digest、dictionary order、ordinal、commit delta、schema RLE、operation bitmap、payload offset/page CRC/codec descriptor 任一损坏 fail closed 且无部分结果。
- 并发：读与 freeze/compaction/checkpoint/reclaim 并发、reader lease 释放、cache eviction 和相同 batch 多线程压力不死锁、不混淆 snapshot。
- 全 workspace、fault/process、旧格式、HTTP E2E、正式文档、单文件 3,000 行以及原生 x86-64/ARM64 阻断门禁不得减少。

## 性能裁决

在持久非 tmpfs 文件系统，以 production profile 对相同已形成 Base/Run 做逐项 `get_row` 与 `get_rows` 交替 A/B。至少包含 1/16/128/1,024 IDs、同 group 稠密、跨 group 连续、跨 Run 混合和稀疏随机四类分布，每项至少 30 对样本；分别记录 P50/P95、paired mean 95% 区间、source calls/bytes、metadata calls/bytes、payload pages/extents、cache 状态、进程 I/O 与 physical I/O。

接受条件：同 group 16/128 ID 的 authority metadata calls 必须由每 ID 一次降为每 group 一次；相同 page 不重复 source read；128/1,024 稠密或连续场景 paired mean 95% 区间上界小于 0；稀疏随机 source bytes 不得因跨 gap 投机读取增加。若页面已由 OS cache 命中或介质并非可证明的物理 HDD，只能声称 CPU/syscall/逻辑读取改善，不能声称物理寻道收益。

双架构 correctness 为发布硬门禁；性能结论分别记录 x86-64 与 ARM64，不能由一侧外推另一侧。未达到门槛时保留 API 和正确性实现，但 local provider 可回退逐项 planner，且不得默认启用更激进预读、Direct I/O 或异步 I/O 后端。

## 不采用的方案

- 不在 API 外层简单循环并标记为 MultiGet：它没有减少 group metadata 和 page reader 重建。
- 不按 hash 分组：输出与磁盘访问需要确定性，完整 key 排序也避免 fingerprint collision 成为正确性依据。
- 不先 materialize 每个 source 再做 MVCC winner：会读取最终被新版本/tombstone 遮蔽的 payload。
- 不对 v3 批量请求 full-decode 整个 payload group：会破坏大 payload 下的选择性与内存门禁。
- 不在本变更中默认启用跨 gap readahead、Direct I/O 或 `io_uring`：这些需要独立 queue depth、放大、取消和目标设备证据。
- 不为批量读取修改持久格式；分级目录页属于后续独立格式 ADR。

## 非目标

本 ADR 不实现网络批量 HTTP 协议、分级目录页新格式、跨请求持久 payload cache、异步 runtime、远程对象存储 range coalescing，也不改变 CRC、压缩或 SIMD 默认策略。

## 实现与证据

- 设计提交 `d8379ba`；生产实现与 benchmark 提交 `090ba02`。
- `SnapshotReader` 提供兼容 fallback 和可选 deadline；local provider 以 `max_point_batch_rows`、`max_point_batch_materialized_bytes` 约束排序、路由、唯一 winner、最终 owned rows 与 slots 的保守峰值。
- file-view 对唯一 ID 执行 Delta/Run/Base coverage 路由；Columnar batch primitive 对同 group 单读 metadata、共享 page reader，连续请求页在 `max_read_extent_bytes` 内合并，未请求 page gap 不预读。
- API、v2/v3、filter、Raw/压缩、cache、跨 group MVCC、tombstone、重复/乱序输入、旧 snapshot/reopen、deadline、精确 bytes 边界及稀疏页 I/O 均有自动化 oracle；完整故障、兼容与六轮 HTTP E2E 未减少。
- 持久 ext4 production A/B 及适用边界见 [Storage 批量点查验证](../STORAGE_POINT_BATCH_VERIFICATION.md)。

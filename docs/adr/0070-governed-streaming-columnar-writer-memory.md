# ADR 0070：父预算治理的流式 Columnar writer 内存

- 状态：Accepted；本地实现与验证完成，原生 ARM64 与物理 HDD 发布门禁保持开放
- 日期：2026-09-11
- 关联：ADR-0030、0039、0048、0059、0066、0067、0069；局部 checkpoint、压缩页和全进程内存硬边界

## 问题与所有权审计

`SortedSegmentEncoder` 当前只统计 `maximum_buffered_estimated_bytes`，没有在采用输入行、扩展 group/目录容器或生成列之前与进程父池竞争。按行数切 group 也不能限制 decoded 字节：少量大 payload 可以远大于普通 group，而高度可压缩的输入仍可能形成较小持久 block。编码时同时存在输入 `PhysicalRow`、authority 列、扁平 payload、逐页输出、可选 filter、完整 block 和 codec session；统计一个成品 block 上限不能证明这些所有者的合计受控。

当前 v3 路径还把八个 authority 列从临时数组 clone 到 `EncodedColumn`，再把所有列复制到完整 block，最后才写入 sink。Raw payload 先按页复制，随后又组装为 paged column。重复复制增加内存带宽与峰值，并延迟 HDD 顺序写。`finish_encoded_segment` 的校验回读缓冲也未取得 writer scratch 额度。

调用方输入可能仍由 memtable、transient reader 或 merge cursor 的 reservation 覆盖；普通 `PhysicalRow` 没有可安全拆出的 allocation token。writer 不能假装取得了上游 token，也不能在采用行后立即解除上游计费。本 ADR 采用保守重叠计费；可转移 owner 的零重复计费 API 必须另行设计。

## 决策

### 独立 writer 内存模块

新增 `storage-columnar::encode_memory`，与 read cache、source、lazy 和 codec session 从同一 Columnar 父预算派生两个域：

1. `buffered`：encoder 固定 group slot、已采用行的字符串/payload、目录 entry 与跨 group 排序键；
2. `scratch`：authority/dictionary/filter/paged payload、CRC/摘要和 finish 回读缓冲的短期工作区。

两个域公开 `used/peak/limit/rejections`，但局部上限之和不放大父池。额度不足返回可重试 `COLUMNAR_ENCODE_MEMORY`；不得静默降低 durability、跳过 CRC、改变压缩策略或发布部分文件。计量仍是保守 allocation ownership estimate，不冒充 allocator RSS。

`RowGroupCachePool` 继续作为兼容名称，但内部持有明确的 Columnar 父预算并可为生产 writer 创建共享 `EncodeMemoryPool`。公共独立 encoder 构造器使用 checked 隔离根；LocalStorage 的 Base/Run/checkpoint/compaction/history writer 必须显式注入数据库共享 pool，不得各自创建隐式 4 GiB 或无界根。

### Decoded group 字节硬边界

`ColumnarLimits` 增加独立 `max_decoded_row_group_bytes`。它限制一个 encoder group 的保守 decoded ownership，也限制 reader 接受的目录 estimate；不能用 `max_row_group_bytes` 的压缩后 block 上限替代。

encoder 在采用下一行之前计算 checked footprint：

- 空 group 中单行超过上限，立即拒绝且不写 sink；
- 非空 group 加入下一行会越界，先完整编码已有 group，再对新 group 取得额度；
- 行数与 decoded 字节任一达到边界都 flush；同一资源历史允许跨物理 group，MVCC 顺序不变。

默认值保持现有普通数据的分组行为；配置校验要求它能容纳一个合法最大行的生产配置，且进程父池启动预检能支持一个 decoded group、其编码 scratch、codec session 和必要 source/read 重叠。局部并发仍通过可重试背压竞争，不按 writer 数预留全部最坏值。

### 可增长 reservation 与 adoption 顺序

`common::MemoryReservation` 增加 checked `grow`/`shrink`，递归更新所有父级，任一层失败回滚已经增长的祖先；零增长/收缩无副作用，过量 shrink 拒绝。reservation 仍不可 clone，Drop 只归还当前字节一次。

encoder 构造时先为固定 slot/container capacity 取得额度，再分配。`push` 在修改排序键、计数或 `Vec` 前增长 buffered token，成功后才采用 row；flush 成功并清空 group 后立即缩回该 group 的动态 owner，仅保留实际仍存活的 slot、目录和 previous-key 额度。错误或 unwind 由 encoder owner 一次释放全部剩余额度。

上游 reservation 若仍覆盖同一行，两个 owner 在真实重叠期都计费。这是安全背压而非内存泄漏；只有未来显式 transfer API 能消除，不允许通过提前 drop 任一 token 制造账面低峰值。

### 分片组装与顺序写

v3 编码生成 `EncodedGroupParts`：固定 header、descriptor、owned columns 和固定 footer。构建阶段移动八个 authority 列而不是 clone；Raw 页直接引用当前输入页写入 canonical paged column，不再生成逐页 `Vec` 集合；压缩页仅保留当前页临时结果，目录槽位预先建立并就地回填。

CRC-32/IEEE 和 BLAKE3 在相同规范字节序上增量计算。完成全部长度、上限、checksum 和 segment-size 校验后，大于 128 KiB 的 group 用短写/中断安全的 vectored I/O 顺序发射 header → descriptors → columns → footer，不再分配 MiB 级完整 block；不大于 128 KiB 的 group 使用有界合并，避免小压缩块的 scatter/gather 固定成本。阈值来自持久文件相邻 A/B，不改变格式。staged sink 写失败使 encoder terminal，由上层丢弃未发布文件；Manifest 可见性和字节格式不变。

scratch 必须在首次 dictionary/column/page allocation 和 sink write 前按已验证输入 footprint 的保守上界取得。该上界覆盖已知列、字典节点、页输出、filter、I/O vector 和至多 128 KiB 合并 owner；codec 自身工作区另由 codec session 额度覆盖。统计同时记录 buffered/scratch 最大 admission；它不冒充 allocator RSS。finish 的回读 buffer 在分配前取得精确额度并在摘要完成后释放。

### 指标与性能口径

`SegmentEncodeStats` 增加 maximum buffered/scratch admitted bytes；LocalStorage/Engine metrics 聚合 writer 域 used/peak/limit/rejections。正常返回、错误、panic、staged abandon 和最后 writer drop 后 used 必须归零。

性能报告使用 production profile 和 `${PERSISTENT_DIR}` 等持久路径，保存相同输入的旧完整-block oracle与新分片 writer 交替样本、P50/P95/P99、逻辑/实际写入、seek/write/sync 次数、文件摘要、父子 peak、codec/CRC 工作量。热 OS cache 或 Virtual Disk 只能证明 CPU/复制与持久文件行为；不得称为物理 HDD 吞吐认证。

## 模块边界

- `common::memory`：通用 grow/shrink 原子不变量，不知道 Columnar 或 encoder；
- `storage-columnar::encode_memory`：writer 域、错误映射、usage 和 scratch contract；
- `storage-columnar::stream_encoder`：行 adoption、decoded group 切分、token 生命周期和统计；
- `storage-columnar::format_v3`：canonical group parts、增量校验与顺序 emission；
- `storage-local` writer 组合层：只注入共享 pool、staged sink 和 workload I/O context；
- Engine：启动预检与指标映射，不承载编码算法。

每个 Rust 源文件保持 3,000 行以内。若 `format_v3.rs` 接近职责或行数边界，应把 writer parts 移到独立 `format_v3/encode.rs`，不得扩大 `engine.rs`。

## 实现顺序

1. 实现并证明 reservation grow/shrink 的父子并发、失败回滚、溢出、过量收缩和 unwind。
2. 增加 decoded group 字节限制与 `EncodeMemoryPool`，先接入 encoder adoption/flush/finish，再映射 usage。
3. 将 v3 group assembly 拆为可校验 parts，移除 authority clone、完整 block 副本与 Raw 页中间集合；逐字节对拍原 canonical oracle。
4. 把 Base、Run、checkpoint、compaction、history 和恢复写路径全部改为显式共享 pool；增加创建目录/文件前配置负例。
5. 跑格式、架构、全特性 clippy、默认/故障/进程/E2E 与双原生门禁；在持久卷执行 30 对 production A/B，未达到正确性和回归阈值不更改默认值。

## 验收门禁

- 任意父/子额度竞争下 used 不超过 limit；grow 子层失败回滚祖先，shrink/Drop 不重复归还；
- 单行过大或 scratch 拒绝发生在本 group 的 sink write 前；释放竞争额度后新 writer 可重试，旧已发布 generation 不变；
- buffered token 覆盖实际存活 group/entry/previous key，flush、finish、error、panic、drop 后精确归零；
- 新 writer 与固定旧 oracle 在空段、v2兼容输入、Raw/adaptive、filter off/on、多 group、非零 region 下逐字节相同；
- write 调用保持前向顺序，大 group 不产生完整 block heap owner，小 group 的额外 owner 硬限 128 KiB；实际 source/output/CRC/codec 工作量不被统计优化掩盖；
- checkpoint、range checkpoint、freeze、compaction、history migration、backup/reopen 与故障注入语义不变；
- x86-64 与 ARM64 执行相同 correctness/错误/文件摘要门禁，并双向消费 portable backup；
- 目标物理 HDD 上的写吞吐、P95/P99、前台干扰和维护债务另行认证；Virtual Disk/零 physical I/O 不得关闭该项。

本 ADR 不改变文件格式、CRC 多项式、页 codec ID、默认压缩或 I/O backend。SIMD 继续由共通 runtime capability 与 portable oracle 选择；io_uring/Direct I/O 不因减少用户态复制而自动启用。

## 实现记录

- `common::MemoryReservation` 已支持 checked grow/shrink、父级优先准入、子级失败回滚和 Drop 精确归还。
- `EncodeMemoryPool`、decoded group 字节上限、Base/Run/checkpoint/compaction/range checkpoint/旧格式迁移显式注入、启动前 writer 单实例容量校验和 Engine 指标已接入。
- v3 writer 已移除八列 clone、Raw 逐页集合及大 group 完整 block owner；生产暂存文件转发 governed vectored read/write，Run 外层摘要缓冲也使用同一 scratch 域。
- 本地正确性、故障、Clippy 与 x86-64 持久卷 A/B 见 [writer 内存与发射验证](../WRITER_MEMORY_VERIFICATION.md)。原生 ARM64 和真实物理 HDD 的发布认证未由本机结果替代。

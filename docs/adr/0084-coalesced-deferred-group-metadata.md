# ADR-0084：校验绑定的 Row-group Metadata 连续读取

- 状态：Implemented；本地正确性/兼容门禁与持久虚拟 ext4 组件 A/B 通过，物理 HDD/原生 ARM64 门禁保持开放
- 日期：2026-09-12
- 关联：ADR-0031、0048、0066～0069、0075～0079；HDD 存储结构评审中的页/extent 分离与延迟物化要求

## 背景与问题

Manifest-bound Columnar v3 延迟打开已经避免读取和解压 payload body，但当前每个 row group 仍分别读取固定头、column descriptors、八个权威列组成的连续区域、payload page 固定头、完整 page directory、可选 membership 和 group footer。page 固定头还会在完整 directory read 中重复读取一次。持久 warm-cache 验证证明逻辑读取字节显著下降，同时也记录到 deferred open 的 source call 是 full open 的 5～5.85 倍；真实机械盘上，小请求进入设备 governor、系统调用和文件系统路径的固定成本，以及 metadata 与 footer 之间的定位，会直接影响启动和大量 segment reopen 的尾延迟。

不能通过一次读取完整 row group 来减少调用，因为这会重新读取全部冷 payload，破坏延迟打开的核心收益。也不能按配置的最大 page directory 投机读取，因为小 group 会把 payload body 当作 metadata 读入，并使读取放大随上限而不是实际数据增长。`io_uring`、Direct I/O 或增加 queue depth 不能修复格式没有暴露连续 metadata 边界的问题；异步提交更多小读还可能放大机械盘排队。

因此先让 writer 在格式中声明并校验绑定精确 metadata prefix，使 blocking positioned backend 能执行少量、连续、有界的读取。后端加速仍保持独立裁决。

## 决策

### 1. v3 minor-1 与旧格式兼容

Columnar segment 与 row-group 的 major 保持 `3`，新 writer 输出 minor `1`。minor-0 文件继续只读兼容，reader 根据每个 header 的 minor 选择规则，不改写已发布 generation。页格式、column descriptor、segment directory entry、segment footer、Manifest binding、排序和 little-endian 编码均不改变。

row-group 64-byte header 的 byte `60..64` 在 minor-1 中改为：

```text
metadata_prefix_bytes: u32 little-endian
```

minor-0 要求该字段为零，header CRC 仍为 `CRC(header[0..56])`。minor-1 的 header CRC 使用同一个 CRC-32/ISO-HDLC authority，按以下两个片段增量计算：

```text
CRC(header[0..56] || header[60..64])
```

CRC 字段自身 `56..60` 不参与计算。该规则把 metadata 长度绑定到 header，又不依赖 native struct layout。auto、portable 和 hardware kernel 必须产生完全相同的值；格式不使用 CRC32C，也不把 CRC 当作认证码或强摘要。group footer 继续用 descriptor BLAKE3、声明的 block CRC 和 footer CRC；完整 verify 继续重算整个 group 与文件强摘要。

segment header 的 minor 同步写为 `1`，其 byte `60..64` 仍为零，CRC 规则不变。reader 接受已知的 file/group minor；未知 minor 以稳定 `INCOMPATIBLE_FORMAT` 拒绝。segment minor 与 group minor 分别验证，使旧文件和未来按 group 演进仍有明确边界，不依赖进程架构。

### 2. Metadata prefix 的唯一规范定义

minor-1 的 `metadata_prefix_bytes` 必须精确等于从 group 起点到 payload page directory 末尾的连续字节数：

```text
64-byte group header
+ all column descriptors
+ authority columns 1..8
+ paged payload column header
+ all payload page directory entries
```

它不包含任何 payload page body、可选 membership column 或 group footer。writer 从实际已编码 page directory 得出该值，使用 checked arithmetic 转为 `u32`；无法表达、超过 group/column/read-memory 上限或不满足上述精确关系时，构建在写入前失败。

reader 不把声明值当作唯一真相。完成 descriptor 和 page header 解析后，必须独立计算：

```text
payload_column_start + 32 + page_count * 48
```

并要求它与 header 声明、payload descriptor 范围和实际 prefix buffer 末尾完全相等。过短、伸入第一个 payload body、越过 group、整数溢出、page count 超限、非 canonical column 顺序或 CRC 不一致均 fail closed。损坏的长度不得触发按该长度的大分配或越界 I/O。

### 3. 有界连续读取算法

Manifest-bound deferred open 保持先读 segment header/footer/directory，再按物理 group 顺序处理。minor-1 每组执行：

1. 读取固定 64-byte group header，验证 magic/version/features、row/column/descriptor/group 上限及包含 metadata length 的 header CRC。
2. 在任何第二次 I/O 前验证 `metadata_prefix_bytes` 至少容纳 header、全部 descriptor、八个非 payload 权威列和最小 page header，且不超过 `group_bytes - footer_bytes`、`max_row_group_bytes` 及 source region。
3. 从 header 末尾开始，以一次精确 positioned read 填充同一个受 `ReadMemoryPool::source` 父账户约束的 prefix buffer；已读取的 64 bytes 直接复制，不重复读取。resident source 可以借用完整 prefix，但必须得到相同解析结果。
4. 从该单一 buffer 解析 descriptor、校验八个权威列 CRC、解析并校验 page directory CRC，然后解码 authority headers。不得读取 payload body。
5. 可选 membership 位于 payload body 之后，仍按其精确范围单独读取和校验；footer 在更高物理 offset 单独读取。group 处理顺序保持单调，不能为了减少调用回跳到早先 offset。

因此无 membership 的 minor-1 group 使用 header、prefix tail、footer 三次 source call；其中 metadata 本体是两次连续调用且没有重复字节。minor-0 保留现有兼容路径。未来只有新 major 或经独立 ADR 扩展 segment directory，才可把 prefix 长度上移并把 header+tail 合成一次调用。

### 4. 模块边界与复用

- `format_v3` 只定义 canonical bytes、版本分派和 metadata 解析，不感知本地文件、Manifest 路径、设备拓扑或异步 runtime。
- `source` 增加内部的 governed prefixed-read helper：校验总范围、为完整目标 buffer 预留一次 source memory、复制已验证 prefix、只读取剩余 tail，并在成功、I/O 错误和 unwind 时释放。它不改变公开 `ByteSource` SPI，也不创建无治理旁路。
- CRC 只复用 `common::checksum::{hash, Hasher}`；压缩只复用现有 page-codec registry/session。不得在 storage reader 内添加架构 intrinsic、第二套压缩器或不同校验多项式。
- local storage 与 Engine 只汇总公开使用量，不解析 v3 header。批量点查、lazy payload reader、full verify、backup 和 publication 继续使用各自既有边界。

文件仍遵守单文件尽量小于 3,000 行。实现优先放入 `format_v3/deferred.rs`、`source.rs` 和独立测试模块；若兼容测试或 benchmark 使文件接近门槛，继续拆分，不回填到大型 `lib.rs`。

### 5. 内存、I/O 与失败原子性

prefix buffer 只在一个 group 解析期间存在。reservation 大小为精确 `metadata_prefix_bytes`，包含复制的 header；不得同时保留旧的 descriptor、authority 和 page-directory owned buffers。解析生成的 headers/page metadata 仍按现有 decoded estimate 与 cache registration 计费。

内存准入失败必须发生在 prefix tail I/O 前，返回稳定 `COLUMNAR_READ_MEMORY`。short read、`Interrupted` 重试后的最终错误、截断、CRC/shape 错误和 panic 都不得留下 parent used bytes。deferred open 是只读过程，不修改 Manifest、cache authority、lease 或文件，因此失败不产生需要回滚的持久状态。

设备 governor 仍覆盖每次真实 positioned read；逻辑 prefix 不伪装成单个物理 I/O completion。source usage 的 calls/bytes/errors 保持系统调用侧证据，不能用新增逻辑指标替代。

### 6. 可观测性

`SegmentIntegrityUsage` 及 storage/Engine 汇总增加：

- `deferred_open_coalesced_groups`：按 minor-1 prefix 路径成功解析的 group；
- `deferred_open_legacy_groups`：按 minor-0 兼容路径成功解析的 group；
- `deferred_open_metadata_bytes`：成功解析的精确 prefix bytes，总量包含每组 header 一次，不包含 payload、membership 和 footer。

只有整个 group 完成 prefix、membership（若存在）和 footer 校验后才累计 group 数与 bytes；失败不污染成功量。现有 skipped payload pages/bytes、source calls/bytes/errors、read-memory used/peak/limit/rejections、CRC/codec usage继续保留。指标使用饱和计数，不参与正确性或格式选择。

## 正确性与兼容门禁

- minor-0 Raw/Zstandard/LZ4、filter off/on 的 checked-in 或独立 legacy writer fixture全部可读，point/batch/scan/full verify 与升级前 oracle逐字节一致；新 minor-1 不改变公开行结果。
- minor-1 writer 的 buffered 与 streaming sink 对相同输入逐字节相同；x86-64 auto/portable 与 ARM64 auto/portable 生成相同 bytes、CRC 和 BLAKE3。
- metadata length 的零值、最小值减一、descriptor 内部、page directory 减一/加一、首个 payload byte、group/footer 之外、CRC 未同步修改及同步伪造长度均被拒绝。
- descriptor、各权威列、page directory、membership、footer、payload encoded/decoded CRC 的既有损坏矩阵不得减少；未命中 payload 的损坏仍只由命中、scrub、backup readback 或 full verify发现。
- 0/1/多 group、空 segment、最大 row/page/column 数、长 ID/type、跨 group MVCC、删除/重建、混合 Base/Run、restart/checkpoint/backup/restore和六组服务E2E全部通过。
- source memory exact-boundary接受、减一拒绝；短读、错误、deadline适用路径和 unwind 后 parent used归零。file/memory/custom source结果相同。
- architecture/formal-doc gate继续阻断单源码文件超过3,000行、产品 unsafe、正式第三方参考品牌、非little-endian格式和缺失双Tier构建定义。

## 性能与发布裁决

先保存 minor-0 baseline，再在同一 production binary 中以兼容 fixture 对 minor-0/minor-1 做交替配对。root 与报告必须位于 `${PERSISTENT_DIR}` 等持久、非 `/tmp`、非 tmpfs/ramfs 文件系统；每项至少30对样本，报告完整原始数组、P50/P95/P99、paired mean 95%区间和环境。

矩阵至少包含 Raw/LZ4/Zstandard × 1/16/128/1,024 groups，filter off/on，32/64 KiB page，短/长 authority metadata，并分别测：

- manifest-bound component open 与完整 Database reopen；
- warm cache、受控 cold cache和明显超内存数据集；
- 单独 reopen，以及 query/checkpoint/backup 干扰；
- x86-64 与原生 ARM64；目标物理 HDD 单列型号、转速/CMR-SMR、文件系统、cache和queue设置。

硬功能门槛：无 membership 的 minor-1 每组 source calls 必须由 minor-0 的6次降至3次，page header不重复读取；metadata source bytes不得增加，skipped payload pages/bytes和查询结果完全相同；所有 memory/CRC/兼容门禁通过。

默认 writer 切换门槛：完整 Database reopen 的 paired mean 95%区间上界不高于+2%，且16/128/1,024-group至少一项证明均值改善；目标HDD P95/P99不得回归超过5%。若只在warm虚拟盘上成立，只能声明软件调用减少，不能声明机械盘寻道或cold-start达标。

本 ADR 不据此启用adaptive压缩、`io_uring`、Direct I/O、自定义SIMD或更高queue depth。后续I/O backend必须在相同minor-1字节、CRC/codec、内存、取消、deadline和durability语义下单独A/B；blocking positioned backend始终保留为portable fallback。

[验证记录](../STORAGE_METADATA_PREFIX_VERIFICATION.md)保存 revision `bb33f3d` 的原始持久 ext4 报告与 SHA-256。Raw/LZ4/Zstandard × 1/16/128 groups 的确定性门槛全部通过：总 source calls 精确从 `4 + 6g` 降为 `4 + 3g`，source bytes 每组减少 32 bytes，metadata/skipped payload 和查询 oracle 相同。30 对批处理样本中 8/9 项的配对均值 95% 区间上界低于零；Raw/1 group 均值为 -5.63%，区间为 -10.06%～+0.20%，不声明显著改善。该设备是 warm-cache Virtual Disk，physical read bytes 为零，故不关闭物理 HDD、cold cache、完整 Database、1,024 groups、维护干扰或原生 ARM64 门禁。

## 不采用的方案

- 不读取完整row group：会把全部payload重新带入启动路径。
- 不按最大page数预读：会把配置上限转化为不可控读取放大。
- 不把未校验长度放入Manifest或进程内hint：两份authority会在升级、备份和恢复时漂移。
- 不扩展segment directory entry：能少一次header读取，但会同时改变directory layout、footer offset和旧reader边界；当前收益不足以承担更大的迁移面。
- 不把多个group跨payload合并成大extent：中间gap正是要跳过的冷payload。
- 不用异步I/O掩盖碎片化read：格式先暴露正确的连续范围，再依据目标设备决定backend。

## 非目标与诚实边界

本切片不实现分级segment根目录、跨segment批量reopen、OS cache控制、复杂RAID/LVM物理盘映射、全进程全部内存owner、真实ENOSPC/断电、长期scrub或完整required-free账本。它减少deferred metadata路径的调用和重复字节，但不能凭设计或warm虚拟盘报告关闭物理HDD、原生ARM64、超内存、并发维护和24h/7d/30d长稳硬门禁。

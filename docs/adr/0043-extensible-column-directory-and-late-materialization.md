# ADR-0043：可扩展列目录与 MVCC 安全的延迟物化

状态：Accepted
日期：2026-09-09

## 背景

当前 Columnar v2 已把 ResourceID、commit、type、schema、operation、payload offsets 和 payload data 分列编码，但 row group 只保存固定的九列长度。查询读取一个 block 后才能定位各列，block 只有整体 CRC；因此批量 `scan_type` 必须解码并复制每个版本的 payload，再由跨 Base/Run/memtable 的 MVCC merge 选出最终可见行。1m 热扫描虽已通过现有回归门禁，但仍读取约等于全库的 payload bytes，无法实现真正的列裁剪，也没有安全加入 typed property 列、zone map、Bloom 或新 codec 的稳定目录。

只按 row-group type summary 跳过“不含目标类型”的 group 是错误的：该 group 中较新的 Delete 或另一类型 Put 可能覆盖旧 group 中的目标类型版本。剪枝不能越过 ResourceID/commit 可见性判断。

本 ADR 冻结 Columnar v3 的扩展格式和读取协议。它先解决通用 MVCC 元数据扫描与 payload 延迟物化；typed Resource/Claim property column 在此目录上以独立 schema/generation 设计接入，不把领域 JSON 解析塞进 storage foundation。

## 决策

### 1. 模块边界

`storage-columnar` 按职责拆分，任何 Rust 文件继续受 3,000 行硬门禁，并在约 2,500 行前主动拆分：

```text
model.rs         PhysicalRow、RowHeader、limits 与内部布局模型
codec.rs         v2 只读兼容、authority 列 codec 与选择性解码
format_v3.rs     v3 descriptor/page/校验/压缩编排
column_codec.rs  object-safe codec registry 与内置能力
lazy.rs          DeferredPayload、合并 extent 读取与物化
reader.rs        格式分派、point/cursor 公共 facade
source.rs        memory/file-neutral 随机访问边界
```

依赖方向保持 `storage-columnar <- storage-delta <- storage-local`。foundation 不依赖 Engine、WAL、语义模型或具体文件系统；`ByteSource` 仍是唯一随机访问边界。

### 2. Columnar v3 格式

新写入默认产生 v3；reader 同时接受 canonical v2 和 v3。Manifest 继续绑定整个文件的 size、BLAKE3 和 CRC，Base/Run 发布、lease、备份与恢复协议不变。v3 使用显式 little-endian，不写 `usize`、native enum layout、指针或平台对齐字节。

每个 row group 包含：

1. 固定 header：magic、major/minor、required/optional feature bits、row count、column count、commit min/max、descriptor length、header CRC；
2. 按 `ColumnId` 严格升序且不重复的固定宽度 descriptor；
3. 各列编码 bytes；
4. block footer：总长、descriptor digest 和 block CRC。

descriptor 至少绑定 `column_id`、`codec_id`、flags、physical offset/length、logical value count、logical bytes、encoded CRC 与 reserved-zero。range 全部使用 checked `u64`，必须位于本 group，不能重叠、别名或指向 header/footer。九个 authority 列是 required；未知 required column/codec/feature 返回 `INCOMPATIBLE_FORMAT`，未知 optional column经结构与 checksum 验证后可跳过。

内置 `ColumnId` 为稳定整数命名空间，不由数组位置表达语义。保留区间供未来 typed property、统计和剪枝元数据使用；扩展列必须由 schema/generation proof 解释，不能覆盖 authority 列。

### 3. Codec registry

`ColumnCodec` 是 object-safe、无 I/O、无 Engine 依赖的 SPI，descriptor 只记录稳定 `CodecId` 与 codec parameter bytes。registry 必须：

- 拒绝重复 ID、未知 required codec、超限参数和非 canonical 编码；
- 区分 fixed-width、dictionary、RLE、bitmap、offset、paged-bytes 等能力，不让调用者按 ID 猜测；
- 分离 scalar authority kernel 与可选优化 kernel；两者输出或逻辑值不一致时 fail closed；
- registry digest 不进入 canonical file bytes，文件只依赖稳定 codec ID/version；
- 新 SIMD/压缩实现只能作为同一逻辑 codec 的 runtime backend，并服从 ADR-0031 的双架构 oracle 和收益门禁。

v3 writer 注册已验证的 dictionary/u32/delta-varint/RLE/bitmap/u64-offset 与 paged-bytes 能力；payload 页内部再用独立稳定 codec/version 选择 raw 或 adaptive Zstandard level 1。现有 CRC32 与 BLAKE3 实现通过安全库运行时选择 x86-64 PCLMUL/SSE/AVX、ARM64 CRC/NEON 或 portable fallback；工程不复制 intrinsic，也不使用全局 `target-cpu=native`。固定格式摘要和原生双架构 CI 保证 backend 不改变 canonical bytes、摘要或错误语义。

压缩不是默认成立的收益。当前实现提供 `Raw` 与显式 `AdaptiveZstdLevel1`；后者先用固定、无分配的 256-byte symbol sample 和重复块探测跳过高熵页，压缩后只有至少节省 12.5% 才写 Zstandard，否则逐页回退 raw。page entry 同时保存 encoded/decoded length、codec ID/version 以及编码态和解码态 CRC；decoder 在分配或解压前检查两种长度、页绝对上限和 expansion ratio，拒绝压缩炸弹。默认仍为 raw，只有完成 ADR-0031 的目标介质、多样本、双架构回归门禁后才允许把 adaptive 模式设为默认。

### 4. Paged payload 与完整性

payload data 使用 paged-bytes codec。列起始是有上限的 page directory，随后是按逻辑顺序连续的 pages。每个 entry 绑定 logical start/decoded length、physical start/encoded length、codec/version、encoded CRC、decoded CRC 和 reserved-zero；page ranges 必须连续、无重叠且完整覆盖 logical payload bytes。16/32/64 KiB 的 1m 单变量实测选择 32 KiB 为默认页；单个超大 payload 可跨页，空 payload 不产生无意义 allocation。超过可配置阈值的大值后续可进入独立 blob/extent，但只能由权威行保存不可伪造引用，不能绕过 MVCC、checksum、backup 或回收。

descriptor CRC 覆盖 canonical page directory；每个 page 在解压前校验 encoded CRC、解压后校验 decoded CRC。block CRC 与文件 BLAKE3/CRC继续在 open/deep verify 时覆盖全部 bytes。查询期读取 metadata column 时校验该列 CRC；物化 payload 时只读取覆盖目标 range 的 pages，逐页校验、限额解码后截取目标 bytes。因此既不依赖“打开时曾经正确”返回未校验数据，也不为一个小 payload 重读整个 payload column。

page 是校验、压缩和最小选择性读取单位，I/O extent 是设备调度单位，两者不能混为一个参数。lazy reader 把物理相邻的 metadata columns 合并为一次连续读取，并把相邻 payload pages 聚合为默认 1 MiB 的 extent；目标 HDD 在 256 KiB、512 KiB、1 MiB 起点上测量，并只允许依据顺序读吞吐、P95/P99 和队列等待自适应到不超过 4 MiB。extent 不能跨文件、generation、非相邻 range 或完整性边界；deadline、预算或错误立即停止后续提交。单行跨多页不能转化为每页一次 seek。

`max_column_bytes`、`max_payload_pages_per_group`、`payload_page_bytes`、`max_read_extent_bytes` 和 `max_lazy_materializations_per_batch` 是非零硬限制；所有乘加、转换与分配前置检查。page 必须不大于 extent，extent hard cap 为 4 MiB。压缩页还必须同时限制 encoded、decoded bytes 与 expansion ratio。

### 5. MVCC 安全的延迟物化

`RowHeader` 只含 ResourceID、commit、type、schema 和 operation；`DeferredPayload` 是不可伪造的受校验 locator，持有 source、绝对 page ranges、逻辑 slice、预期长度及 limits，不暴露路径或 fd。`LazyPhysicalRow` 提供只读 header 和一次或可重复的 `materialize()`；Delete 的 locator 必须为空。

`LazyRowCursor` 按 group 以单个连续 extent 读取并逐列校验 authority metadata columns，产生与完整 cursor 相同的 `(ResourceID, commit)` 严格顺序，但不读取 payload page。同一 group 的 deferred rows 共享一个短生命周期、至多 `max_read_extent_bytes` 的 payload extent buffer；命中相同 page/extent 的连续物化只做一次 source read，但每个 page 仍独立复核 CRC。该 buffer 随 group locator 生命周期释放，纳入全局/source byte accounting，不能演化为无界 reader 私有 cache。`storage-delta` 的 projected merge 对 Base、Run 和 captured memtable 执行统一 k-way merge：

1. 消费每个 ID 的全部 `commit <= snapshot` headers；
2. 检测跨 source 相同 MVCC key；
3. 选择最大 commit 的唯一可见版本；
4. 再判断 operation 与 type；
5. 只有最终匹配目标类型时物化 payload并进入有界 batch。

memtable 行使用 inline deferred payload，语义与 file locator一致。visitor 提前停止后不得继续读取 metadata 或 payload。checkpoint、compaction、backup verify 和兼容 `all_rows` 仍使用 authority full-materialization path，不共享查询过滤假设。

### 6. Cache、指标与剪枝扩展

v3 lazy scan 首版不向现有 decoded-row cache插入半成品，避免同一 key 两种对象破坏精确 accounting。后续 metadata cache必须由数据库级统一 byte/entry budget注册，不得按 reader 私有缓存。已有完整 row cache命中可作为正确性等价快路，但不能改变 source error语义。

新增单调指标：format v2/v3 reader数、metadata extents/read calls/bytes、payload materialization count、payload pages/extents、extent cache hits、encoded/read bytes、decoded/logical bytes、avoided payload bytes、checksum/decompress CPU、page checksum/decompression errors和lazy visitor early-stops。benchmark同时报告 source总量、逻辑payload量、`/proc/self/io`、读写放大和设备队列背景，不能用 OS page cache命中冒充磁盘读取下降。

同步 positioned read 是 HDD 默认 backend：单 scan 的每设备 outstanding depth 保持浅且有界，前台点查可抢占尚未提交的低优先级预取。direct I/O、mmap 或 `io_uring` 只有在指定 HDD/NVMe 的 cold/受控缓存、并发、取消、短读、介质错误和双架构矩阵均通过且端到端至少改善 10% 时才可默认启用；异步接口不得改变 durability 或错误原子性。

未来 `RowGroupPruner` 只能返回 `Keep` 或“有证明地排除”。type summary本身不能排除含覆盖版本的group；只有同时证明 ResourceID覆盖关系、snapshot和MVCC边界安全时才可组合。任何未知、陈旧、过预算或错误都回到 Keep/full authority path。

### 7. 发布与迁移

- 新 checkpoint/run 写 v3，已有 v2文件保持原地可读，不做就地重写；
- compaction或checkpoint自然把被覆盖范围升级为 v3；Manifest混合 v2/v3合法；
- backup保持opaque复制并在恢复端deep verify；双向 x86-64/ARM64作业必须实际包含v3 Base与Run；
- writer失败、短写、页目录溢出、sync/rename失败沿用 staged sink与无覆盖发布，不能安装部分v3文件；
- v3默认开启前必须通过同 workload 的逻辑digest对拍与回归阈值，失败时保留v2 writer feature switch作为可回滚路径，reader不可回滚删除。

## 验收门禁

1. v2 fixture继续可读；v3 empty/单/多group、Base、Run inner、混合Manifest和跨架构golden bytes/digest确定。
2. 每个 authority column、descriptor、page directory/page CRC、unknown required/optional、range overflow/overlap/gap、truncation、bit flip及恶意count均有fail-closed测试，并证明限制在allocation前执行。
3. randomized history在每个snapshot与完整物化 oracle 对拍，覆盖同ID跨group/segment、Put→Delete、类型A→B→A、未来版本、同commit冲突和visitor早停。
4. instrumentation证明非命中大payload不触发page read，authority metadata 每 group 只形成一个连续 source read，单个跨页payload形成有界相邻extent而不是逐页seek，同一extent的连续行复用source bytes；返回payload逐字节等于full cursor，source错误不返回部分batch。
5. `${PERSISTENT_DIR}` production 100k/1m按16/32/64 KiB page、256/512 KiB/1 MiB extent、小/大payload、1%/50%/100%类型选择率报告open、metadata/payload/source bytes与extents、scan P50/P95/P99、RSS、CPU、吞吐、物理/读/写放大和oracle digest；1%选择率source bytes至少下降50%，P95至少改善20%，100%选择率P95回退不超过5%。持久虚拟盘数据只能作为架构裁决；发布 HDD 声明必须来自记录型号、文件系统、scheduler、cache状态和实际物理读取量的专用设备。
6. x86-64与ARM64原生quality、audit、HTTP E2E以及两个方向的v3 backup消费全部成功；格式和scalar结果完全一致。CRC/hash scalar 与 runtime-dispatched backend须通过固定向量、随机差分、损坏定位和 throughput component gate；无至少10%端到端收益不新增自有SIMD代码。
7. `scripts/check-architecture.sh`继续阻断单文件超过3,000行、平台相关持久布局、无依据的SIMD/异步I/O默认和正式文档中的参考工程标识。

## 2026-09-09 实现与裁决记录

已实现 v3 writer、v2 reader兼容、稳定descriptor、object-safe codec registry、未知optional跳过/required拒绝、32 KiB paged payload、1 MiB有界合并extent、同extent复用、双CRC、MVCC安全延迟物化、批量物化、选择性point和可证明的全解码快路。实现拆为`codec.rs`、`format_v3.rs`、`column_codec.rs`、`lazy.rs`、`reader.rs`与`source.rs`，最大文件低于3,000行。

`${PERSISTENT_DIR}`的1m、128-byte、2,048-row group单变量结果在16/32/64 KiB中选择32 KiB：Base point P95分别为70/65/125 µs，Base scan P95为358.7/355.6/356.9 ms；32 KiB相对既有v2基线Base scan回退约3.1%，point更快。100k、4 KiB、1%类型选择率把Base scan P95从全选择率461.102 ms降至23.401 ms，累计source bytes从2,617,659,609降至730,893,791，分别改善约94.9%与72.1%。这些运行位于ROTA=1虚拟持久工作盘且OS cache未知，只用于架构裁决，不是裸HDD SLA。

adaptive Zstandard level 1 的单样本A/B显示：100k×4 KiB可压缩、1%选择率下，Base文件从约414.93 MB降至6.14 MB，checkpoint从4.330 s降至0.738 s，查询payload source bytes从196.608 MB降至0.389 MB；100k×128 B全扫描文件从17.55 MB降至4.89 MB且scan P95基本持平。确定性随机4 KiB页全部回退raw；256-byte预筛选版本相对raw的publish样本回退约2.5%，文件大小相同。收益方向明确，但尚未达到30样本置信区间、指定HDD/NVMe和原生ARM64性能门禁，因此功能可显式启用、默认保持raw。`io_uring`同样保持关闭，因为本机实际physical read接近零，不能据此证明HDD端到端收益。

## 影响

v3增加descriptor与page目录空间，极小payload工作负载可能略增文件大小；因此writer默认切换必须以实际物理放大和全选择率扫描门禁裁决。收益来自避免复制和读取最终不可见/不匹配payload，不来自跳过MVCC authority metadata。该设计为 typed property column、列统计与可替换codec提供稳定插槽，但不把这些后续能力虚报为本ADR已完成。

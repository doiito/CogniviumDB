# ADR-0139：受治理保留索引Locator Scratch制品

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0107、0114～0122、0135～0138

## 问题

有界tree构建依赖可重开的`DataPageLocatorSource`，但当前只有测试用`Vec<DataPageLocator>`实现。页数随
generation增长时，全量locator及其两份完整变长键会线性占用内存，违反父内存硬上限；tree每层又会重放
locator流，不能用一次性迭代器替代。

生产实现还必须让scratch与最终八文件在相同workspace容量计划下竞争，记录真实source/backend/governor I/O，
并在失败、unwind或发布完成后删除。格式层不能自行创建路径、选择I/O backend或绕过共通workspace。

## 决策

### 1. 职责边界和生命周期

`retention-paged/build/locator_scratch.rs`只定义scratch字节格式、顺序emitter及可重开source：

- `LocatorScratchEmitter`持有可重开的`RetentionRecordSource`、冻结`DataConfig/DataPlan`、codec runtime和父内存
  reservation；`emit`再次运行data layout并把locator流写入调用方writer；
- `LocatorScratchSource`只接收`Arc<dyn ArtifactByteSource>`、期望identity/plan、读取上限和
  `SharedMemoryBudget`，不接收路径；
- 每次`DataPageLocatorSource::open`独立取得一个块缓冲reservation，返回顺序cursor；并发open因此真实竞争父池；
- 上层只通过`ArtifactBuildWorkspace::write_scratch/open_scratch/remove_scratch`管理namespace、容量、设备调度、
  摘要重开和清理。格式层不复制这些职责。

scratch在data layout后产生，驱动tree plan与tree emit的全部重放；最终tree发射并readback成功后立即删除。
任一错误或unwind由workspace owner回收，scratch永不进入最终Manifest。

### 2. 只前向块格式

文件由128-byte header、若干block和128-byte footer组成，全部整数固定大端且保留位必须为零：

~~~text
header: magic/version/table/flags + generation/base/delta + block target/max + header CRC
block : 64-byte header + locator payload
footer: magic/version + file/block/page/record counts + DataPlan payload digest
        + locator-stream BLAKE3 + footer CRC
~~~

每个locator payload entry为：

~~~text
first_key_bytes:u32 | last_key_bytes:u32 | data_offset:u64 | page_bytes:u32
page_ordinal:u64 | record_count:u32 | page_crc:u32 | reserved:u32 | full keys
~~~

block header绑定全局block ordinal、首page ordinal、entry count、payload bytes、payload CRC、完整block bytes及
header CRC。block默认目标64 KiB，单个最大合法locator允许形成受限oversize block，但不得超过显式
`maximum_block_bytes`；entry不得跨block。emitter使用一个块buffer，只向前写header/payload/footer，不seek回填。

footer在流结束时绑定实际file bytes、block/page/record count、原`DataPlan`的file bytes和payload digest，以及按
规范entry bytes顺序计算的locator-stream BLAKE3。header只有冻结identity和上限，不伪装事先未知的实际计数。

### 3. 读取、完整性和有界内存

`LocatorScratchSource::open`先以两个固定range读取header/footer，验证文件长度、期望table/generation/watermark、
DataPlan计数/长度/摘要、配置上限和CRC；任何identity错误发生在游标块分配和tree工作前。

每个cursor只保留一个最大块payload buffer、解析offset、累计计数和BLAKE3 state。它顺序读取64-byte block header
和精确payload，先验证range/ordinal/count/CRC，再逐项解码。每个locator返回前验证：

- page ordinal从1连续，data offset从128连续，bytes/record count非零；
- 完整键长度有界、`first <= last`，前后locator完整键严格递增；
- block首ordinal、entry count和payload消费精确一致。

到footer边界时，cursor必须复核block/page/record/file累计值、data尾部、DataPlan和locator-stream摘要，之后才
返回最终`None`。提前drop不是完整扫描证明，只允许tree构建失败/取消路径使用；每次tree成功pass必然消费到EOF。

块payload buffer的`capacity`、固定解析状态和tree侧最多两个pending node分别计入父池。source自身只保存固定header/
footer元数据，不缓存blocks或locator Vec。任何reserve失败发生在第一次block source I/O前。

### 4. 计划、容量与I/O证据

`LocatorScratchPlan`在消费source前用`DataPlan.page_count`、`MAX_KEY_BYTES`、entry fixed bytes、最坏一locator一block和
checked arithmetic计算保守`maximum_file_bytes`及固定cursor memory。该上界进入`ExternalBuildPlan`的scratch、
workspace、文件数、allocation-unit和metadata envelope；实际字节由workspace receipt复核，不用稀疏逻辑长度
冒充物理占用。

source由workspace的`ArtifactByteSource`实现，因此每次header/footer/block读取都会进入既有logical source、backend、
governor与设备账本。格式cursor另记录block calls/bytes、locators、CRC bytes/failures和完整pass数，tree各level必须
报告对应source receipt增量。

### 5. HDD、CRC、压缩与高级后端

locator块首先使用Raw payload：完整键通常已被data/tree再次读取，是否压缩必须用持久物理HDD同时度量scratch写、
多遍读、CPU和总build wall后决定。后续codec只能通过版本化PageCodecRegistry加入，禁止私有压缩分支。

block CRC继续调用共通portable/hardware自检runtime；BLAKE3用于全流强摘要，不以重复强hash替代快速CRC。格式不绑定
ISA，x86-64和ARM64必须生成相同字节。`io_uring`、Direct I/O或SIMD批量解码只能作为`ArtifactByteSource`/
checksum runtime的可替换backend，在双架构物理HDD A/B和取消、短读、中断、对齐故障矩阵通过后启用。

## 模块拆分

- `build/locator_scratch_format.rs`：header/block/footer codec与常量；
- `build/locator_scratch_writer.rs`：计划、父内存准入和顺序emitter；
- `build/locator_scratch_reader.rs`：可重开source、单块cursor和receipt；
- `build/`后续模块：workspace编排、八文件构建和发布，不回填格式职责。

各生产文件目标500～1,500行，3,000行为硬上限。

## 验收

1. 空、单locator、多block、最大键、oversize locator与内存Vec oracle产生相同locator序列；
2. header/block/footer、ordinal/count/offset/length/key/CRC/digest任一损坏失败关闭；重算外层workspace摘要不能隐藏
   规范编码但语义错误；
3. source在DataPlan与scratch emit之间变化时失败，不能生成可供tree成功消费的scratch；
4. 每个父内存边界在第一次相关source I/O前拒绝，并发cursor竞争同一父账户，drop/unwind后reservation归零；
5. workspace容量拒绝发生在namespace/source消费前，写入/重开/tree失败后scratch owner与容量permit归零；
6. tree使用scratch source生成的bytes与小型Vec oracle完全一致，且每个成功level pass都验证到footer；
7. 原生x86-64/ARM64 golden互开；物理HDD报告区分scratch顺序写、多遍顺序读、tree写、fsync/readback及
   1/4/16并发cold/warm的P50/P95/P99、CPU、RSS和块设备实际I/O。

## 不采用

- 不在生产构建中保留全量`Vec<DataPageLocator>`；
- 不让scratch进入最终Manifest或成为权威数据；
- 不由格式crate创建路径、删除namespace或选择backend；
- 不用未计费的多block预读换取调用数下降；
- 不在缺少物理HDD和双架构证据时默认启用压缩、SIMD、Direct I/O或`io_uring`。

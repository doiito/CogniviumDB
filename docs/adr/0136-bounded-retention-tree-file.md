# ADR-0136：有界保留索引树文件构建

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0135

## 问题

ADR-0135要求每张保留表使用精确变长键B+tree，但节点codec本身不能证明完整`.tree`文件可在固定内存内
构建。实现还必须同时解决以下约束：

- 最终Artifact emitter只能向前顺序写，不能回填前一个leaf的`next`指针；
- 不得把全部data page locator或tree node locator保留在内存；
- branch的child必须来自同一连续下层level，才能顺序预取并证明物理覆盖；
- 文件头、root、所有level、data page总数和payload摘要必须相互绑定；
- source在layout pass和emit pass之间变化时必须失败关闭；
- 空表仍需产生一个规范的header-only文件，不能伪造空root节点。

## 决策

### 1. 输入与重开合同

格式层定义只读的`DataPageLocatorSource`与`DataPageLocatorCursor`。每次`open`返回从第一项开始的游标；
每项携带完整首末键、data offset/bytes、页ordinal、页内record count和完整页CRC。source实现可以是受治理
scratch artifact，也可以是测试oracle，但格式层不依赖具体workspace。

每次扫描都重新验证：

- ordinal从1严格连续；
- data range从128-byte data header后严格连续，最终等于`DataPlan.file_bytes`；
- 完整键fence严格递增且不重叠；
- page和record累计值精确等于`DataPlan`；
- 所有计数、offset和size使用checked arithmetic。

完整构建的前一阶段必须把`plan_data`产生的locator流顺序写入带header/frame CRC的scratch artifact。禁止用
`Vec<DataPageLocator>`作为生产实现；内存source仅用于小型差分测试。

### 2. 节点语义修正

leaf route的`record_count`表示data page中的记录数，branch route的`record_count`表示child整棵子树中的记录
总数。该字段固定为大端`u64`，不能使用`u32`，否则大generation的上层child无法表达累计值。每个entry的
固定部分因此为44 bytes：

~~~text
first_key_bytes:u32 | last_key_bytes:u32 | child_offset:u64 | child_bytes:u32
child_ordinal:u64 | subtree_record_count:u64 | child_crc:u32 | reserved:u32
~~~

节点ordinal在整个`.tree`文件内从1严格连续，而不是每层重新编号。level 0只指向data页；level N只指向
level N-1节点。每个level自身形成连续物理区域，level按0、1、2……写入，root是最高level的唯一节点。
同一branch的child range因此连续且不重叠。leaf的next只允许指向同一level紧邻的下一leaf，末leaf为零。

### 3. 128-byte文件头

所有整数固定大端，精确布局如下：

~~~text
magic[8] | major:u16 | minor:u16 | table:u8 | flags[3]
generation:u64 | base_seq:u64 | delta_seq:u64
node_count:u64 | leaf_count:u64 | data_page_count:u64
root_offset:u64 | root_bytes:u32 | root_level:u8 | reserved[3]
maximum_node_bytes:u32 | file_bytes:u64 | payload_blake3[32] | header_crc:u32
~~~

header CRC按自身字段置零后的完整128 bytes计算。payload BLAKE3按文件物理顺序覆盖所有node bytes。非空树
必须满足`node_count >= leaf_count > 0`、`data_page_count > 0`、root位于最高level且结束位置等于
`file_bytes`。空树唯一规范形态为计数、root、digest payload均为空值，`file_bytes == 128`；空payload摘要
仍使用标准BLAKE3空输入摘要。

### 4. 有界多遍layout

构建只保留两个未完成节点、一个编码节点和每层固定宽度summary。对level 0顺扫data locator并按精确
`header + entry fixed + full keys`大小贪心装叶；对level N递归重放level N-1的规范node locator并装branch。
一个节点超过entry或byte上限时，在消费下一项前关闭当前节点。单entry仍超限立即拒绝。

leaf使用一个节点look-ahead：先冻结当前节点大小，待下一节点大小已知后写出当前节点及其精确next
offset/bytes；结束时写零next。这样无需seek回填，峰值不随页数增长。

layout依次计算每层start/count/bytes，直到某层只剩一个root；level数不得超过配置上限。随后再次重放每层
计算规范payload摘要和root locator。最终emit重新执行相同过程，按level顺序只做顺序写，并将全部summary、
root和摘要与冻结plan逐项比较。任何source drift都不能得到成功的Artifact文件。

重复扫描成本为`O(data_pages * height)`个顺序locator读取；不产生随机data I/O。后续external build以紧凑
scratch locator artifact提供这些扫描，并记录source/backend/governor I/O。只有持久物理HDD A/B证明额外
scratch分层能降低总延迟时，才增加更复杂的中间level run。

### 5. 内存、I/O与错误边界

- `maximum_node_bytes`默认64 KiB，配置同时限制entry数、level数、node总数和文件总bytes；
- 两个pending node的完整键容量、编码buffer及root pin必须由上层在首次source open前向父内存池准入；
- 格式层只接受可重开source和顺序writer，不打开路径、不创建namespace、不选择I/O backend；
- source、writer、CRC、计数或布局错误均返回稳定错误，emitter不可重用；
- CRC调用共通自检runtime；此格式不绑定CPU ISA，也不默认启用Direct I/O或`io_uring`。

## 模块拆分

- `format/tree_node.rs`：单节点规范字节与语义；
- `format/tree_file.rs`：文件头、layout plan和顺序emitter；
- `format/tree_build.rs`：有界node packer与level重放；
- `format/tree_reader.rs`：后续root pin、range seek和leaf scan；
- `format/tree_scrub.rs`：后续全树、全leaf链和data交叉证明。

上述文件目标500～1,500行，任何文件不得超过3,000行。

## 验收

1. 空、单页、单leaf、多leaf、三级树、最大键及oversize entry与小型内存oracle逐字节一致。
2. locator重复、乱序、gap、重叠、错误总数、错误data尾部和两遍source变化全部失败关闭。
3. header、每层、root、leaf next、child CRC、subtree record count和payload摘要任一损坏均可被reader/full scrub拒绝。
4. writer短写、中断、零进度和中途错误不能产生成功receipt，旧generation不受影响。
5. x86-64与ARM64生成相同golden bytes/digest并互开；在两架构均完成前保持发布硬门禁开放。
6. 物理HDD报告必须区分locator scratch顺序读、tree顺序写、fsync和readback；tmpfs与warm-cache结果不得作为
   HDD证据。

## 不采用

- 不回填已写出的leaf header；
- 不在内存累计全部page或node locator；
- 不使用host endian、`usize`、padding或平台hash作为磁盘格式；
- 不用`u32`表达branch子树记录总数；
- 不因内核或CPU声明支持某能力就默认启用新的SIMD或异步I/O路径。

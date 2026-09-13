# ADR-0141：权威Retention投影与可重开External Sort

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0083、0115～0122、0134～0140

## 问题

四表generation内核已经能消费规范有序的`RetentionRecordSource`，但权威对象通常按ID域或提交域读取，
不按schedule/posting目标键有序。现有通用`IndexDelta`只投影current Claim、Resource和Memory字段；它不携带
Evidence历史Artifact版本绑定，也不能证明Artifact、Chunk、Evidence、Claim四域的snapshot关系。把这些信息
编码为约定字符串字段会丢失类型、版本和容量证明，不能作为保留删除路径的生产依据。

同时，共通external sort的`SortedOutput`只能由所有者访问或消费一次。retention的data计划、locator生成和data
发射必须至少三次重开同一有序流；若为此复制一份中间spool，会增加一次完整顺序写、一次完整顺序读、fsync和
共存容量。若同时维持四个sorter，又会把run内存、codec session、文件数和HDD队列深度放大四倍。

## 决策

### 1. 强类型snapshot投影

新增`RetentionExternalTableSource`合同。一个source只属于schedule、chunk、evidence或claim中的一张表，绑定唯一
`snapshot`和精确`SourceShape`，并通过对象安全的有界scan/sink逐条输出该snapshot的最终live行：

- schedule：current、未删除且具有成对class/deadline的Artifact；legal hold仍进入记录值；
- chunk：current、未删除Chunk及其current父Artifact ID；
- evidence：具有规范`ArtifactEvidenceRef`的不可变Evidence。允许保留尚无current Claim的行，以换取无界join集合；
- claim：current Claim及其真实`system_from`，`eligible_for_expiry`只对Verified/Contested为真。

权威适配器必须在同一个固定snapshot/lease内完成shape pass和独立emission pass；每个pass只保留当前batch/record，
不能为了适配拥有型cursor而收集全表。shape精确记录key/value总字节及
单条最大值；执行时external sorter再次逐项复核，少发、多发、字段漂移、表错配或snapshot漂移均失败。这个SPI不
接收通用`IndexDelta`，也不允许从松散字符串字段反推版本。

完整base直接投影snapshot winner，不重新排序全量commit历史。增量overlay继续按ADR-0135以原子commit batch
追平；未来若需要从历史日志重建，另加版本化operation/winner阶段，不能改变本snapshot合同。

### 2. 每表顺序外排

按schedule、chunk、evidence、claim固定次序，一次只运行一个sorter：

1. 在打开权威source前验证shape、`SortPolicy`、table build计划和合计资源计划；
2. 逐条规范编码`RetentionRecord`的目标key/value并push至共通external sort；
3. sort key就是完整目标key，duplicate policy强制`Reject`；重复权威行不能被`KeepFirst/KeepLast`掩盖；
4. sort完成后把final run转换为可克隆、可重开的只读lease；
5. retention单表内核三次顺扫该run并生成data/tree；
6. 单表完成或任一错误时释放lease，共通sort workspace立即回收，再处理下一表。

四表不交错spill/merge，不把table tag混入一个大run，也不额外写规范记录spool。这样权威域各扫描一次，外排和最终
构建均为顺序流；代价是每张表独立run边界和fsync，实际优劣继续由物理HDD报告验证。

### 3. 共通可重开lease

`external-sort`提供`SharedSortedOutput`：

- 从已完成且已验证的`SortedOutput`一次性转换；
- 每次`open(deadline)`新开独立文件句柄和校验reader；
- cursor持有共享lease，最后一个output/cursor释放后才删除workspace和释放容量、内存；
- 只读lease不公开run路径和私有格式，不绕过device governor、CRC、codec或telemetry；
- 不允许写时并发，也不改变exclusive scratch owner语义。

这是一项Provider-neutral共通能力，后续其他需要多遍顺序消费的索引构建也可复用。

### 4. 冻结资源峰值

单表external计划必须在source open前以checked arithmetic冻结：

~~~text
sort_memory = admission.main_memory_bytes + admission.codec_session_bytes
combined_memory = sort_memory + retention_table.maximum_operation_memory_bytes
combined_device_bytes = sort.maximum_scratch_bytes
                      + generation.maximum_workspace_bytes
maximum_active_sorters = 1
~~~

不能把两个阶段内存取`max`：final run被多遍读取时，sort lease仍持有main reservation和codec capability，retention
页构建reservation与其真实共存。外排scratch和ArtifactStore staging若位于同一设备，必须由同一device registry
产生可叠加permit；不同设备则分别报告identity和容量。最终receipt分别保存source计数、sort I/O/codec/CRC、run
峰值、retention文件及locator scratch流量，禁止只用最终八文件大小代表写放大。

### 5. CRC、压缩、SIMD与I/O后端

external run继续使用块头、逐记录CRC和文件级完整验证；retention data/tree继续使用格式既定CRC与BLAKE3。CRC通过
共通checksum runtime做portable oracle、自检和硬件dispatch，文件中不记录CPU ISA。run压缩只能使用显式
`ExternalSortAdmissionPlan + PageCodecRuntime`；Raw与adaptive LZ4/低等级codec的选择由完整build+readback路径
证据决定，不能只比较压缩率。

本层不直接包含x86-64/ARM64条件分支，也不默认启用Direct I/O或`io_uring`。后端只有在物理HDD上完成对齐、短读、
取消、中断、故障恢复、queue depth、CPU和P95/P99消融并在两种原生架构通过self-test后，才可由共通I/O registry
选择。失败或未知能力回到已验证的buffered positioned I/O，不改变格式。

## 模块拆分

- `retention-paged/build/external/source.rs`：强类型table source与shape复核；
- `retention-paged/build/external/plan.rs`：sort/admission/table合计资源计划；
- `retention-paged/build/external/table.rs`：单表投影、外排和可重开source适配；
- `external/generation.rs`：固定四表顺序、统一tracker和generation receipt；
- `external-sort/workspace.rs`：Provider-neutral共享只读sorted-output lease。

生产文件目标500～1,500行，3,000行为硬上限。

## 验收

1. 无序、空、重复、超长、表错配、少发/多发和source drift均有确定结果；
2. Raw/LZ4多run多pass输出严格等于独立内存排序oracle，三次重开字节相同；
3. duplicate必须在任何retention final write前失败，不以winner策略掩盖权威损坏；
4. 内存从0到合计peak逐字节门限验证，成功/error/cursor提前drop后归零；
5. run CRC、block CRC、record CRC、codec长度和有序性任一损坏失败关闭；
6. 每次只存在一个sorter；其workspace在单表成功或错误后回收；半generation不可发布；
7. 原生x86-64/ARM64对同一规范输入生成逐字节相同八文件并互开、query、scrub；
8. 物理HDD报告区分权威读、run写/读、merge、data/tree、locator、fsync、实际块设备I/O及1/4/16并发。

## 不采用

- 不把通用`IndexDelta.fields`当作retention版本authority；
- 不把四张表交错写入四个并存sorter；
- 不为可重开消费无条件复制完整sorted spool；
- 不用`KeepLast`隐藏重复snapshot行；
- 不以tmpfs、warm cache、虚拟盘或零physical I/O结果宣称HDD优化有效；
- 不因编译目标支持某ISA或内核接口就默认启用硬件路径。

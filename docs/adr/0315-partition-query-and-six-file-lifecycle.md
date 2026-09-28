# ADR 0315：分区查询内核与六文件生命周期

> ADR-0320已取代“保留1.2默认格式”的兼容决定。六文件1.3是首次正式发布的唯一分页向量格式；切换仍须在完整
> producer/open/scrub/恢复链路闭合后原子完成。

- 状态：Accepted；六文件base查询与overlay合并内核已实现，Engine生命周期继续推进
- 日期：2026-09-28
- 关联：ADR-0296、ADR-0298、ADR-0303、ADR-0313、ADR-0314

## 问题

现有五文件generation已经证明partition model、FP32 authority、量化候选数据、Point Route和Partition
Directory同代际自洽，但量化数据只绑定`quantization_model_digest`，没有携带可在进程重启后由registry重开的
量化模型artifact。直接打开format 1.3会使候选码无法解释；退回全FP32分区扫描则违反已冻结的HDD查询结构，
也不能冒充完整候选量化能力。

查询还需要处理三种不同的物理访问：目录树批量点查、选中分区量化range顺序扫描、候选Point Route批量点查
与FP32页精排。如果由一个大文件直接编排，预算、错误语义、overlay可见性和后续量化算法扩展都会耦合。

## 决策

### 六文件代际

最终可查询的format 1.3 generation恰好包含六个文件：partition model、quantization model、FP32 data、
quantized data、Point Route与Partition Directory。量化模型使用`SegmentedVectorQuantizerRegistry`按provider
identity/spec检查、受内存上限打开并执行`verify()`；其完整artifact BLAKE3必须等于两份data和directory绑定的
量化模型摘要。六文件必须由同一个私有workspace构建、发布后重新打开并完成`FullArtifact`证明。五文件收据仍是
有效的构建基础证据，但不得升级为可查询generation。

### 模块化查询数据流

查询实现拆为独立模块，协调器只组合稳定端口：

1. partition model对规范化query执行一次`prepare_query`，固定`nprobe`调用`probe`；预算不足不得静默降低
   `nprobe`；
2. 对返回ordinal排序去重并构造`(tenant, partition)`键，Partition Directory一次批量定位；不存在的tenant
   partition是合法miss，不能跨tenant回退；
3. 每个命中的quantized range按物理offset顺序扫描，固定宽表示只交给已打开模型的
   `FixedWidthVectorCodeModel::estimate_code`；approximate score仅用于形成受限候选集；
4. 候选Resource ID排序去重，Point Route批量定位，再按FP32 page offset分组读取、校验locator并使用唯一FP32
   authority计算最终距离；近似分数不得直接进入公开结果；
5. overlay中的insert/update必须进入精排，delete遮蔽base；snapshot、tenant和source commit语义与1.2保持一致。

量化模型、partition model、directory、quantized range、route与rerank分别拥有小文件；协调器不得重新实现其
wire codec。后续算法只通过partitioner、fixed-width code和metric SPI扩展。

### 范围读取合同

`PartitionDataExtentReader`是查询路径的独立前置件。它只接受directory返回的精确物理range，并在首个payload
读取前一次检查完整range I/O预算、一次扣除完整record candidate预算。读取在range内严格递增：每页先读取
128字节固定前缀，再读取该页余量，不保留整个partition；活跃payload由冻结maximum page和codec workspace界定。

每页验证page wire、header/encoded/decoded CRC、codec膨胀上限、stored first-record ordinal连续性、tenant、
partition和tuple顺序。首个page CRC、总bytes、page count和record count必须与directory range完全相同。任何
visitor、provider、I/O、deadline或完整性错误都不返回成功receipt；调用方只在整个kernel成功后发布局部TopK。

范围读取当前每页产生固定前缀与余量两次逻辑读取，但字节不重复，依赖操作系统顺序readahead。后续物理HDD门禁
若证明syscall成本显著，再增加有界多页extent预取；不得用一次分配完整partition换取吞吐。

### 资源与失败语义

查询计划在首个payload I/O前冻结：`nprobe`、directory key数、选中range总records/bytes、approximate候选上限、
route key数、唯一FP32页读取上限、两模型prepared state、TopK与overlay owner memory。所有乘加使用checked算术；
query memory governor保留峰值后才能进入scan。deadline在每次预算扣减及provider调用处共享，不延长窗口。

候选预算分别覆盖directory keys、量化records、route keys与精排记录；I/O预算覆盖tree node、量化range和实际唯一
FP32页。任何预算少1必须在对应阶段的首个payload读取前失败，且不得返回截断TopK。

### Overlay 合并合同

不可变base查询与mutable overlay通过独立合并模块组合，不能把overlay判断下沉到量化码扫描或FP32页解码。调用方只传入
已经按tenant过滤、与base相同规范化合同的overlay change；模块拒绝重复Resource ID。进入任何base I/O前，一次扣除
全部overlay FP32评分工作，避免完成昂贵读取后才发现overlay预算不足。

为防止delete/update遮蔽base结果后不足`k`，base精排深度固定为
`k + overlay_change_count`；所有出现于overlay的base ID先无条件移除，delete不产生候选，
insert/update按相同metric对FP32向量精确评分，最后用稳定ID tie-break形成`k`。该公式保守地把insert也视作可能遮蔽，
但不改变正确性；如果候选上限不足以容纳补位，模块明确返回容量错误，调用方必须提高候选上限或走完整精确回退，
不能返回伪装完整的结果。

合并内存计划显式计入overlay owner、扩展后的base结果和最终TopK；所有乘加使用checked算术。底层base失败、overlay
维度/数值非法、预算/截止时间失败或重复ID均不发布部分结果。

## 激活顺序与硬闸

1. 已交付受预算的partition range reader及损坏/预算测试；
2. 已把quantization model加入组合plan、workspace、故障矩阵和发布后六文件scrub；
3. 已实现partition probe、directory批量定位、量化候选scan与FP32精排内核；
4. 已接入overlay合并；继续接入Engine build/open/backup/restore和E2E；
5. 通过百万级RSS、领域Recall、真实持久盘HDD、x86-64/ARM64原生互产互读门禁后，一次性打开1.3。

本ADR的范围读取基础完成不改变`preferred_format=1.2`，也不放宽1.3拒绝条件。

## 验收

- 多页range只返回目标tenant/partition，读取offset严格递增且不分配完整partition；
- candidate或I/O预算少1在payload零读取时失败；过期deadline同样失败；
- 首CRC、page count、record count、range bytes、ordinal、tenant或partition任一漂移失败关闭；
- Raw/LZ4/Zstandard共享同一reader语义，x86-64/ARM64无条件编译；
- 每个模块保持3000行以内，strict Clippy、正式文档与架构门禁继续通过。

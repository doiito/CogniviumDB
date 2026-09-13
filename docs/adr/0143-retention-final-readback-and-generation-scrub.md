# ADR-0143：Retention最终文件回读与代际级完整校验

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0135～0142

## 问题

四表external generation已经能在同一个受治理workspace内形成规范八文件，但成功receipt仍只代表
`EmittedStructural`。若Provider复核的是布局pass、emitter内存或临时locator，就不能证明最终staging中的字节正确；若在
发布后才发现语义损坏，又会把不可服务代际暴露给Catalog。另一方面，四张表采用面向在线查询的不同排序键：schedule按
deadline，chunk/evidence按Artifact，claim按Evidence。把它们当作同序表直接merge join是不成立的；为全量关系建立内存Map
也违反生产内存上限。

## 决策

### 1. Provider-neutral final-staging readback

`ArtifactBuildWorkspace`兼容新增`open_final(name)`。实现必须只允许打开本workspace已经成功`write_final`的规范文件，在返回
`ArtifactRangeFile`前按保存的强摘要完整读取并验证真实staging文件；不暴露路径，不允许Provider绕过Store的namespace、
device governor或容量所有权。未实现的Store返回稳定的unsupported错误，不能退回读取emitter副本。

本地ArtifactStore的final回读执行以下合同：

1. 复核文件名和workspace所有权；
2. 以预期长度打开普通文件，拒绝symlink、special file和长度漂移；
3. 从Artifact load父内存账户预留固定验证working set；
4. 通过governed positioned source顺序计算BLAKE3并与`write_final`摘要比较；
5. 返回继续受device governor约束的range source。

workspace receipt新增final open/read call、byte和error计数；运行时外排指标单独累计这些字段。成功构建要求read error为零。
这样物理HDD报告可以分别展示scratch read、final write、发布前readback和后续语义scrub，而不是只报告八文件大小。

### 2. 唯一八文件注册表

`generation/files.rs`成为schedule/chunk/evidence/claim的`.data/.tree`名称唯一owner。构建、workspace重开和Manifest范围快照
全部复用该注册表。范围快照必须恰好包含八个规范文件，Manifest metadata、range metadata和source length逐项相同；未知、
遗漏和重复文件失败关闭。

### 3. 两阶段代际FullArtifact

代际校验固定按以下顺序执行：

1. 对已发布`ArtifactRangeSnapshot`先重算Manifest body摘要，再以显式hash buffer顺序读取并校验八个完整文件强摘要；
2. 固定schedule、chunk、evidence、claim顺序，对每个tree/data文件对执行全节点、全页、全record语义scrub；
3. 第二套独立read session从schedule全范围遍历每个当前可调度Artifact，按Artifact range读取chunk/evidence，再按Evidence
   range读取claim，证明所有可达派生边、tenant/owner边界和时间关系；
4. 只有三步全部完成才返回`full_artifact=true`，任何预算、deadline、CRC、codec、摘要、header、页、树或关系错误均不返回
   部分成功报告。

第一、二步以顺序读为主；第三步是明确计量的seek-heavy管理校验。报告分别返回Manifest强摘要读、文件对顺序读和关系读
字节，禁止用第三步随机读吞吐代表正常查询，也禁止隐藏其HDD成本。

### 4. 关系与authority证明边界

可达关系证明执行以下可由八文件自证的不变量：

- 所有record的`system_from`不超过generation base；
- schedule根的Chunk/Evidence range不能逃逸tenant和Artifact；
- Evidence保存的历史Artifact版本/时间不晚于当前schedule Artifact；相同版本必须有相同`system_from`；
- Evidence可达的Claim不能早于Evidence自身。

仅保存current schedule的派生代际不能证明未调度Chunk的父Artifact存在，也不能证明历史Artifact URI/digest真实；未绑定
Artifact的旧Evidence不会进入evidence表，其Claim也不能由八文件自行证明父对象。报告因此始终明确
`authority_cross_check_required=true`。Engine在ready/CAS前还必须用构建时固定的authority head/source digest完成交叉证明；
不得把派生代际的FullArtifact解释为authority真实性证明。

### 5. 预算、内存与HDD路径

文件对和关系阶段都同时受调用方`ResourceBudget` deadline/I/O/candidate上限以及各自Provider read call/byte/range上限约束。
`RetentionScrubResources`要求PageCodecRuntime与scrub内存共享同一父账户；Manifest hash buffer在首次payload I/O前完整预留。
范围游标改为在`next_record`时借用共享预算，而不是在整个游标生命周期内独占它，从而可安全交错schedule与依赖游标且仍由
一个总预算计费。

此层不加入平台分支。CRC继续调用共通硬件自检dispatch，压缩继续调用版本化codec runtime，I/O继续走Store提供的source。
SIMD、Direct I/O、`io_uring`或并行关系扫描只有在原生x86-64/ARM64和独占物理HDD上完成正确性、取消/短读/对齐故障矩阵，
并证明P95/P99及读放大收益后才可通过registry启用；否则保持portable buffered positioned I/O。

## 模块拆分

- `index-api/external_build.rs`：只定义final readback SPI与共通receipt；
- `index-artifact-local/external_workspace.rs`：本地staging所有权、强摘要回读和原子发布；
- `retention-paged/generation/files.rs`：规范八文件集合；
- `retention-paged/generation/scrub.rs`：Manifest、四文件对聚合及FullArtifact报告；
- `retention-paged/generation/relationships.rs`：可达关系证明和独立I/O计量；
- `retention-paged/format/tree_scrub.rs`：单文件对顺序scrub及有界record visitor；
- `retention-paged/query/cursor.rs`：可交错的共享预算游标。

生产文件目标500～1,500行，3,000行为硬上限。

## 验收

1. final文件只能在成功写入后重开，完整摘要回读与调用方range read都计量；内存少1字节时不发布且staging被回收；
2. Raw/LZ4八文件workspace回读完成四个full-file-pair和代际FullArtifact；
3. 已发布range snapshot先验证Manifest及八文件强摘要，伪造Manifest在语义读取前失败；
4. schedule→chunk/evidence→claim正常链计数准确，Claim早于Evidence、Evidence晚于Artifact或任一时间超过base均失败；
5. exact file set、身份、水位、调用方预算及Provider read/range上限逐项失败关闭；
6. 全工作区test/clippy、formal docs、架构和production脚本通过；
7. 原生x86-64/ARM64互开相同八文件并得到相同关系结论，才能关闭双架构硬门禁；
8. 独占物理HDD报告分别记录顺序scrub与关系seek流量、cold/warm、1/4/16并发、CPU、RSS、P50/P95/P99和系统物理I/O。

## 后续边界

本ADR交付可复用final回读与代际校验内核，不等于Retention生产发布已闭环。仍需实现强类型Retention workspace producer，
把authority head/source digest写入发布receipt，在Manifest安装前调用本校验，并完成Catalog CAS、runtime base+delta切换、
backup/restore和物理HDD/双原生架构认证。

## 不采用

- 不用emitter内部重放冒充final-staging readback；
- 不收集全库schedule或Evidence Map；
- 不把四张不同排序键的表伪装成可直接merge join；
- 不把只验证已访问页的在线查询报告为FullArtifact；
- 不把派生表关系证明扩大解释为Engine authority真实性；
- 不用tmpfs、虚拟盘或warm cache数据决定HDD并发、SIMD、Direct I/O或`io_uring`默认值。

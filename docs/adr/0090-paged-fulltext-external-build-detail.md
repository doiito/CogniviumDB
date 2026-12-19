# ADR-0090：分页全文索引外部构建细节设计

- 状态：Accepted；步骤4b及1m容量单样本完成，分布与介质门禁开放
- 日期：2026-09-12
- 关联：ADR-0083、ADR-0089

## 目的与边界

本设计把ADR-0089的外部构建决策细化为可直接实现和验证的模块合同。它只改变`index-bm25-paged`的构建路径，不改变BM25公式、查询结果、最终三文件format `(1,0)`、ArtifactStore发布顺序或既有eager Provider。分页Provider声明`External + VerifiedRange`；buffered writer继续作为格式oracle和小数据测试工具，但不再是Runtime生产构建入口。

外部构建不在内存不足后隐式触发。Runtime必须先取得并准入冻结的`ExternalBuildPlan`，再创建workspace、读取source。计划的`retained_bytes=0`，所有run、归并和final scratch均计入峰值合同。

## 模块边界

新增`build/external`子树，并保持单文件低于3,000行：

- `plan`：只做checked容量、run数、fan-in、pass、scratch/final和内存上界计算；
- `record`：tagged key、规范编码/解码和单记录上界；
- `run`：带header、分页CRC、footer、BLAKE3链摘要的顺序run writer/reader；
- `chunk`：source校验、Analyzer展开、内存计费、排序和spill；
- `merge`：固定fan-in的最小堆归并、重复检测、输入验证和消费后删除；
- `layout` / `data_stream` / `directory_stream`：目录项外排，并从最终run顺序流式产生现有三个format文件；
- `workspace`：独立核算scratch current/peak、entries及final bytes/files，不信任底层隐式状态；
- `producer`：只编排阶段和生成receipt，不包含格式细节。

共通的workspace、range source、codec registry、CRC adapter和BM25核心继续复用既有crate；Provider内不新增操作系统或CPU专用分支。

## 冻结输入合同

source必须是一个固定snapshot的当前权威投影，commit非递减且不超过snapshot。每个非Noop `DocumentKey`只能出现一次；重复Upsert、重复Delete或同key的Upsert/Delete组合全部失败关闭。Delete和Noop计入source receipt但不产生最终文档；Upsert即使text缺失也沿用现有空文本语义。

`ExternalBuildSourceShape`冻结records、总owned bytes、最大单record owned bytes和最大单text UTF-8 bytes。通用Store与Provider读取时分别逐项复核这四项；source提前结束合法，shape为零时不得返回记录。配置的`max_documents`在读source前与记录上界比较。`Analyzer::analyze_memory_bound(maximum_text_bytes)`必须给出任意受限输入的单调峰值/驻留上界，Runtime在读取source前把它纳入计划准入；逐条`analyze_memory`不得超过该冻结上界。positions、distinct terms和term bytes另在单文档展开完成、写scratch之前受checked硬限制。

## Tagged run格式与排序

一个Upsert展开为：

1. 一条`Document`记录：key=`tag/tenant/document_id`，value包含source commit、document length及规范排序的distinct terms；
2. 每个distinct term一条`Posting`记录：key=`tag/tenant/term/document_id`，value包含source commit、document length及递增delta-varint positions。

tag排序固定为`Posting < Document`。因此最终run先连续覆盖所有term posting extent，再连续覆盖document metadata；tenant统计在final扫描时从Document记录精确聚合。完整UTF-8 key是authority，BLAKE3摘要只绑定run链和快速诊断。

run整数固定little-endian，文件由固定header、若干Raw页和固定footer组成。页header绑定format、config digest、snapshot、record count、payload bytes及完整首末key摘要；payload CRC使用共通IEEE adapter，footer绑定总records/pages/payload bytes、首末key摘要和滚动payload BLAKE3。reader在任何基于声明长度的分配前验证上界，并拒绝短读、尾随字节、乱序、重复key、CRC/footer/config/snapshot不一致。

scratch首版只用Raw。压缩scratch会增加恢复和CPU变量，只有持久物理HDD证据显示spill I/O是瓶颈后才另行决策；最终data页仍按配置使用Raw/LZ4/Zstandard共享codec。

## Chunk与归并

默认run retained上限32 MiB。charge包含源delta拥有内存、IndexedDocument、两个tag空间的记录拥有内存、排序指针和页writer scratch；若单文档charge超过run上限，在写任何scratch前返回稳定limit错误。chunk以完整tagged key做`sort_unstable`，检查严格递增后顺序spill。

默认fan-in 16。每个reader只保留一个有界页和当前记录；堆项拥有完整key并计费。每组输出run写完且由独立reader逐页验证后，才删除该组输入。任一输入重复完整key直接失败；因为source投影要求DocumentKey唯一，这同时证明一个document没有重复posting。最后一轮仍输出一个经验证的scratch run，不把所有记录收集到内存。

pass定义为实际执行的merge round数；一个初始run也执行一次final归并，以统一验证和去除未来可选tombstone的语义。run-chain digest绑定config、snapshot、初始/中间/最终run digest、记录统计与pass序号，不能仅复制最后文件摘要。

## 流式final

最终run读取三次，每次均按页验证且计入workspace read receipt：

1. layout pass计算data页边界、每term posting count/position count、document位置、tenant统计和分级目录shape，只写有界layout scratch；
2. data pass复用现有canonical record/page encoder顺序写`fulltext.data.bin`，逐页比较layout中的offset、record count、fence、codec和CRC摘要；
3. directory pass从layout顺序写leaf、branch、top到`fulltext.directory.bin`，随后写canonical metadata。

final emitter不得重新读取已写final文件，也不得构建全量`MemoryBase`、term map或document map。top最多4 MiB；branch/leaf、layout页和final data页分别受计划内存计费。三个final均成功后才删除layout和最终run scratch。底层Store继续负责`VERIFY -> FSYNC -> MANIFEST PUBLISH`；Provider失败时不返回output，因此Catalog不能进入Ready。

## 容量与内存合同

计划采用checked保守上界：

- source records/bytes来自冻结shape，先受`max_documents`和非零一致性约束；
- run内存为32 MiB，最大runs、scratch bytes、final bytes和merge passes使用显式策略硬上限；实际扩展每越过一个上限立即失败，不以OS cache、mmap或交换空间充当内存；
- chunk peak=`2 * run_memory + analyzer_peak + run_page`；
- merge peak=`fan_in * (run_page + max_record + heap_key) + output_page`；
- final peak=`top_cap + layout_page + data decoded/encoded pages + directory pages + codec session`；
- plan peak取三者最大，retained为零。所有乘加、offset和计数必须checked。

Analyzer SPI已经声明单文档内存上界，但没有声明全source的term/position制品膨胀率。计划因此只把`16 × total input + 1,024 × records + 1 MiB envelope`作为本次操作可接受的显式制品容量预算，而不把它称为任意Analyzer的数学膨胀证明；它用于推导run、scratch和final硬帽，实际输出越界立即失败且不发布。未来若Analyzer增加term/position shape contract，可收紧准入但不能放宽reader接受集合。

## 验证门禁

实现提交至少需要：

- 空、单run、2/16 fan-in、多run和多pass；chunk边界前后一字节；
- 中英混合、多tenant、Any/All/Phrase与buffered/eager候选、score bits、三个最终文件逐字节对拍；
- duplicate key、watermark回退、shape records/bytes越界、单文档/run、runs/pass/scratch/final上限失败且不返回发布结果；
- run每个header/footer长度、版本、config/snapshot、key顺序、CRC、digest、截断和尾随损坏矩阵；
- workspace write/open/read/remove与scratch峰值守恒，成功后scratch为零，final恰为三个；
- Runtime persistent `${PERSISTENT_DIR}` workspace的build→同步发布→Manifest→range reopen→查询E2E。

1m默认配额与资源守恒已有ADR-0092的Raw单样本证据；原生x86-64/ARM64、30样本分布和物理HDD cold/warm/干扰矩阵仍是发布硬门禁。普通CI可以运行较小的多pass确定性测试，但不得用`/tmp`时延冒充HDD证据。没有物理HDD双架构证据，不默认启用scratch压缩、自定义SIMD、`io_uring`或Direct I/O。

## 不采用的方案

- 不把所有Document或Posting装入`BTreeMap`后称为external build；
- 不依赖hash作为key authority，不允许概率性重复检测；
- 不把source input bytes误当作Analyzer输出的严格膨胀上界；
- 不在final写完后整文件回读来掩盖stream emitter缺少增量校验；
- 不在Provider中绑定Linux专用I/O，后端优化只能通过现有source/workspace抽象替换。

## 实施记录

- 2026-09-12：完成步骤4a的测试域基础设施。tagged Posting/Document/tombstone记录、规范delta-varint、run header/page/footer、页CRC、payload BLAKE3、冻结config/snapshot、严格key顺序、chunk charge/spill、2路多轮归并、跨run重复拒绝和受计划约束的workspace账本共通过8项定向测试。
- 同日完成data流式发射原型：最终run的layout pass不写final，emit pass顺序生成header与页面；Raw配置下与buffered canonical writer的data文件逐字节相同，term/document/tenant目录项逐项相同。上述模块暂受`cfg(test)`约束；digest-key目录外排、三文件final、receipt与Runtime持久E2E完成前不声明External build mode，也不暴露半完成生产入口。
- 同日完成步骤4b：tagged run加入目录项，目录外排/固定fan-in归并和top→branch→leaf三遍流式发射进入生产模块；Provider声明`External`，完整producer顺序生成data/directory/metadata，三个final成功后清零scratch并返回受复核receipt。Raw/LZ4/Zstandard在仓库所在持久`${PERSISTENT_DIR}`工作区均与buffered oracle三文件逐字节相同，Any/All/Phrase score bits相同；空制品、重复投影、源shape越界和冻结计划篡改均在不可见staging中失败。
- 同日补齐通用源形状与Analyzer内存合同：source声明总量、最大记录和最大文本，Store与Provider双层复核；Unicode Analyzer提供单调`analyze_memory_bound`，计划将其峰值纳入父级预准入。ADR-0091随后完成Engine接入，ADR-0092的1m Raw单样本关闭默认Provider配额与资源守恒，ADR-0094完成x86-64虚拟盘30样本codec；偏斜/并发、物理HDD或原生ARM64门禁仍开放。

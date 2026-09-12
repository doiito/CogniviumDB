# ADR-0089：外部构建的分页全文索引与HDD读取边界

- 状态：Accepted；设计冻结，先于实现提交
- 日期：2026-09-12
- 关联：ADR-0002、0031、0048、0063、0066～0069、0078～0083、0086～0088

## 背景

当前持久BM25 Provider具备版本化Analyzer、tenant隔离、Any/All/Phrase、稳定score、base+delta、不可变发布、强摘要和generation生命周期。ADR-0087已让100k短文本在默认2 GiB Provider子池内构建，但它仍把全部文档、term/posting和打开后的Base常驻内存；artifact是少量整文件，查询没有HDD页路由。100k报告的全文驻留约138.96 MB，按相同shape外推到1m会与Scalar、authority和其他索引争用父池，且不能满足超内存HDD目标。

简单压缩现有整文件只降低容量和发布字节，不会使打开、查询或构建有界。把`io_uring`接到整文件读取也不会减少无关字节。需要新增一个Provider，而不是改变既有format major或在旧reader中隐式切换语义。

## 决策

### 1. 独立Provider与共享BM25核心

新增`index-bm25-core`安全crate，承载不涉及I/O的稳定逻辑：配置规范化、Analyzer token校验、文档/term模型、BM25公式、Any/All/Phrase合并、确定性score/ID tie-break和差分oracle。现有eager Provider迁移为复用该核心，但其provider ID、artifact magic、编码顺序、config digest和format bytes不变。

新增`index-bm25-paged` Provider，使用独立provider ID与format `(1,0)`，支持`FullText`、`External` build、`Range` open和有界mutable overlay。逻辑索引仍只依赖`IndexProvider`能力；Engine不按具体算法分支。管理员可对`claim-fulltext`或`memory-fulltext`构建新Provider generation，通过既有verify/CAS activate/rollback/lease/reclaim流程切换。

源码按`config/core/build/format/directory/data/overlay/search/memory/metrics`职责拆分，每个文件小于3,000行。页codec、checksum、range source、workspace、资源Governor和稳定candidate collector复用共通模块，不在Provider内复制通用I/O工具。

### 2. 三文件制品与分页格式

最终artifact固定三文件：

| 文件 | 内容 | 普通打开 |
|---|---|---|
| `fulltext.meta.json` | format/config/Analyzer identity、水位、数量、文件shape、统计摘要 | 完整读取、canonical JSON校验 |
| `fulltext.directory.bin` | tenant统计、term目录和document目录的分级top/branch/leaf | 只常驻有界top；leaf按需range读 |
| `fulltext.data.bin` | term posting页、document metadata页及可选超大document extent | 查询/增量按range读取 |

所有整数固定little-endian，长度/offset使用checked `u64`。每个header声明major/minor/header bytes、page kind、codec ID/version、decoded/encoded bytes、record count、first/last完整key、encoded/decoded CRC和header CRC。Manifest另以BLAKE3绑定完整文件；CRC不替代强身份。

目录采用top→branch→leaf，并以完整UTF-8 key fence作为authority；固定摘要只用于快速拒绝。top有独立4 MiB上限，branch/leaf各自有页数、entry数、bytes和查询I/O预算。term key为`tenant + term`，document key为`tenant + ResourceID`，tenant统计key为tenant。目录排序、无重叠、完整data range和页链必须在打开/verify时证明。

posting按`tenant/term/document_id`排序并连续分页。记录保存document ID、source commit、document length、term frequency和delta-varint positions；普通Any/All读取同一记录但可跳过positions materialization，Phrase才解码positions。每个term目录项保存精确base df、posting范围、page count和安全shape。document metadata保存length、source commit及规范化distinct term列表，用于首次增量替换时恢复旧df；超页记录使用有界连续extent，不能截断或跨tenant。

tenant统计保存精确base document count与总document length。BM25 `N/df/avgdl`绑定同一个base水位和Analyzer/config identity。首版不启用WAND/block-max跳过；预留page级最大tf/最小dl字段但保持零，未来只有证明统计快照上界安全且差分结果逐项相同后才能启用。

### 3. CRC、压缩与SIMD

页codec通过版本化`PageCodecRuntime`选择Raw、adaptive LZ4-fast或adaptive Zstandard level 1；默认候选从LZ4-fast开始，但只有目标物理HDD和两架构门禁通过后才能替换Provider的Raw默认。探针只决定writer是否压缩，reader由页内codec ID/version决定，不扩大接受集合。

Raw页只计算一次CRC并要求encoded/decoded声明相同；压缩页先验证encoded CRC和长度/膨胀上限，再解压并验证decoded CRC。全部调用common CRC adapter；`auto`可选择x86-64 PCLMULQDQ或little-endian ARM64 CRC backend，portable仍是字节authority。Provider不新增`unsafe` intrinsic或`target-cpu=native`。

term比较、varint解码和posting交集先提供portable实现并profile。只有CPU阶段占端到端显著比例、x86-64/ARM64各自收益区间通过ADR-0031且结果字节/score完全相同时，才增加可替换SIMD kernel。浮点BM25归约顺序保持canonical，不用SIMD近似改变公开排名。

### 4. 外部构建

Provider使用已有`ExternalIndexBuilder`与ArtifactStore workspace，不在内存不足后隐式切换。计划在创建staging或读取source前冻结：source snapshot/最大records/最大input bytes、run memory、fan-in、最大runs/merge passes、scratch/final bytes和三个final文件。

source只接受固定snapshot的当前权威投影。每个DocumentKey最多出现一次Upsert；Delete/Noop允许但不产生文档，重复或水位回退失败关闭。每个Upsert经过Analyzer后产生一条document record、tenant统计贡献和按term展开的posting records。chunk在默认32 MiB retained上限内排序后写带页CRC与文件BLAKE3的scratch run；大单文档必须受Analyzer/text/term/position上限约束，超过单run上限在任何不受控分配前拒绝。

多路归并按`tenant/term/document_id`和`tenant/document_id`两个tagged key空间稳定排序；fan-in默认16，reader buffer、heap key、输出页和codec session均计入Provider子池。每个pass删除已完全消费并验证的输入run；workspace receipt必须与实际read/write/remove、scratch peak和最终字节一致。最后一趟流式生成data、分级directory和metadata，不把最终文件重新读入内存。

构建验证至少逐项核对：source/document/tenant/term/posting计数，首末key，run chain digest，目录/data coverage，每页双CRC，Analyzer/config identity，tenant统计和抽样Any/All/Phrase oracle。发布仍遵循`BUILD -> VERIFY -> FSYNC -> MANIFEST PUBLISH -> READY Catalog`，任何失败不产生可见generation。

### 5. 有界查询

查询先规范化并去重term，在剩余deadline、candidate和I/O预算内按term目录定位。目录leaf和相邻posting页按文件offset归组，在不跨term/page错误边界的前提下合并256 KiB～1 MiB读取，连续扫描可自适应到4 MiB。每页独立验证、解压和解析；未完整读取一个term时不能返回可能截断的候选。

Any以doc ID稳定归并并累加canonical BM25 score；All从预计最小df开始交集；Phrase只为All幸存者检查位置。候选limit不是提前截断posting的授权。最终CandidateSet仍由Engine在固定snapshot执行tenant、ACL、TTL、时间和全部谓词authority复核。

查询内存预留覆盖目录页、最多配置term数的posting reader、解压页、合并heap、doc accumulator、positions和输出。最大query terms、candidate documents、positions/document、bytes/term与总I/O均有硬限制；超限返回稳定budget错误，由Engine按完整计划从authority起点回退。

### 6. 增量覆盖与严格统计

mutable overlay保存最近DocumentKey的完整替换/tombstone及按term倒排，不复制base。首次修改base文档时，通过document目录执行一个有界metadata point read，取得旧length与distinct terms；后续修改只读overlay。Provider据此维护document count、总length和每term df的精确signed delta，使当前水位的BM25统计完整。

apply在修改overlay前完成sequence、Analyzer、旧document读取、所有checked统计和内存准入；失败不改变watermark或任何posting。overlay documents/terms/positions/bytes分别有硬上限，超过返回`INDEX_DELTA_LIMIT`，Engine丢弃该generation、安装精确fallback并排队external rebuild。Noop只推进水位，不读data。重启从持久base按authority tail追平，不能把丢失overlay当作已覆盖。

overlay查询先抑制所有已修改base document，再合并新posting；Delete不会复活base。`verify`核对overlay倒排与document、统计delta、base directory和watermark。apply中的内部range read使用artifact source的设备Governor和独立固定上限，暴露调用/字节/CRC/codec/failure指标；不能绕过前台设备QoS。

### 7. 内存、设备与可观测合同

external build的`retained=0`，peak取chunk、merge和final emit三阶段最大值；默认run memory 32 MiB，目标在默认2 GiB Provider子池内完成1m短文本构建。Range open只常驻metadata、top目录、source handles和空overlay；不得随posting/document总字节线性增长。query与apply scratch分别准入，最后owner释放。

指标至少包括：top/branch/leaf bytes/calls/cache hit，term lookups，posting extents/pages/bytes，document metadata reads，raw/compressed/fallback pages，encoded/decoded/checksum bytes，documents/postings/positions examined，overlay size/df adjustments，budget/deadline/CRC/codec failures，以及external build全部receipt。process I/O和Provider逻辑I/O分开报告。

默认使用positioned blocking range source。`io_uring`、Direct I/O和自有readahead仅作为ArtifactByteSource/设备后端的可替换实现；没有物理HDD cold/warm、队列深度1/2/4、并发和取消证据时不启用。Provider格式与查询不依赖某个Linux I/O API。

## 兼容与迁移

- 既有eager BM25 provider/artifact保持可读写，旧generation无需重建；
- paged Provider使用独立ID和format，不用minor位伪装完全不同布局；
- 相同Analyzer/config/snapshot下，两Provider的Any/All/Phrase候选、score bits和稳定顺序必须逐项相同；
- Engine只按能力/build mode/open mode调用SPI，OpenAPI/SDK/C ABI不增加算法专用字段；
- backup按Manifest复制三个不可变文件，恢复可在另一架构和CRC policy打开；缺失/损坏paged派生索引隔离并精确降级，不损坏authority。

## 硬门禁

### 正确性与故障

- empty、单文档、中文/Latin/混合、多tenant、重复term、Any/All/Phrase、同分、零命中与最大合法文本对拍eager/authority；
- external chunk边界、2/16/256 fan-in、多pass、短读/短写、每个header/payload/CRC/codec/目录/Manifest损坏，错误/unwind/进程退出均不发布；
- apply新增/替换/删除/Noop、多次替换、Hash/目录边界、统计上下溢出、base metadata读失败全部事务化；
- activate/catch-up/rollback/restart/backup/restore/reclaim、错误domain/capability/watermark和budget完整回退；
- portable/auto互换、x86-64构建ARM64读取及反向读取，artifact与score digest一致。

### 性能与容量

- 10k/100k/1m，1/10/1,000 tenant，中文/英文、Zipf term、短/长posting、phrase、更新和零/低/高选择率；
- 1m external build在默认4 GiB父池/2 GiB Provider子池内完成，scratch/final/receipt无越界，失败limit-1在读取source前拒绝；
- warm虚拟ext4只作回归；物理HDD记录型号/转速/CMR-SMR/文件系统/cache，测cold/warm open、查询、build、backup及query+rebuild/checkpoint干扰，每case至少30组交替样本；
- 相对eager 100k，结果和score完全相同，paged open驻留不随artifact线性增长；物理HDD选择性查询读取页/extent显著少于整文件，P95收益至少10%且核心P99回退不超过5%；
- Raw/LZ4/Zstandard在相同durability、cache和结果下报告逻辑/physical bytes、CPU、驻留、build和P95/P99；没有双架构收益证据不改变默认；
- x86-64与原生ARM64运行相同fmt、strict Clippy、全量tests、production build、SDK/ABI、HTTP E2E、故障和性能矩阵。cross compile不替代原生运行。

## 实施顺序

1. 独立提交本ADR，冻结Provider/format/统计/资源/兼容和门禁。
2. 提取并差分验证`index-bm25-core`，保证现有artifact和score字节不变。
3. 实现paged format、分级目录、range open、查询内存/指标及buffered小数据producer，完成损坏矩阵。
4. 实现外部run、归并、三文件流式final和workspace receipt，完成1m默认配额构建门禁。
5. 实现有界overlay首次document metadata读取、精确统计delta、超限fallback/rebuild。
6. 接入Engine注册、generation生命周期、backup/restart/E2E；再执行持久ext4回归和目标物理HDD/双原生性能裁决。

## 实施记录

- 2026-09-12：完成步骤2。新增I/O无关的`index-bm25-core`，集中配置规范化、Analyzer文档建模、Any/All/Phrase集合语义、BM25公式和稳定排序；既有eager Provider改为复用该核心。
- 兼容门禁锁定原fixture的三个artifact文件长度和BLAKE3：documents `181/f7ae3458…dadb`、metadata `298/4d35b484…5d0e`、postings `746/127986ae…2345`；抽取后的字节逐项相同。
- 公共核心与eager Provider共10项单元测试通过，包含IEEE-754 score位模式、phrase、候选合并、canonical config、反序确定性、open/query等价和结构损坏拒绝；两crate的strict Clippy全target通过。
- 2026-09-12：完成步骤3的独立组件闭环。`index-bm25-paged`实现固定三文件、完整key的哈希路由top→branch→leaf、按term连续posting页、document metadata点查页、tenant统计、delta-varint positions、Raw/LZ4/Zstandard版本化codec、页头/encoded/decoded CRC、256 KiB～1 MiB且不跨term的顺序读取、range open、Provider/调用方双I/O预算、查询内存预准入、指标和事务式有界overlay。
- 组件门禁覆盖空generation、30,000项多branch目录、三codec、Any/All/Phrase、多tenant、eager/paged score bits逐项相同、有效Manifest下页损坏、目录top损坏、build/open/apply内存Governor及合并读取调用数。buffered producer仅作为小数据格式oracle；步骤4b的external run/merge、目录外排、三文件流式final、receipt及持久workspace E2E和步骤6 Engine功能接入均已完成。ADR-0092的1m Raw单样本关闭默认Provider配额与资源守恒；ADR-0094完成x86-64虚拟盘30样本codec并拒绝默认切换。偏斜/并发/专项故障、物理HDD及原生ARM64性能硬门禁仍保持开放。
- 2026-09-12：ADR-0090在步骤4编码前冻结tagged run、唯一source投影、Raw scratch页、固定fan-in归并、三遍流式final、workspace账本以及不能从通用Analyzer input bytes虚构输出膨胀率的容量边界；实现以该细节设计为准。
- 2026-09-12：完成步骤4b生产路径。Provider声明External，source/data/directory外排与三文件final全部使用受治理workspace；三codec与buffered oracle逐字节一致。通用source shape增加最大单record/单text，Analyzer增加单调内存上界，Runtime可在source I/O前完成严格峰值准入；计划篡改、重复投影和shape低报不发布。当时开放的1m容量与Engine接入随后分别由ADR-0092和ADR-0091关闭；偏斜/并发、物理HDD和原生ARM64仍开放。
- 2026-09-12：按ADR-0091完成步骤6功能接入。`builtin.bm25.paged`可用于Claim/Memory全文generation，复用External发布、VerifiedRange打开、激活/追平/fallback/回收、backup/restart；独立查询内存池和分页I/O指标进入Engine快照。Claim与Memory base+overlay重启测试、Claim备份恢复及真实HTTP管理/检索E2E通过。ADR-0092随后关闭1m Raw容量/资源单样本；偏斜/并发、专项故障扩展、物理HDD和原生ARM64仍开放。
- 2026-09-12：ADR-0092 clean-tree 1m Raw报告在默认2 GiB Runtime内以65.03 MiB声明峰值完成83 runs/3 passes，三文件562.41 MiB、scratch峰值972.02 MiB且零残留，关闭容量/资源单样本。37.161 s和warm查询0.20～2.04 ms没有分布或物理HDD效力；46.62 GiB保守容量预留被记录为待收紧项。

## 不采用的方案

- 不压缩现有整文件后宣称分页或低内存完成；
- 不以mmap/OS cache或无限term dictionary绕过父内存Governor；
- 不用旧base统计做Strict评分，也不以返回前authority过滤修复漏候选或错误Top-k；
- 不在内存失败后自动换external builder，不让partial posting产生候选；
- 不因CRC CPU收益启用`io_uring`、Direct I/O或手写SIMD；三者解决的问题和门禁不同；
- 不在物理HDD证据前承诺固定毫秒延迟或把虚拟盘`ROTA=1`当作机械盘认证。

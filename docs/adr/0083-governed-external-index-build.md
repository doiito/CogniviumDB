# ADR-0083：受治理的索引外部归并构建与直接发布

- 状态：Partially Implemented；通用SPI、分页向量完整三文件构建、Engine在线事务及外部任务设备容量准入已完成，阶段指标与介质门禁未完成
- 日期：2026-09-12
- 关联：ADR-0029、0031、0059～0065、0070～0074、0080～0082

[External索引构建验证与性能门禁](../EXTERNAL_INDEX_BUILD_VERIFICATION.md)冻结持久目录、游标source、30样本codec矩阵、逻辑/进程/设备账本、查询oracle及双原生架构验收。1,000×64的180次持久虚拟盘smoke已通过所有逻辑守恒与查询oracle，但输入低于run pool，不能关闭超内存、物理HDD或ARM64性能门禁。

## 背景与问题

当前索引重建先从权威状态收集完整 `Vec<IndexDelta>`，`IndexMemoryRuntime` 再把整个 slice 交给 Provider；分页向量 Builder 同时构造全量 `BTreeMap<DocumentKey, VectorRecord>`，并在 `finish` 后保留内存 base，直到流式 artifact 发布开始才释放。最终文件虽已顺序生产，输入收集、排序和发布前句柄仍要求与有效向量数近似线性增长的堆内存。这不能满足超内存知识空间，也会让大 rebuild 与在线查询争抢进程父预算。

外部归并不能由 Provider 任意在系统临时目录创建文件。scratch 必须由 ArtifactStore 创建在明确设备和不公开的 generation staging namespace 中，接受设备 I/O、容量、entry、路径和清理治理；Provider 只能使用顺序 writer 与已绑定长度的 positioned source。外部构建也不能先提交 Catalog 再补文件，或在失败时隐式退回全量内存构建。

本 ADR 只定义通用索引外部构建路径及分页向量的首个实现。它不改变普通 `IndexBuilder`，不要求所有 Provider 使用外排，也不把 OS page cache、scratch 文件或权威 Engine State 算作已消失的内存。Engine State 的独立 owner 仍按需求追踪表治理。

## 实施状态

`index-api/external_build.rs` 已实现向后兼容的Buffered/External模式、source shape/cursor、checked plan/receipt、不透明scratch identity、workspace及consume-once builder SPI；`IndexProvider` 默认仍为Buffered且未实现扩展时稳定返回unsupported。本地ArtifactStore已实现同设备staging、受治理顺序读写、文件/entry/声明上界、scratch所有权、final同步、Manifest原子发布、逐I/O故障和unwind清理；`index-runtime` 已在任何Provider或Store变更前校验绑定、预留零retained的build峰值，并复核发布receipt。合同测试覆盖空源唯一shape、plan边界、receipt全部资源超报、object-safe source、scratch重开/删除、final重复名、提前停止、伪造receipt、写入越界、panic与每个发布边界。ADR-0204进一步以共通错误适配保留ENOSPC/EDQUOT可重试语义，并覆盖scratch/final写入非空前缀后的失败清理及任意short progress精确计账。全工作区测试、Clippy、架构和正式文档检查已通过。

分页向量独立模块已实现run v1、受内存阈值约束的chunk稳定排序/同键winner、多轮固定fan-in最小堆归并、最终tombstone消除和builder侧scratch精确账本。reader按文件头/尾各一次、每页固定prefix一次加剩余header/payload连续extent一次读取；测试锁定`2 + 2×pages`调用数、固定跨架构digest、最大ID、多页、全部完整性层损坏、不同chunk/fan-in相同最终字节和空输入零scratch。最终data格式层已把记录来源抽象为只保留当前记录的严格有序cursor，并把tenant location改为流式sink；原BTreeMap入口仅作为两遍cursor兼容包装，三种最终codec下与独立owned cursor逐字节一致。最终归并写run时同步生成常数级data plan，避免事后增加第三遍HDD扫描；layout遍用hash-only writer真实执行codec，final emitter第二遍复核完整data与tenant-location摘要和全部统计，三种codec均与Buffered data逐字节一致，伪造layout摘要失败关闭。全工作区测试通过。

外部计划器已从source记录/内存上界、dimension、page、fan-in推导初始run、归并轮数、run/layout/branch共存scratch、最终三文件和chunk/merge/final内存峰值；所有算术checked，retained固定为零，策略容量不足在workspace调用前失败。tenant layout scratch v1已实现固定小端header、逐leaf frame CRC、exact leaf bytes、footer汇总与workspace BLAKE3外层绑定；reader在分配前检查长度，并重解析leaf内部tenant/digest/location/顺序。direct目录用两个layout cursor分别构造受4 MiB限制的root和顺序复制leaf，两遍leaf摘要必须一致。hierarchical路径增加共用有界branch encoder与独立branch scratch：逐branch frame CRC和外层BLAKE3绑定，reader重验branch header/payload CRC与内部leaf route；final emitter用两遍branch cursor构造top root/复制exact branch，再顺序复制layout leaf。direct和hierarchical多leaf结果均与Buffered逐字节相同。

分页向量Provider现已声明External并实现完整consume-once producer。builder在任何workspace写入前重新计算并逐字段比对冻结plan/source/config绑定；非空路径依次产生最终run、layout、可选branch、data、directory和metadata，三份final receipt全部复核后才逆序删除scratch；空路径直接生成合法三文件且scratch峰值为零。metadata只由已验证的data/directory摘要生成。内存workspace差分锁定三文件canonical bytes，持久工作区E2E覆盖Raw/LZ4/Zstandard的build、同步发布、Manifest、VerifiedRange reopen和查询；计划篡改在source消费和I/O前失败。

Engine的`indexes/external_source.rs`现以持有State读锁的独立两遍适配器实现权威投影：shape遍逐条构造并计入实际`IndexDelta` owner后立即释放，emit遍重新遍历同一不可变HashMap且每次只交出一条owned delta；空输入保持零shape，不注入noop。只有Provider显式声明External时，在线build才直接进入Runtime→Store事务；成功同步发布后执行VerifiedRange open/verify和head noop catch-up，随后才提交Ready Catalog记录。reopen、catch-up或Catalog提交失败继续隔离未引用generation，active generation不变；Engine E2E断言external admission、激活、查询和重启打开。

本地Store现在于创建staging之前只执行一次受设备governor调度的`statvfs`观测，并以同一设备identity上的共享RAII账本预留`maximum_scratch_bytes + maximum_final_bytes + manifest上界`；另加可配置的紧急余量，默认1 GiB。跨数据库共用`DatabaseRuntime`时，同一文件系统identity的未完成外部任务相加；失败、错误返回和unwind都释放预留，成功则持有到Manifest发布完成后释放。`resource_governor.device_io.capacity`与registry设备快照报告当前/峰值预留、准入、拒绝、观测和最近一次可用/任务/紧急字节。拒绝为可重试`DEVICE_CAPACITY`，发生在source消费、staging和generation可见性之前。

该实现故意按计划峰值持有完整预留，不因中间scratch删除提前扣减；这在薄置备、快照和延迟回收文件系统上更安全，但可能保守拒绝并发任务。该决策实施时只纳管外部索引构建。该ADR实施时尚未统一其他输出；后续ADR-0104～0107已把WAL/Outbox、备份目标、Storage维护/导入输出和三类索引generation增长接入同一device账本，但物理HDD、真实ENOSPC与原生ARM64门禁仍保持开放。

Runtime通用指标第一增量已实现：只在Store发布及receipt/workspace usage复核成功后累计source/output、spill/merge、scratch最大峰值、final文件/字节与成功墙钟；失败只累计拒绝和失败墙钟。本地Store以每workspace共享计数器记录scratch成功write/open/remove、写入字节和final write，并包装每个scratch source统计实际逻辑read calls/成功字节/errors；打开时的完整BLAKE3验证也计入该任务，且不依赖共享设备快照差分。成功usage要求remove数等于write数、scratch累计写入不小于峰值、final数/字节等于receipt且read errors为零，否则Runtime拒绝。Engine直接暴露该嵌套snapshot；成功与容量拒绝E2E分别证明指标贯通，以及失败不产生generation、不污染成功逻辑量。Provider算法阶段、Engine open/catch-up耗时和真实介质证据仍未完成。

## 决策

### 1. 两条显式构建模式

`index-api` 增加 `IndexBuildMode::{Buffered, External}`。Provider 默认只声明 `Buffered`，保持现有 `build_memory/create/ingest/finish` 合同。支持外排的 Provider 还实现以下 object-safe SPI：

- `external_build_plan(descriptor, config, source_shape)`：在读取第一条输入或创建 scratch 前返回内存、scratch bytes、scratch entries、fan-in、最终文件数和最终文件最大字节的 checked 上界；
- `create_external(descriptor, config, plan)`：返回 consume-once `ExternalIndexBuilder`；
- `ExternalIndexBuilder::build(source, workspace)`：同步消费 source，生成最终文件并返回 watermark、verification 与实际资源收据；不得返回包含全量 base 的内存索引；
- `IndexDeltaSource::next()`：一次交出一条 owned delta，并暴露已冻结 snapshot、水位、记录数/字节上界和取消检查。source 不能被 Builder 保存到调用结束以后；
- `ArtifactBuildWorkspace`：创建有界 scratch run、重新打开只读 source、删除 owned run及写最终文件。接口不暴露路径，不允许覆盖或读取其他 generation。

`IndexMemoryRuntime::build_external_and_publish` 在一次同步调用中完成 plan校验、父内存预留、ArtifactStore staging、Provider构建、最终文件校验和不可变发布。成功返回 `PublishedBuild`，Engine 随即用现有 verified-range 路径打开 generation；Catalog 仍只在打开和校验成功后提交。需要非持久 fallback 的调用继续走 Buffered 模式，不能把 External 失败静默改成无界内存构建。

### 2. Store-owned workspace 与失败原子性

workspace 位于目标 ArtifactStore 的未发布临时 generation 目录。名字由 Store 生成并以 `create_new` 打开；Provider只持有不透明 `ScratchId`、`Write` 和 `ArtifactByteSource`。scratch run不需要逐文件耐久，因为进程崩溃后整个 staging 可重建；最终data/directory/metadata仍执行现有完整写入、BLAKE3、file sync、directory sync与no-replace发布协议。

Store在创建目录前一次性准入声明的最大scratch bytes、最终bytes和entries；字节容量按计划峰值保守持有到发布或失败清理结束，workspace内部另按实际成功写入检查scratch/final上界。每个scratch write/read归入build或maintenance工作类且经过同一物理设备 governor；不能借助buffered stdio绕过。short write/read、提前EOF、长度超报、ENOSPC、deadline、取消、Provider错误或panic均使staging不可见，RAII只清理本次owned namespace；已有final generation与Catalog不变。启动orphan协调继续处理崩溃遗留，不递归删除不属于Store的路径。

### 3. Canonical spill run

分页向量首版使用独立模块 `index-vector-paged/build/external/{run,merge,plan,producer}.rs`，不把外排逻辑加入 `lib.rs` 或 `format/data.rs`。run是内部临时格式，不进入Manifest兼容承诺，但仍采用固定little-endian header、版本、声明长度、记录数、最小/最大完整键、payload CRC和BLAKE3内容摘要；decoder在分配前检查所有长度与配置上限。

输入按配置的 `run_memory_bytes` 分块。每块只保留实际owned delta/key/vector，达到额度前停止摄取，按 `(tenant_digest, tenant, resource_id, commit_seq, input_ordinal)` 稳定排序；同一完整键只保留最高commit，commit相同按后输入覆盖，并把非向量upsert/delete化为tombstone。watermark回退、非法vector、ID上限和文档数上限在写run前失败。chunk排序完成后顺序编码并立即释放内存。

归并fan-in默认16且是配置硬上限，不根据可用fd或主机内存隐式增大。每个reader只拥有固定输入buffer和一条decoded record，最小堆只保存fan-in个键；输出buffer不超过run page。超过fan-in的run执行多轮归并，每轮写新run并在新run完整校验后删除其owned输入。相同键的跨run winner使用同一 `(commit_seq,input_ordinal)` 规则，保证不同chunk边界、fan-in、线程数、x86-64与ARM64产生相同最终逻辑序列。

最终合并run是有序、去墓碑、唯一键的构建authority。先以一次有界顺扫计算实际document/tenant/page/header/directory shape和最终文件精确最大值，再重新打开同一run生成data、directory和metadata；这两遍是明确的HDD成本，不能隐藏为一次。data writer必须复用ADR-0082 minor-1完整首末key fence、codec registry、CRC adapter和页规划器，不复制另一套格式。directory writer增加流式tenant-location source，保留direct/hierarchical格式选择及相同canonical bytes。空结果通过零记录合法格式处理，不能伪造noop向量。

scratch run v1默认使用Raw分页payload。理由是向量浮点和ResourceID通常压缩收益不稳定，而run会在短生命周期内至少写读一次；未经同条件持久盘消融就压缩会增加构建CPU、session内存及两阶段校验。每个run页仍使用共通CRC-32/IEEE接口：`auto`在x86-64可选择PCLMULQDQ、在little-endian ARM64可选择CRC backend，`portable`继续作为逐bit oracle的稳定对照；能力选择不改变run字节。文件级BLAKE3由workspace独立绑定。最终data继续复用版本化Raw/LZ4/Zstandard页codec和encoded/decoded CRC，压缩前验证最大输出与膨胀上限。

若持久HDD报告证明scratch压缩能在相同结果、内存、并发和耐久条件下降低build/publish P95至少10%，且核心查询干扰P95/P99不超过ADR-0031回归线，才新增run格式版本和显式codec identity；不得在run v1内静默改变编码。自定义SIMD压缩或整数解码也必须保留portable authority、运行时能力派发、x86-64/ARM64固定fixture互读和未对齐/tail/损坏差分。io_uring/Direct I/O继续是独立后端裁决，不能由CRC或压缩收益推导启用。

#### 3.1 Run v1 精确字节与读取合同

run只存在于Store拥有的未发布namespace，但仍冻结本实现内部v1，防止同一次多轮归并因实现分支产生歧义。所有整数为little-endian，长度/offset均在分配和算术前checked；字符串是经过公开ID parser验证的UTF-8原字节，键序是`tenant_digest[32] / tenant_bytes / resource_bytes`的逐字节升序。

- 96-byte file header：8-byte magic、`major/minor`、header bytes、flags、dimension、目标page payload、最大string bytes、source snapshot、32-byte config digest、header CRC及全零reserved。header CRC覆盖完整header并把自身字段按零计算。
- 每页由160-byte固定前缀加原始`first tenant/resource/last tenant/resource` fence组成；固定前缀保存版本、完整header bytes、record/payload bytes、首末完整键digest与各字符串长度、payload CRC、全header CRC、page ordinal、next offset和commit min/max。digest只做快速交叉检查，排序边界最终由原始fence判定。页header及payload均独立fail closed。
- payload是连续framed records。每条为`record_bytes:u32 / flags:u16 / reserved:u16 / tenant_len:u16 / resource_len:u16 / commit:u64 / input_ordinal:u64 / tenant / resource / optional dimension*f32 bits`。只允许`VECTOR`或`TOMBSTONE`二选一；NaN/Infinity、空/超长ID、错误维度、非零reserved、尾随字节和非严格键序全部拒绝。commit相同的同键winner取更大input ordinal；Noop不生成记录。
- 128-byte footer：magic、版本、footer bytes、总records/pages/payload bytes、精确file bytes、首末完整键digest、footer CRC与全零reserved。空run的records/pages/payload为零且两个digest全零。workspace返回的文件BLAKE3是完整run identity，因此footer不复制第二个全文件摘要；每次`open_scratch`先验证该BLAKE3，再交给run reader。

目标page payload至少容纳一条最大合法记录，计算为`max(config.data_page_bytes, framed_prefix + 2*MAX_STRING_BYTES + dimension*4)`，并受run plan峰值计费。writer只持有一页payload和首末键；reader只持有一页、一个decoded record和固定header/footer。读按header、footer、顺序page extent进行，不逐记录pread；合并器每个输入最多一个page buffer和当前record。page不得跨run，最终data页继续不得跨tenant。

writer在顺序输出前已知run记录上界但不要求已知精确数量；精确总数写入footer。`maximum_bytes`按header/footer、每记录framing与最坏每页header计算，不能用压缩后估算。reader要求footer file bytes等于source固定长度，page ordinal连续、next offset精确、首末fence与实际记录相等、相邻页严格递增、汇总count/payload/digest与footer一致，并在EOF恰好落于footer起点。

#### 3.2 Chunk与归并状态机

chunk ingest为每条source分配从零递增的`input_ordinal`，以`index_delta_memory_bytes + RunRecord owner + sort pointer`做下一条预准入；单条超过run pool直接返回稳定资源错误。达到额度后排序并在chunk内压缩同键winner，写入run后立即释放chunk。source实际record/bytes仍由Store外层独立计数，Provider不得用过滤后的run数替代receipt输入数。

归并使用`(key, run ordinal)`最小堆，每个run一次只暴露一条record。弹出同键的全部候选后按`(commit,input_ordinal)`选winner；中间轮保留winner tombstone，只有覆盖全部初始run的最终轮才删除tombstone。每个新run完成BLAKE3/page/full-order验证后才按确定顺序删除旧run；删除失败终止构建并保持generation不可见。轮次分组只按初始run顺序和冻结fan-in，不根据线程调度或文件名改变。

run chain digest从固定domain、source snapshot、config digest以及每一轮按逻辑顺序排列的`artifact digest / records / first-key digest / last-key digest`计算。它用于receipt和差分定位，不替代workspace的单文件完整性验证。空输入不创建scratch run，直接生成合法空三文件，receipt的spill runs/merge passes/peak均为零。

#### 3.3 最终三文件的有界规划与发射

不得把最终run重新收集成`BTreeMap`或把全部tenant location收集成`Vec`。为保持现有data/directory字节格式和Buffered差分oracle，External producer采用以下受治理流水线：

1. `layout`顺扫最终run，使用与正式data writer相同的page边界和`PageCodecEncoderPool`实际编码每页，但暂不保留encoded payload；它计算精确data offset、codec identity、encoded/decoded CRC、页数及tenant location。codec探测与编码是确定性的，相同config/input必须产生相同决策。
2. tenant location立即送入现有directory leaf encoder。达到leaf上限就把`leaf descriptor + exact encoded leaf`写入一个分页、CRC和BLAKE3绑定的layout scratch，不保留全量tenant列表；同时保存`data layout digest`，其输入包括每页tenant/首末key、codec、长度、CRC和offset。
3. direct目录的root不超过4 MiB，可通过顺扫layout scratch一次构建；hierarchical目录按固定entries-per-branch顺扫leaf descriptor，流式生成branch scratch及最多64 MiB的top root。branch scratch保存已是最终字节的branch pages；leaf最终offset由已冻结header/root/branch总长checked计算。不能为所有leaf保留内存plan数组。
4. data final emitter第二次打开最终run，以冻结layout重新编码并顺序写header/page；逐页比较layout字段，结束时比较完整layout digest和汇总。任何codec非确定性、source变化或字节偏移差异都在目录/Manifest发布前失败。
5. directory final emitter依次写现有header、内存root、顺序复制branch scratch的最终page bytes、再顺序复制layout scratch中的exact leaf bytes；复制不重新解释tenant值，只复核frame长度/CRC/总数。metadata由两个final receipt生成。三个final文件各自sync后才删除layout/branch/final-run scratch。

layout与branch是内部scratch格式，不改变已发布directory minor。其record/page/footer采用与run v1相同的little-endian、长度先验、页CRC、完整键fence和workspace BLAKE3原则，但分配独立magic/domain，防止类型混读。计划的scratch bytes/entries同时覆盖当前run、layout、branch和下一归并输出；最终文件另计`maximum_final_bytes`，Store仍按scratch+final峰值做保守准入。

上述第一、第四步会让最终data执行两次codec编码，这是为了在仅有顺序`Write`的发布SPI下得到精确目录offset并保持现有字节。HDD报告必须把这部分CPU与final run/layout/branch的读写分别计账。只有实测证明“新增可回填/seekable final writer”在故障、摘要、同步和跨Store抽象下有净收益，才可另建SPI；不得把本地文件seek泄漏给Provider作为捷径。

### 4. 内存、磁盘与文件描述符合同

External计划的峰值至少覆盖：source当前owned delta、一个排序chunk及其排序指针、fan-in个reader buffer/record、归并heap、一个run output page、最终data encoded/decoded/codec scratch、directory leaf/branch/top和metadata。互斥阶段取最大值，共存阶段相加；不能把同一buffer在实际共存时重复复用到账面。retained bytes为常数级builder/workspace owner，成功发布前全部reservation仍由Runtime持有，错误和unwind后used归零。

scratch最大字节采用保守checked公式：初始runs encoded上界 + 每个中间归并层的encoded上界 + 一个最终合并run + 最终三文件上界 + Store发布临时/Manifest余量。默认实现允许逐层删除旧run，但容量准入按新旧一轮同时存在计算；不得假定删除立即释放薄置备、快照或回收站空间。entries覆盖所有run、下一轮run、三个final文件、Manifest及发布期间namespace共存。

Store在任何namespace或source变更前读取一次目标根的文件系统可用字节，并从设备identity共享容量账本取得整个任务的RAII预留。当前外部任务的判定为`available >= 已有外部任务预留 + maximum_scratch + maximum_final + manifest上界 + emergency_reserve`；预留一直持有到发布或清理结束，避免暂停任务的staging从账本消失。该等式只说明当前已接入的外部任务，不替代全局`required_free`；ADR-0104～0107随后已让WAL/Outbox、备份、Storage维护/导入及三类索引generation增长使用同一账本；旧pin由文件系统可用空间计入。

fan-in同时是打开source上限；Store和设备governor还可给出更小硬限，此时plan在任何文件创建前拒绝，不自动进入多开fd路径。所有count、offset、层数、字节和乘法使用checked arithmetic，配置必须限定run最小/最大、fan-in、最大runs、最大merge passes及scratch总量。

### 5. Engine 权威输入

Engine增加独立 `engine/indexes/external_source.rs`，从已固定读快照惰性投影 `IndexDelta`，不先收集 `Vec`。source shape由一次不复制payload的权威遍历计算，第二次遍历实际输出；两遍都绑定相同state snapshot和commit watermark。当前State若仍整体驻留，其内存不计为External Builder节省，但新增内存不得随索引规模线性复制。

只有将被持久发布且Provider声明External的generation使用新路径。启动打开已有artifact不重建；没有artifact的精确fallback继续使用明确受限的Buffered Provider。在线rebuild期间State snapshot pin、scratch、最终artifact、旧generation lease和新range-open reservation必须同时纳入父预算与容量inventory，任一不足返回可重试背压且不改变活动generation。

### 6. 可观测性

新增稳定指标：external build admissions/rejections、source rows/bytes/passes、spill runs/bytes、merge passes/fan-in、scratch current/peak bytes和entries、run read/write calls/bytes、duplicate/tombstone reductions、final plan rows/pages/tenants、build/publish/open wall time、cleanup attempts/failures及错误阶段。设备指标仍由DeviceIoGovernor按identity/work class记录，不能重复命名成physical bytes。

verification receipt记录source snapshot/watermark、逻辑输入/输出数、run digest链、最终artifact digest和使用的格式/codec/checksum key。日志与metrics不输出tenant、ResourceID、vector或路径；Debug实现必须脱敏。

指标按以下所有权分层，禁止从设备全局计数做并发前后相减来伪造单任务I/O：

- `index-runtime`只累计已经通过Store发布及receipt复核的Provider-neutral逻辑量：成功/拒绝、source/output records、source/final bytes、spill runs、merge passes、scratch峰值，以及成功/失败墙钟总量和单次最大值。计数使用饱和原子更新，snapshot允许并发近似，但静止后必须精确；失败不能增加成功逻辑量。
- Provider负责算法阶段：chunk、run、merge、layout、branch、final plan，及去重/tombstone、页/tenant/codec工作量。这些值来自实际状态机，不从最终文件大小反推。Provider在builder成功返回前只形成本次局部样本；Runtime确认发布后才提交成功样本，避免Store同步/rename失败被记为已发布generation。
- ArtifactStore负责workspace与namespace生命周期：scratch/final create/open/remove、逻辑read/write bytes、sync、发布和cleanup。单任务source必须显式包装或返回局部usage，不能用共享`DeviceIoGovernor`快照相减，因为并发查询和其他库会污染差值。
- Device governor继续只表示同identity按class调度的软件I/O和容量；块设备工具另采集physical bytes、队列与延迟。`build_elapsed`包含Provider与Store同步发布，不把随后VerifiedRange open/catch-up混入；Engine分别计量open与事务总耗时。

第一增量已贯通Runtime可由validated receipt可靠得到的成功逻辑量、失败数和墙钟；第二增量再由Store返回validated workspace usage，贯通scratch累计读写及namespace操作。Provider各阶段与Engine open仍保持开放并在性能报告前补齐。新增字段只追加到序列化snapshot，不能改名或复用旧字段语义。

## 模块边界

- `index-api/external_build.rs`：模式、source shape/cursor、plan/receipt、builder/workspace SPI；
- `index-runtime/external_build.rs`：父预算准入、合同复核和失败分类；
- `index-artifact-local/external_workspace/{mod,run,publication}.rs`：不透明scratch、容量/entry、governed I/O、RAII与最终发布；
- `index-vector-paged/build/external/{run,merge,plan,producer}.rs`：临时格式、有界排序归并和最终流式编码；
- `engine/indexes/external_source.rs`：State snapshot投影；`engine/indexes.rs`仅保留模式选择与编排。

生产文件继续受3,000行硬门禁；上述文件目标不超过约1,500行。通用SPI不得依赖分页向量类型，分页向量不得依赖本地ArtifactStore具体实现，Engine不得解析run或data格式。

## 验收硬门禁

### 正确性与故障

- External与Buffered对empty、单/多tenant、重复upsert、delete、noop、乱序commit、最大ID/vector、不同chunk边界及fan-in产生byte-for-byte相同三文件、Manifest digest、top-k和错误码；
- run header/payload/digest、截断、增长、重排、重复/缺失范围、wrong winner、trailing bytes及每个checked边界均fail closed；
- 每个source/read/write/sync/link/rename/directory-sync/cleanup错误与panic点证明final/Catalog不可见、旧generation可读、reservation归零、owned orphan可协调；
- query+rebuild、backup+rebuild、activation/rollback/reclaim、进程kill各阶段和旧reader lease矩阵；
- source两遍watermark/shape不一致必须在scratch或final发布前失败，不允许混合snapshot。

### 资源与性能

- 100k、1m及大于build memory pool的数据；64/384/768/1536维；单大tenant、多tenant、Zipf；Raw/LZ4/Zstandard；run内存16/64/256 MiB；fan-in4/16/32；
- 证明Builder新增heap峰值受配置常数限制，至少一个artifact大于build pool仍可完成；scratch bytes/entries不超过plan，fd不超过fan-in加固定余量；
- `${PERSISTENT_DIR}`持久文件系统记录至少30次build/publish/open，报告P50/P95/P99、CPU、RSS、fault、source/device I/O、scratch放大、merge passes和最终查询oracle；禁止用`/tmp`、tmpfs或ramfs形成介质结论；
- 物理HDD分别测query-only与query+external-build，interactive P95/P99必须满足设备governor门槛；若归并干扰过高，调整chunk/fan-in/工作类权重，不启用无界并行；
- x86-64和ARM64原生runner执行相同golden bytes、强制portable/auto CRC、三codec、fault、内存/容量拒绝和HTTP generation E2E。cross compile/QEMU仅作诊断。

## 实施顺序

1. 单独提交本ADR，冻结API、所有权、格式复用、失败和门禁。
2. 实现`index-api`外部构建SPI及纯内存fake workspace/source合同测试，不接Engine。
3. 实现本地受治理workspace、容量/entry、短I/O、清理和崩溃orphan测试。（配置上限、所有权、发布、unwind及外部任务同设备共享可用空间预留已完成；全局任务类型inventory待补）
4. 实现分页向量run/chunk/多轮merge及Buffered差分oracle；再实现流式directory source。（run/chunk/merge、chunk/fan-in差分、最终data有序cursor/tenant sink、归并内联plan、layout/final双遍摘要复核、tenant layout/branch scratch、direct/hierarchical目录流式差分、metadata及完整workspace三文件差分已完成）
5. 接入Runtime的一体化build/publish/open和Engine惰性source，移除分页持久构建的全量`Vec/BTreeMap`路径。（已完成；Engine两遍source、external admission、Ready提交前range open/verify、激活/查询/重启E2E通过）
6. 执行workspace、集成、E2E、持久盘、并发/故障、x86-64/ARM64与长稳门禁，最后更新README和需求追踪；未取得证据前保持Partial。

## 后果

该方案把分页索引构建的新增堆内存从数据规模解耦，并让scratch与最终发布共享统一设备、容量、路径和失败协议。代价是至少两遍权威State投影、spill写读、多轮归并和最终run两遍扫描；纯HDD rebuild会增加顺序字节并与查询争用带宽，因此必须由maintenance调度和实测门禁约束。小数据集仍可选择Buffered，模式选择必须由显式配置与plan完成，不能根据一次分配失败临时改变语义。

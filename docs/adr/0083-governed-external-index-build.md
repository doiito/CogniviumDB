# ADR-0083：受治理的索引外部归并构建与直接发布

- 状态：Partially Implemented；通用SPI、本地受治理workspace及Runtime事务已完成，Provider/Engine接入尚未开始
- 日期：2026-09-12
- 关联：ADR-0029、0031、0059～0065、0070～0074、0080～0082

## 背景与问题

当前索引重建先从权威状态收集完整 `Vec<IndexDelta>`，`IndexMemoryRuntime` 再把整个 slice 交给 Provider；分页向量 Builder 同时构造全量 `BTreeMap<DocumentKey, VectorRecord>`，并在 `finish` 后保留内存 base，直到流式 artifact 发布开始才释放。最终文件虽已顺序生产，输入收集、排序和发布前句柄仍要求与有效向量数近似线性增长的堆内存。这不能满足超内存知识空间，也会让大 rebuild 与在线查询争抢进程父预算。

外部归并不能由 Provider 任意在系统临时目录创建文件。scratch 必须由 ArtifactStore 创建在明确设备和不公开的 generation staging namespace 中，接受设备 I/O、容量、entry、路径和清理治理；Provider 只能使用顺序 writer 与已绑定长度的 positioned source。外部构建也不能先提交 Catalog 再补文件，或在失败时隐式退回全量内存构建。

本 ADR 只定义通用索引外部构建路径及分页向量的首个实现。它不改变普通 `IndexBuilder`，不要求所有 Provider 使用外排，也不把 OS page cache、scratch 文件或权威 Engine State 算作已消失的内存。Engine State 的独立 owner 仍按需求追踪表治理。

## 实施状态

`index-api/external_build.rs` 已实现向后兼容的Buffered/External模式、source shape/cursor、checked plan/receipt、不透明scratch identity、workspace及consume-once builder SPI；`IndexProvider` 默认仍为Buffered且未实现扩展时稳定返回unsupported。本地ArtifactStore已实现同设备staging、受治理顺序读写、文件/entry/声明上界、scratch所有权、final同步、Manifest原子发布、逐I/O故障和unwind清理；`index-runtime` 已在任何Provider或Store变更前校验绑定、预留零retained的build峰值，并复核发布receipt。合同测试覆盖空源唯一shape、plan边界、receipt全部资源超报、object-safe source、scratch重开/删除、final重复名、提前停止、伪造receipt、写入越界、panic与每个发布边界。全工作区测试、Clippy、架构和正式文档检查已通过。

尚无Provider声明External，Engine不会选择该路径；分页run/chunk/merge、Engine惰性source、真实可用空间的跨任务inventory以及external专用I/O/阶段指标仍未实现。当前Store只执行配置上限与本次计划的保守准入，不能据此宣称第14.5节`required_free`全设备容量公式或外部归并生产门禁已经关闭。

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

Store在创建目录前一次性准入声明的最大scratch bytes、最终bytes和entries，并按实际成功写入单调扣减。每个scratch write/read归入build或maintenance工作类且经过同一物理设备 governor；不能借助buffered stdio绕过。short write/read、提前EOF、长度超报、ENOSPC、deadline、取消、Provider错误或panic均使staging不可见，RAII只清理本次owned namespace；已有final generation与Catalog不变。启动orphan协调继续处理崩溃遗留，不递归删除不属于Store的路径。

### 3. Canonical spill run

分页向量首版使用独立模块 `index-vector-paged/build/external/{run,merge,plan,producer}.rs`，不把外排逻辑加入 `lib.rs` 或 `format/data.rs`。run是内部临时格式，不进入Manifest兼容承诺，但仍采用固定little-endian header、版本、声明长度、记录数、最小/最大完整键、payload CRC和BLAKE3内容摘要；decoder在分配前检查所有长度与配置上限。

输入按配置的 `run_memory_bytes` 分块。每块只保留实际owned delta/key/vector，达到额度前停止摄取，按 `(tenant_digest, tenant, resource_id, commit_seq, input_ordinal)` 稳定排序；同一完整键只保留最高commit，commit相同按后输入覆盖，并把非向量upsert/delete化为tombstone。watermark回退、非法vector、ID上限和文档数上限在写run前失败。chunk排序完成后顺序编码并立即释放内存。

归并fan-in默认32且是配置硬上限，不根据可用fd或主机内存隐式增大。每个reader只拥有固定输入buffer和一条decoded record，最小堆只保存fan-in个键；输出buffer不超过run page。超过fan-in的run执行多轮归并，每轮写新run并在新run完整校验后删除其owned输入。相同键的跨run winner使用同一 `(commit_seq,input_ordinal)` 规则，保证不同chunk边界、fan-in、线程数、x86-64与ARM64产生相同最终逻辑序列。

最终合并run是有序、去墓碑、唯一键的构建authority。先以一次有界顺扫计算实际document/tenant/page/header/directory shape和最终文件精确最大值，再重新打开同一run生成data、directory和metadata；这两遍是明确的HDD成本，不能隐藏为一次。data writer必须复用ADR-0082 minor-1完整首末key fence、codec registry、CRC adapter和页规划器，不复制另一套格式。directory writer增加流式tenant-location source，保留direct/hierarchical格式选择及相同canonical bytes。空结果通过零记录合法格式处理，不能伪造noop向量。

scratch run v1默认使用Raw分页payload。理由是向量浮点和ResourceID通常压缩收益不稳定，而run会在短生命周期内至少写读一次；未经同条件持久盘消融就压缩会增加构建CPU、session内存及两阶段校验。每个run页仍使用共通CRC-32/IEEE接口：`auto`在x86-64可选择PCLMULQDQ、在little-endian ARM64可选择CRC backend，`portable`继续作为逐bit oracle的稳定对照；能力选择不改变run字节。文件级BLAKE3由workspace独立绑定。最终data继续复用版本化Raw/LZ4/Zstandard页codec和encoded/decoded CRC，压缩前验证最大输出与膨胀上限。

若持久HDD报告证明scratch压缩能在相同结果、内存、并发和耐久条件下降低build/publish P95至少10%，且核心查询干扰P95/P99不超过ADR-0031回归线，才新增run格式版本和显式codec identity；不得在run v1内静默改变编码。自定义SIMD压缩或整数解码也必须保留portable authority、运行时能力派发、x86-64/ARM64固定fixture互读和未对齐/tail/损坏差分。io_uring/Direct I/O继续是独立后端裁决，不能由CRC或压缩收益推导启用。

### 4. 内存、磁盘与文件描述符合同

External计划的峰值至少覆盖：source当前owned delta、一个排序chunk及其排序指针、fan-in个reader buffer/record、归并heap、一个run output page、最终data encoded/decoded/codec scratch、directory leaf/branch/top和metadata。互斥阶段取最大值，共存阶段相加；不能把同一buffer在实际共存时重复复用到账面。retained bytes为常数级builder/workspace owner，成功发布前全部reservation仍由Runtime持有，错误和unwind后used归零。

scratch最大字节采用保守checked公式：初始runs encoded上界 + 每个中间归并层的encoded上界 + 一个最终合并run + 最终三文件上界 + Store发布临时/Manifest余量。默认实现允许逐层删除旧run，但容量准入按新旧一轮同时存在计算；不得假定删除立即释放薄置备、快照或回收站空间。entries覆盖所有run、下一轮run、三个final文件、Manifest及发布期间namespace共存。

fan-in同时是打开source上限；Store和设备governor还可给出更小硬限，此时plan在任何文件创建前拒绝，不自动进入多开fd路径。所有count、offset、层数、字节和乘法使用checked arithmetic，配置必须限定run最小/最大、fan-in、最大runs、最大merge passes及scratch总量。

### 5. Engine 权威输入

Engine增加独立 `engine/indexes/external_source.rs`，从已固定读快照惰性投影 `IndexDelta`，不先收集 `Vec`。source shape由一次不复制payload的权威遍历计算，第二次遍历实际输出；两遍都绑定相同state snapshot和commit watermark。当前State若仍整体驻留，其内存不计为External Builder节省，但新增内存不得随索引规模线性复制。

只有将被持久发布且Provider声明External的generation使用新路径。启动打开已有artifact不重建；没有artifact的精确fallback继续使用明确受限的Buffered Provider。在线rebuild期间State snapshot pin、scratch、最终artifact、旧generation lease和新range-open reservation必须同时纳入父预算与容量inventory，任一不足返回可重试背压且不改变活动generation。

### 6. 可观测性

新增稳定指标：external build admissions/rejections、source rows/bytes/passes、spill runs/bytes、merge passes/fan-in、scratch current/peak bytes和entries、run read/write calls/bytes、duplicate/tombstone reductions、final plan rows/pages/tenants、build/publish/open wall time、cleanup attempts/failures及错误阶段。设备指标仍由DeviceIoGovernor按identity/work class记录，不能重复命名成physical bytes。

verification receipt记录source snapshot/watermark、逻辑输入/输出数、run digest链、最终artifact digest和使用的格式/codec/checksum key。日志与metrics不输出tenant、ResourceID、vector或路径；Debug实现必须脱敏。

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
- `/dev-data`持久文件系统记录至少30次build/publish/open，报告P50/P95/P99、CPU、RSS、fault、source/device I/O、scratch放大、merge passes和最终查询oracle；禁止用`/tmp`、tmpfs或ramfs形成介质结论；
- 物理HDD分别测query-only与query+external-build，interactive P95/P99必须满足设备governor门槛；若归并干扰过高，调整chunk/fan-in/工作类权重，不启用无界并行；
- x86-64和ARM64原生runner执行相同golden bytes、强制portable/auto CRC、三codec、fault、内存/容量拒绝和HTTP generation E2E。cross compile/QEMU仅作诊断。

## 实施顺序

1. 单独提交本ADR，冻结API、所有权、格式复用、失败和门禁。
2. 实现`index-api`外部构建SPI及纯内存fake workspace/source合同测试，不接Engine。
3. 实现本地受治理workspace、容量/entry、短I/O、清理和崩溃orphan测试。（配置上限、所有权、发布与unwind已完成；全设备可用空间inventory待补）
4. 实现分页向量run/chunk/多轮merge及Buffered差分oracle；再实现流式directory source。
5. 接入Runtime的一体化build/publish/open和Engine惰性source，移除分页持久构建的全量`Vec/BTreeMap`路径。
6. 执行workspace、集成、E2E、持久盘、并发/故障、x86-64/ARM64与长稳门禁，最后更新README和需求追踪；未取得证据前保持Partial。

## 后果

该方案把分页索引构建的新增堆内存从数据规模解耦，并让scratch与最终发布共享统一设备、容量、路径和失败协议。代价是至少两遍权威State投影、spill写读、多轮归并和最终run两遍扫描；纯HDD rebuild会增加顺序字节并与查询争用带宽，因此必须由maintenance调度和实测门禁约束。小数据集仍可选择Buffered，模式选择必须由显式配置与plan完成，不能根据一次分配失败临时改变语义。

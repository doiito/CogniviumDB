# 分页保留索引格式基础验证记录

- 日期：2026-09-14
- 设计：ADR-0135～0151
- 当前范围：四表key/value、data/tree文件流、文件对/代际scrub、有界跨leaf语义查询及相邻data页合并、generation workspace、external-sort构建、磁盘权威投影、类型化原子发布、base+delta Provider、耐久连续追平与Catalog统一WAL恢复、规范配置与运行时I/O前准入
- 当前架构：x86-64；原生ARM64仍是开放硬门禁

## 已实现

- `retention-paged`为独立crate，format与query按单一职责拆分，当前最大生产源码504行；
- schedule、chunk、evidence、claim四类完整键，排序segment使用NUL转义终止编码，时间使用固定大端
  符号位翻转编码；
- 四类record value使用版本化固定大端字段和有界length-prefixed UTF-8，不依赖宿主padding或`usize`；
- data page使用96-byte header、encoded payload、64-byte footer；header CRC、encoded CRC、decoded CRC和
  完整BLAKE3页摘要独立验证；
- 页codec通过共通PageCodecRegistry与受内存额度约束的session pool分派，Raw、LZ4 fast block、
  Zstandard level 1逐记录round-trip一致；
- 页编码前拒绝空页、零ordinal、混合table、重复/乱序键、record/decoded/encoded上限和算术溢出；
- 页解码在分配/codec调用前校验identity、保留位、计数、长度、header CRC、encoded CRC、footer和页摘要，
  解码后再验证decoded CRC、规范record与首末完整键locator。
- 可重开`RetentionRecordSource`把external run与格式层解耦；计划pass在有界单页内存中计算精确
  page/record/file计数、payload digest及连续`DataPageLocator`流，发射pass通过共通
  `ArtifactFileEmitter`只做顺序写并逐项复核计划；
- 128-byte `.data` header绑定table、generation、base/delta watermark、页/记录数、页目标、codec、
  文件长度和全部页payload摘要。配置与codec session在source open前准入，source两遍间变化使发射失败，
  不会被ArtifactStore发布。
- B+tree node保存level/ordinal、leaf successor以及每个child/page的完整首末键、offset/bytes、ordinal、
  `u64` subtree record count和CRC；96-byte node header与payload分别校验CRC。编码和解码均证明完整键严格无重叠、
  child物理range连续、branch没有leaf successor、locator指向规范payload，并拒绝每个完整性区域损坏。
- 可重开`DataPageLocatorSource`驱动分层多遍构建；每遍都验证page ordinal、data物理连续区、完整键顺序和
  DataPlan总数，并计算规范locator-stream digest，阻止不同level观察到等长但不同内容的source版本。leaf
  使用单节点look-ahead写精确next指针，无seek回填；每层连续写入，节点使用全局连续ordinal，上层只保存
  前一层的有界route流。
- 128-byte `.tree` header绑定table、generation、watermark、node/leaf/data-page计数、root locator/level、
  node byte limit、file length和全部节点BLAKE3。空树是唯一header-only形态；非空root必须结束于文件尾。
  layout和emit逐层重放并复核几何、locator digest、root CRC及payload digest，source drift和writer故障失败关闭。
- `TreeIndex`按期望table/generation/watermark/长度打开并只pin已完整解码的root；真正的lower-bound按完整last-key
  二分逐层下降，before-first与fence gap选择下一条可能记录，after-last才返回空。每个child在返回前复核父route绑定的level、
  offset/bytes、ordinal、完整首末键、subtree record count及CRC。
- `TreeReadSession`在每次source调用前同时准入调用方`ResourceBudget`和Provider read call/byte硬上限，
  receipt区分branch/leaf；预算拒绝发生在下一次backend调用之前。空树只读header，root在后续查询中不重复读取。
- `DataIndex`只读固定header并复核期望table/generation/watermark/codec/文件长度；`DataReadSession`在首次
  source I/O前准备受父runtime约束的decoder。单页读取先按双预算读取精确range，再验证tree保存的完整页
  CRC、页内header/encoded/decoded/footer完整性、ordinal、record count及完整首末键，Raw/LZ4重开结果一致。
- `DataIndex::read_pages`只接受offset及ordinal均连续的locator，并在一次backend range read后逐页独立复核
  locator CRC、页内完整性、codec、record count和完整键fence。查询以显式1～256页、1 B～16 MiB双硬帽形成extent，
  同时受范围页/record、调用方candidate/I/O/deadline约束；到达record或candidate额度后的下一次调用不增加data
  payload I/O，零candidate在首个相关locator定位后、payload读取前失败。Raw/LZ4三类relationship各跨7个逻辑页及
  多个tree leaf时，结果与逐页oracle一致且data payload source只增加1次调用，`receipt.pages`仍准确报告7个已验证页。
- `scrub_retention_files`对一个tree/data文件对执行有界完整校验：物理顺序发现level并重算tree/data payload
  digest，证明全局node/page ordinal、leaf next、物理连续区和完整键序；随后对每对相邻level使用两个有界
  游标复核parent route的level/offset/bytes/ordinal/CRC/fence/subtree count，拒绝孤儿、别名和遗漏。
  `RetentionFilePairScrubReport`只声明`full_file_pair`，不会在尚未完成四表跨关系证明时冒充FullArtifact。
- `TreeLeafCursor`保留当前leaf和entry位置，跨leaf时验证tree offset/bytes、leaf ordinal、node完整性、完整键fence及
  data page offset/ordinal连续性，末leaf伪造next会在额外source I/O前失败。`RetentionRange`只通过schedule cutoff、
  三类relationship、exact或closed typed构造器产生tenant安全半开边界；`RetentionRangeCursor`交叉绑定tree/data
  generation与watermark，逐页解码、首页面内二分，并同时执行candidate、deadline、调用方I/O和Provider页/记录上限。
  Raw/LZ4的跨页跨leaf结果一致，页间exact gap可在零data page I/O下完成。
- locator scratch已完成固定128-byte header、64-byte block header、40-byte locator entry和128-byte footer格式，
  各结构独立CRC，footer绑定DataPlan及locator流BLAKE3。checked计划以最坏一页一块计算workspace容量上界；
  `LocatorScratchEmitter`在source消费前持有父内存block reservation，只做顺序写，支持多块/空流/single-use，
  并在data source两次观察不一致时失败。`LocatorScratchSource`固定读取header/footer后，每次cursor在首次block I/O前
  独立预留最大块加上一份跨块末键内存；逐块验证CRC、ordinal、data offset、完整键序、计数与全流BLAKE3，只有
  到footer才报告complete。并发cursor竞争同一父账户，drop后归零；scratch与内存locator source产生完全相同的
  tree plan和最终tree bytes。source级聚合receipt另记录固定头尾及全部临时cursor的read calls/bytes、block、locator、
  CRC bytes和完整cursor数，为后续物理HDD读放大证据提供稳定口径。
- `RetentionGenerationBuildPlan`在任何record source open前验证四表唯一身份和base等于delta，以checked arithmetic冻结
  8个final、最多1个scratch、全部final加最大scratch的workspace容量，以及data/tree/codec/scratch共享父账户的峰值内存。
  `RetentionBuildResources`拒绝codec session使用独立账本，防止拆分计费绕过硬上限。
- 单表workspace内核已按`plan_data`、scratch顺序写、workspace重开、`plan_tree`、规范`.data/.tree`顺序发射和scratch
  立即删除执行。冻结计划或精确父内存不足均在record source open前拒绝；Raw/LZ4多页多层产物会重新作为最终文件对执行
  full scrub。tree final写失败不会返回receipt，scratch仍被删除且父内存归零；已写final由上层staging owner统一回收。
  receipt绑定DataPlan、TreePlan、三个workspace摘要、实际字节和scratch聚合读量，只声明`EmittedStructural`，不把尚未执行的
  最终存储读回及四表关系证明冒充`FullArtifact`。
- generation协调器固定按schedule、chunk、evidence、claim顺序调用单表内核；tracker用8-bit规范名称集合和单个scratch
  identity强制八文件唯一、任一时刻最多一个scratch，并以实际final加当前scratch复核冻结workspace峰值。成功receipt要求
  8次final write和4次scratch write/open/remove，按固定表序绑定各表run-chain与workspace计数。LZ4四表混合数据在内存
  workspace生成八文件并逐对完成full-file-pair scrub；末表tree写失败返回零generation receipt、删除scratch并释放父内存。
- `RetentionExternalTableSource`以table、snapshot、精确key/value总量和单条最大值绑定强类型snapshot投影；独立profile pass
  与execution pass都重新规范编码，表错配、少发、多发或字节漂移失败关闭。它不从通用字符串field反推Artifact/Evidence版本。
- 单表external计划强制`DuplicatePolicy::Reject`，并把external-sort main reservation、codec session和仍共存的retention
  table构建峰值相加；少1字节会在execution source打开前拒绝。设备上界同时包含run scratch、data/tree final和locator scratch。
- 共通`SharedSortedOutput`为完成归并的final run提供独立、受deadline和device governor约束的可重开reader；最后一个lease/cursor
  drop才清理run workspace并释放内存/容量。retention external内核因此直接三次顺扫排序run，不再复制第二份规范spool。
  17条逆序输入以2条/run强制多run、多pass，在持久工作目录生成并完整scrub 17条Claim；重复键在任何final输出前拒绝，
  共享output的两个并发reader产生相同顺序且生命周期归零。
- external generation计划一次性复核四个source的固定表序、相同base snapshot、四份sort admission与八文件计划，冻结
  `全部generation staging + 最大external run scratch`设备上界和四个`sort main + session + table build`峰值中的最大值。
  执行严格串行schedule、chunk、evidence、claim，任一时刻最多一个sorter，且复用原八文件/单locator tracker。四表各7条
  逆序输入均强制多run，最终receipt证明8次final、4次locator scratch和28条记录，所有sort workspace及父内存归零。
- `AuthorityReadSnapshot`新增current Resource/Evidence/Claim对象安全visitor；`LocalAuthoritySnapshot`只在
  `requested == observed durable head`时以256行批次复用Storage类型扫描，每行前检查deadline并执行既有身份、schema、
  commit与区间解码校验。visitor可提前停止，不分配全表集合，也不暴露物理key/offset。
- `retention_projection`一次capture同一Storage snapshot与epoch-2 coverage head/digest，再派生四个共享lease的强类型
  source并按固定表序profile。真实LocalStorage集成测试在capture后提交新Artifact并清空Resource/Evidence/Claim的
  Engine内存镜像，旧source仍严格输出capture时的1条schedule、1条chunk、1条evidence和1条claim，证明不回退到
  HashMap且不会被新head污染。历史authority current-stream拒绝，sink稳定错误码原样传播。
- 投影测试覆盖legacy class-only Artifact不可调度、Rejected Claim多Evidence展开且全部标记不可过期；规范编码继续
  统一拒绝非法版本、deadline、字符串和重复目标key，不在适配器内去重或逐Chunk随机点查父Artifact。
- `ArtifactBuildWorkspace::open_final`提供Provider-neutral的final-staging回读；本地Store只允许重开已写final，先从
  Artifact load父账户预留128 KiB验证缓冲及positioned-I/O working set，再以device governor顺序计算完整BLAKE3。
  workspace与runtime指标分别记录final open/read calls、bytes和errors。定向测试验证两个final文件在发布前逐字节重开，
  内存少1字节时返回`ARTIFACT_MEMORY`、不暴露generation且staging/内存所有权归零。
- `generation/files.rs`统一八个规范名称并拒绝Manifest/range source未知、遗漏或metadata/length漂移；构建内核不再保留
  私有重复名称表。`RetentionScrubResources`强制hash与codec共享父内存账户，Manifest hash buffer在payload I/O前准入。
- 代际FullArtifact先完成Manifest body和八文件完整强摘要，再按固定表序完成四个全节点/全页/全record文件对scrub，最后
  以独立read sessions遍历全部schedule根并验证Artifact→Chunk/Evidence→Claim可达关系。游标在`next_record`时短借同一
  ResourceBudget，因此嵌套范围共享deadline、candidate和I/O总预算，不需要全库Map。报告分离Manifest、顺序scrub和关系
  seek读取量；合法链准确统计1个Artifact和2个删除依赖，Claim早于Evidence、record晚于base及伪造Manifest均失败关闭。
- `ArtifactWorkspaceProducer`新增与业务类型无关的冻结workspace计划、seed预检、完整校验收据和类型化Provider receipt；本地
  ArtifactStore复用同设备容量permit、Store-owned staging、Manifest sync、原子rename、父目录sync及不确定发布隔离。
  实际scratch同时存活字节/条目独立于累计写量计入收据，成功/错误/unwind都由同一owner清理。
- `RetentionGenerationWorkspaceProducer`把精确Manifest seed、authority head/source digest、四表external generation计划、共享
  build/scrub父内存和最终校验绑定为一个不可移植的发布证明。仓库所在持久文件系统上的集成测试完成LZ4四表
  profile→external build→八文件staging摘要/语义/关系校验→Manifest原子发布→range reopen→Manifest及八文件再次全量校验；
  4个source各执行profile和build两次scan，8次final open无错误，scratch、内存和容量所有权归零。
- `authority_cross_check_required`保持为true：current schedule八文件不能自证未调度Chunk父对象、旧Evidence或历史Artifact
  URI/digest真实性。类型化receipt已经绑定固定authority head/source digest；Engine仍必须在ready/CAS前完成真实性交叉证明。
- `RetentionDescriptor::canonical_digest`以固定tag及大端字段绑定Provider、格式、generation、完整capability集合和config digest，
  并有跨架构固定BLAKE3 golden vector。`PagedRetentionProvider::open`只接受与该摘要、Manifest及base-only watermark完全一致的
  VerifiedRange snapshot；四个data decoder session及保守root/open峰值在首个Artifact I/O前一次性准入，成功后收缩到Provider
  retained charge并由snapshot lease保持八文件存活。
- Provider内存计划以checked arithmetic覆盖相邻encoded extent、decoded wire、record/locator目录、完整字符串、tree相邻节点、
  due/dependency结果、验证root/level proof及排序空间；codec session与Manifest hash buffer由同一父账户的真实owner另行计费并纳入
  对外aggregate peak。持久发布集成测试证明open或已打开后的due operation总内存少1字节都在新增range source调用前拒绝，
  错误及drop后账户归零，成功期间只保留声明的root charge。
- immutable base Provider使用exclusive `(deadline, artifact_id)` continuation查询due schedule，过滤legal hold并执行公共合同校验；
  dependency固定遍历Chunk→Evidence→Claim，先在硬帽内收集、排序、拒绝重复并完成公共合同验证，再调用外部sink。2条依赖请求给
  1条上限时sink保持空；正常请求准确返回1个Chunk和1个Claim。`verify`再次执行Manifest/八文件/四表关系完整校验并映射公共报告。
- 共通受治理不可变AVL map新增`O(log N)` lower-bound cursor；0～257全部起点与标准有序map一致，cursor在当前root清空后仍
  只pin其旧路径/子树，最后一个owner释放后父账户归零。Retention delta据此把四表拆成独立持久root，snapshot只做常数次
  `Arc` clone，查询不持有阻塞apply的读锁。
- delta批次要求`expected_previous + 1 == commit_seq`且与当前watermark连续，空批次显式代表无Retention变化的durable commit。
  Put/Delete先规范round-trip、复核内嵌authority序号并拒绝批内重复key；最终entry预检后在四个影子root上执行路径复制，全部
  成功才一次发布。多表批次在第二张表内存失败、batch/entry上限、gap/regression/u64耗尽及未来版本均保持原root/watermark，
  apply/verify临时容器也在操作前按checked计划向同一父账户准入。
- 400个严格连续的确定性随机Put/tombstone/replacement序列与标准`BTreeMap`逐项等价；跨过程保留的7个旧snapshot均维持各自
  watermark和完整内容。delta full verify重新检查四表规范编码、严格次序、record/key绑定、entry总数以及candidate/deadline预算。
- `PagedRetentionOverlayProvider`只接受base/delta base_seq一致且共享父内存账户的组合，开放时重新完成base FullArtifact及固定
  delta snapshot校验。错误父账户在任何新range I/O前拒绝；对外watermark保留不可变base并由release/acquire原子值报告当前delta。
- 组合游标同时推进HDD range和delta lower-bound，以规范编码key执行base、Put及tombstone三路决策；两侧读取共用candidate、
  deadline和I/O预算，既不物化完整base/overlay，也不持有阻塞apply的store读锁。operation计划额外覆盖最多2个并存delta
  cursor、规范key和record所有权，并从与codec/root相同的父账户在I/O前准入。
- 仓库持久文件系统上的build→publish→VerifiedRange→base open→overlay open集成，把base schedule删除后新增legal hold及两个
  可到期Artifact，再跨commit移动其中一个deadline；limit=1加exclusive continuation精确返回`artifact-two`、`artifact-new`。
  同一固定snapshot删除base Chunk/Evidence，增加新Chunk、新Evidence及eligible/ineligible Claim，最终只返回`chunk-new`和
  `claim-new`。stale snapshot在range I/O前拒绝，dependency上限时sink为空，sink自身在第二项失败时只留下明确调用的两项；
  聚合operation内存少1字节由codec真实owner拒绝且payload I/O不增加，完整组合verify仍报告FullArtifact。
- Authority新增固定current-head的durable-record visitor：按连续commit key以1～256行point batch读取，同步核对物理key、type URL、
  schema、row commit及DurableRecord内部commit/format；历史view、越界范围、缺行或格式漂移失败关闭。authority source coverage现在也可
  在固定历史snapshot读取，使base publication digest能在首次delta apply前与真实持久coverage交叉验证。
- 单commit差分器从`seq-1`与`seq`两个固定authority view产生四表old/new规范集合。Artifact deadline迁移形成old Schedule Delete和
  new Schedule Put，无关Entity提交形成空批次，Claim从Verified迁移到Rejected形成同key的单Put并更新eligible；Resource类型变化、
  tombstone、Chunk父引用变化及多Evidence Claim都走同一`(table, encoded key)`排序/去重算法。
- delta新增规范lineage：base序号、每个空commit、排序后的table/key、Put/Delete标记及规范value进入BLAKE3链。不同mutation输入次序得到
  相同lineage，内容变化或省略空commit得到不同lineage；apply在四表shadow root和lineage均成功后才一起发布。
- Engine catch-up先验证base authority binding，再从base source digest重算至固定durable head；已apply prefix仍重新投影并与store lineage
  核对，未apply后缀逐commit原子发布，最终同时核对authority source chain、delta lineage、watermark和四表verify。仓库持久文件系统集成
  覆盖3个commit的key迁移/空批次/Claim更新，candidate预算在首commit后中断只留下watermark 4，重试收敛到6；从base重建得到相同lineage，
  错误base digest和父内存少1字节均在首个delta发布前拒绝。
- `cognivium-retention-catalog`作为独立crate维护Building/Ready/Active/Retired/Reclaimed/Failed状态；Ready强制生产能力、config digest、
  base/target/authority一致、FullArtifact和Manifest/publication摘要，Activation/Rollback要求`expected_active` CAS及验证至自身commit。
  Catalog没有无关commit的自动watermark推进API；非法artifact转换保持Building不变，错误CAS保持旧Active不变。
- Engine `State`新增独立Retention Catalog，统一Integration durable record承载Building、Ready、Failed、Activation、Rollback和Reclamation
  六类事件。一步Ready和Building→Ready均冻结descriptor/config/target；事件commit与activation/reclamation commit交叉验证。持久工作区测试在
  commit 4完成checkpoint后继续写入WAL tail，覆盖代际切换、回滚、回收和失败，再分别从原库及backup重开得到相同Active、watermark和状态。
  Active在普通commit 4之后仍保持delta watermark 3，证明没有复用通用Index Catalog的自动推进。
- Paged Provider配置现使用最大64 KiB的版本1规范信封。顶层及全部嵌套结构拒绝未知字段，解码后必须验证并逐字节重编码一致，
  因而空白、字段重排、尾随输入和未知版本不能形成第二种耐久身份。配置使用命名枚举和十进制整数，不依赖宿主字节序或结构布局；
  x86-64 golden BLAKE3为`ed62220e38a2e15ca9b677818b622a7759c6e7367a20f230a5c796ae14715e48`，仍须原生ARM64复跑。
- `plan_paged_retention_open`在artifact store调用前完成规范解码、provider/format/generation/capability/config digest绑定，并通过可扩展
  `PageCodecRuntime`计算完整open/operation内存计划。未注册codec和描述符漂移均在没有artifact句柄或payload I/O的阶段失败。

固定golden vector覆盖schedule key、record value和Raw完整page BLAKE3；包含前缀、内嵌NUL、同tenant
deadline次序以及header/payload/footer逐层损坏拒绝。这些字节仍需在原生ARM64复跑并互开后才能关闭
跨架构门禁。

## 已执行门禁

~~~text
cargo test --locked -p cognivium-persistent-map -p cognivium-retention-api -p cognivium-retention-paged
cargo test --locked -p cognivium-retention-catalog
cargo test --locked -p cogniviumdb engine::retention_projection::tests
cargo test --locked -p cogniviumdb engine::retention_catalog_tests
cargo clippy --locked -p cognivium-persistent-map -p cognivium-retention-api -p cognivium-retention-paged --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-targets
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
./scripts/check-formal-docs.sh
./scripts/check-architecture.sh
git diff --check
~~~

## 尚未完成

- 持久介质查询/scrub故障注入与真实backend receipt；
- `.tree`批量target分组与同child去重读取；
- Provider/backend/物理设备receipt到Engine运维面的贯通；
- Engine authority对未调度父对象、旧Evidence和历史版本/URI/digest真实性的交叉证明；
- Engine Retention runtime的artifact打开/CAS安装/逐提交同步、worker、API/SDK/C ABI、物理artifact backup/restore/E2E；
- 持久盘功能profile、独占物理HDD性能与原生ARM64认证。

本记录没有运行性能基准，不能据此声称HDD性能改善。实现复用了现有CRC SIMD自检与codec runtime，
没有增加或默认启用新的SIMD、Direct I/O或`io_uring`后端。

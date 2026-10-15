# CogniviumDB Production Preview 架构设计

存储组件点查采用 [ADR-0044](adr/0044-mvcc-point-selection-before-payload-reads.md)：通过数据库级完整工作集 admission 选择整行 cache 或先完成 MVCC 的 deferred point；超预算路径先读取所有候选头部，最后只物化 winner。[ADR-0045](adr/0045-logical-object-authority-and-history-migration.md) 将 Resource/Claim 逻辑版本、关闭边界、覆盖标记与 durable record 同批发布。Resource 点查/搜索和 Claim 当前/历史列表经对象安全的 repository/read-snapshot 端口，在 Engine read guard 内捕获固定 snapshot capability，释放 guard 后读权威存储；上层不感知文件、页、容器或 codec，本地 adapter 逐行核对物理 commit/type/schema 与 payload 身份，存储落后或损坏不得回退内存。历史增补复用流式 multi-Base writer、完整性验证、Manifest 原子切换与 lease 回收。

[ADR-0046](adr/0046-shared-memtable-snapshots-and-retained-memory.md) 将活跃 memtable 改为不可变共享 AVL：捕获快照只复制 root 引用，更新只构建平衡路径；有序 owned cursor 供 scan、freeze、checkpoint 和历史迁移逐行消费。lazy row 持有 payload 及其 RAII reservation，只有胜出行才物化。一个数据库的所有新旧 memtable、快照和行句柄共享 retained allocation 硬预算，不能通过 flush 或迁移重置额度。

[ADR-0047](adr/0047-pre-wal-admission-and-owned-prepared-publication.md) 在 WAL 前构造并实际预留完整 delta 候选。不可复制的 prepared 凭证绑定数据库实例、下一提交序号及 Manifest generation；publish 消费同一候选，不再分配 delta 节点。`common::ExclusiveGate` 的 owned permit 协调 pending 与维护，不跨 WAL 持有存储 mutex；读者仍见已发布视图。取消归还预算，竞争写入/维护返回可重试 busy，指标保持可读。

恢复仍全量重建 Engine 状态；Cypher、GraphRAG、其他对象域、索引构建/统计与写入验证尚未全部转为文件权威路径。初期迁移排序只保存键和借用引用，但仍随版本数增长。delta retained estimate、storage 生命周期目录、索引原始 artifact snapshot 以及 provider 解码后的索引常驻/操作峰值已有独立父级子池，但 Engine State、请求/WAL 编码、调用方最终页/列/响应、其他临时转换数组与组件目录、操作系统缓存仍未全部计入。继续收口这些 owner，是超内存生产部署的前置要求。

## 不变量

1. 客户端收到 strict 成功前，完整事务帧已经写入并同步到稳定介质。
2. WAL 中只有校验和正确且带提交标记的完整帧可见；尾部半帧被安全忽略，中部损坏使启动失败。
3. `commit_seq` 单调递增，所有主数据、outbox 和审计事件共享该序列。
4. 租户来自鉴权上下文，不来自请求体；跨租户对象永远不进入候选集。
5. verified current view 同时满足状态、系统快照和有效时间约束。
6. 返回的每个事实至少关联一个可定位 Evidence；向量相似度和文本命中都只负责候选召回。
7. 索引是 WAL 状态的派生物，可以丢弃并从头重建。
8. Resource、Memory、外部来源、执行回执、CDC cursor 与审计/outbox 共享同一 durable commit sequence。
9. tombstone、TTL 和 consumer cursor 都由权威状态复核，不依赖派生索引的即时回收。
10. 带 Artifact ID 的 Evidence 在提交前绑定同租户 Artifact 的确切版本与系统起点；后续 Artifact 生命周期不能重写该历史引用。

## 组件

[ADR-0133](adr/0133-version-bound-artifact-evidence-reference.md)把 Artifact-Evidence 关系隔离在 `engine/artifact_evidence.rs`。模块以单对象 authority point read解析当前 Artifact，验证tenant、kind、URI、digest后产生不可分割的`ArtifactEvidenceRef`；ingest把绑定同时写入Observation/Evidence，review promotion要求当前绑定与审核起点逐字相同。事务内部、文件投影和顺序恢复共享同一不变量，旧记录以`None`兼容；不建立全量反向map，也不把普通tombstone解释为物理擦除。

[ADR-0188](adr/0188-bounded-observation-quarantine-ttl.md)与[ADR-0189](adr/0189-bounded-atomic-observation-expiry-batch.md)把ExternalObservation隔离区生命周期拆为`observation_quarantine/policy|format|selector|batch|reaper|verify`。policy在摄取时固化绝对期限；format维护tenant/time有序schedule并双向重算键/载荷，底层Storage页负责CRC；selector固定磁盘authority head并受rows/bytes/deadline/父内存约束；batch以最多256项的canonical CAS operation先完成全批验证再修改state或storage projection；reaper在同一commit lock内过滤stale成员并让其余成员共享一个WAL/storage commit；verify双向核对schedule与当前Observation。Expired只移除隔离schedule，不物理擦除历史，也不影响已晋升Claim/Evidence。

HDD profile、资源账本与内核边界见 [ADR-0048](adr/0048-hdd-profile-and-checksum-codec-kernels.md)。共通 `checksum` 固定 IEEE 多项式，以 runtime capability 和自检选择现有加速依赖或 portable slicing-by-8；不向存储层泄漏 intrinsic，不改文件字节。[ADR-0066](adr/0066-versioned-page-codec-registry-and-work-accounting.md) 将页变换拆为独立、版本化且有界的 codec 注册表与复用 session，持久格式负责显式 ID 映射，部署时注入不能改变旧格式的接受集合。[ADR-0067](adr/0067-governed-page-codec-session-memory.md)以单一 `PageCodecRuntime` 组合不可变注册表和父级内存子池；Columnar writer/eager/lazy reader 与 recovery pack 共用其 session reservation，首次调用和增长前准入，pool 最后所有者释放时归还。[ADR-0068](adr/0068-parent-governed-columnar-read-cache.md)将 row-group/filter resident cache 与 transient full-group decode 派生到同一进程父池；validated per-group estimate 在 source read 前准入，decoded rows 与 token 由同一个不可拆分 owner 持有，LRU 驱逐、segment unregister 和 cache drop 后的 cursor pin 仍持续计费。[ADR-0069](adr/0069-parent-governed-source-and-lazy-extent-memory.md)用独立 `read_memory` 模块进一步治理文件 source buffer、lazy metadata 列、decoded extent 与 page output scratch；resident slice 零重复计费，owned bytes/decoded extent 与不可复制 reservation 同生命周期。[ADR-0070](adr/0070-governed-streaming-columnar-writer-memory.md)以独立 `encode_memory` buffered/scratch 域治理固定 slots、采用行、authority/filter/page 和摘要缓冲；decoded-byte/row 双边界切组，生产 writer 显式共享数据库 pool。v3 格式层移动列所有权、Raw 页不建中间集合，大 group 用 vectored emission，小 group 只允许最多 128 KiB 有界合并。`storage-columnar::payload_codec` 集中版本/长度/膨胀比与 encoded/decoded CRC 校验，供 eager/lazy 共用；Raw 以同一 CRC 验证两个声明，压缩页不合并校验。调用侧按批合并 codec/CRC 工作量普通计数，避免热路径原子竞争和逐页计时。`testkit::benchmark` 复用持久报告路径检查、环境清单、原始分位数及配对 bootstrap，避免不同基准悄悄改变统计口径。[ADR-0187](adr/0187-extensible-integer-block-codec.md)新增独立整数codec SPI、128-value FOR-BitPack/Raw64块、逐块双CRC、容器强摘要、选择性验证及typed v1/v2 adapter。首轮持久盘证明字节节省但portable CPU门禁失败，因此默认保持FixedWidth，Hardware策略失败关闭；边界见[整数块编码验证](INTEGER_CODEC_VERIFICATION.md)。

[ADR-0059](adr/0059-process-resource-governor-and-device-io-admission.md)规定全进程父子 retained-memory 账本和按物理设备共享的 I/O 准入：commit/recovery、交互读取、必要维护和 bulk 采用有界加权轮转，同类 workload 公平；operation、bytes、队列和 deadline 均为硬边界。该层只负责准入与计量，不改变持久格式，也不把软件 source 字节冒充设备 I/O；只有实际持有 RAII reservation 的组件才算接入全局内存治理。

[ADR-0164](adr/0164-deadline-indexed-device-io-scheduler.md)把同class公平细化为两级算法：class仍按非零权重轮转，只在选中class内比较各workload FIFO head；最早deadline加slack形成eligible窗口，窗口内按稳定workload ID轮转。调度状态位于`resource-governor::io::scheduler`，用每class的有序workload表和有序ticket set把正常选择限制为`O(W)`，timeout/cancel精确删索引且总索引项受queue cap约束。Engine、Storage、WAL和索引只传通用`IoContext`/deadline，不依赖调度结构。

[ADR-0124](adr/0124-positioned-io-kernel-and-backend-evidence.md)把 Storage 与 Index artifact 的完整 positioned-read 状态机收口到 `common::positioned_io`：内核只接受已打开文件、checked offset 和借用缓冲，统一处理短进展、`Interrupted`、零进展与 EOF，并在成功和失败时返回 backend call/bytes/retry 收据。领域 adapter 继续拥有路径校验、device governor 分块和稳定错误映射。指标明确分离 source 逻辑调用、backend 尝试、governor request 与 leaf block I/O；当前只启用 buffered positioned read，批量 `io_uring`、Direct I/O 或其他后端必须先通过独占物理 HDD、尾延迟、资源守恒及原生 x86-64/ARM64 门禁。

[ADR-0125](adr/0125-artifact-range-io-process-ledger.md)在 `index-artifact-local::range_metrics` 增加 Store 级共享总账本。所有本地 `GovernedArtifactSource` 在每次 logical call 与共通内核回执处直接累计，source/generation/Provider handle 释放或 fallback 不丢失进程期证据；Engine 只读取嵌套快照，不遍历或 downcast 可扩展 Provider。边界/准入错误与已进入 backend 的失败分离，buffered eager、metadata、publish 和远端自定义 source 明确不混入本地 range data 指标。

[ADR-0127](adr/0127-reusable-leaf-block-device-evidence.md)在 test-only `testkit::benchmark::block_device` 隔离 mount `MAJ:MIN`、partition-parent、sysfs slave 递归、leaf 属性、block stat checked delta 和通用物理 HDD 拒绝条件。它被外排序与 range 持久工具复用，但不进入 production crate/热路径；logical/backend/governor/process/leaf 五层证据保持独立，缺失 sysfs、计数回退、Virtual model 或非独占宿主均不能降级为物理认证。

[ADR-0128](adr/0128-paged-vector-candidate-page-routing.md)规定分页向量format 1.1以独立`vector.page-route.bin`保存tenant-local、完整ResourceID fence B+tree，并用显式`VectorRerank`区分小候选精确重排与全tenant精确KNN。候选先排序去重，route node按query复用，数据页按offset归组并只读一次；route/data完整性、codec、内存、I/O和external build均有冻结上界。CRC复用跨架构自检adapter，公开exact score仍以canonical scalar为authority；SIMD和异步/Direct I/O继续受物理HDD与原生x86-64/ARM64硬门禁约束。

[ADR-0131](adr/0131-provider-index-deep-scrub.md)把索引管理校验定义为provider-neutral的`Structural`/`FullArtifact`合同。Engine在commit/WAL同步边界固定六个活动handle，以统一deadline和逻辑I/O预算按IndexID顺序scrub，再执行Storage与恢复流校验；普通open/readiness不承担全盘成本。分页向量的实现位于独立`format/page_route_scrub.rs`与`scrub.rs`：directory按物理叶顺序借用枚举，route以postorder proof栈证明无孤儿且完整可达，route与data分别前向扫描并用包含完整fence/offset/CRC的流式摘要绑定，三种codec均重新解码验证。[ADR-0132](adr/0132-paged-fulltext-deep-scrub.md)进一步让分页全文以branch区、leaf区、data区单向扫描，常量内存可交换摘要绑定digest序目录与term/document物理序数据，并对倒排记录和文档term map建立第二份语义证明。两种分页provider都只有在Manifest强摘要与全部页语义解码成功后才报告`FullArtifact`；其他provider返回的`Structural`会在JSON中保留，不能冒充全制品覆盖。

[ADR-0135](adr/0135-paged-retention-generation-format.md)至[ADR-0141](adr/0141-authoritative-retention-external-sort.md)把Artifact保留派生索引隔离为`retention-paged`格式、查询和构建模块。data/tree与locator scratch均为顺序、版本化、CRC及BLAKE3绑定的可重开流；generation计划在source I/O前冻结四表八文件、单scratch容量和同一父账户的阶段/codec峰值。权威外排不复用会丢失历史Evidence绑定的通用delta，而按表接受强类型、精确shape的snapshot source；共通external sort强制重复键拒绝并提供共享只读lease，使data计划、locator和data发射能从独立文件句柄多遍顺扫同一final run，最后cursor释放时统一回收workspace。逐表计划把仍存活的sort main/session reservation与格式构建峰值相加，避免拆账。generation协调器以固定表序及零动态名称tracker复核实际workspace峰值；该层成功只表示`EmittedStructural`，Store最终读回、四表关系证明和Provider发布完成前不能提升为`FullArtifact`。

[ADR-0480](adr/0480-plan-bound-recomputable-sort-runs.md)把中间run耐久性收敛为External Sort计划SPI，而不是在Retention里复制排序实现。`Durable`是所有消费者的默认；`Recomputable`只允许固定authority、可重扫且重启时全量重建的Retention物理adapter显式选择。执行层仅在完整flush后跳过run文件同步，仍重开并完成CRC/BLAKE3/shape验证；owner/root同步和最终Store发布链不变。计划摘要、运行收据及Retention run-chain摘要同时绑定非默认策略和精确skip数，projection migration明确拒绝该模式。策略定义、telemetry、workspace执行、Retention能力证明与Engine配置/CLI分别位于独立模块，未向`engine.rs`堆叠实现。

[ADR-0481](adr/0481-recomputable-run-paired-acceptance.md)再把一次物理构建观察定义为provider-neutral固定宽合同：Provider可返回`None`，Paged只在四表计划/收据复核后checked聚合，Engine仅在进程内build progress透传，durable receipt、Catalog、Manifest、HTTP/OpenAPI/SDK与format均不承载该执行指标。真实测量位于既有`paired_perf`的独立子模块，并复用fixture/copy/query验证；Linux PSI与leaf block stat位于testkit，严格离线裁决位于独立工具。旧0478发布策略矩阵和`engine.rs`均未扩张。
冻结production程序的180 actor formal已完整证明外排路径每次精确跳过68个run sync且最终身份/语义不变；共享Virtual Disk的PSI和两个无run控制组门槛失败，因此该结果没有改变默认Durable或发布资格。

[ADR-0142](adr/0142-durable-authority-retention-projection.md)把上述source连接到磁盘权威而不穿透Provider布局。Engine authority port以对象安全visitor复用Storage的256行类型批扫描，只允许current durable head，并在每行前检查deadline及校验对象身份/版本。一次capture的`Arc` capability同时拥有epoch-2 coverage head/digest和四表profile/execution source；schedule/chunk各顺扫Resource域，evidence/claim分别顺扫对应域，任何阶段都不依赖Engine State HashMap或全表集合。legacy class-only Artifact不可调度，未绑定旧Evidence忽略，Claim按全部Evidence关系展开且仅Verified/Contested标记可过期。父Artifact存在性、最终八文件读回及跨表关系证明仍属于后续`FullArtifact`阶段。

[ADR-0143](adr/0143-retention-final-readback-and-generation-scrub.md)至[ADR-0151](adr/0151-active-retention-runtime-open-and-config-wire.md)闭合Retention从发布到进程运行态的边界：Store-owned workspace只在八文件强摘要回读、跨表关系证明和Manifest原子发布后产生类型化收据；不可变base、持久AVL delta与双路overlay保持统一Provider语义。Active runtime以`config/open/state`模块执行规范配置、codec/内存预准入、精确Manifest打开、单次顺序FullArtifact scrub、authority/source-lineage连续追平与Catalog/head二次复核。`projection_sync`集中协调六类耐久写入口；Engine状态锁释放后才执行Retention同步，普通提交必须恰为next-seq，激活/回滚完整重开，任何WAL后失败都fence运行态并关闭写就绪。CRC、Raw/LZ4/Zstandard、合并extent与positioned I/O继续复用共通可扩展内核；新的SIMD、`io_uring`和Direct I/O仍由真实物理HDD及原生x86-64/ARM64门禁裁决。

[ADR-0080](adr/0080-parent-governed-index-artifact-load-memory.md)在 `index-artifact-local::memory` 中隔离 Manifest 瞬时 charge、完整 snapshot charge 和父子 reservation。`ArtifactSnapshot` 的私有 opaque owner 随 clone 共享，避免返回或跨 provider 交接时提前释放；Manifest 按实际编码长度先准入，完整 snapshot 在首个 payload byte 前一次准入，accounted read primitive 必须借用 reservation capability。该边界只拥有强校验后的原始 artifact bytes，不拥有 provider 解码的 postings/vector/graph 常驻分配。

[ADR-0081](adr/0081-parent-governed-provider-index-memory.md)以独立 `index-runtime` 承接 provider 解码、构建与增量变更的峰值/常驻合同，并从同一进程父池派生子池。`GovernedMutableIndex` 把不可拆分 reservation 与 handle 共享生命周期，Engine 的启动 fallback、持久 generation open、在线 build/reopen、activate/rollback、catch-up 和提交后 apply 都经过同一 runtime。五类内置 provider 缓存经校验的常驻 charge，热路径为 `O(1)`；图制品新写格式用受 decoder 约束的 fixed-size shape header 在分配前验证容量，保留旧格式完整读兼容。

[ADR-0083](adr/0083-governed-external-index-build.md)将超内存持久构建拆为 Provider-neutral source/plan/workspace/receipt SPI、Store-owned同设备staging和算法私有run/merge/final流水线。`engine/indexes/external_source.rs`在同一State读锁下先逐条计算精确shape，再以独立cursor逐条投影，不保留全量delta；`indexes.rs`只负责模式选择以及“发布→VerifiedRange打开/校验→head catch-up→Ready Catalog提交”的事务编排。分页向量的run、layout、branch和三文件producer继续位于独立build子模块，Engine不依赖其临时格式。Store在staging前经设备governor完成一次可用空间观测，并在相同device identity共享的RAII账本中保守持有scratch、final、Manifest和紧急余量。ADR-0104～0108又把WAL/Outbox、备份目标、Storage维护/导入输出、buffered/streaming/External索引generation及恢复包顺序增长接入同一device账本；已物化字节由`f_bavail`计入，新增长在namespace或write前预留。恢复包容量算法独立于格式writer，以operation期namespace guard和短期allocation-growth permit避免默认1 TiB上限虚假拒绝及整包双重计费。[ADR-0109](adr/0109-governed-streaming-recovery-pack-namespace.md)再把恢复包目录存在性、创建、同步、inventory、verified open和reconcile接入相同device调度，以O(1) fold和64-entry量子消除publisher的线性树状态；reconcile采用完整只读验证后再分量子删除的两遍协议，第一遍拒绝时namespace保持不变。[ADR-0110](adr/0110-governed-streaming-wal-namespace.md)把同一结构应用到 WAL namespace：open、rotation、retention 与 verify 共享常数状态 inventory 和身份绑定 open，reconcile 对已验证且严格有序的 Manifest 做二分 membership，并在两遍协议中分别跟踪孤儿 segment 与 Manifest temporary 债务。

[ADR-0084](adr/0084-coalesced-deferred-group-metadata.md)在 Columnar 格式模块内实现 v3 minor-1 的 CRC 绑定 metadata-prefix。deferred reader以固定header引导一次受父预算约束的连续tail read，旧minor-0仍走兼容解析；LocalStorage/Engine只汇总使用量，不解析格式。该边界不改变payload page、codec registry、Manifest proof或positioned I/O backend，后续异步/Direct I/O仍需独立设备证据。

[ADR-0071](adr/0071-governed-storage-publication-durability.md)要求 `storage-local` 的不可变 segment staging、Manifest 发布和启动恢复 seal 使用调用方拥有的同设备 governor。`publisher::io` 只封装 namespace/durability 系统调用，内容仍复用共通分块 stream adapter，publication fence 仍单独拥有旧/新 generation 的可见性状态机。history 与 range checkpoint 安装 maintenance context，启动 seal 使用 commit-recovery。

[ADR-0072](adr/0072-governed-bounded-storage-metadata-lifecycle.md)以独立 `metadata_io` 收口 storage root、Manifest/source 校验、目录创建/枚举、capacity、generation 和 orphan/quarantine/reclaim 的 filesystem metadata。调用者拥有 governor 与 workload；directory open 单独准入，随后每 64 entries 重新调度并在总 entry limit 前 fail closed。generation 单遍扫描所有可能冲突前缀，避免 gap 导致的重复全目录访问。purge 用部分成功报告保存已经发生的删除计数，错误与 directory sync 仍保留；该层不解析业务状态，也不改变 publication fence、文件格式、CRC/codec 或 I/O backend。

[ADR-0073](adr/0073-parent-governed-streaming-directory-memory.md)在同一 scanner 上分离流式 fold 与受治理 collection：capacity、metrics、generation 只持有一个 64-entry 量子；启动恢复和 purge 的完整 preflight/排序才保留不可复制 charged collection。条目只保存 name/type，metadata child 与 memtable、columnar 共用进程父预算；配置按 100,000-entry/255-byte-name 最坏集合加一个量子预检，拒绝为可重试资源压力。visitor 在 I/O permit 释放后运行，允许单 operation 设备额度下安全执行逐项 metadata。

[ADR-0074](adr/0074-operation-scoped-storage-capacity-inventory.md)在 maintenance mutex 内建立短寿命 `OutputInventory`：一次 root+quarantine 流式 fold 同时得到受管 bytes/entries 和最大占用 generation，Base/Run 在 staged create 前按最坏文件+link+Manifest 峰值准入，编码后以实际 bytes 在 hard-link 前推进。freeze、每次 compaction、global/history/range checkpoint 各持有一份清单；错误或 crash 后丢弃，下一操作从 namespace 重建。它不是持久格式或第二权威，通用 `metadata_io` 仍不解析业务文件名。

[ADR-0076](adr/0076-manifest-bound-deferred-segment-open.md)在 `storage-columnar::format_v3::deferred` 隔离 Manifest-bound parser：它验证路由所需的完整 authority metadata、页目录与过滤分区，把 payload body 留给现有 checked page reader。无绑定通用 open、v2、staging/publication 仍完整验证；`SegmentIntegrityState` 防止把既有 Manifest identity 冒充当前介质重算。`storage-local` 是唯一默认选择 deferred 的边界，并提供固定不可变 FileReadView 的只读全文件 scrub；Engine 管理 verify 先 scrub Base/Run，再验证恢复流。组内读取按物理偏移单调前进，但当前 flat directory 仍为 `O(groups)`，根→叶按需目录需要新格式。

## 有界批量点查

[ADR-0075](adr/0075-bounded-page-coalesced-point-batch.md)把批量点查分为三个可复用边界：`SnapshotReader` 定义兼容 fallback、调用 deadline 和稳定结果顺序；`FileReadView` 负责 Delta→Run→Base 的 MVCC 路由、覆盖水位和 tombstone 阻断；`SegmentReader` 负责 group 内有序 ID 查找、单遍权威 metadata 解码及共享 payload reader 的页物化。provider 可只实现单点接口，local provider 才启用优化路径，因而不把文件布局泄漏到通用 API。

planner 只排序 borrowed ordinal 并以完整 `ResourceId` 去重，最终按输入顺序展开重复结果。`max_point_batch_rows` 约束 ordinal、route、winner、reader bucket 和 output slots；`max_point_batch_materialized_bytes` 对唯一中间 rows、重复展开后的最终 owned rows 与固定 slots 做 checked、保守峰值准入。页物化只合并相同或实际相邻的请求页，并受 `max_read_extent_bytes` 限制；不得跨未请求 gap 投机读取。deadline 在 source、group、range 和 extent 边界复核，任何拒绝或损坏使整个调用失败，不返回部分结果。现有 `get_row` 不经 batch planner，避免单 ID 固定开销。

完整 workspace 边界、依赖方向和扩展约束以 [DESIGN.md](DESIGN.md) 为准；索引能力协商、生命周期和水位协议以 [INDEX_SPI.md](INDEX_SPI.md) 为准。

- `model`：稳定 API 数据模型、ID、状态机、双时态和值类型。
- `wal`：带 magic/version/length/CRC/commit-marker 的分段日志、hash chain、Manifest、严格同步和恢复扫描。
- `page-codec`：不依赖 Engine/WAL/文件系统的页压缩 SPI，提供稳定 `(id,version)`、内置与扩展身份隔离、有界不可变注册表、预调用输出上界、可复用 encoder/decoder session、声明/实测 retained 上界及共享 RAII reservation；算法策略不与文件格式、启用策略或 I/O 后端耦合。
- `storage-columnar`：无 Engine/WAL/文件系统依赖的不可变列式 row-group foundation，提供v2只读兼容与v3可扩展列目录、object-safe 列 codec registry、注入式版本化页 codec、字典/delta/RLE/bitmap/offset/paged-bytes codec、页级双CRC、raw/adaptive压缩、codec/CRC工作量账本、合并extent读取、内容寻址数据库级cache，以及共享父预算下的 resident/transient row、非resident source、lazy metadata/extent/page scratch 准入、MVCC安全延迟物化、有序目录lower-bound、Manifest-bound metadata open、显式完整校验和稳定point。
- `common::memory`：checked 原子共享预算、used/peak/limit 与最后所有者释放的 reservation；计量 allocation estimate，不冒充 RSS。
- `common::closed_ranges`：借用端点的有界闭区间峰值扫描，返回计数和见证；同端点先 start 后 end，适用于保守来源预算，不混用半开有效时间区间算法。
- `persistent-map`：无存储/Engine 依赖的泛型不可变 AVL，O(1) root clone、O(log N) floor/更新、按路径共享、失败原子安装和 owned ordered cursor；不要求 key/value 实现 Clone。
- `semantic`：不依赖Engine、HTTP、WAL或文件系统的安全语义kernel；Context编译、expanded canonical truth、Shape/Ontology/Projection与导出算法共享稳定proof。ADR-0277将compaction和N-Quads隔离在独立`export`模块：只用调用方传入的固定Context、deadline和输出上限，compact后重新展开逐字节核对canonical dataset；named-node quad去重排序并严格转义，anonymous/null等不可无损值失败关闭。Engine仅在短锁区复制历史document与其固定Context，转换在锁外完成。
- `index-ordered`：不依赖Engine、查询语法和存储provider的追加式逻辑身份目录；算法由稳定`id@version`、对象安全`OrderedIdentityProvider`及最多64项的不可替换注册表隔离，Engine只传fallible身份流、head和共享父内存预算。内置Provider以`(domain, tenant, logical_id)`全序、连续commit水位、私有路径复制和原子root切换提供O(1)固定快照及O(log N) exclusive lower-bound；运行时可注入其他实现而不修改分页状态机。Engine在创建数据目录前解析所选Provider，并在rebuild、empty和每次apply后复核目录自报的算法身份与水位。流式查询仍逐ID通过固定authority snapshot复核时态、删除、状态、谓词和投影，目录不拥有可见性真相。它是advisory index：可重试内存拒绝或水位缺口不降低数据库readiness、不阻断其他索引同步；失败不跨缺口推进，新streaming请求拒绝或在`auto`模式于任何候选读取前回退，已签发会话继续拥有故障前不可变root。启动时只有不可恢复的身份/算法合同错误阻止开库，可重试重建失败使用同一Provider安装受同一父池治理的空目录并等待预算足够后的重启重建。
- `storage-delta`：无 Engine/WAL 依赖的共享 MVCC memtable、logical 与 retained 双重 admission、独立自校验 immutable run、惰性 source cursor、稳定 k-way merge、单 row-group incremental encoder 和无版本回收的流式分层 compaction foundation。
- `storage-local`：组合列式 multi-Base、持久 run 与 bounded memtable；Manifest v4 用有序 ResourceID 范围和连续 commit coverage 原子绑定活动文件，兼容 v1/v2/v3，提供自动 freeze、流式压实、任意 target multi-Base checkpoint、范围二分 point routing、选择性 point decode、Manifest-bound v3 payload 延迟打开、活动文件只读 scrub、单数据库双维度 hard-budget cache、流式批量 scan、pinned snapshot、backup maintenance lease、启动 orphan 协调、两阶段有界回收、操作级单遍 capacity/generation inventory、bytes/entry admission 和维护快照；只在 WAL durable receipt 之后发布。
- `replication-api`：不依赖Engine、WAL布局或传输实现的复制身份、seed、term、连续commit与摘要链状态机，以及package source/sink SPI；来源状态与接收状态分别表达exported和installed权威，不能由调用方临时参数替代。
- `replication-local`：受设备I/O、容量和父内存治理的版本化Raw/LZ4/Zstandard package codec、单页缓冲自适应导出器、不可替换本地spool、耐久source/receiver控制存储及停服generation store；压缩探测、session pool与decoded CRC复用共通runtime，encoded BLAKE3和decoded CRC/record coverage分层验证，高熵页逐页回退Raw。generation以完整文件清单和receiver状态共同寻址，经顺序强校验、逐层sync与no-replace安装后，只由原子`REPLICA-CURRENT`切换可见。ADR-0225将有界Manifest认证链、metadata namespace删除证明与完整payload scrub分开：中间祖先和回收不重复扫描payload，最终活动候选仍完整验证；V2可显式选择Flat或版本化Merkle sidecar。ADR-0234使Merkle writer通过独立external plan与无seek workspace单次顺扫payload、逐层顺序归约，父内存不再随节点总量增长，容量同时覆盖最终sidecar和最大逐层scratch取整峰值。ADR-0235的`TreeDifferenceReport`从root向下只展开摘要不同的子树，规范合并升序叶范围，并绑定两端root/sidecar、shape、比较量和报告摘要；resident/paged共用节点预算、范围预算与动态deadline，避免稀疏变化仍逐叶扫描。独立`generation_repair`纯规划模块再以相邻父链和receiver身份为边界，对两个规范Manifest做线性merge，输出完整的复用、整文件替换、Merkle范围补丁及basis删除清单；补丁携带完整差异报告并重新核对两端树身份，逻辑传输、sidecar、网络、basis复制和输出均受冻结上限约束。`generation_store::repair_admission`把逻辑plan转换为绑定目标文件系统与设备请求边界的物理plan，逐文件allocation取整，覆盖两个ledger槽、控制文件、发布余量、逐尝试设备读写/metadata、分页树内存和deadline；admission capability在任何workspace I/O前同时持有调用方父内存与共享设备容量permit。`generation_store::repair_workspace`把能力转换成以execution digest命名的耐久私有任务并负责固定合同、规范文档及能力所有权；独立`repair_ledger`拥有v1 wire、coverage初值、显式successor、双槽发布和恢复选择，workspace不能直接修改其内部状态。provider-neutral `repair_source`用版本化请求摘要绑定source/file/member/range身份，只向执行器暴露通过回显身份和上限预检的owned流，不依赖HTTP或异步runtime。`repair_file`以受治理固定buffer负责Flat复制/替换、精确EOF/BLAKE3、源与目标身份冻结、sync及全量回读；`repair_executor`只负责编排规范next-file、完整namespace证明和prefix checkpoint。逻辑plan、source Manifest和sequence 1 ledger逐文件同步后才发布目录，第二槽以相邻sequence提交`Prepared`；重开保留任务，重新证明已完成Flat prefix并只重做未checkpoint文件，普通staging恢复只删除完整验证过的初始化残留。Merkle恢复以ledger为完成下界，只允许当前canonical下一range处于写前状态；它证明已完成range和更后续basis范围，再完整覆盖、同步并证明该下一range，36个独立进程退出case覆盖三个range及file checkpoint。repair执行同时覆盖真实HTTP稀疏range、最终完整读回、真实Engine语义验证和journal/CURRENT发布；`GenerationRepairSource`把Manifest发现与extent统一为传输无关SPI，独立编排模块以全局deadline串联规划、确定性workspace恢复和发布，管理CLI复用同一入口。它始终构建并发布新的不可变generation，不授权原地修改当前代，也不把文件prefix冒充已发布代际。渐进scrub以独立`integrity-tree`叶证明、`generation_store::scrub`原子游标和Engine活动代协调器三层实现；ADR-0233令首次完整认证后的sidecar使用固定槽分页缓存，同一文件跨批只驻留有界节点页和payload句柄，动态deadline贯穿每次cache miss，refresh前后由共享数据库lease阻止误回收。daemon默认关闭并使用独立父内存child、维护I/O类别、成功周期和失败退避。未知算法、资源不足、cursor/sidecar/payload损坏均失败关闭，物理HDD与双原生门禁通过前默认仍为V1且scrub不自动开启。package先发布、source state后推进，崩溃后以不可变spool逐包对账，不把两个文件覆盖冒充原子事务。
ADR-0265把repair终态处理收口到独立`repair_publish_audit`模块：根目录固定最新audit经create-new、sync、原子replace、根sync和读回后，终态journal才可改名到严格私有GC命名空间并按最多三个普通文件有界删除。启动对旧终态journal只构建一次CURRENT认证祖先集合，最多迁移256项；journal已回收时，公开恢复API从audit绑定的generation重新完成内容及语义证明。该检查点是常量空间本地幂等窗口，不替代外部不可变审计历史。
ADR-0266新增独立`engine::replication::repair_certification`组合层：它用verification reader持有共享root租约，以generation、receiver和semantic profile形成确定性证明身份，从operation父池全额预付语义内存并复用真实Engine verifier；CLI不接受任意candidate路径。Linux进程门禁的trace发现、上限和写系统调用分类位于仅测试依赖的`testkit::syscall_audit`，不进入生产默认依赖图。
ADR-0267在同一组合层为CURRENT选择、Manifest及generation完整性验证增加独立只读operation observer；它与Engine语义observer分别封印后，在公开资源子回执中保存阶段身份、checked读/metadata汇总及operation父内存limit/peak。当时设备identity resolver仍先于governor取得，后续由ADR-0270补齐。
ADR-0268把完整repair的终态协议和资源封印分别拆入`repair_receipt`、`repair_resource`模块。外层读写observer贯穿本地CURRENT/basis、规划、workspace、journal/audit及发布；transport-neutral来源包装器以固定计数器记录成功Manifest/extent调用和extent header/body。幂等路径先持零写共享reader，仅在Manifest不同后切换独占store并重新核对basis，避免为“已经当前”写锁状态或重复执行内容认证。语义证明仍保留独立只读收据，最终回执以false显式声明完整transport wire尚未计量。
ADR-0269把来源证据细化为版本化`Logical`/`HttpApplication` transfer receipt：Manifest和extent都携带请求body、响应header/body分项，HTTP配置以排除Bearer的稳定摘要绑定origin、timeout与上限。编排层以固定大小checked账本拒绝layer或配置漂移，并在终态报告`http_application_complete`；HTTP栈未暴露的自动请求header、DNS、TLS/TCP、重传及socket buffer仍由`transport_wire_complete=false`明确排除。
ADR-0270把设备身份解析拆入`device_io::resolution`模块，并引入两段式capability。首次解析在设备域未知时由独立bootstrap账本执行，每次metadata调用前检查绝对deadline和累计上限；解析成功后，计数原子初始化operation observer并以`bootstrap_metadata_operations`和后续governed metadata分层。Engine语义子操作建立自己的bootstrap收据，候选数据库子目录的再次解析必须先取得该observer的metadata permit。终态资源回执版本3绑定resolver格式、complete状态及operation总量，不把bootstrap调用伪装成设备队列或物理HDD I/O。
ADR-0271把repair transfer receipt升级为v2：HTTP客户端先显式构造Request，以checked保守编码规则计量实际HeaderMap并在任何连接前执行64 KiB硬上限；Manifest和extent分别封印请求header/body与响应header/body，来源配置摘要绑定请求头上限但排除Bearer。终态资源回执升级为版本4，按调用种类checked累计请求头，旧v1收据仅作为零请求头兼容输入且不能形成新版应用层完整证明。Host或代理自动字段、HPACK/framing、DNS、TLS/TCP、重传和socket buffer仍不在该应用层证据内，因此`transport_wire_complete`继续为false。

- `engine::replication::install`：停服受管副本适配层；seed在根创建前验证输入备份，私有恢复后发布初始generation，服务入口持有根lease并以existing-only/no-write数据库锁打开CURRENT。安装器以独立`plan/advance/wal_apply/verify/generation`模块冻结package链和跨架构摘要，容量准入后顺序clone，使用canonical比较与离线deferred-sync WAL路径追加，在正常恢复及逻辑校验后从provider权威物理视图只冻结身份、长度和已有摘要；共通generation运行时对V1顺序强哈希一次，对V2调用单遍Flat/Merkle builder，并统一供seed、advance、serve、online refresh和promotion使用。该层不扫描目录吸收未知文件，也不复刻本地层的路径、CRC或发布协议。
- `engine::replication::transfer` / `api::replication`：来源侧只读分发适配层；独立`replication.read` capability在path/query解析和package I/O前授权，精确next manifest及单个encoded page以固定上界buffer输出。内存reservation与并发permit由`Bytes`最后一个owner持有，慢客户端、取消和body clone均不能提前归还额度；来源operation序列化选择/读取与确认回收，HTTP成功不隐式确认副本。
- `replication-http`：独立于通用JSON SDK的复制传输客户端；固定origin、默认HTTPS、显式loopback测试例外、禁用redirect，并以有界流逐项验证protocol/content-type/content-length/cache、强ETag、package digest、source term和page descriptor。重复身份头、短/长body及任何manifest/header漂移均失败关闭；错误分类不记录Bearer或page正文。耐久staging与恢复属于本地镜像层，不放入网络crate。
- `storage-local::read_view`：ADR-0049 的不可变 `FileReadView` 是 Manifest 与 reader 的唯一绑定，持久切换前校验区间和实际文件身份；快照 O(1) 共享文件集合。专用点查按 delta→逆序 Run→单 Base 短路，Segment 内逆序候选组；通用归并器继续检查重叠 source 和重复 MVCC key，不继承未经证明的时序假设。
- `storage-local::source_policy`：ADR-0051 的独立纯规划层，用完整 Run 范围限制每键持久来源数（默认 soft=4/hard=8）；检查输出 hull，不在查询热路径重算重叠。候选窗口受数量、字节和行数约束，评分以剩余 soft 债务与少读写优先；执行层复用 `storage-delta` 的流式归并，跨层 coalesce 不晋升且保留全部版本及连续 coverage。冻结前预检与实际 reader 发布/重开双重强制 hard，不将来源峰值冒充局部 checkpoint 或 WAL 截断证明。
- `resource-api`：Resource/Entity/Artifact/Chunk、Agent Memory、ExternalProvenanceRef 和 ExecutionReceipt 的稳定契约与有界校验。
- `scalar`：提供 string/number 显式类型域和精确十进制全序，供 SPI、统计、provider 与权威 evaluator 共同复用。
- `interval`：无数据库依赖的 safe augmented AVL，按 `(start, value)` 排序并缓存 subtree maximum end，提供半开区间点刺访问、visitor 中止和结构校验。
- `ordered-statistics`：无数据库依赖的可验证带权 AVL；提供原子 batch、prefix/range aggregate 和稳定逻辑序列化，供时间及后续有序统计复用。
- `graph-topology`：无 Engine/Index SPI 依赖的泛型稠密 ordinal、CSR/CSC 构建、双向 slice 与结构校验 foundation。
- `graph-analytics-api`：不依赖Engine/文件系统的稳定图分析SPI，定义可验证稠密图、版本化算法请求、执行元数据、分页结果和可替换kernel注册表。
- `graph-analytics-native`：按PageRank/PPR、WCC、Louvain/Leiden、centrality、similarity拆分的确定性安全Rust内核；deadline、候选预算、数值有限性和portable跨架构语义在此收口。
- `index-scalar`：通过 IndexProvider SPI 提供 exact/string-range/numeric-range/prefix/temporal 候选召回；prefix 适配器在 tenant/field typed ordered posting 上做 Unicode lexical range seek，temporal 适配器维护按租户隔离的增广区间树，两者共用稳定 ID/budget/deadline collector，不拥有权限或可见性真相。
- `index-graph`：通过 IndexProvider SPI 提供 Claim incidence 的持久 CSR/CSC generation、双向 base+delta 展开、半开有效时间/关系类型过滤、资源预算和 artifact 交叉校验。
- `index-graph-analytics`：将固定Claim authority snapshot按tenant投影为分析图，预计算命名job并发布Node-domain派生generation；制品采用有界Raw/LZ4/Zstandard页、encoded/decoded CRC、文件强摘要，变更只标记stale并进入统一重建队列。
- `index-graph-analytics` v2：`external`只负责受治理runs/join/磁盘算法/final readback，`format_v2`只负责版本化二进制页与目录，`range`只负责小根打开、tenant/job分页和I/O收据；三者不得反向依赖Engine。
- `index-catalog`：独立验证 generation 的 building/ready/active/retired/failed 状态机、watermark 门禁、乐观激活与安全回滚。
- `index-artifact-local`：实现与索引算法解耦的 byte-oriented ArtifactStore；统一生成 manifest，通过独立私有staging、严格两遍启动协调、no-replace安装和父目录耐久屏障原子发布不可变 generation，打开前校验身份、摘要、长度、目录集合和资源上限；Manifest 与完整 snapshot 使用调用方注入的父级内存子池，clone 共享唯一 charge，资源背压与内容损坏分离，只有不可信或未引用制品进入隔离。
- `index-testkit`：仅用于索引Provider集成验证的可复用黑盒故障装饰器；对typed source、External builder/workspace和byte source按调用序号注入错误、panic、独立进程退出、短写、短读或损坏。生产Provider和Store不依赖该crate，也不暴露测试故障开关。
- `index-runtime`：不依赖 Engine 和具体算法的 Provider 内存管理层；在 create/open/apply 前执行 checked 峰值准入，验证操作后常驻合同，以最后 `Arc` owner 释放计费，并分类统计 build/open/apply、拒绝与合同违规。
- `analyzer-unicode`：Index API 下的可注册文本分析器实现，提供确定性中文 unigram/bigram 与 Latin 归一、position/offset 和三层资源限制。
- `index-api::sparse`：与 lexical Analyzer 分离的 learned-sparse foundation；模型/tokenizer/vocabulary digest 共同绑定稳定 identity，输出仅允许按词表ordinal严格递增的有限正权重，并由不可替换 registry 装配 producer。查询、builder document和commit mutation均为provider-neutral强类型；`Index`/`MutableIndex`/`IndexBuilder`/`IndexProvider`的可选扩展默认fail-closed，runtime对typed build/apply复用统一内存准入和健康熔断。
- `learned-sparse-model`：验证无网络模型 bundle 的路径、角色、大小和摘要，使用目录句柄相对打开与`NOFOLLOW`保留已验证文件身份；同时提供 safe Rust 的 SPLADE `log1p(relu)`、attention mask 和token轴max-pooling oracle。
- `learned-sparse-fastembed`：只从已验证 bundle 构造 Rust sparse runtime；不启用在线模型仓库，ONNX Runtime动态库必须经绝对路径、大小、摘要和文件描述符加载。全部session在启动时预创建并预付常驻内存及加载I/O；独立泛型池以FIFO ticket、queue hard cap、调用方绝对deadline、RAII lease和状态快照约束并发。原生batch一次调用后按输入顺序逐项验证。该crate是推理adapter，不拥有posting、hybrid或Engine生命周期。
- `index-sparse-core`：learned-sparse 加权 posting 的 I/O 无关 resident oracle；复用`index-api`的typed document/mutation，模型身份、tenant、base+delta遮蔽、原子批次、水位、唯一候选预算、固定term顺序dot-product和稳定tie-break均独立于BM25 position posting。它是后续分页格式的语义基线，不冒充磁盘Provider。
- `index-sparse-paged`：learned-sparse专属分页格式、delta语义层和External/range Provider adapter；当前交付raw weighted-posting page codec、term/document小根分页目录、连续extent reader、canonical meta、buffered格式oracle、分页查询和resident delta overlay。生产构建经typed逐条source、固定内存tagged run、逐记录CRC/全run BLAKE3、固定fan-in归并与多遍四文件final完成，计划先于source冻结memory/scratch/final/workspace上限；配置化顺序readahead窗口按每个merge reader计入峰值，避免逐record positioned I/O。完整模型/配置/水位/shape/逐文件长度及BLAKE3绑定，并验证tenant/term/page/前页链、canonical FP32、descriptor/manifest/file-set绑定、目录/extent/fence/计数、查询与overlay父池内存、连续原子apply、update/delete/insert/noop、base遮蔽、唯一候选与双层I/O预算、稳定f64点积、CRC和跨架构golden。ADR-0285的完整scrub在强摘要后逐叶/extent验证term、page链、document、commit、entry count和canonical稀疏摘要，只有全部成功才返回`FullArtifact`。完整故障矩阵与真实模型非功能证据仍开放；Engine生命周期已由ADR-0286/0291接入。
- `engine::learned_sparse`：learned-sparse的可选启动组合根。它在目录副作用前验证配置，以受限I/O/deadline预算校验离线bundle与原生runtime，绑定模型身份，在共享父内存下分离治理inference/query/generation/mutation/catch-up资源，并向通用registry做条件注册。Engine只在显式generation生命周期中创建`claim-sparse`，并完成构建发布、激活/回滚、连续同步、重启追平和当前快照查询；连续在线/catch-up upsert使用SPI声明的有界batch，Delete是顺序屏障，batch瞬时峰值在推理前一次准入。统一metrics以可选无敏感信息快照公开session configured/available/in-use/queued、峰值、acquisition与拒绝计数；registry仍是唯一执行分派权威。模块不拥有索引物理格式或session调度。
- `ranking`：不接收通道原始分数的有界RRF共通模块；通道名/权重/候选数/唯一候选数失败关闭，按通道名规范累加并输出逐通道rank provenance。
- `index-bm25`：仅依赖 Index/Analyzer contracts 的持久全文 provider；二进制文档表和 tenant 前缀 postings 保存 delta-coded positions，支持 Any/All/Phrase、稳定 BM25 排序、bounded delta overlay、artifact reopen 与结构复核。
- `index-bm25-core` / `index-bm25-paged`：前者集中I/O无关且由浮点位模式与artifact golden锁定的配置、文档建模、候选集合、phrase和BM25排序；后者提供独立三文件分页格式、分层按需目录、term连续extent、document metadata点查、版本化页codec/双CRC、合并range读取、独立查询内存子池和有界overlay，并以受治理tagged run、固定fan-in归并、目录外排及流式三文件final实现External构建。分页Provider已进入Claim/Memory通用generation、备份、恢复和fallback生命周期；默认切换及规模/介质认证仍由硬门禁决定。
- `vector-metric`：向量数值信任边界；统一 Cosine/L2/L2-square/Inner Product/Poincaré/Lorentz、角色化单位归一化、scalar 与 little-endian 页字节 authority，并以可替换 kernel registry 隔离后续硬件实现。
- `vector-graph`：VectorAlgorithm 子 SPI 的确定性分层邻接图；构建顺序、level、邻接和 tie-break 固定，tenant 间无入口或边，artifact v3 绑定 metric/曲率/normalization，decoder 使用 checked arithmetic 并兼容 v1/v2。
- `index-api::quantization`：provider-neutral `VectorQuantizer`/`QuantizedVectorSet`与shared-model segmented SPI及不可替换registry；六种metric capability、canonical曲率位、量化身份、构建/打开内存、artifact shape、查询准备、候选估计和“概率误差估计/已证明下界”在类型上分离。整库prepared query支持既有byte state及仅限进程内、不序列化且Debug脱敏的typed state；分段prepared query同时绑定provider/format/metric/curvature/dimension/model digest。固定宽码provider必须为通用适配/scrub显式实现语义验证，否则默认失败关闭。
- `index-api::partitioning` / `vector-partition-centroid` / `vector-partition-single`：与候选编码正交的coarse partition SPI和不可替换registry。centroid provider以固定seed priority sample限制训练驻留集并支持L2/Cosine；single provider对六种metric提供无粗筛召回损失的partition 0与确定性随机投影locality key。两者使用规范小端工件、CRC/BLAKE3、曲率绑定和候选预算合同，具体分页布局与Engine生命周期仍由`index-vector-paged`组合。
- `vector-segmented-exact`：六种metric的exact-FP32 segmented candidate provider；模型、独立页和固定宽度code均绑定曲率与模型摘要，canonical little-endian坐标直接复用`vector-metric`精确距离并报告零误差/已证明下界。它是双曲format 1.3的全召回正确性基线，空间接近额外一份FP32且单分区扫描不冒充压缩ANN。
- `index-vector-paged`：format 1.3的算法无关组合根；External authority依次驱动partition/quantization训练、locality外排、FP32与固定宽码双data、Point Route和Partition Directory，并以同generation六文件FullArtifact scrub后才开放查询。真实多run Provider/Store黑盒矩阵动态校准workspace拓扑，覆盖每个有限写入/重开/回收occurrence、高基数首中末、partial/corrupt read以及Error/panic/独立进程退出，失败代际不可见且可用同generation重试。
- `vector-quantized`：可移植 FP16/BF16/SQ8 provider；统一版本化小端容器、逐段 CRC/完整摘要、FP16/BF16 ties-to-even、generation-segment 逐维 SQ8 参数及无分配四 metric 估计。三种独立量化图只负责候选，ANN 继续使用 FP32 authority 精排。
- `vector-quantizer-adapter`：算法无关的segmented-to-whole组合层；以256字节强校验container组合共享模型与固定宽码，用typed prepared state零复制桥接一次query preparation，并在发布整库set前逐码调用provider语义验证。它不依赖具体算法、Engine、ANN或图实现。
- `vector-product-quantized`：format 1.3候选层及热层量化图共用的PQ8-d12、48维块OPQ8-d12与centered FHT sign-scale Binary provider；有界确定性训练、模型/page强校验、小端固定宽码、prepared-query绑定和资源合同均由独立crate拥有。分页索引经分段SPI消费不透明码，热图经通用adapter复用同一算法wire；两条路径的最终排序仍属于FP32 authority，三个provider均须显式选择，默认策略不变。
- `vector-rabitq`：可移植 RaBitQ 1/4/7-bit 语义与artifact层；1-bit格式保持独立兼容，Extended使用确定性幅值缩放搜索、规范位平面和无分配点积。各格式共享确定性 FHT/Kac 旋转、中心化码、逐向量校正因子、小端 section CRC 与全 payload BLAKE3；Cosine 在量化前规范化，L2 保持原空间，概率误差项不用于安全剪枝。
- `vector-rabitq-kernel`：不理解provider、artifact、图或租户的查询内核适配层。portable safe Rust 是逐坐标`f64` oracle；x86-64 AVX2与ARM64 NEON经运行时feature detection选择并与oracle bit-exact。unsafe由架构门禁限制在两个intrinsic模块，Engine只使用`Portable | Auto`策略，分派不改变持久身份和常驻shape。
- `vector-rabitq-graph`：独立量化分层候选图；artifact 只保留租户隔离拓扑、原向量摘要和量化 section，不保留重复 FP32。查询访问数同时受 `max_visits` 和请求 `ResourceBudget` 约束，结果交给 `index-ann` 的 FP32 authority table 精确重排。
- `index-ann`：算法无关的持久向量 provider；固定 dimension/metric/normalization/seed，保存独立精确向量表，合并 base ANN 与 delta exact scan 后统一 exact rerank，并以 exact oracle 的 Recall@K 阈值阻止低质量 generation。打开时交叉验证图与向量表的 point count 和逐点 prepared 向量摘要。
- `engine`：对外 facade 和单提交器装配根；内部按 knowledge、semantic、resources、indexes、query、query wire、persistence、operations、statistics 模块隔离幂等状态、索引水位、门禁、时态读取、checkpoint、备份与校验；query 再按planning、access、materialized/streaming page session、result memory、scalar constraint规范化和relationship seek拆分。流式页只持固定目录根、authority snapshot、计划及累计游标，materialized继续覆盖显式排序/聚合/关系；query wire独立完成JSON长度计数、父池准入、固定buffer编码和最后body owner计费，statistics 的 typed temporal 与 scalar ordered delta 位于独立子模块；Claim 图 handle 与全文/向量共享 generation、水位、隔离和自愈生命周期。
- `retrieval`：Unicode 文本词项/中文二元组、精确余弦、BM25/dense/learned-sparse/graph proximity四通道纯rank RRF、CSR/CSC provider 或确定性权威回退的受预算图扩展、证据打包。第一次有界RRF生成图种子，graph独立排名后第二次RRF才产生最终候选；entity exact作为有界强规则保持可解释。
- `api`：鉴权、输入限制、稳定错误 envelope、健康检查和 HTTP 路由；双审批通过object-safe
  `AuthorizationProvider::authorize_pair`绑定同一不可变provider lease，reload不能让一条请求横跨两个
  policy generation，HTTP层仍复核同tenant、不同subject与同generation。
- `client`：不依赖 Engine/storage/index 的 Rust async HTTP SDK；Transport SPI、版本协商、同 origin、TLS、幂等和有限响应读取保持在客户端边界。
- `sdk/python`：Python 3.10+ sync/async SDK；`config`、`endpoint`、`transport`、`errors`、`models`、`pagination`和两个client模块共享协议规则但不共享连接池。端点由提交态manifest约束，默认transport启用证书校验、关闭重定向/自动重试并逐块限制响应；分页只传递不透明continuation，受总deadline、页数、行数和cursor防环共同限制。该包不依赖Engine或索引内部模块。
- `sdk/typescript`：Node.js 20+ ESM SDK；strict TypeScript按config/endpoints/transport/errors/models/pagination/client拆分并生成声明文件，运行时零第三方依赖。原生fetch transport使用manual redirect，组合调用方cancel与独立deadline，Content-Length和实际ReadableStream逐块读取共同受限；请求凭据/正文位于私有字段，AsyncIterable分页不预取且只传递不透明continuation。该包同样不依赖Engine或索引内部模块。
- `private-file`：safe Rust共通私有文件准入层；集中实现绝对路径、普通文件、Unix no-follow、0400/0600、大小/UTF-8/控制字符及读前后稳定身份检查。内容与路径不进入Debug/错误；该crate不依赖网络、异步runtime、client或应用层。
- `transport-tls`：独立于Engine、Storage、索引、HTTP客户端和具体Bearer provider的入站安全层；严格解析有界配置和PEM材料，构造TLS 1.3 server/mandatory-mTLS快照，从验证后的客户端叶证书提取唯一规范SPIFFE URI SAN，并以不可变绑定表执行identity×tenant×subject×action交集。listener用进程FD预算约束的全局连接permit、每快照连接/握手permit、规范来源IP配额、有界成功队列和握手deadline限制资源；连接owner贯穿TCP accept、TLS、队列及完整HTTP生命周期，取消/拒绝/关闭均由RAII计量归还。配置控制器以单调整体快照切换、失败关闭和请求级generation门禁阻止旧长连接绕过撤销。daemon适配层只负责私有文件组合读取、Axum连接扩展及热更新，API不解析证书。
- `mcp-server`：独立的 MCP `2026-07-28` stdio adapter，只依赖稳定 Rust HTTP client；`config/capabilities/adapter/server/audit/validation`分别承担配置、冻结catalog、API端口、协议调度、脱敏审计和输入复杂度门禁。`approval/reference/digest/provider/grant_file`形成可替换审批SPI与不可变私有grant快照，`governance`只接受删除ID、请求object和opaque引用；审批Bearer不进入模型参数，普通工具不触碰审批provider。默认只发布query/GraphRAG/Memory search/semantic export等只读工具，写入、管理与治理工具必须显式allowlist；普通mutation携带幂等键，治理工具由请求摘要和数据库revision CAS约束。stdout只承载协议帧，日志固定写stderr。架构脚本阻止其依赖根数据库、Engine、storage或index实现。
- `ffi`：唯一允许受审计 `unsafe` 的 C ABI adapter；opaque database/buffer registry、输入/结果/retained hard limit 和 JSON operation dispatch 分模块实现，不暴露 Rust 布局或 allocator。
- `cogniviumd`：serve、verify、checkpoint、backup 管理命令。

## 写路径

请求先由 API 完成鉴权和大小限制，再由 Engine 校验字段、置信度、证据定位和向量合法性。门禁不通过的请求以 rejected/review 响应返回且不污染 verified view。通过的事务生成资源 ID、Evidence 和 Claim，连同审计与 outbox 放入一个 WAL frame；`sync_data` 成功后才发布内存状态并响应 commit sequence。

幂等键作用域为 `(tenant, key)`。重放返回原始结果，不创建新 commit。单提交锁保证验证、序列分配、WAL append 和发布顺序一致。

Knowledge 写路径在 WAL durable 前从与 storage head 一致的 `AuthorityReadSnapshot` 校验前任，然后将 DurableRecord、Observation、可选 Evidence/Claim 及 promotion closure 作为一个 storage prepare batch。投影格式、读端口、写规划和迁移分属 `engine/authority/` 子模块；上层不观察文件、页、codec 或索引布局。旧库的 epoch-2 覆盖证明必须由已验证 DurableRecord 流经受治有界外排生成；当前 epoch 1 不为 Observation/Evidence 历史背书。

## 读路径

查询固定 `snapshot_seq`。BM25、dense、learned-sparse和graph proximity只按rank执行确定性RRF，不混加不可比较的原始分数；精确实体规则在融合后作为有界、显式provenance补充。所有候选在打包前应用权威租户、状态、系统时间、有效时间和 Evidence 检查。已激活的可选稀疏通道在`strict`模式下缺失时整体失败，只有显式`best_effort`允许带降级原因继续。预算触发时返回`truncated`与降级原因，不绕过权限或证据检查。

## 磁盘格式

数据库目录包含 `CURRENT`、`FORMAT`、`LOCK`、`wal/MANIFEST.json`、多个 `wal/WAL-<id>.log` 以及可选的 `base/MANIFEST.json` 和 checkpoint segment。WAL Manifest 通过临时文件、file sync、rename 和 directory sync 原子发布；sealed segment 不可变并通过 BLAKE3 hash chain 连接。每个 WAL frame 为：

```text
magic[4] | version:u16 | flags:u16 | payload_len:u64 | crc32:u32
payload: UTF-8 JSON(TransactionRecord)
commit_marker[8]
```

整数使用 little-endian。格式版本不匹配会拒绝打开。恢复先校验 sealed segment 链和 checkpoint，再从 checkpoint watermark 之后重放 WAL。只容忍 current segment 末尾的不完整写；sealed segment 或中部的校验错误使打开失败。具体格式和发布顺序见 [STORAGE_FORMAT.md](STORAGE_FORMAT.md)。

WAL 恢复内存由独立 `WalRecoveryMemory` capability 管理，但其 child 派生自 Database 的进程 retained-memory 父池。每段 reader buffer 和每个原始 frame 在分配前准入；reservation 随不可复制 frame 的所有权移动，因此 streaming 为 reader+单 frame 常数峰值，compatibility collection 则按实际保留 frame 增长并在硬上限失败。首遍 proof、二遍 pack+tail replay、verify、backup 目标校验与 checkpoint 使用同一 capability；standalone WAL API 按 `WalConfig` 建立独立有界账本。详见 [WAL 恢复内存验证](WAL_RECOVERY_MEMORY_VERIFICATION.md)。

恢复证明另由 `RecoveryProofMemory` capability 管理：prefix 与 WAL tail 的页目录/digest page 共享动态 child，单一 8 KiB 规范化缓冲在 proof 生命周期复用；Database open 与 checkpoint post-publication proof 共用一个累计 capability。页和缓冲都先 reservation 再 fallible allocation，逻辑 proof 上限与进程父级竞争错误保持不同语义。协调、proof 算法和 proof 内存分别位于 `recovery.rs`、`recovery/proof.rs` 与 `recovery/proof_memory.rs`。这两个 capability 仍不覆盖 JSON 解码后的完整 `DurableRecord` collection、Engine `State`、Manifest 工作集或 allocator RSS，详见[恢复证明内存验证](RECOVERY_PROOF_MEMORY_VERIFICATION.md)。

## 并发与一致性

写入串行提交，读取通过 `RwLock` 获取一致的已发布状态快照。当前 Preview 不提供长事务或任意读写事务 API；每个 ingest 是一个原子事务。此取舍缩小了恢复证明面，批量/group commit 将作为下一阶段优化。

## 扩展边界

`Wal`、主存储和派生检索结构不共享事务所有权。StorageEngine 通过 prepare/publish 边界扩展；全文、向量和其他索引通过 IndexProvider/IndexRegistry 注册，只能通过 generation/watermark 激活。权威租户、状态、时态和证据过滤仍留在 Engine。任何新索引都必须有精确结果差分、故障恢复和 stale-index 回退测试。

向量量化同时提供整体artifact与共享模型分段SPI。分段训练只依赖可重放顺序source；模型拥有
中心、旋转和码本，码页只保存模型摘要绑定的记录，prepared query以类型安全的进程内状态完成
一次预处理后跨页复用。分页存储只能通过registry/trait打开模型和页，不得解析具体算法布局。
当前唯一分页向量磁盘合同是format 1.3六文件：partition model、quantization model、分区连续
FP32 authority data、quantized candidate data、Partition Directory和Point Route。构建固定走
External profile→spill/merge→六文件发射；发布后必须range reopen并完成跨文件FullArtifact scrub。
近似码只产生候选，Point Route定位的FP32 authority保留最终距离、overlay合并和稳定排序所有权。
配置缺项在生成摘要前补成完整相容的算法对；显式算法仍由不可替换registry与资源合同验证。
开发期1.0～1.2 reader/writer已删除，未知版本在artifact/workspace I/O前拒绝。详见
[ADR-0328](adr/0328-format-1-3-single-production-path.md)。

FP32 routed rerank另有算法无关的有界extent planner。候选页先按物理offset排序；量化配置可用
`rerank_max_gap_bytes`允许一个scan extent内跨越小间隙，以额外顺序字节换取更少positioned read。
planner预付页+gap最坏I/O，reader拒绝重叠、乱序、超gap或超extent，指标分离target/gap bytes。
默认0保持旧配置摘要及严格连续语义。ADR-0297的100k结果证明资源ID顺序下候选仍高度离散，
因此语义局部性物理布局必须作为后续独立格式设计，不能藏进量化provider或放宽校验。

# CogniviumDB

CogniviumDB 是面向 Agent 的证据优先知识数据库。它把实体、原子事实、证据、来源、双时态和检索轨迹放在同一提交序列中，为应用提供可恢复、可审计、可复现的知识读写服务。

当前仓库交付的是可运行的 Production Preview。它已实现分段 WAL、带可扩展列目录/32 KiB校验页/MVCC安全延迟物化的列式v3 multi-Base checkpoint、Columnar v2只读兼容、可配置raw/adaptive Zstandard页、兼容 v1/v2/v3 且带有序 ResourceID 范围目录的 Manifest v4、持久 delta run、自动 freeze、稳定 k-way MVCC 批量扫描、流式分层 compaction、数据库级有界 row-group cache、选择性点查解码和有序 group 目录 seek、有界反压、reader/backup lease、启动 orphan 协调、两阶段隔离回收与 bytes/entry 空间 admission、幂等摄取、租户隔离、确定性知识晋升、双时态查询、证据约束、可预算混合检索、类型化 Resource/Entity/Artifact/Chunk、带版本历史与联合检索的持久 Agent Memory、外部来源与执行回执、带 durable consumer cursor 的 CDC/Outbox、Context 内容证明与 named-node semantic safe profile、generation 化 Shape 写门禁、受控 Ontology 闭包/推理、versioned canonical semantic document，以及 typed projection shadow build/CAS/materialization/A-B read、参数化只读查询与 Explain/Analyze 子集。查询执行已覆盖 typed equality/number-or-string range/string prefix predicate、typed `SUBJECT`/`OBJECT`/`EVIDENCED_BY` 一跳关系、`RELATED*1..N` 有界路径、Evidence 引用授权、双侧安全过滤、稳定投影、多键 `ORDER BY`、`SKIP`、streaming `COUNT(*)` 与显式 scan/join/frontier/edge/sort 预算；独立 StatisticsProvider/PhysicalPlanner SPI 使用与 durable commit 同步的 tenant/versioned 增量统计目录，在两种 Resource join 策略间真实分派。provider-neutral access path 已覆盖 current Claim exact、current Resource exact/string-range/numeric-range/prefix/temporal、Memory text/agent/kind/event-time 联合交集，以及 `SUBJECT`/`OBJECT` 双向关系端点 seek；Memory current 查询使用独立 FullText/Scalar generation 和 Memory domain，历史查询从 system interval 权威扫描，TTL/tenant/全部 predicate 始终由固定快照复核。数值 key 使用独立精确十进制全序，负数、小数、指数和大整数不经浮点近似，Unicode prefix 共享 lexical bound 并在 tenant/field typed ordered posting 内范围 seek，旧 generation 缺少显式能力时安全回退。驱动谓词与动态端点使用同一 capability/watermark/candidate budget 协议；prefix 与 temporal 等非 ID-major 路径共用稳定候选收集器。所有索引候选仍回到权威状态复核，任一分支异常时丢弃整个组合并从头回退，trace 报告每路候选数、端点候选数、统计来源、权威复核量和实际算子。统计写入以原子 delta 原地提交，字段读取使用复合键范围；typed number/string range 与 valid-time start/end 通过可复用带权有序聚合树做 `O(log NDV)` 精确累计估算，旧统计字段按需精确回退并惰性补建。current Resource temporal provider 使用按租户隔离、带 subtree maximum-end 剪枝的可验证区间树做 `O(log N + K)` 点刺候选访问，Claim exact provider 使用可校验倒排表。Claim 图 provider 使用独立可复用 CSR/CSC 拓扑、持久 generation 和有界 base+delta 双向展开；GraphRAG 只在 current snapshot 与水位匹配时采用它，并在 trace 报告 generation、实际算子和 adjacency 访问量，历史或故障场景完整回退到确定性权威遍历。Engine 已按知识、语义、资源、索引、查询、持久化和运维职责拆分，CI 对 Rust 源码执行单文件 3,000 行上限。索引层提供可注册 Analyzer、VectorAlgorithm、IndexProvider 和 ArtifactStore，支持持久 BM25/ANN/Claim 图/Memory generation 的不可变发布、校验打开、增量追平、原子切换、回滚、备份恢复、损坏隔离、lease-aware 回收，以及 delta 超限后的精确降级和自动 shadow rebuild。完整 typed property 列、完整语义标准 profile、完整管理面 SDK、在线副本和长期稳定性认证仍在路线图中；精确状态以 [需求追踪矩阵](docs/REQUIREMENTS_TRACEABILITY.md) 为准。

上段路线图中的“跨语言 SDK”指完整管理面与可发布制品；当前版本化 Rust/Go/Java 8 SDK 已交付 ingest/query/GraphRAG/verification/Resource/Memory联合检索、Memory TTL维护/Outbox 核心纵向切片、共享 golden contract 和同一 production 服务 E2E。C ABI v1.2 以兼容追加的 15 个稳定 operation ID、opaque handle、受治理 buffer、shared/static C consumer 和 sanitizer 门禁交付相同纵向切片；原1～14的数值不变。使用与验证入口见 [SDK 文档](sdk/README.md)、[SDK 验证记录](docs/CLIENT_SDK_VERIFICATION.md)及[C ABI 验证记录](docs/CLIENT_ABI_VERIFICATION.md)。跨语言源码纳入单文件 3,000 行门禁。Arrow streaming、全部管理 API typed helper、包仓制品和长期兼容矩阵仍不计为已完成。

[ADR-0133](docs/adr/0133-version-bound-artifact-evidence-reference.md)为 Evidence 增加可选的 Artifact 强绑定：写入在 WAL 前从 tenant-local 文件权威解析当前 Artifact，并逐项核对类型、URI 与内容摘要；持久绑定保存 Artifact ID、版本和 `system_from`，所以 Artifact 后续更新或 tombstone 不会改变历史证据语义。review promotion 会重新解析并拒绝审核期间的版本漂移。旧记录保持兼容，绑定字段可用于 Evidence 关系查询；实现、恢复、备份与 HTTP 证据见 [验证记录](docs/ARTIFACT_EVIDENCE_VERIFICATION.md)。保留策略 worker、法规物理擦除、legal hold 与 backup 删除证明仍是独立开放门禁。

[ADR-0134](docs/adr/0134-bounded-artifact-retention-worker.md)已冻结Artifact保留策略的有界调度、反向依赖、原子事务及物理擦除边界。第一阶段完成`retention_until`严格新写入/旧持久格式兼容、Provider-neutral SPI和内存oracle合同；[基础验证记录](docs/ARTIFACT_RETENTION_FOUNDATION_VERIFICATION.md)明确列出测试与剩余门禁。后续已交付HDD分页base Provider、受治理delta快照/apply内核及base+delta查询合并，但Engine连续追平、Catalog/runtime、原子worker、管理API、双原生架构和物理HDD认证尚未完成，因此当前版本仍不开放Artifact自动回收。

[ADR-0135](docs/adr/0135-paged-retention-generation-format.md)进一步冻结八文件generation、精确B+tree、版本化页codec、三层完整性、base+delta追平和有界external build；[ADR-0136](docs/adr/0136-bounded-retention-tree-file.md)冻结无回填、无全量locator常驻的分层tree构建，[ADR-0137](docs/adr/0137-retention-range-reader-and-scrub.md)冻结HDD范围读取与有界完整校验，[ADR-0138](docs/adr/0138-bounded-retention-leaf-cursor.md)进一步冻结真正的lower-bound、跨leaf证明及不可伪造的语义范围，[ADR-0139](docs/adr/0139-governed-retention-locator-scratch.md)冻结受父内存和共通workspace治理的块式locator scratch，[ADR-0140](docs/adr/0140-retention-generation-workspace-kernel.md)冻结四表八文件容量、父内存、scratch生命周期及验证深度，[ADR-0141](docs/adr/0141-authoritative-retention-external-sort.md)把强类型snapshot投影、逐表HDD外排和可重开sorted-output lease固化为生产合同，[ADR-0142](docs/adr/0142-durable-authority-retention-projection.md)进一步交付单次pin的磁盘权威四表投影，[ADR-0143](docs/adr/0143-retention-final-readback-and-generation-scrub.md)交付Provider-neutral final-staging强摘要回读、规范八文件注册表及代际级FullArtifact，[ADR-0144](docs/adr/0144-governed-typed-workspace-publication.md)再以通用受治理workspace SPI、本地Store-owned原子发布和类型化Retention receipt绑定Manifest seed、authority head/source digest、构建及完整校验，[ADR-0145](docs/adr/0145-retention-bounded-data-read-coalescing.md)增加受页数、字节、record、candidate、I/O及deadline共同约束的相邻`.data` extent读取，并在一次backend调用后逐页独立完成CRC、codec、record及完整键证明，[ADR-0146](docs/adr/0146-immutable-paged-retention-provider.md)再交付强绑定Manifest/descriptor/watermark的不可变base Provider、打开/operation父内存计划、exclusive continuation以及dependency先完整验证后sink的失败原子性，[ADR-0147](docs/adr/0147-governed-retention-delta-kernel.md)进一步交付严格逐commit、四表原子发布、受父内存治理的不可变持久AVL delta内核及`O(log N)` lower-bound游标，[ADR-0148](docs/adr/0148-paged-retention-base-delta-overlay.md)再以固定delta snapshot、规范key双路流式merge和tombstone覆盖交付base+delta组合Provider。当前完成四表保序key/value、data page、两遍顺序`.data`流、多遍有界`.tree`流、root-pinned格式读取、有界合并data range读取、tree/data文件对完整校验、带双预算的schedule/relationship跨leaf语义游标，以及locator scratch、generation workspace和四表external-sort generation内核。外排路径强制重复键拒绝，复用共通多run归并、CRC、codec、device governor与父内存账户；final run可由独立reader多遍顺扫而不复制第二份spool，合计内存少1字节会在权威source执行pass前拒绝。Engine authority port现以256行批次从固定LocalStorage snapshot流式交付current Resource/Evidence/Claim；四个source共享同一coverage head/digest和文件lease，不读取或收集Engine State HashMap，capture后的新提交也不会漂移profile/execution输入。final-staging回读受父内存与device governor治理，代际校验依次执行Manifest/八文件强摘要、四个文件对顺序scrub及schedule根驱动的可达关系证明，并分别计量顺序与seek-heavy流量；只有全部完成才声明`FullArtifact`，仍明确要求Engine authority交叉证明历史引用真实性。Provider在任何Artifact I/O前预留四表open峰值，成功后只持有root charge；due/dependency/verify分别在查询I/O前预留checked operation峰值，codec/hash仍由同一父账户中的真实owner计费。delta批次先完成连续序号、规范记录、重复key和最终entry预检，再在影子root上执行`O(M log N)`路径复制，任一多表后段内存失败均不发布；并发旧snapshot只pin共享节点且最后一个owner释放时归还父账户。组合Provider对schedule及三类relationship原始表做流式有序覆盖，Evidence桥接不丢失；dependency仍在完整收集、排序、去重和公共合同验证后才触发sink，delta错误绝不降级成base-only结果。[格式基础验证记录](docs/PAGED_RETENTION_FORMAT_VERIFICATION.md)保存golden bytes、布局、损坏、外排、磁盘权威、原子发布、代际回读、相邻页合并、Provider、delta及组合查询边界。Engine durable catch-up/Catalog/runtime/worker、backup/restore及物理HDD/ARM64认证仍未完成。

[ADR-0086](docs/adr/0086-versioned-memory-retrieval-indexes.md)冻结并实现了Memory独立domain、历史authority、`memory-fulltext`/`memory-temporal`可替换索引和text/agent/kind/event-time联合检索。持久虚拟ext4的100k production A/B在默认2 GiB Provider子池中完成构建、发布和重开；选择性current查询P95相对authority scan加速43.95倍、复核0.1%行，构建内存峰值从旧模型的27.51 GB降为1.67 GB。原始不利原型和最终30对样本均保留在[验证记录](docs/MEMORY_RETRIEVAL_VERIFICATION.md)。该结果是warm resident路径，1m/低选择率/干扰、物理HDD和原生ARM64性能仍保持开放。

[ADR-0103](docs/adr/0103-bounded-durable-memory-ttl-reaper.md)增加租户优先的有序到期目录与`memory.manage`维护操作。每个到期Working Memory都在锁内复核版本/expiry后通过独立strict WAL事务写入tombstone、audit和Outbox；目录由durable authority确定性重建，不是第二份磁盘权威。100k、10%到期、四种batch的30对算法门禁中，目录选择P95 wall/CPU最多为全扫描的1.080%/1.095%；[验证记录](docs/MEMORY_TTL_REAPER_VERIFICATION.md)明确该结果是Virtual Disk上的resident CPU证据，物理HDD逐项fsync吞吐、1m/多租户/干扰和原生ARM64仍未关闭。

[ADR-0104](docs/adr/0104-shared-wal-commit-device-capacity.md)把包含audit、幂等结果与Outbox的完整WAL frame接入按device identity共享的容量账本。normal append按exact frame bytes预留，rotation另计Manifest hard limit和64 KiB元数据envelope；默认保留1 GiB紧急余量。六类Engine提交均证明`DEVICE_CAPACITY`拒绝发生在WAL字节、Storage/业务head和幂等key变化前，释放共享owner后原key可重试。clean x86-64持久虚拟ext4的30对容量A/B中，受治理路径P95 wall/CPU为2.352/2.228 µs，61,440次permit全部释放；[验证记录](docs/WAL_DEVICE_CAPACITY_VERIFICATION.md)明确这不是物理HDD、native ARM64或完整`required_free`认证。

[ADR-0105](docs/adr/0105-shared-backup-destination-capacity.md)把备份的逐文件allocation-unit上取整、精确Manifest长度和每namespace object 64 KiB元数据包络接入目标device共享容量账本；默认保留1 GiB紧急余量。容量拒绝发生在目标根创建和source消费前，同设备与WAL/External任务竞争，跨设备只记目标域，所有错误与unwind释放permit。三个shape各30对的clean x86-64持久虚拟ext4消融中，governed P95 wall为1.100～3.231 µs、相对raw最高1.224倍，23,040次准入最终归零；[验证记录](docs/BACKUP_DEVICE_CAPACITY_VERIFICATION.md)明确完整copy/fsync/readback、物理HDD和原生ARM64仍未认证。

[ADR-0106](docs/adr/0106-shared-storage-output-device-capacity.md)把freeze、compaction、global/history/range checkpoint及导入触发的自动freeze接入相同device容量账本。每个操作持有一个Manifest guard，每个Base/Run在staging前重新观察文件系统并持有独立permit到sync、no-replace发布、重开校验和binding完成；默认保留1 GiB紧急余量。容量拒绝不改变既有view，WAL已耐久后的可选freeze失败也不回滚提交。1/16/128输出各30对的clean x86-64持久虚拟ext4消融中，governed P95 wall为1.039～1.202 µs、相对raw最高1.323倍，568,320次准入最终归零；[验证记录](docs/STORAGE_OUTPUT_DEVICE_CAPACITY_VERIFICATION.md)继续保留物理HDD、真实ENOSPC、完整输出I/O和原生ARM64硬门禁。

[ADR-0107](docs/adr/0107-shared-index-artifact-generation-capacity.md)补齐buffered、streaming与External三条索引generation发布的allocation-unit、Manifest和namespace容量上界，并统一接入同device共享账本。旧generation的已物化extent由`f_bavail`计入，reader pin不重复计费或触发文件系统观测；新shadow generation在temporary namespace和producer/source消费前取得permit。旧代际被pin的Engine故障用例证明容量背压不改变Catalog、WAL、Storage head或旧lease，同一幂等键可在额度释放后重试。三路径×1/16/128/4,096文件的clean x86-64持久虚拟ext4消融中，governed P95 wall为1.061～2.633 µs、相对raw最高1.291倍，46,080次准入最终归零；[验证记录](docs/INDEX_GENERATION_CAPACITY_VERIFICATION.md)继续保留完整制品I/O、物理HDD、真实ENOSPC和原生ARM64硬门禁。

[ADR-0108](docs/adr/0108-shared-recovery-pack-output-capacity.md)补齐checkpoint recovery pack的物理输出准入：固定namespace guard先于目录/temporary/producer，随后capacity-aware顺序writer按逻辑offset跨越的allocation unit逐次观察并短期预留，避免按默认1 TiB文件上限虚假拒绝或整包extent双重计费。容量背压不发布WAL retention anchor，释放竞争后checkpoint可重试；全部故障路径账本归零。clean x86-64持久虚拟ext4的三种增长形态中governed P95最高1.029 µs、相对raw最高1.225倍，11,808,000次准入全部释放；[验证记录](docs/RECOVERY_PACK_OUTPUT_CAPACITY_VERIFICATION.md)明确延迟分配、完整payload/fsync、物理HDD、真实ENOSPC和原生ARM64仍是硬门禁。

[ADR-0109](docs/adr/0109-governed-streaming-recovery-pack-namespace.md)将恢复包publisher、reader和reconcile的目录元数据统一接入同device governor。publisher以O(1)最大id fold替代全目录树集合，并按64项释放metadata调度额度；reconcile先完整证明namespace再删除，未知或特殊项失败时零删除。clean x86-64持久虚拟ext4的64/4,096/65,536项30对warm A/B中，大目录P95 wall降至旧实现的83.45%/80.00%，算法状态模型降低98.44%/99.90%，35,040次metadata准入全部释放；[验证记录](docs/RECOVERY_PACK_NAMESPACE_VERIFICATION.md)继续保留物理HDD cold/reconcile、干扰和原生ARM64硬门禁。

[ADR-0110](docs/adr/0110-governed-streaming-wal-namespace.md)将 WAL open、rotation、retention、verify 和 reconcile 的目录元数据统一接入同 device governor，以 O(1) 条目/最大 id fold 取代每次构建全 segment 树，并采用 64-entry 调度量子。reconcile 先完整验证再删除孤儿 segment 与规范 Manifest temporary，未知或特殊项失败时零删除。clean x86-64 持久虚拟 ext4 的 64/4,096/65,536 项 30 对 warm A/B 中，大目录 P95 wall 为旧路径的 80.06%/68.84%，状态模型降低 98.44%/99.90%，35,136 次 metadata admission 全部释放；[验证记录](docs/WAL_NAMESPACE_VERIFICATION.md)继续保留物理 HDD cold/reconcile、干扰和原生 ARM64 硬门禁。

[ADR-0111](docs/adr/0111-parent-governed-wal-recovery-memory.md)将 WAL reader buffer、原始 frame payload 和兼容 collecting API 接入进程 retained-memory 父池。header/sequence/长度先验证，payload 分配和读取前取得逐 frame reservation；不可复制 frame 携带额度到最后 owner，Engine 的首遍 proof、二遍 replay、verify、backup 与 checkpoint 复用同一 capability。128 B～1 MiB 的四组 clean x86-64 持久虚拟 ext4 30 对 warm A/B 全部通过内存守恒与 P95 门槛；[验证记录](docs/WAL_RECOVERY_MEMORY_VERIFICATION.md)明确 page cache、物理 HDD、上层 Engine State 和原生 ARM64 仍是开放门禁。

[ADR-0112](docs/adr/0112-parent-governed-recovery-proof-memory.md)继续把恢复 proof 的页目录、digest page 和可复用 8 KiB 规范化缓冲接入同一进程父池。prefix/WAL tail 两表和 open/checkpoint 复核共享单一 capability，页 allocation 前动态准入，竞争失败可重试且 drop 后两级账本归零；配置不能容纳派生 child 时在建目录前失败。1～262,144 条目的持久 ext4 30 对消融通过校准后的 wall/当前线程 CPU 门禁；[验证记录](docs/RECOVERY_PROOF_MEMORY_VERIFICATION.md)保留首次不合理微比例门禁的失败证据，并继续开放物理 HDD、完整 Engine State/cgroup 与当前提交原生 ARM64 门禁。

[ADR-0113](docs/adr/0113-disk-authoritative-engine-state.md)定义 Engine State 从全历史内存视图迁往磁盘 authority 的模块、端口、提交、恢复和资源合同。首个行为保持切片已把 State 按 Knowledge、Semantic、Resource、Delivery、Catalog 拆为独立模块并迁移全部调用点；随后增加对象安全、Provider-neutral 的 repository/snapshot capability，使 Resource 点查/搜索复核和 Claim 列表只依赖有界权威读取端口，本地文件快照成为可替换 adapter。[验证记录](docs/ENGINE_STATE_MIGRATION_VERIFICATION.md)明确这些重构尚不等于所有领域磁盘化或超内存认证，逐域投影、流式 sink、父预算、真实 HDD 与双原生门禁继续开放。

[ADR-0114](docs/adr/0114-knowledge-authority-projection.md)在实现前固定 Knowledge 对象/closure、coverage epoch、受治外排迁移、权威读端口和 HDD/SIMD/I/O 加速边界。Observation、Evidence、Claim 的在线写入已与 DurableRecord 纳入同一原子 storage batch，promotion 会关闭磁盘上的 Observation 前任，Resource/Claim transition 也不再从 Engine State 规划 closure。[ADR-0115](docs/adr/0115-governed-external-sort.md)的共通外排执行层已实现冻结计划、强完整性 run、全操作内存/同设备容量准入、受治顺序 spill、固定 fan-in 多轮归并、跨 run 重复策略和批量 sink；`ScratchRoot` 以持久 owner marker、独占 capability、固定预算和两遍先证后删协调真实进程退出 orphan。[ADR-0116](docs/adr/0116-epoch2-projection-migration-execution.md)进一步把同根 scratch 接入数据库写锁内的启动流程，以 identity event→physical row 两阶段受限外排从已验证记录重建 Resource/Observation/Evidence/Claim 全历史及 closure，并将固定二进制 epoch-2 coverage、domain digest 和增量 source hash chain 与对象同一 Manifest 发布；在线提交和重开恢复都校验同一 source proof。[ADR-0117](docs/adr/0117-projection-migration-observability.md)把本次启动是否迁移、A/B source shape、可重复 plan digest、run/pass/live-file、两阶段同时内存/scratch 上界和 wall time 作为稳定无业务标识指标公开。[ADR-0118](docs/adr/0118-external-sort-fault-certification.md)为共通外排的 13 个排序和 3 个 reconcile 持久化边界增加非默认、编译期隔离的 Error/unwind/独立 exit 矩阵；任一点后 orphan 都可收敛为空并在同根确定性重做，真实 epoch-1 Base/checkpoint/WAL tail 的上层16-case进程矩阵也逐点恢复四域历史和coverage，默认依赖图不携带控制器。[ADR-0119](docs/adr/0119-external-sort-logical-io-receipt.md)再以操作独立收据公开外排logical read/write、seek/flush、metadata、file/directory sync、生命周期和actual scratch peak，两阶段共享一个capability且不以全局差值冒充scoped证据。[ADR-0120](docs/adr/0120-block-compressed-external-sort-runs.md)与[ADR-0121](docs/adr/0121-external-sort-codec-runtime-admission.md)现已把 format minor 1 的 block-framed run 接入生产 spill/merge/重开验证路径：记录不跨块、超大记录独占块，record/block/run 三层完整性、Raw 最坏容量及 block buffer 内存上界均由冻结计划约束；显式 runtime 入口已完成 LZ4/Zstandard multi-run E2E、受父预算约束的共享 codec session、Adaptive 二阶段 transform 和重算外层完整性攻击矩阵。Engine epoch-2 迁移组合根现为 event/physical 两个计划分别执行 codec runtime admission，并公开 block、候选编码上界、main/session memory 及 writer/reader/probe/codec/双 CRC 收据；强制 multi-run/multi-pass Adaptive LZ4 的 review→promotion E2E 已通过。默认生产路径仍保持 Raw；完整迁移/块设备 physical I/O、Evidence/Claim 上层流式切读、物理 HDD 30 对与当前提交原生 x86-64/ARM64 认证仍是硬门禁，因此本阶段仍为 Partial。

## 快速开始

活跃 memtable 使用共享不可变有序树，捕获快照不复制全表；点查、扫描和维护共享行生命周期。`--memtable-retained-bytes`（默认 2 GiB）限制同一数据库的新旧 memtable 节点/payload 保留估计，快照释放后归还额度。Delta 候选在 WAL 前完成实际预留，容量不足返回可重试 503，不新增事务。memtable、WAL recovery、recovery proof、page codec、索引制品/Provider、row-group/filter cache 和 transient group decode 都派生自 `--process-retained-memory-bytes`（默认 4 GiB）的同一个父池；WAL 原始 frame、proof 页/规范化缓冲、codec session、cache miss、索引制品原始 bytes 与 Provider 解码/构建/apply 峰值都在实际分配前取得额度，frame/proof/snapshot/index pin 由最后 owner 释放。Engine State、解码后的完整 DurableRecord 集合、调用方最终页/列/响应缓冲和其他 scratch 尚未全部接入父池，因此仍不能称为完整进程内存上限；精确边界见[架构与边界](docs/ARCHITECTURE.md)及[运维限制](docs/OPERATIONS.md)。

```bash
cargo build --release
COGNIVIUM_API_KEYS='demo-key=tenant-a' \
  cargo run --release --bin cogniviumd -- serve --data-dir ./data --listen 127.0.0.1:8080
```

健康检查：

```bash
curl http://127.0.0.1:8080/health/live
curl http://127.0.0.1:8080/health/ready
```

写入观测：

```bash
curl -X POST http://127.0.0.1:8080/v1/knowledge/external-observations \
  -H 'content-type: application/json' -H 'authorization: Bearer demo-key' \
  -H 'idempotency-key: example-001' \
  -d '{
    "subject":"entity:server-1",
    "predicate":"status",
    "object":{"type":"string","value":"degraded"},
    "valid_from":0,
    "valid_to":null,
    "confidence":0.98,
    "evidence":{"artifact_uri":"urn:log:incident-42","content_hash":"sha256:abc","locator":"line:17","trust":0.95},
    "embedding":[0.8,0.2,0.1],
    "text":"server-1 degraded because disk pressure"
  }'
```

检索：

```bash
curl -X POST http://127.0.0.1:8080/v1/retrieval/graph-rag \
  -H 'content-type: application/json' -H 'authorization: Bearer demo-key' \
  -d '{"query":"disk pressure","query_vector":[0.8,0.2,0.1],"max_hops":2,"max_candidates":50,"max_evidence":20}'
```

离线校验与备份：

```bash
cargo run --release --bin cogniviumd -- verify --data-dir ./data
cargo run --release --bin cogniviumd -- checkpoint --data-dir ./data
cargo run --release --bin cogniviumd -- backup --data-dir ./data --output ./backups/snapshot-1
cargo run --release --bin cogniviumd -- verify-backup --directory ./backups/snapshot-1
```

`verify`先固定全部活动索引generation，再使用同一逻辑I/O预算和绝对deadline执行provider-neutral scrub，随后校验Storage与WAL恢复流。JSON按IndexID稳定报告`structural`或`full_artifact`及files/entries/pages/bytes；分页向量会全量重算Manifest绑定、directory、route后序可达性和全部data页，分页全文会顺序重算三文件强摘要、目录全树、全部posting/document压缩页及两者的语义关系证明。可用`--index-scrub-io-budget-bytes`与`--index-scrub-timeout-millis`收紧本次管理上限；其他provider返回的`structural`不得解释为已读取全部artifact。

`verify-backup` 只读核对备份清单与文件，不打开数据库或触发修复；恢复演练仍须在新恢复目录执行常规 `verify` 和业务核对。备份协议、私有权限、资源边界及实际成本见[备份验证记录](docs/BACKUP_VERIFICATION.md)。

## 安全默认值

- 除健康检查外，所有 API 都要求 bearer token；token 固定到单一租户，并在读取请求体前检查端点 action、角色/显式 capability、deny、有效期、purpose、workspace 和资源域约束。
- 请求体中的租户字段不被信任，租户只由鉴权上下文决定。
- 未携带可定位证据、字段非法或置信度不足的观测不会进入 verified current view。
- 检索始终二次检查租户、状态、有效时间和系统快照。
- 服务仅监听显式地址；生产部署应在受管 TLS/mTLS 入口后运行并使用外部密钥管理。
- 日志不记录 token、原文或向量。

`key=tenant` 是无停机升级兼容格式，会授予该租户 owner 能力并在启动日志计数；生产最小权限配置应使用扩展记录，例如：

```bash
COGNIVIUM_API_KEYS='reader-key=tenant-a|subject=agent-reader|roles=reader|purposes=rag|workspaces=prod|resources=knowledge+query+retrieval|policy_generation=7'
```

集合以 `+` 分隔，记录以 `,` 分隔。可用角色为 `reader`、`writer`、`schema_admin`、`index_admin`、`auditor`、`operator`、`owner`；`allow` 与角色能力取交集，`deny` 始终优先。声明 `purposes` 或 `workspaces` 后，请求必须分别携带 `X-Cognivium-Purpose` 或 `X-Cognivium-Workspace`。索引管理还会由 Engine 复核保留的 `system` 管理身份。完整格式、拒绝顺序和未完成安全边界见 [ADR-0085](docs/adr/0085-extensible-request-authorization-boundary.md)。

## 工程质量

[ADR-0057](docs/adr/0057-bounded-recovery-proof-and-streamed-replay.md) 将恢复对照拆成有界分页指纹、checkpoint 顺扫与两遍历史重放；[ADR-0058](docs/adr/0058-checkpoint-recovery-pack-and-wal-retention.md)进一步用顺序不可变 recovery pack 固定 `1..D`，WAL v3 只保留 `D+1..H`，并接入三方交叉证明、备份、旧/新根故障恢复和未引用文件回收。[恢复包验证记录](docs/RECOVERY_PACK_VERIFICATION.md)保留全部故障与性能证据；Engine State 等剩余 owner、真实 HDD、远端保留目标和双原生 CI 仍为未完成门禁，不代表全产品生产认证。

HDD 存储与性能验收以 [ADR-0048](docs/adr/0048-hdd-profile-and-checksum-codec-kernels.md) 为规格：控制 source/page/回表与维护债务，区分真实 HDD、虚拟持久盘和热缓存。[ADR-0066](docs/adr/0066-versioned-page-codec-registry-and-work-accounting.md) 已增加独立版本化页 codec 注册表、可复用 session、显式文件格式映射及 codec/CRC 工作量账本；[ADR-0068](docs/adr/0068-parent-governed-columnar-read-cache.md)进一步把 row-group/filter cache 和 cache miss 全组解码纳入父预算；[ADR-0069](docs/adr/0069-parent-governed-source-and-lazy-extent-memory.md)继续治理文件 source buffer、lazy metadata、decoded extent 和单页 decode scratch；[ADR-0070](docs/adr/0070-governed-streaming-columnar-writer-memory.md)把 writer buffered/scratch、decoded-byte 分组和 Base/Run 全部生产组合路径接到相同父池，并以 128 KiB 有界合并/大块 vectored 发射消除大 group 完整副本；[ADR-0078](docs/adr/0078-safe-lz4-page-codec-and-hdd-gates.md)再增加受父预算约束的可选 LZ4 fast block codec、恢复包适配和固定跨架构 digest，[验证记录](docs/LZ4_CODEC_VERIFICATION.md)保留 CPU 与持久盘 30 样本。[ADR-0079](docs/adr/0079-versioned-adaptive-compression-probe.md)进一步以版本化、可扩展且有界的共通探测器修复周期与部分噪声页假阴性，并在 Columnar/recovery pack 共用相同策略；[探测器验证记录](docs/COMPRESSION_PROBE_VERIFICATION.md)保存被门禁拒绝的原型结论、最终 CPU 硬门禁和持久文件证据。[ADR-0124](docs/adr/0124-positioned-io-kernel-and-backend-evidence.md)再把 Storage/Index artifact 的 positioned-read 状态机收口到无分配共通内核，指标分离逻辑 source、backend attempt、governor 和 leaf block 层；[验证记录](docs/POSITIONED_IO_VERIFICATION.md)保留持久卷 30 对软件消融及其非物理 HDD 边界。CRC 保持跨架构 IEEE 格式，支持共通 auto/portable/hardware 内核；Raw 页去重校验，压缩页仍有双 CRC。默认压缩仍为 Raw，未完成物理 HDD 和原生 ARM64 性能认证的算法或 I/O 后端不会自动启用。

[ADR-0080](docs/adr/0080-parent-governed-index-artifact-load-memory.md)把索引 Manifest 工作集和完整原始 snapshot 接入同一进程父池；payload 读取前按实际 Manifest 计算 checked charge，snapshot clone 共享唯一 owner，最后 owner 释放。启动打开 active generation 遇到 `ARTIFACT_MEMORY` 时返回可重试背压并保留健康制品，不会当成损坏隔离；在线构建尚未入 Catalog 的同代孤儿可隔离后以同一 generation 重试。[索引制品内存验证记录](docs/INDEX_ARTIFACT_MEMORY_VERIFICATION.md)保存 1/64/4096 文件的持久路径 30 样本和两级 reservation 消融。

[ADR-0081](docs/adr/0081-parent-governed-provider-index-memory.md)用独立 `index-runtime` 管理五类内置 Provider 的 build/open/apply 峰值和常驻 handle，并把 Analyzer/向量算法子合同纳入同一准入边界。Engine 启动、在线重建、激活/回滚、catch-up 和提交后 apply 都无裸调用旁路；`INDEX_MEMORY` 在分配前失败并保持制品/Catalog/水位语义。[索引 Provider 内存验证记录](docs/INDEX_PROVIDER_MEMORY_VERIFICATION.md)保存持久 ext4 的原始报告；x86-64 build/warm-open 已过门禁，memory/scalar/graph 单条 apply、原生 ARM64 与物理 HDD 仍未关闭。

[ADR-0122](docs/adr/0122-external-sort-hdd-codec-certification-harness.md)把外排序 codec 的 HDD 选择固化为默认 ignored 的 production-profile 30 对工具：四类分布轮换 Raw/LZ4/Zstandard，完整执行 spill/multi-pass merge、全 run 重验、fsync、消费和清理；wall/schedstat、logical receipt、process I/O、governor 与显式 leaf block stat 分层记录。认证模式强制 scratch mount 的 `MAJ:MIN` 经 sysfs slaves 解析后与声明叶设备完全一致，拒绝 tmpfs、Virtual model、非旋转盘、非独占宿主、隐式 cache 协议和相关源码脏状态。[验证记录](docs/EXTERNAL_SORT_HDD_CODEC_VERIFICATION.md)的持久 ext4 360-sample smoke 证明压缩分布 logical write 下降 78.43%～95.30%、高熵零增量，但共享 Virtual Disk 的 wall 区间拒绝性能外推。该工具只裁决组件候选；完整 Engine cold/warm、混合干扰、物理 HDD 30 对和双原生仍必须独立通过。

[ADR-0125](docs/adr/0125-artifact-range-io-process-ledger.md)把 LocalArtifactStore 的 verified-range 与 External scratch source 接入 Provider-neutral 进程总账本；logical 与 backend 七项指标不会随 generation/Provider handle 释放而丢失，并严格区分边界/准入错误和已进入 backend 的失败。它补齐后续物理 HDD 与 I/O backend 裁决的索引侧分母，不把 syscall 当作 seek，也不改变现行 buffered positioned-read 默认。

[ADR-0127](docs/adr/0127-reusable-leaf-block-device-evidence.md)把持久测试的 mount分区、父盘、RAID/LVM slave、leaf属性和block stat差分收口为共通testkit能力。外排序与Range A/B复用同一fail-closed物理HDD判定；当前`/dev-data`报告虽解析到`ROTA=1`的`sdd`，仍因model为Virtual Disk、宿主非独占且物理读取为零而拒绝认证。该工具不进入生产热路径，也不据此启用压缩、SIMD、Direct I/O或`io_uring`。

[ADR-0082](docs/adr/0082-hdd-paged-vector-artifacts.md)新增 Provider-neutral verified-range 制品、流式 producer/publisher 和 `builtin.vector.paged-exact` 冷层。tenant连续向量页、页级 encoded/decoded CRC、版本化 Raw/LZ4/Zstandard、查询内存预准入和 256 KiB～4 MiB 顺序 extent 已接入 generation/overlay/backup/restart E2E；超过4 MiB的direct目录root自动切换为兼容的top→branch→leaf格式，data minor-1再用原始首末ResourceID绑定完整page key fence并兼容读取minor-0。Engine metrics暴露各目录层/data extent、读取/成功验证页、编解码/CRC工作量、扫描量和失败计数。[分页向量 HDD 验证记录](docs/PAGED_VECTOR_HDD_VERIFICATION.md)的100k×64持久ext报告将每次scan的source calls从219降至Raw 29、强压缩页2；fence字节增量精确可解释且不增加调用。介质仍是warm-cache Virtual Disk，外部归并构建、tenant内页路由、物理HDD大目录、当前格式原生ARM64和超内存/并发矩阵保持开放。

[ADR-0089](docs/adr/0089-external-paged-fulltext-index.md)、[ADR-0090](docs/adr/0090-paged-fulltext-external-build-detail.md)与[ADR-0091](docs/adr/0091-engine-paged-fulltext-generation-integration.md)已完成确定性BM25公共核心和分页全文生产功能闭环：三文件制品、分层目录、term/document分页、双CRC、三种codec、合并range读取、双I/O/内存预算、有界overlay，以及受治理run/merge/目录外排/流式final的External构建。三种codec与buffered oracle逐字节一致；source/Analyzer/冻结计划/失败不发布均有合同测试。`builtin.bm25.paged`现可由Claim或Memory全文generation显式构建、激活、查询、追平、备份和重启恢复，并暴露独立查询内存与I/O指标；默认Provider仍不自动切换。[ADR-0092](docs/adr/0092-paged-fulltext-scale-performance-gate.md)的clean-tree 1m Raw持久ext4单样本在默认2 GiB Runtime内以65.03 MiB声明峰值完成，关闭容量/资源合同；[组件验证记录](docs/PAGED_FULLTEXT_COMPONENT_VERIFICATION.md)仍保留偏斜/并发/故障、物理HDD 30样本和原生ARM64门禁。

[ADR-0083](docs/adr/0083-governed-external-index-build.md) 已冻结超内存索引构建SPI、HDD顺序spill/多轮归并、容量与内存合同、失败原子性和双原生架构门禁。通用API、本地同设备受治理workspace、逐I/O/contract/panic清理以及Runtime build/publish预算事务已经实现；分页向量Provider已声明External，完整producer在I/O前重算冻结plan绑定，以受限chunk、固定fan-in多轮归并、layout/可选branch scratch流式生成data、directory和metadata，三份final均复核后才删除scratch，空输出保持零scratch。run reader固定为文件头/尾各一次及每页两次调用；最终data使用单记录有序cursor与流式tenant-location sink，最终归并内联常数级plan，layout/final两遍复核完整data、location及统计摘要。Raw/LZ4/Zstandard的持久工作区build→同步发布→Manifest→VerifiedRange reopen→查询E2E已通过；direct/hierarchical多leaf目录及完整非空三文件与Buffered逐字节一致，计划篡改在source消费和I/O前拒绝。Engine现用独立两遍惰性source计算精确shape并逐条投影，不收集全量delta；同步发布、range-open/verify、head catch-up成功后才提交Ready Catalog，激活、查询、重启E2E断言External admission。Store在staging前执行一次受治理可用空间观测，并对同device identity并发外部任务共享保守RAII预留；空间拒绝发生在source与I/O前，指标报告当前/峰值/准入/拒绝且完成后归零。Runtime另累计只含成功发布收据的source/output、spill/merge、scratch峰值、final字节及成功/失败墙钟；Store返回经合同复核的单workspace scratch write/open/read/remove calls、逻辑字节和final writes，不受并发查询污染。[External构建验证记录](docs/EXTERNAL_INDEX_BUILD_VERIFICATION.md)的1,000×64、六case×30持久虚拟盘smoke证明180次账本守恒与跨codec查询一致；因输入仅771,000 B、单run、warm Virtual Disk而不视为超内存/HDD认证。WAL/Outbox、备份目标、Storage维护/导入输出及索引generation增长已由ADR-0104～0107接入同一设备账本；超内存/并发证据、物理HDD和原生ARM64证据仍未完成。scratch v1保持Raw分页并复用共通可硬件加速IEEE CRC，最终页复用Raw/LZ4/Zstandard注册表；未经持久HDD消融不会默认启用scratch压缩、自定义SIMD、io_uring或Direct I/O。

[ADR-0093](docs/adr/0093-external-build-lifetime-capacity.md)进一步把External的scratch单项硬帽、final单项硬帽和生命周期同时占盘上界分离。Store在staging前按workspace上界做同设备预留，并在每次写入前用emitter声明值失败关闭；实际workspace并发峰值进入收据与Runtime指标。[ADR-0095](docs/adr/0095-external-output-shape-proof.md)已增加可扩展的常量空间External profiler、Analyzer输出shape SPI和source-bound Projection：Engine在既有权威shape pass中生成证明，Runtime校验Provider/config/source绑定，分页全文按主run、目录run与final生命周期计算较紧上界，builder重算摘要及实际展开量后才允许发布；没有Projection的Provider继续使用兼容的旧输入估算。[clean-tree 1m报告](docs/performance-reports/2026-09-13-paged-fulltext-output-shape-1m.json)与旧基线的三文件、run-chain和查询摘要完全一致，workspace计划由50.06 GB降至7.50 GB并覆盖1.22 GB实际峰值。[ADR-0096](docs/adr/0096-external-projection-adversarial-capacity-gate.md)又完成四类20k偏斜输入与双10k并发容量门禁：hot case实际30个spill run，证明旧输入估算的19-run硬帽不安全；绑定Projection覆盖实际构建，双任务容量permit确定性重叠且结束归零。[ADR-0097](docs/adr/0097-bounded-distinct-term-projection.md)以共享token scanner和每文档有界exact distinct tracker收紧主/目录证明，并把shape临时内存接入共享父池；[clean-tree复测](docs/performance-reports/2026-09-13-paged-fulltext-distinct-projection-adversarial.json)保持所有制品与查询摘要不变，将hot、多语言和双并发计划分别降低48.34%、95.29%和48.22%，多语言计划/实际降至6.68倍。[ADR-0098](docs/adr/0098-projection-shaped-external-run-memory.md)进一步只在整段charge可证明装入时缩小run buffer；[复测](docs/performance-reports/2026-09-13-paged-fulltext-run-memory-adversarial.json)保持大输出计划与全部输出不变，将Delete/Noop workspace计划降低54.88%且run/pass不增加。物理HDD、受控cold-cache和原生ARM64仍未关闭。

[ADR-0099](docs/adr/0099-paged-fulltext-external-failure-matrix.md)已把真实分页全文builder与本地Store组合到专项故障矩阵：13个source/scratch/final可恢复错误和1个unwind分支均保持旧generation可查询、新generation不可见、staging无残留及内存/容量归零，随后健康generation可再次发布。该证据补齐组件故障原子性，不冒充真实断电或物理HDD认证。

[ADR-0100](docs/adr/0100-paged-fulltext-build-stage-metrics.md)把分页全文External构建拆成plan复核、source spill、source merge、目录布局、目录merge和final发射/复核/回收六个低频阶段账本，并经既有`paged_fulltext_io`快照透传到Engine。真实多run健康、13个可恢复错误和unwind分别验证完成、失败归因与不伪造Result语义；计量不进入逐document/page热循环。两轮clean-tree持久虚拟ext4的30对开关消融保持全部制品与I/O账本相同，CPU区间上界0.897%/0.850%通过单项门槛；逐样本阶段分布把wall长尾定位到final耐久写及Provider外Store/Manifest发布，但第二轮wall P95仍回归10.75%，组合门禁失败。当前指标只用于诊断，须在独占runner和指定物理介质复测，不构成性能收益或物理HDD认证。

[ADR-0101](docs/adr/0101-external-build-durable-io-tail-attribution.md)继续复用生产governor的data/metadata、wait/service账本做第三轮30对归因：每次1,941个data、35个metadata请求与105,558,123字节在开关两侧完全相同，wait和错误/残留为零。CPU区间上界0.654%通过但100 Hz P95量化回归2.13%；wall P95仅回归0.20%，配对区间上界仍5.05%失败，device-service P95两侧接近且无固定长尾方向。因此CPU需以schedstat纳秒复测，wall需独占物理介质认证，不应凭虚拟盘结果引入额外SIMD、压缩、Direct I/O或`io_uring`。

[ADR-0102](docs/adr/0102-linux-thread-cpu-nanosecond-gate.md)已用严格的Linux当前线程schedstat纳秒替代100 Hz ticks参与CPU裁决。clean-tree 30对的精确CPU区间上界1.347%、P95回归2.942%，仍未通过；wall一次3.564 s长尾对应3.125 s device service与3.132 s final，但CPU仅476.29 ms且wait为0。现阶段保留生产阶段指标，但开销认证必须转移到独占物理介质及固定电源/频率runner，不筛除长尾、不放宽阈值，也不据此启用额外SIMD、压缩、Direct I/O或`io_uring`。

[ADR-0094](docs/adr/0094-paged-fulltext-codec-performance-gate.md)定义分页全文Raw/LZ4-fast/Zstandard-level1在重复与多样文本上的100k×30交替门禁，统一记录构建、VerifiedRange open、四类查询、CRC/codec逻辑工作量、process I/O和结果摘要。clean-tree x86-64持久ext4的180次矩阵已通过正确性与账本，但重复文本查询回退和多样文本节省/构建门槛分别拒绝两种候选成为默认；physical read接近零，物理HDD及原生ARM64仍未认证，Raw默认不变。

[ADR-0084](docs/adr/0084-coalesced-deferred-group-metadata.md) 已实现 Columnar v3 minor-1 的校验绑定 metadata-prefix、minor-0 兼容读取和受父预算约束的连续 tail read。无 membership 的新文件每组 deferred source call 从6次降为3次，旧文件继续走显式兼容路径；full reader会独立复核声明长度，伪造长度、未知版本、CRC/shape、内存拒绝与重试均失败关闭。LocalStorage/Engine公开新旧group及metadata bytes指标；页格式、压缩算法、CRC-32/IEEE多项式、payload延迟校验和I/O backend均未改变。[持久虚拟 ext4 A/B](docs/STORAGE_METADATA_PREFIX_VERIFICATION.md)已证明精确调用/字节下降且 8/9 个配对时延区间改善；物理HDD、cold cache、完整数据库、原生ARM64和长稳证据仍保持开放，也不据此启用adaptive压缩、自定义SIMD、`io_uring`或Direct I/O。

[ADR-0075](docs/adr/0075-bounded-page-coalesced-point-batch.md) 增加有界 `get_rows`：快照层保留输入顺序与重复 ID，文件视图按 Delta→Run→Base 和 tombstone 规则选择唯一 winner，列式层对同 group 权威 metadata 单读，并仅合并实际请求的相同/相邻 payload page；稀疏请求不跨未请求 gap。行数、保守物化峰值和 deadline 均在读取前或批次边界 fail closed，现有单点 `get_row` 保持独立路径。[批量点查验证记录](docs/STORAGE_POINT_BATCH_VERIFICATION.md)给出持久 ext4 的 30 对 A/B、调用计数与适用边界；结果证明热缓存下消除了重复工作，但不替代物理 HDD、并发维护或 ARM64 性能认证。

[ADR-0076](docs/adr/0076-manifest-bound-deferred-segment-open.md) 将“Manifest 绑定的 v3 metadata open”与“当前介质 full verify”分开：普通 storage 重开验证文件/group/列/page 目录和完整 authority metadata，但不读取/解压 payload body；命中页仍执行 encoded/decoded CRC，`Database::verify`、备份复制/读回和显式 scrub 仍全量重算。Run 外层在一次顺序扫描中同时计算外层与 inner identity，避免第二次 inner 深度解码；组内元数据读按物理偏移单调前进。状态与 `/metrics` 明确区分 full/deferred。[验证记录](docs/STORAGE_DEFERRED_OPEN_VERIFICATION.md)的持久 ext4 warm A/B 显示 16/128-group source bytes 约为 full 的 0.94%/0.94%（Raw）和 1.25%/1.24%（adaptive），但调用次数增加且 physical read 为零，因此不宣称物理 HDD cold-start、完整 Engine RTO 或 ARM64 性能已认证。

[ADR-0059](docs/adr/0059-process-resource-governor-and-device-io-admission.md) 已接入父子 retained-memory 基础层、storage memtable 子池和 Base/Run positioned-read 的按设备准入；[ADR-0060](docs/adr/0060-governed-stream-io-and-durability-boundaries.md)增加复用的有界顺序读写/metadata adapter，并接入 storage Manifest、WAL 与 recovery pack 的读写、同步、发布和回收主路径。[ADR-0061](docs/adr/0061-governed-recovery-pack-and-explicit-io-context.md)使 Engine 的启动恢复、checkpoint/verify 与 backup validation 显式分类；[ADR-0062](docs/adr/0062-governed-backup-copy-and-device-roles.md)继续接入实际 backup source read、destination write/readback、Manifest 和目录屏障，并提供可分离源/目标设备的 `BackupIo`；[ADR-0063](docs/adr/0063-governed-index-artifacts-and-scoped-context.md)接入索引制品 publish/open/export、同步、隔离和回收，并以作用域区分启动恢复、维护与备份；[ADR-0064](docs/adr/0064-governed-engine-root-metadata.md)治理数据根、稳定锁和 FORMAT/CURRENT 的读写耐久边界，并使正确的半初始化前缀可安全续接；[ADR-0065](docs/adr/0065-device-identity-registry-and-runtime.md)以可共享 runtime、可扩展 identity resolver 和有界 registry 让同设备多库共享总额度，并自动区分备份目标设备；[ADR-0067](docs/adr/0067-governed-page-codec-session-memory.md)把 Columnar eager/lazy/writer 与 recovery pack 的 codec session 纳入同一父级内存账本；[ADR-0068](docs/adr/0068-parent-governed-columnar-read-cache.md)把 row-group/filter resident cache 和 transient full-group decode 接到同一父池；[ADR-0069](docs/adr/0069-parent-governed-source-and-lazy-extent-memory.md)把非 resident source、lazy metadata/extent/page scratch 接到相同父池；[ADR-0070](docs/adr/0070-governed-streaming-columnar-writer-memory.md)继续治理 writer row owner、目录容量、列/页/filter scratch 和摘要缓冲，拒绝与 unwind 由 RAII 精确释放；[ADR-0071](docs/adr/0071-governed-storage-publication-durability.md)把 Base/Run staging、storage Manifest 和启动恢复 seal 的 create/write/sync/link/rename/remove/目录屏障统一纳入 caller-owned 设备治理；[ADR-0072](docs/adr/0072-governed-bounded-storage-metadata-lifecycle.md)再把 storage root/source 校验、64-entry 有界目录量子、单遍 generation、容量统计及 orphan/quarantine/reclaim 纳入相同设备治理，并按 commit-recovery、maintenance、bulk 明确分类；[ADR-0073](docs/adr/0073-parent-governed-streaming-directory-memory.md)把派生统计改为 `O(64)` 流式 fold，仅让启动/回收 preflight 保留受父池计费的完整集合；[ADR-0074](docs/adr/0074-operation-scoped-storage-capacity-inventory.md)再让一次 freeze/compaction/checkpoint 内的全部输出共享单遍 root+quarantine 容量/generation 清单，后续按实际输出常数时间推进，不增加持久账本。四类工作采用有界加权轮转，CLI 可配置 operation/byte/request/queue/deadline/weights，`/metrics` 暴露源设备及逐 identity 的排队、在途峰值、等待/服务和完成/失败/取消计数，以及 output inventory scan/admission/reuse。Engine State、调用方最终行/payload 和其他尚未接入组件的 path metadata 仍待治理；Provider 索引已通过 ADR-0081 接入同一父池。软件完成字节不等于物理 HDD I/O，复杂 RAID/LVM 必须注入实际拓扑映射。[Storage 发布验证记录](docs/STORAGE_PUBLICATION_VERIFICATION.md)、[Storage 元数据验证记录](docs/STORAGE_METADATA_VERIFICATION.md)、[Storage 目录内存验证记录](docs/STORAGE_DIRECTORY_MEMORY_VERIFICATION.md)与[Storage 容量清单验证记录](docs/STORAGE_CAPACITY_INVENTORY_VERIFICATION.md)保存持久盘 A/B、故障门禁和未完成的物理 HDD/ARM64 边界。

[I/O Governor 验证记录](docs/IO_GOVERNOR_VERIFICATION.md)保留三轮相同持久文件的 production 30 对原始样本。无竞争原子快路径把 32 KiB 热缓存 fixed-cost 回归由 +57.54% 降至 +14.40%，约 167 ns/请求；该组件结果仍未达到低层 3% 门槛，且不是冷读或物理 HDD 认证。完整点查、维护干扰、恢复/备份、ARM64 与真实 HDD 门禁继续为未完成。

[ADR-0054](docs/adr/0054-wal-failure-atomicity-rotation-and-read-only-verification.md) 将 WAL 写入/同步/轮转不确定性统一隔离，支持完整 vectored 追加、单遍摘要恢复、只读 WAL 校验和可配置段目标；已有库缺失日志不会被重建成空库。根初始化使用内核文件锁，升级旧 PID 锁版本必须先停服务。实际故障覆盖、性能与旧格式限制见 [WAL 验证记录](docs/WAL_RECOVERY_VERIFICATION.md)。

[ADR-0055](docs/adr/0055-checksummed-wal-v2-and-atomic-legacy-cutover.md) 的 WAL v2 增加独立帧头 CRC 和连续提交序号，每帧多 12 字节、不增加同步次数。旧分段 WAL 可读，首次新写入原子切换；旧二进制拒绝新 Manifest，降级须恢复升级前备份。旧格式无法区分的损坏/不完整 payload 尾部保留并报错，不自动丢弃。兼容性、双原生门禁与成本见 [WAL v2 验证](docs/WAL_V2_VERIFICATION.md)；这不代表真实 HDD 或全产品认证已完成。

[ADR-0049](docs/adr/0049-certified-temporal-point-routing.md) 用不可变文件读视图绑定已验证提交区间：点查命中 memtable 或较新 Run 后停止读取旧来源，同文件长版本链逆序定位；旧快照继续 pin 原文件。

[ADR-0051](docs/adr/0051-bounded-range-sources-and-coverage-preserving-coalescing.md) 将每个完整 ResourceID 的持久增量来源限制为默认 soft=4/hard=8。独立范围规划器选择保留全历史、时间连续的有界归并，并计量输入/输出与维护耗时；无法维护时停止发布超限文件，必要时在 WAL 前返回可重试背压。Base 与活跃 memtable 各另计至多一个来源，这不是设备 I/O 次数上限。旧库超过限额时须显式提高配置执行校验、备份和 checkpoint；真实 HDD 性能认证仍未完成。

[ADR-0052](docs/adr/0052-range-local-checkpoints-and-spatial-coverage.md) 增加完整物理键半开范围的局部 checkpoint：Manifest v5 分开保存范围水位与全库连续提交覆盖，复用冷 Base，流式搬迁目标版本并重写残余 Run，保留全部历史和空提交覆盖。`checkpoint-range --start <inclusive-storage-key> --end <exclusive-storage-key> --through <commit>` 是独立管理命令；它不接受未编码的 tenant 对象 ID，也不授权 WAL 截断。范围全部列同步推进；独立列组水位、热度自动调度与完整生产认证仍待完成。接口、限额与证据边界见[局部维护说明](docs/RANGE_CHECKPOINT_VERIFICATION.md)。

[ADR-0050](docs/adr/0050-partitioned-membership-filters-and-shared-read-cache.md) 增加可注册的完整键成员过滤算法和共享有界过滤缓存。`--point-filter blocked-bloom-12` 显式开启新文件的分区过滤；默认 `off`。过滤器包含删除和历史版本，打开时与权威行核对，按需读取同时验证 CRC 与内容摘要；预算不足回到权威读取。热缓存收益不能代替冷过滤页、构建/恢复成本和真实 HDD 验收。

[分区过滤验证记录](docs/PARTITION_FILTER_VERIFICATION.md) 保留 14 份持久文件性能报告：预热过滤缓存可使测试中的最坏缺失点查读取 17→0，但冷过滤页命中增加 I/O，构建/打开和部分命中路径存在回归，尚未达到全面性能启用门槛。

[范围来源预算验证记录](docs/RANGE_SOURCE_VERIFICATION.md) 的 Raw/adaptive 对照在不启用过滤时将缺失点查读取 17→5，并保留文件形成耗时约 2.70×/2.18×、历史读取次数回归及全部原始样本。这是有成本的资源上限，不是实际 HDD 或全面性能认证。

存储点查的跨版本延迟读取和缓存策略见 [ADR-0044](docs/adr/0044-mvcc-point-selection-before-payload-reads.md)，持久文件对照原始样本见 [性能报告](docs/performance-reports/2026-09-09-point-final.json)。[ADR-0045](docs/adr/0045-logical-object-authority-and-history-migration.md) 已接入 Resource 点查/搜索与 Claim 当前/历史列表的文件快照权威读取，并迁移旧库的 Resource/Claim 完整历史。其他查询、GraphRAG、索引构建和恢复仍依赖 Engine 内存状态；全进程预算及超内存服务尚未完成，精确边界见[需求追踪表](docs/REQUIREMENTS_TRACEABILITY.md)。

```bash
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-targets
./scripts/test-e2e.sh
# 对已由另一 CPU 架构生成并下载的 backup 执行互换校验
./scripts/test-portable-backup.sh <backup-directory>
./scripts/bench.sh
target/production/cognivium-valid-time-statistics-bench --data-dir <empty-dir> --records 100000 --plan-iterations 100 --execute-iterations 100
target/production/cognivium-graph-access-bench --data-dir <empty-dir> --records 100000 --query-iterations 100 --oracle-iterations 10
target/production/cognivium-columnar-storage-bench --data-dir <empty-dir> --records 100000 --point-iterations 1000 --scan-iterations 5 --payload-bytes 128 --freeze-rows 10000 --compaction-fan-in 4
```

持久 BM25/ANN/Claim 图 generation 目前必须由 system 管理身份显式 build/activate；默认精确或权威 provider 是正确性 oracle 和小数据降级路径。未完成目标数据规模和目标介质容量认证前，不应把本仓库的 smoke benchmark 当作容量承诺。

模块化详细设计与 Index SPI 见 [docs/DESIGN.md](docs/DESIGN.md)、[docs/INDEX_SPI.md](docs/INDEX_SPI.md)、[docs/STORAGE_ENGINE_V2_DESIGN.md](docs/STORAGE_ENGINE_V2_DESIGN.md)、[docs/SCALAR_INDEX_DESIGN.md](docs/SCALAR_INDEX_DESIGN.md)、[docs/GRAPH_INDEX_DESIGN.md](docs/GRAPH_INDEX_DESIGN.md)、[docs/PERSISTENT_RETRIEVAL_INDEX_DESIGN.md](docs/PERSISTENT_RETRIEVAL_INDEX_DESIGN.md)、[docs/ARTIFACT_LIFECYCLE_DESIGN.md](docs/ARTIFACT_LIFECYCLE_DESIGN.md)、[docs/INDEX_SELF_HEALING_DESIGN.md](docs/INDEX_SELF_HEALING_DESIGN.md) 和 [docs/RESOURCE_MEMORY_DESIGN.md](docs/RESOURCE_MEMORY_DESIGN.md)。威胁边界与验证证据见 [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)、[docs/ASSESSMENT.md](docs/ASSESSMENT.md)、[docs/TESTING.md](docs/TESTING.md)、[docs/OPERATIONS.md](docs/OPERATIONS.md) 和 [docs/REQUIREMENTS_TRACEABILITY.md](docs/REQUIREMENTS_TRACEABILITY.md)。

关系端点真实索引 seek 的物理计划、整组回退与模块边界见 [ADR-0016](docs/adr/0016-relationship-endpoint-index-seeks.md)；统计原子增量、Claim exact 倒排和统计读取复杂度见 [ADR-0017](docs/adr/0017-atomic-in-place-statistics-deltas.md)、[ADR-0018](docs/adr/0018-memory-exact-postings.md) 与 [ADR-0019](docs/adr/0019-indexed-statistics-reads.md)；精确十进制数值范围、同字段上下界合并、valid-time 有序聚合、增广区间访问、typed scalar 有序统计和 prefix typed range seek 契约见 [ADR-0020](docs/adr/0020-typed-numeric-range-codec.md)、[ADR-0021](docs/adr/0021-merged-range-access-constraints.md)、[ADR-0022](docs/adr/0022-exact-valid-time-statistics.md)、[ADR-0023](docs/adr/0023-augmented-temporal-interval-index.md)、[ADR-0024](docs/adr/0024-typed-scalar-ordered-statistics.md) 和 [ADR-0025](docs/adr/0025-prefix-range-seek-and-candidate-collector.md)。持久 Claim CSR/CSC provider、typed graph delta、稳定遍历和完整降级契约见 [ADR-0026](docs/adr/0026-persistent-csr-csc-graph-provider.md)；列式 Base、WAL 派生 DeltaStore、批量 MVCC merge、持久 run/compaction、lease-aware 物理回收及 multi-Base 流式 checkpoint 设计见 [ADR-0027](docs/adr/0027-columnar-base-and-delta-store.md)、[ADR-0028](docs/adr/0028-persistent-delta-runs-and-tiered-compaction.md)、[ADR-0029](docs/adr/0029-storage-file-leases-quarantine-and-space-admission.md) 和 [ADR-0030](docs/adr/0030-streaming-multi-base-checkpoint.md)；x86-64/ARM64 同级支持、SIMD/高级算法、可选异步 I/O 与精细性能门禁见 [ADR-0031](docs/adr/0031-cross-architecture-performance-and-io-acceleration.md)，有界缓存、选择性点查、流式 compaction、数据库级 cache 所有权、有序 group seek、跨架构 backup互换、Base/Delta文件输出、共享region、文件随机访问source与MVCC安全延迟物化见 [ADR-0032](docs/adr/0032-bounded-row-group-cache.md)、[ADR-0033](docs/adr/0033-selective-columnar-point-read.md)、[ADR-0034](docs/adr/0034-streaming-delta-compaction.md)、[ADR-0036](docs/adr/0036-database-wide-decoded-row-group-cache.md)、[ADR-0037](docs/adr/0037-ordered-row-group-directory-seek.md)、[ADR-0038](docs/adr/0038-cross-architecture-backup-interchange-gate.md)、[ADR-0039](docs/adr/0039-file-backed-segment-output.md)、[ADR-0040](docs/adr/0040-file-backed-delta-run-output.md)、[ADR-0041](docs/adr/0041-shared-immutable-byte-regions.md)、[ADR-0042](docs/adr/0042-file-backed-random-access-segment-source.md) 和 [ADR-0043](docs/adr/0043-extensible-column-directory-and-late-materialization.md)。

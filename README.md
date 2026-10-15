# CogniviumDB

CogniviumDB 是面向 Agent 的证据优先知识数据库。它把实体、原子事实、证据、来源、双时态和检索轨迹放在同一提交序列中，为应用提供可恢复、可审计、可复现的知识读写服务。

Retention构建新增显式可选的有界耐久合批，冻结原存储与资源限额，最终
文件全部同步完成后才发布Manifest。默认仍逐文件同步；配置、124项相关
验证及尚未完成的性能/生产门禁见[说明](docs/RETENTION_PUBLICATION_POLICY_VERIFICATION.md)。
真实Engine三类各30对测量已完成：空表/驻留关系有收益，外排区间跨零且
P95回退，整体数值门槛未通过，默认不变；完整样本、RSS及硬件边界见
[配对验证](docs/RETENTION_PUBLICATION_PAIRED_VERIFICATION.md)。
可重算中间run现已增加provider-neutral物理观察及独立真实Engine配对裁决器；
干净production三类各30对共180 actor完整，external P95由2.175秒降至
0.766秒且95%区间为-69.33%～-64.96%，68次run sync与metadata差分、八文件
和查询恒等式成立；但两个无run控制组未过冻结回归线，运行中PSI越过上限，
数值与默认资格仍未通过。
边界和原始证据摘要见[可重算配对验证](docs/RETENTION_RECOMPUTABLE_PAIRED_VERIFICATION.md)。

Retention目录已增加Engine/HTTP有界分页、单代metadata和health读取，要求
专属`retention.read`及system scope，续页绑定授权身份，输出保留父内存费用。
用法见[公共读取](docs/RETENTION_PUBLIC_READ.md)，范围与真实daemon重启证据见
[验证](docs/RETENTION_PUBLIC_READ_VERIFICATION.md)。Rust SDK与默认关闭的MCP
管理读取已接线并通过真实daemon专项，见[客户端验证](docs/RETENTION_CLIENT_MCP_VERIFICATION.md)。
Python sync/async与TypeScript已增加精确整数、有界typed读取并通过真实daemon
重启专项，见[跨语言读取验证](docs/RETENTION_LANGUAGE_SDK_VERIFICATION.md)。
Go/Java新增读取也已专项交付，见[验证](docs/RETENTION_GO_JAVA_VERIFICATION.md)。
Retention历史/live/Building/config总量已增加有限硬限制，登记WAL前拒绝超额，
恢复校验最终状态，配置见[目录容量说明](docs/RETENTION_CATALOG_LIMITS.md)。
Rust/HTTP已新增公开登记Building及显式fail，要求`retention.manage`和system
scope，服务端冻结head/分配代号；同key保留原收据，见[管理写说明](docs/RETENTION_REGISTRATION_FAILURE.md)
和[专项验证](docs/RETENTION_REGISTRATION_FAILURE_VERIFICATION.md)。嵌入式Rust已实现
固定源build→Ready、原生故障/中断重试，见[构建说明](docs/RETENTION_BUILD_READY.md)
及[验证与历史失败](docs/RETENTION_BUILD_READY_VERIFICATION.md)。后续源回放预检消除
耗尽预算请求的额外工作区I/O，当前候选runtime默认并发29项及相关L2通过，见
[最新验证](docs/RETENTION_REPLAY_PREFLIGHT_VERIFICATION.md)；历史间歇根因不据此全部关闭。
HTTP build已接入有界blocking调度、原期限/幂等及独立物理失败进展，并通过
真实daemon审计/TERM重启专项，见[HTTP构建](docs/RETENTION_HTTP_BUILD.md)及
[验证](docs/RETENTION_HTTP_BUILD_VERIFICATION.md)。Rust SDK与默认关闭的MCP
register/build/fail已通过真实进程权限/进展/审计/TERM重放专项，见
[调用指南](docs/RETENTION_MANAGEMENT_CLIENT.md)及[验证](docs/RETENTION_MANAGEMENT_CLIENT_VERIFICATION.md)。
Python sync/async与TypeScript三项typed管理写及独立进展也已通过实际客户端
到daemon/审计/TERM重放专项，见[验证](docs/RETENTION_LANGUAGE_MANAGEMENT_VERIFICATION.md)。
Go/Java三项管理helper及Java模块化单次传输也已通过本机真实进程/重启专项，
见[客户端验证](docs/RETENTION_NATIVE_MANAGEMENT_VERIFICATION.md)。嵌入式Rust新增
原生activate/rollback及实例绑定前缀证明的增量追赶，见[调用说明](docs/RETENTION_NATIVE_LIFECYCLE.md)。
原生专项与后续默认并发132项通过；有界驻留排序复用原预算/duplicate内核，
只让完整单run免去外排，小输入同步工作减少而最终制品耐久校验不变。
原HTTP构建超时/管理写408失败保留；后续有界调度与HTTP/五SDK/MCP的
activate/rollback已专项交付，最新Go/Java显式CAS及原请求持久化见
[580不同用例验证](docs/RETENTION_GO_JAVA_SWITCH_VERIFICATION.md)。读取、管理写、
切换及TERM的14项真实合同已接常规集成门禁，并通过正常服务特性的dev组合，
见[组合验证](docs/RETENTION_CONTROL_CLIENT_GATE_VERIFICATION.md)。嵌入式Rust与
HTTP新增每次真实读取的代际FullArtifact scrub，明确只证明不可变base，不
安装/修复/清除fence，见[用法](docs/RETENTION_GENERATION_SCRUB.md)。HTTP单元
113不同合同通过，并将常规inventory扩为15项，完整15项组合尚待L3；
见[HTTP验证](docs/RETENTION_HTTP_SCRUB_VERIFICATION.md)。原相关L2两项期限
失败仍开放，原参数诊断通过不能替代根因修复。Rust SDK/MCP新scrub也已通过
[137不同合同专项](docs/RETENTION_SCRUB_CLIENT_VERIFICATION.md)，常规inventory
进一步扩为16；Python sync/async与TypeScript新scrub也已通过
[327不同合同专项](docs/RETENTION_LANGUAGE_SCRUB_VERIFICATION.md)，inventory现为17，
当轮完整17项组合待L3；Go/Java新scrub现已[专项交付](docs/RETENTION_GO_JAVA_SCRUB_VERIFICATION.md)。
HTTP及Rust SDK/MCP已增加有界规划、显式回收与Failed废弃，见
[客户端指南](docs/RETENTION_RECLAMATION_CLIENT.md)及
[161不同合同专项](docs/RETENTION_RECLAMATION_CLIENT_VERIFICATION.md)。Python同步/异步
和TypeScript三个helper及完整请求持久化也已[专项交付](docs/RETENTION_LANGUAGE_RECLAMATION_VERIFICATION.md)，
见[语言使用指南](docs/RETENTION_LANGUAGE_RECLAMATION.md)。常规process inventory
0466当轮22；Go/Java三个新helper、完整持久化及跨客户端/TERM也已
[839不同合同专项交付](docs/RETENTION_GO_JAVA_RECLAMATION_VERIFICATION.md)，见
[指南](docs/RETENTION_GO_JAVA_RECLAMATION.md)。0466相关五链通过，完整22项组合
仍待稳定L3。嵌入式Rust现已增加持有真实实例/读lease/累计预算的公开catch-up，
支持suffix推进、直接激活/回滚和不写WAL的Active刷新，见
[原生指南](docs/RETENTION_NATIVE_CATCH_UP.md)及
[339不同合同专项](docs/RETENTION_NATIVE_CATCH_UP_VERIFICATION.md)。新增40场WAL/
66场真实进程及当前普通daemon三相关E2E通过。HTTP现已增加真正跨请求的
准备/status/advance、prepared激活/回滚、Active刷新与等待实际释放的取消，
见[HTTP指南](docs/RETENTION_HTTP_CATCH_UP.md)。最新[验证](docs/RETENTION_HTTP_CATCH_UP_VERIFICATION.md)
为380不同通过（25新/355相关），**另1项关联构建期限回归失败开放**，不能
称完整L2通过；HTTP91、新40 WAL和当前普通daemon新旧四E2E通过。常规
0468当轮inventory23，五SDK/MCP追平helper当时尚缺。[后续测试侧诊断](docs/RETENTION_PREPARED_DEADLINE_DIAGNOSTIC.md)
在原默认并发195通过/1失败；原失败未复现，另一个持久化构建在原10秒下
publish-open到期并清理失败。两条失败分别开放，相关L2仍未全绿；生产代码未改。
[同步诊断](docs/RETENTION_PUBLISH_SYNC_DIAGNOSTIC.md)现已补齐可关闭的阶段关联，
23项专项通过，但隔离未复现原并发慢尾，不能当成根因修复或性能改善。
Rust SDK/MCP现已接通追平七入口，覆盖跨客户端推进/消费、Active刷新、取消
及TERM后原key确认，见[使用](docs/RETENTION_CATCH_UP_CLIENT.md)和
[181不同合同/六真实链专项](docs/RETENTION_CATCH_UP_CLIENT_VERIFICATION.md)。
Python同步/异步与TypeScript七helper也已专项交付，见
[指南](docs/RETENTION_LANGUAGE_CATCH_UP.md)及
[431不同合同/四真实链](docs/RETENTION_LANGUAGE_CATCH_UP_VERIFICATION.md)。
Go/Java七helper也已接线，见[指南](docs/RETENTION_GO_JAVA_CATCH_UP.md)及
[1045不同合同/六真实链](docs/RETENTION_GO_JAVA_CATCH_UP_VERIFICATION.md)。
inventory现26；完整26组合、历史间歇根因、
最新production/L3及原全部非功能认证仍开放，不将专项交付等同生产完成。
Active重开已有每DB非排队共享准入及error/unwind清理，见[专项验证](docs/RETENTION_OPERATION_ADMISSION_VERIFICATION.md)；
原生build/Ready已复用同一准入；不将此基础等同完整网络生命周期或生产认证。
完整生命周期写控制、双原生/物理HDD等生产认证仍未完成，不将局部交付称为
全产品生产就绪。

图分析格式 v2 已接通模块化生产 External 流水线：受治理 run/merge、全局 ordinal 双路 join、磁盘 PageRank/PPR/WCC/社区/中心性/相似度、逐 tenant 有界执行、score/membership 在线 compaction、六文件写后全量回读与 control 封印，以及连续 extent 的 verified range-open/query。[ADR-0206](docs/adr/0206-engine-graph-v2-lifecycle-integration.md)进一步将V2注册到正式Engine与OpenAPI，完成build/activate、stale维护重建、查询I/O硬预算、restart和backup/restore，同时保留V1代际兼容。CRC-32 通过同字节格式的 x86-64/ARM64/portable runtime dispatch，页压缩由版本化 Raw/LZ4/Zstandard registry 提供；`io_uring`、Direct I/O、额外 SIMD 或默认 codec 切换仍必须由目标物理 HDD 与双原生架构 A/B 证明，不使用 `/tmp`/tmpfs 或 warm 虚拟盘结果替代。实现边界和开放门禁见[图分析验证记录](docs/GRAPH_ANALYTICS_VERIFICATION.md)。

存储查询层已提供 Manifest-bound typed 物理候选剪枝，以及跨 Base/Run/delta 的固定快照 MVCC winner 解析和当前 projector/predicate 权威复算；旧格式或能力不匹配文件自动进入完整 authority-ID 补集。候选、物化、投影器与结果内存均受共享硬预算和 deadline 约束。存储层另提供绑定 snapshot、Manifest、registry 与完整查询摘要的不透明 continuation，以逐 group lower-bound 和全局 K+1 有界窗口避免后页重扫 HDD 前缀；它明确是 ResourceID 候选窗口，不冒充带任意排序的网络结果分页。无relationship且没有其他access path的Resource/Claim scan已在释放Engine锁后使用tenant typed候选，并重新验证authority envelope、canonical identity、历史closure、时态、全部谓词和投影；Engine 现以不超过256个候选的页串联固定快照，COUNT零行驻留、默认顺序维护全局逻辑ID Top-N、显式排序受`max_sort_rows`限制，避免把authority摘要键误当结果顺序。候选准入还通过schema/version绑定的authority key-space合同使用固定摘要物理键的严格上界，未知格式在I/O前安全回退；持久盘复测将每页候选准入由1,062,944 B降为33,145 B且分页与I/O trace不变。成功trace分开公开candidate/authority/closure及resident/source/backend/continuation证据；ADR-0273又以失败安全的observer child scope保留中断前的resident/source/backend工作，Engine和HTTP返回有界、脱敏且不含部分业务行的版本化失败收据。实现与边界见[Engine Typed 分页验证](docs/ENGINE_TYPED_PAGINATION_VERIFICATION.md)、[查询失败收据验证](docs/QUERY_FAILURE_RECEIPT_VERIFICATION.md)和[Authority Key-Space准入验证](docs/AUTHORITY_KEYSPACE_ADMISSION_VERIFICATION.md)。物理HDD/原生双架构认证状态以需求追踪矩阵为准。

[ADR-0272](docs/adr/0272-bounded-query-page-capability.md)提供`/v1/query/pages`的兼容缺省`materialized`模式：只执行一次完整查询，保留最终有序结果租约，再用tenant绑定、绝对TTL、可重放且至多保留两代的随机capability切片；显式排序、聚合、关系及Explain继续走该精确路径。[ADR-0274](docs/adr/0274-logical-order-streaming-query-pages.md)增加`streaming`与`auto`：对符合资格的单一Claim/Resource查询固定受治理的逻辑身份根和authority快照，按逻辑ID lower-bound点查，跨页累计SKIP/LIMIT、扫描预算与绝对deadline，不保留全量结果；不合格的显式请求失败关闭，auto只在源读取前回退。[ADR-0275](docs/adr/0275-advisory-ordered-index-degradation.md)进一步把逻辑目录定义为可选索引：可重试容量或水位故障不降低数据库readiness、不阻断其他索引，显式streaming稳定拒绝而auto在读取前回退；已签发会话继续使用故障前固定根，重启可从authority确定性重建。[ADR-0276](docs/adr/0276-pluggable-ordered-identity-provider-registry.md)用完整`id@version`、不可替换注册表和安装前身份/水位复核开放目录算法注入，未知实现会在创建数据目录前失败。ADR-0273的有界脱敏失败收据同时覆盖首请求和流式续页。物理HDD/原生双架构认证状态以需求追踪矩阵为准。

[ADR-0172](docs/adr/0172-engine-typed-scan-hdd-certification.md)新增模块化 Engine 级持久介质门禁：Raw/LZ4/Zstandard、Base/mixed/current/historical、可压缩/高熵、COUNT/有序投影各执行30对typed/authority交替样本，并分离logical/backend/process/leaf-device证据。入口脚本拒绝`/tmp`、tmpfs、覆盖报告和不同mount；物理认证还要求真实leaf、独占宿主、cache及HDD完整声明。[ADR-0173](docs/adr/0173-schema-identity-filtered-typed-fallback.md)以注册表/digest绑定的源身份剪掉无关 schema，保留目标 put/delete、MVCC winner 和权威复核；[ADR-0174](docs/adr/0174-verified-resident-source-schema-summary.md)进一步从打开时已校验的authority生成有界驻留摘要，在查询重读header前跳过确定无关的整组。相同mixed-current工作量中每次跳过4组/512行，candidate source由14次/65,811 B降为10次/34,901 B，authority header由6次/59,351 B降为2次/28,441 B；两轮共享虚拟盘wall时延仍有明显抖动，因此不切换默认codec，也不启用新增SIMD、`io_uring`或Direct I/O。证据与开放门禁见[Engine Typed HDD验证记录](docs/ENGINE_TYPED_HDD_VERIFICATION.md)。

[ADR-0175](docs/adr/0175-native-dual-architecture-quality-gate.md)把 x86-64/ARM64 门禁收紧为作业内核架构与Rust host双重自证，并让两个原生producer和两个跨架构backup consumer都失败关闭；[ADR-0205](docs/adr/0205-graph-v2-native-cross-architecture-artifact-gate.md)再让两端独立生成Graph Analytics V2六文件产物，要求Manifest逐字节确定并由对端执行全页语义scrub和七类查询。[ADR-0232](docs/adr/0232-generation-scrub-native-interchange-gate.md)进一步让两端产生真实Generation V2、Merkle sidecar和持久cursor，由对端从精确下一叶续扫至完整周期并保存receipt。Clippy、test和production build统一显式覆盖workspace/all-targets/all-features。交叉编译、标签模拟和本地x86结果不能替代原生ARM64，远端账户阻断也不能记为通过；证据见[双原生架构门禁验证记录](docs/NATIVE_ARCHITECTURE_GATE_VERIFICATION.md)。

[ADR-0207](docs/adr/0207-read-only-replica-write-fence.md)提供显式只读副本角色：数据库内核在任何提交、checkpoint或维护发布前统一失败关闭，verify、backup和磁盘权威快照使用独立一致读屏障；服务仍可报告读取ready，同时以metrics中的`access_mode`与`writable`区分角色。只读模式不会初始化空目录，HTTP写入返回稳定、非重试的`READ_ONLY_REPLICA`。[ADR-0223](docs/adr/0223-online-replica-generation-switch.md)进一步把安装发布锁与在线服务锁分离：服务只轮询有界CURRENT指针，变化后在blocking pool完整校验不可变候选，最后以每请求Router/Database `Arc` lease原子切换；在途请求继续读取旧generation，后续请求只看到新generation。[ADR-0224](docs/adr/0224-managed-replica-generation-reclamation.md)补齐轮询跨多代父链验证和跨进程安全回收：当前代永不删除，旧代必须先取得数据库独占锁，再经私有rename、双目录同步和可恢复删除释放空间。[ADR-0225](docs/adr/0225-replica-authenticated-manifest-chain-and-scrub.md)把Manifest认证链、namespace删除证明和完整payload scrub分层，中间祖先与回收不再反复读取未使用或待删payload。[ADR-0227](docs/adr/0227-versioned-chunk-merkle-integrity-forest.md)已冻结并实现通用分块Merkle森林内核：typed证明、版本化算法SPI、checked计划、规范sidecar、范围验证、full scrub和差异叶区间均有固定golden及逐bit损坏门禁；generation V2已接入seed/install/serve/refresh/promotion。[ADR-0231](docs/adr/0231-persistent-generation-progressive-scrub.md)进一步交付持久连续叶游标、跨批驻留sidecar/payload、独立父资源、活动代栅栏、回收lease和默认关闭的daemon调度，并完成cursor全耐久边界故障矩阵及真实daemon重启/损坏/readiness/refresh E2E；root不能冒充未读取payload已健康，物理HDD与双原生架构认证通过前不会默认启用。[ADR-0226](docs/adr/0226-externally-fenced-managed-replica-promotion.md)进一步交付受外部隔离授权约束的人工晋升：从完整CURRENT生成不可变seed，以新lineage构建可写主库，持久化`PROMOTION.json`审计，并让旧lineage package在身份层失败关闭。数据库不声称本地文件能够隔离远端旧主；部署级外部栅栏证明、自动选主、共识与自动failover仍是开放门禁。

[ADR-0233](docs/adr/0233-paged-integrity-tree-reader.md)把渐进scrub改为固定槽分页缓存和有界连续叶认证。[ADR-0234](docs/adr/0234-bounded-external-integrity-tree-builder.md)交付固定内存、无seek的逐层external builder，payload只顺序扫描一次。[ADR-0235](docs/adr/0235-hierarchical-merkle-difference-and-immutable-repair.md)将差异定位改为根向下剪枝，稀疏差异目标为`O(D log N)`，并交付相邻父链绑定的动作计划、精确资源准入及固定768-byte v3 repair workspace合同。[ADR-0236](docs/adr/0236-streaming-generation-repair-executor.md)交付Flat/Merkle复用、替换、范围patch、写后回读和混合恢复。[ADR-0237](docs/adr/0237-repair-coverage-certificate-and-publication-journal.md)进一步实现attempt-local覆盖证书、强制语义验证、`VerifyingGeneration`/`ReadyToPublish`转换，以及workspace外双槽发布journal。正常发布不重复payload强Hash，碰撞和重启各只执行一次当前尝试的完整内容证明。真实Engine适配、远端Manifest/extent、Merkle sidecar规划及一次调用恢复编排已由ADR-0260～0263交付；[ADR-0264](docs/adr/0264-merkle-range-execution-exit-recovery.md)再冻结单一下一范围写前不变量，并以36个独立进程退出case和真实HTTP稀疏range发布关闭执行恢复矩阵。[ADR-0265](docs/adr/0265-bounded-repair-publication-audit-reclamation.md)把执行计划升级到v7，以根目录固定最新审计检查点先确认终态，再经严格私有rename和三成员有界删除回收journal；journal已回收后仍可重新验证并幂等恢复。41个发布持久故障case的Error/panic/独立进程退出矩阵，以及审计损坏、特殊GC成员、认证后代迁移和256项硬上限负路径已通过。物理HDD参数裁决和双原生性能证据仍是开放门禁。

[ADR-0257](docs/adr/0257-leased-local-repair-extent-source.md)新增持读租约的本地 generation repair extent 来源，逐请求绑定 Manifest 成员身份，按预算流式返回 Flat 整成员或 Merkle 范围；两个独立受管 root 的 repair workspace 文件执行已通过。[ADR-0258](docs/adr/0258-batched-repair-extent-read-session.md)增加显式批次读会话，摊销同一批范围的 root 枚举与 Manifest 读取，Reader 可独立持有读租约；持久路径的观测元数据操作数对比已通过。[ADR-0259](docs/adr/0259-managed-generation-repair-http-extents.md)交付受管当前代的严格 HTTP extent 协议与同步流式客户端，绑定鉴权、current generation、请求/body摘要、deadline、响应头/体上限及共享transfer内存/并发账本；真实socket覆盖Flat、Merkle range、sidecar和故障响应。[ADR-0261](docs/adr/0261-managed-repair-generation-manifest-discovery.md)再增加与服务handle同代的规范Manifest发现，真实socket已组合HTTP extent、Engine收据与最终发布。[ADR-0262](docs/adr/0262-bounded-remote-merkle-repair-planning.md)以独立规划身份、预付费内存、分页basis树和逐文件source sidecar完成远端Merkle差异规划；65叶仅改2叶的真实socket测试产生2个range且目标树零写。[ADR-0263](docs/adr/0263-managed-repair-orchestration.md)把发现、规划、确定性恢复、执行、真实Engine证明和发布收敛为单一库/CLI入口；真实socket先中断extent再由独立CLI进程恢复并验证幂等调用。运营证书与完整生产认证仍未完成。

[ADR-0238](docs/adr/0238-read-only-engine-repair-semantic-verifier.md)与[ADR-0239](docs/adr/0239-immutable-storage-open-and-memory-replay.md)已交付只读WAL、索引artifact和Storage打开，以及受预算的内存WAL重放；[ADR-0240](docs/adr/0240-immutable-index-startup-integrity.md)进一步使只读候选的活动索引缺失/损坏和已回收artifact残留失败关闭。[ADR-0241](docs/adr/0241-provider-neutral-physical-inventory-binding.md)修复物理备份遗漏Memory全文索引artifact的问题，并在受管副本只读打开和安装前双向绑定provider权威清单与generation Manifest；该比较不重复payload全量Hash。[ADR-0242](docs/adr/0242-replica-zero-write-syscall-gate.md)使一次性副本验证使用现有root锁的只读共享租约，本机持久卷V2 backup→seed→独立verify已通过全线程系统调用零写入门禁和目录树对拍。[ADR-0243](docs/adr/0243-operation-scoped-device-io-and-parent-memory.md)交付共享设备域的独立操作级I/O账本、准入硬上限、同设备bootstrap路由和父内存注入，并已由真实只读Engine打开验证。[ADR-0244](docs/adr/0244-immutable-index-catch-up-capacity-degradation.md)区分已验证artifact的增量容量耗尽与完整性损坏，本机持久卷完整E2E已通过低overlay降级后的backup→seed→只读服务。[ADR-0260](docs/adr/0260-engine-repair-semantic-verifier-adapter.md)已把真实只读Engine证明接入语义收据和完整Flat repair发布/重开E2E；[ADR-0266](docs/adr/0266-repair-semantic-zero-write-certification.md)再增加持共享根租约的当前代语义认证入口、有界共通syscall审计器及双原生CI门禁。[ADR-0267](docs/adr/0267-repair-certification-resource-envelope.md)把CURRENT/Manifest/generation完整性读取纳入独立只读observer；[ADR-0268](docs/adr/0268-managed-repair-resource-receipt.md)再把完整repair的本地规划/workspace/publication读写、来源extent逻辑传输和operation父内存峰值封印到终态回执，并使幂等路径共享租约认证后零写返回。[ADR-0269](docs/adr/0269-repair-http-application-transfer-receipt.md)进一步封印Manifest/extent的HTTP应用层请求body、响应header/body、非密钥配置摘要及layer漂移门禁，同时不把应用层计数冒充完整wire。[ADR-0270](docs/adr/0270-device-identity-bootstrap-resource-ledger.md)又把repair首次设备身份解析纳入有deadline和次数上限的bootstrap capability，并将其原子采纳到operation总账；设备域建立后的候选目录解析改走同一observer的metadata permit。[ADR-0271](docs/adr/0271-repair-http-request-header-resource-receipt.md)再把显式构造Request中的Manifest/extent请求header纳入发送前硬上限、版本化transfer receipt和终态资源格式4，且不保存Bearer值。远端原生x86-64 ext4 production矩阵已证明语义认证正常、内容损坏、缺失锁和符号链接锁路径零写；Host/代理自动字段、HTTP framing、DNS/socket/TLS/TCP、普通堆、非repair入口全部直接metadata及当前提交ARM64结果仍未完成，尚不可宣称全部生产认证关闭。

[ADR-0245](docs/adr/0245-directional-operation-io-and-readonly-admission.md)为操作级设备数据请求增加读写分类，并让只读观测句柄在设备准入前拒绝写入或未分类数据请求；真实只读Engine测试的governed数据完成量全部归类为读取。Metadata系统调用、直接I/O和完整repair语义收据仍需独立认证。

[ADR-0246](docs/adr/0246-prepaid-repair-semantic-memory-capability.md)将repair语义验证的驻留额度接入已预留的父内存能力，避免重复计费，并按每次验证隔离峰值；独立内存根、低报峰值和返回后保留allocation会失败关闭。ADR-0260已接入真实Engine验证器，ADR-0266/0267已关闭x86-64语义认证零写与认证资源封套，ADR-0268继续封印完整repair的本地I/O和请求父内存峰值，ADR-0269/0271补齐当前HTTP栈可验证的应用层请求header/body与响应header/body分项，ADR-0270补齐repair与语义子操作的resolver bootstrap和后续受治理解析；普通堆、完整transport wire、非repair直接metadata及当前提交ARM64认证仍是开放门禁。

[ADR-0247](docs/adr/0247-repair-candidate-readonly-core-proof.md)接通真实候选的只读核心预检：在同一预付费内存和设备操作账本下核验receiver、候选数据namespace、Engine完整性、installed head和provider权威物理清单；本机持久卷backup→seed测试覆盖损坏、错头和低预算拒绝。[ADR-0248](docs/adr/0248-repair-representative-query-oracle.md)又加入固定head的Resource/Claim权威见证、空域证明和`Exact(id)`索引候选复核。[ADR-0249](docs/adr/0249-repair-database-authority-digest.md)将已验证格式、数据库文件身份、Engine/索引校验及查询见证绑定为版本化数据库权威摘要，不重复payload全量Hash。这仍是局部语义证明；终态本地资源组合已由ADR-0268交付，HTTP应用层分项由ADR-0269/0271交付，repair resolver两段式证明由ADR-0270交付；完整transport wire及非repair入口资源证明仍待完成。

[ADR-0250](docs/adr/0250-repair-verification-deadline-propagation.md)让repair预检的索引、Storage、到期表及WAL/pack验证共享请求绝对deadline；打开阶段和单页解码的CPU粒度仍需认证。

[ADR-0251](docs/adr/0251-replica-root-lock-owner-release.md)将副本根锁和只读验证租约改为按逻辑所有者显式释放，避免继承/克隆的文件描述符延迟关锁；本机持久卷独占/共享克隆描述符测试和8/32线程各三轮完整复制包通过。其他文件锁仍需分别审计，虚拟盘结果不充当物理HDD认证。

[ADR-0252](docs/adr/0252-owned-file-lock-lifecycle.md)把生产文件锁的获取与显式释放抽成不可克隆的共通守卫，覆盖Engine数据库锁、晋升目标锁、受管副本根/服务/代际租约、下载和镜像锁；各调用点保留原错误码和持锁边界。[ADR-0253](docs/adr/0253-unified-rust-toolchain.md)统一工作区、CI和Docker的Rust版本为1.98.1，并以静态门禁防止新增组件版本漂移；官方Rust未指定LTS工具链，历史性能报告仍保留原编译器信息。物理HDD及原生ARM64运行认证以独立门禁结果为准。

repair发布准备实现完整候选namespace身份快照、语义验证器写入检测、可恢复的`GENERATION.json.next`安装
和严格`ReadyToPublish` successor；workspace外journal经临时目录、逐文件sync、no-replace安装及双槽推进，
本地发布继续到`CurrentVisible`。崩溃重开重新验证完整内容与语义并按受限文件系统事实恢复，尚不代表
远端传输、物理HDD及双原生生产认证完成。

[ADR-0215](docs/adr/0215-replica-acknowledgement-and-package-reclamation.md)为连续复制补充耐久的必需副本集合与安全回收：确认同时绑定副本身份、lineage/source/term/seed、receiver revision、安装head和package摘要，只有全部必需副本确认后才形成最小回收水位；当前source锚始终保留，旧包通过私有GC rename、目录同步、删除和二次同步回收。控制authority受父内存、设备容量和I/O治理，随备份恢复；term变化会清空旧确认。双副本不同进度、重启、备份恢复、控制文件33项与回收12项故障已自动验证；提升隔离、旧generation外部引用证明、物理HDD和原生ARM64仍是开放硬门禁。

[ADR-0179](docs/adr/0179-parent-governed-engine-query-results.md)以共享进程父池治理 Engine 最终结果树：typed、authority fallback、index、relationship、Evidence 与有界路径统一使用先准入后投影的 collector，COUNT 零行驻留，默认顺序只保留全局 `skip+limit`，显式排序先受 `max_sort_rows` 约束；不可复制的 lease 随 response 保留到最后 owner。源码门禁禁止查询目录重新引入裸结果 `Vec` 旁路。x86-64持久ext4的4,096源行×30对CPU消融通过组合门禁；查询中间集合、调用方复制或零storage-I/O报告仍不能冒充已治理内存/HDD认证，原生ARM64仍是发布硬门禁。边界与证据见[Engine 查询结果内存验证](docs/ENGINE_QUERY_RESULT_MEMORY_VERIFICATION.md)。

[ADR-0180](docs/adr/0180-parent-governed-query-wire-buffer.md)已实现查询HTTP wire buffer的独立父池子域、精确计数后按两倍容量上界预准入的固定buffer编码，以及与最后body/bytes owner绑定的额度生命周期。配置、CLI、低额度503、并发响应竞争、精确header/字节、失败守恒和低基数指标均有自动化门禁；x86-64持久ext4的4,096行×30对CPU消融以P95 2.0604倍与1 ns/encoded-byte通过组合门禁。socket/TLS buffer、其他HTTP endpoint、客户端复制及原生ARM64认证仍不属于该结论。边界与证据见[查询 Wire 内存验证](docs/QUERY_WIRE_MEMORY_VERIFICATION.md)。

[ADR-0181](docs/adr/0181-index-failure-to-typed-authority-route.md)将可降级索引故障路由到同一固定快照的分页 typed storage authority，健康索引不承担额外 I/O，deadline、损坏和资源上限仍失败关闭；[ADR-0182](docs/adr/0182-adaptive-typed-pack-read-coalescing.md)再以独立读取策略把不超过 64 KiB 的 typed pack 合为一次受内存治理的 positioned read，保留大 pack 的三段选择性读取和未请求 extent 的 CRC 故障隔离。Engine 持久复测将 candidate source 调用稳定降低 40%；同进程 30 对因果 A/B 将单 pack 调用降低 66.67%，读取字节增加 126.76%，wall 平均改善 4.66%，95% 区间为 3.61%～5.60%。介质是 warm、非独占虚拟 ext4，默认压缩仍为 Raw，也不授权 `io_uring`、Direct I/O 或额外 SIMD；完整边界见[索引故障与 Typed Pack 验证](docs/INDEX_FAILURE_TYPED_PACK_VERIFICATION.md)。

[ADR-0185](docs/adr/0185-bounded-atomic-claim-batch-transition.md)补齐最多64项的Claim批量拒绝/失效：规范排序、逐项CAS和生命周期验证、Evidence边与storage行双预算都在WAL前完成；一个batch只使用一个commit、WAL record、authority MutationBatch、audit和Outbox。replay先验证durable envelope并以影子统计和唯一开放历史做两阶段apply，retention核对固定after-authority，epoch migration按Claim identity展开。16 Claim×30对持久ext4消融中，batch在30/30对更快，配对wall比中位数0.0543、P95 0.2211，WAL平均增长降至22.06%；设备仍是WSL2 Virtual Disk，不能替代物理HDD或原生ARM64认证。证据见[Claim批量转换验证](docs/CLAIM_BATCH_TRANSITION_VERIFICATION.md)。

[ADR-0186](docs/adr/0186-durable-contradiction-relation.md)已把Claim冲突从临时字符串提升为可恢复、可审计的双时态关系：Open/reopen/三类resolution与必要Claim状态在一个commit、WAL record和storage batch内原子提交；两个固定宽端点目录支持按Claim有界分页，再以批量点查读取关系主行。关系身份、Evidence polarity/归属、CAS、多开放关系、历史快照、迁移、checkpoint、备份、HTTP和三语言SDK均失败关闭。128关系×30对持久ext4 warm消融中，端点路径P50/P95为0.288/0.304 ms，全域扫描为0.746/0.828 ms，配对wall均值降低61.72%（95%区间61.11%～62.47%）；设备是共享Virtual Disk且physical read为0，不能替代物理HDD cold/warm或原生ARM64认证。证据见[Contradiction关系验证](docs/CONTRADICTION_RELATION_VERIFICATION.md)。Python/TypeScript 的 GraphRAG 调用现已返回运行时验证的完整 `EvidenceBundle`，包括 Claim、Evidence、冲突关系及 learned-sparse generation/watermark/degradation 来源证明；未知服务端字段通过 `raw` 保真。

[ADR-0187](docs/adr/0187-extensible-integer-block-codec.md)已实现可复用的版本化整数codec注册表、128-value FOR-BitPack/Raw64独立块、块级encoded/decoded CRC、容器强摘要、ordinal选择性解码和typed v1/v2兼容adapter。32,768值×五分布×30对持久盘A/B中，可压缩分布减少46.05%～96.05%字节，但portable完整encode/decode CPU门禁失败，random64独立容器增加3.95%，write+sync也未证明普遍改善。因此默认保持`TypedIntegerEncoding::FixedWidth`，FOR仅显式opt-in且按完整成本回退；`Auto`诚实报告portable fallback，Hardware失败关闭，不启用未经双原生/物理HDD认证的SIMD。证据见[整数块编码验证](docs/INTEGER_CODEC_VERIFICATION.md)。

[ADR-0278](docs/adr/0278-portable-rabitq-quantization.md)、[ADR-0294](docs/adr/0294-extended-rabitq-quantization.md)与[ADR-0295](docs/adr/0295-extended-rabitq-query-kernels.md)已交付可扩展量化 SPI、RaBitQ 1/4/7-bit codec/估计器、共用量化候选图和独立运行时查询内核。x86-64 AVX2 对 4/7-bit 位平面扫描的100对P50加速为4.39×/6.07×且逐结果bit-exact，production Engine 对4/7-bit使用运行时Auto内核，portable实现仍是跨架构语义oracle。分页向量当前只接受format 1.3六文件分区布局，并且只通过External build生成；普通最小配置会规范化为完整算法配置：低维、双曲或不支持近似的metric采用exact-FP32 + single-partition，高维L2/Cosine采用RaBitQ4 + centroid。显式选择保留，缺失的另一侧使用保守且相容的默认值。所有公开距离仍由唯一FP32 authority精排，overlay更新、删除和插入保持精确合并。1.0～1.2开发期reader/writer已经删除，不属于产品兼容面；版本字段与未知版本拒绝仍保留，为首次发布后的演进提供边界。实现与证据见[ADR-0328](docs/adr/0328-format-1-3-single-production-path.md)、[format 1.3单路径验证](docs/VECTOR_FORMAT_1_3_SINGLE_PATH_VERIFICATION.md)、[RaBitQ 1-bit foundation验证](docs/RABITQ_1BIT_FOUNDATION_VERIFICATION.md)、[Extended RaBitQ验证](docs/EXTENDED_RABITQ_VERIFICATION.md)和[查询内核验证](docs/RABITQ_QUERY_KERNEL_VERIFICATION.md)。默认1,000,000×64 x86-64 production持久盘容量/RSS门禁已通过；领域质量集、物理HDD cold/warm/mixed、长期fuzz、原生ARM64互产互读和长期性能分布仍是首次发布硬门禁。

[ADR-0298](docs/adr/0298-partitioned-locality-vector-cold-layout.md)现已完成第一阶段基础：独立可扩展`VectorPartitioner` SPI、不可替换registry与L2/Cosine确定性coarse-centroid provider，提供有界priority sample、规范小端强校验模型、模型绑定查询、稳定分区探测、16字节局部性key及显式内存/候选预算合同。[ADR-0299](docs/adr/0299-vector-point-route-format.md)同时交付精确point-route的强校验node/header、shape先行的正式容量/内存计划、有界流式writer、第二sort的typed cursor/wire端口、`ArtifactByteSource`批量reader与structural scrub；reader按层和物理offset调度、批内node去重，候选/I/O/deadline与内存显式受限，parent fence/count交叉验证且只返回完整成功批次；scrub以顺序I/O、节点区摘要、后序proof和leaf链证明树自身完整，但不冒充`FullArtifact`。[ADR-0300](docs/adr/0300-store-owned-seekable-artifact-scratch.md)再增加通用Store-owned可寻址scratch：容量与设备I/O受治理、禁止稀疏洞、完整读回摘要且不暴露路径，point-route typed cursor可直接作为consume-once emitter。[ADR-0301](docs/adr/0301-artifact-source-external-sort-bridge.md)进一步以O(1)只读cursor桥接受治理range source与通用External Sort run reader，复用plan摘要、record CRC和body BLAKE3而不复制排序格式；独立workspace内核已完成受内存与record数双限的spill、固定fan-in多轮归并、跨run重复拒绝、完整重开验证及scratch峰值守恒。[ADR-0302](docs/adr/0302-point-route-production-build-kernel.md)再以精确常量空间shape、规范组合计划和独立生产构建内核收口sort→tree→结构scrub→sort scratch回收，显式计算排序、tree及final-copy三个生命周期的并存上界，空输入只生成唯一空树。[ADR-0303](docs/adr/0303-partitioned-vector-config-and-runtime-registration.md)新增规范分区配置、独立partitioner registry依赖注入及Engine内置portable centroid注册，并以版本硬闸禁止当前writer发布伪1.3制品。[ADR-0304](docs/adr/0304-partition-directory-format.md)又交付分区目录的独立强校验header/node wire、双数据文件范围、数值ordinal排序、身份摘要、跨架构golden、shape先行正式计划、有界流式树、批量reader与structural scrub；writer与scrub分别证明两份数据范围从header到EOF无gap覆盖和节点区摘要，reader按层共享节点并只返回完整成功批次。完整format 1.3 producer与最终发布、数据页跨文件组合scrub、分区连续FP32/量化码布局、FP32反向交叉scrub、查询/Engine生命周期及物理性能门禁继续开放，默认路径未改变。详见[向量分区基础验证](docs/VECTOR_PARTITION_FOUNDATION_VERIFICATION.md)与[Point Route格式基础验证](docs/VECTOR_POINT_ROUTE_FORMAT_VERIFICATION.md)。

[ADR-0305](docs/adr/0305-partition-locality-run-and-shared-artifact-sort.md)进一步冻结分区locality run：External Sort字节key与`(tenant, partition ordinal, locality, resource ID)`类型顺序完全一致，value逐bit保存FP32并以完整key摘要防止有效key/value互换；精确shape使用同一记录tuple最大值，verified cursor只从强校验run产生类型化记录。Artifact-workspace外排现已抽成算法无关私有内核，point-route与locality分别保留typed codec、plan门禁及稳定错误域；locality已通过143个初始run、5轮归并的typed E2E。assignment pass与1.3双数据发射继续开放，验证见[Locality Run验证](docs/VECTOR_PARTITION_LOCALITY_RUN_VERIFICATION.md)。

[ADR-0306](docs/adr/0306-replayable-partition-assignment-source.md)又将分区训练/profile/assignment固定为同一可重放authority的独立顺序遍历：公开factory每次训练visit/profile/assignment均重开来源并复核typed ID、FP32、数量与严格顺序；规范训练计划绑定provider identity、完整spec、输入shape和峰值/retained内存，篡改在训练前拒绝。统一helper以常量空间执行profile→预算化assignment→精确SortPlan→locality多轮外排，并强制Reject/Raw领域策略。真实portable centroid端到端已验证；format 1.3发布硬闸仍保持关闭。

[ADR-0307](docs/adr/0307-partition-model-file-envelope.md)进一步交付provider-neutral分区模型文件：固定little-endian header绑定provider identity、完整训练spec/shape与私有artifact摘要，body BLAKE3、header CRC和全零reserved覆盖整个文件；consume-once emitter不复制payload，inspect在完整性验证后借用artifact slice。Store-owned final阶段使用精确零scratch workspace计划，写后以64 KiB有界窗口重算artifact/body/完整文件摘要并交叉验证元数据；真实持久workspace已完成原子Manifest发布与range重开。完整规范文件摘要成为partition-directory与point-route的跨文件模型身份。验证见[分区模型文件验证](docs/VECTOR_PARTITION_MODEL_FILE_VERIFICATION.md)。

[ADR-0308](docs/adr/0308-partition-local-vector-data-pages.md)现已交付通用分区数据page/file wire、精确重放计划、consume-once流式writer和顺序语义readback：FP32 authority与固定宽量化候选共享typed tuple顺序但独立封页；256字节文件header绑定representation/page/codec策略、双模型摘要、精确计数、layout与page-region摘要，128字节page前缀再绑定tenant/partition/fence/ordinal/next offset。header/encoded/decoded三层CRC、有限FP32、严格全局顺序和解压绝对值/倍率上限均失败关闭；Raw/LZ4/Zstandard通过可扩展共享codec runtime分派且压缩不减小时规范回退Raw。planner真实模拟partition边界与codec并冻结精确final容量，writer第二次重放不一致即失败；Store-owned final已完成持久写入、重开和全文件语义校验。[ADR-0309](docs/adr/0309-fixed-width-vector-code-model-port.md)又增加provider-neutral固定宽码端口：共享模型以调用方缓冲区逐条编码，RaBitQ 4/7-bit码与既有强校验provider page中的record逐字节一致，直接估计继续绑定模型、prepared query与候选预算。真实verified locality run现可分别重放为FP32 authority和量化候选，两份计划的tuple layout摘要、record/tenant/partition计数一致，且编码瞬时内存纳入父计划。[ADR-0310](docs/adr/0310-partition-data-page-observation-port.md)进一步让最终writer同步发出借用式页观察：真实offset/bytes/header CRC、页内records和最终layout摘要只在私有final生命周期内交给派生层，observer失败或finish失败不会形成已完成emission；FP32适配器以常量自身状态逐条产生精确point locator并推送至可替换sink。[ADR-0311](docs/adr/0311-composite-fp32-route-spool.md)交付FP32/Point Route受治理双final。[ADR-0312](docs/adr/0312-partitioned-data-generation-pipeline.md)进一步把量化data与partition directory纳入同一Store-owned generation：有界双range cursor允许两份data采用不同分页边界，按partition锁步证明key/count/layout并流式生成目录；目录scratch/final双scrub及每个真实workspace调用的error/panic/独立进程退出、不可见性、重开协调和同generation重试均已覆盖。[ADR-0313](docs/adr/0313-partition-model-generation-binding.md)再将完整分区模型文件置于同一生命周期，以完整模型文件摘要绑定两份data、Point Route和Partition Directory，并把模型常驻字节纳入后续阶段的精确workspace/内存计划；五文件组合golden与故障矩阵均已覆盖。[ADR-0314](docs/adr/0314-partitioned-full-artifact-scrub.md)从发布后的range snapshot重算五文件强摘要，经registry重开真实模型并逐record复核assignment，将目录visitor与双data range锁步，再以有界按页batch精确证明Point Route与FP32逐ID双向覆盖；只有全部完成才返回`FullArtifact`。查询仍开放，format 1.3硬闸未解除。验证见[分区数据页与文件验证](docs/VECTOR_PARTITION_DATA_PAGE_VERIFICATION.md)、[固定宽向量码端口验证](docs/VECTOR_FIXED_WIDTH_CODE_VERIFICATION.md)、[数据页派生观察验证](docs/VECTOR_PARTITION_DERIVATION_VERIFICATION.md)、[Point Route Spool验证](docs/VECTOR_POINT_ROUTE_SPOOL_VERIFICATION.md)、[五文件Generation验证](docs/VECTOR_PARTITION_GENERATION_VERIFICATION.md)与[五文件FullArtifact验证](docs/VECTOR_PARTITION_FULL_ARTIFACT_VERIFICATION.md)。

[ADR-0315](docs/adr/0315-partition-query-and-six-file-lifecycle.md)至[ADR-0324](docs/adr/0324-format-1-3-external-fault-matrix.md)已经把六文件查询、Provider/Engine重启、External producer、备份恢复、双曲精确基线及真实Store组合故障矩阵接入同一format 1.3生命周期。[ADR-0325](docs/adr/0325-format-1-3-adversarial-mutation-gate.md)再以真实持久Store生成健康六文件语料，并对重签外层摘要后的2,034个内部/拓扑/外层变异执行正式Provider open：全部失败关闭、无panic且读取量有硬上限。[ADR-0326](docs/adr/0326-format-1-3-million-scale-rss-and-hdd-gate.md)与[ADR-0327](docs/adr/0327-vector-source-key-projection.md)增加独立子进程RSS/持久介质规模门禁，以及绑定真实键shape和向量bit摘要的常量空间来源投影；干净提交的默认1,000,000×64 production运行已经关闭x86-64持久盘容量/RSS、六文件重开、自命中和资源守恒。[ADR-0329](docs/adr/0329-governed-artifact-run-read-buffer.md)进一步以统一受治理reader把同形状scratch read calls从48,056,587降至87,628（-99.8177%），build wall改善21.639%，最终文件与内存峰值不变。[ADR-0328](docs/adr/0328-format-1-3-single-production-path.md)完成开发期单格式切换：所有Provider/Engine生产入口只接受1.3，旧读写实现与旧性能入口已经删除，普通最小配置直接生成六文件。验证见[格式变异](docs/VECTOR_FORMAT_1_3_MUTATION_VERIFICATION.md)、[规模/RSS](docs/VECTOR_FORMAT_1_3_SCALE_VERIFICATION.md)与[单路径验证](docs/VECTOR_FORMAT_1_3_SINGLE_PATH_VERIFICATION.md)。长期coverage-guided fuzz、原生ARM64互产互读、领域质量集、物理HDD性能和长期分布仍开放；这些是发布认证，不再阻塞开发格式收敛。

[ADR-0290](docs/adr/0290-portable-fp16-bf16-sq8-quantizers.md)补齐可注册 FP16、BF16 与 generation-segment SQ8 provider，并以独立量化图 ID 接入 ANN。三种 portable artifact 均绑定 metric/shape/seed、分段 CRC 和完整 payload 摘要，支持 L2/L2-square/Cosine/Inner Product；近似分数只生成候选，最终结果仍由 FP32 authority 精排。4,096×128 合成 production profile 的完整 artifact/raw 分别约为 0.5001/0.5001/0.2505，但 portable 扫描 CPU 均未优于 exact，故保持显式 opt-in；详见[可移植标量量化验证](docs/SCALAR_QUANTIZATION_VERIFICATION.md)。

[ADR-0339](docs/adr/0339-product-opq-binary-quantization.md)新增模块化PQ8-d12、48维块OPQ8-d12和centered FHT sign-scale Binary分段provider。训练、模型/page wire、固定宽码与查询状态均位于独立crate，format 1.3只通过通用SPI组合，并始终保留FP32 authority最终精排。[ADR-0340](docs/adr/0340-segmented-whole-quantizer-adapter.md)再以算法无关的强校验adapter复用同一分段模型和码，把三个provider接入显式热层量化图；Engine已覆盖构建、Recall激活、查询、重启和备份恢复，默认ANN仍不改变。4,096×96合成profile中OPQ在同码宽下将Recall@10从PQ的0.7875提高到0.8625；Binary为0.7750且portable扫描优势有限，因此三者仍显式opt-in，默认RaBitQ4不变。实现和未关闭的领域、热图总RSS/性能、物理介质、双原生门禁见[PQ、Block-OPQ与Binary候选量化验证](docs/PRODUCT_QUANTIZATION_VERIFICATION.md)与[热层向量量化通用适配器验证](docs/HOT_VECTOR_QUANTIZER_ADAPTER_VERIFICATION.md)。

[ADR-0288](docs/adr/0288-hyperbolic-vector-metrics.md)已交付显式 opt-in 的 Poincaré Ball 与 Lorentz Hyperboloid、可配置曲率、稳定精确测地距离及模型等距互转。独立 metric kernel SPI 被图 ANN、FP32 authority 精排和分页零分配页扫描共同复用；旧图 artifact 保持兼容，不支持双曲几何的量化后端在准入前失败关闭。该能力面向本体/分类层级，不把普通文本 embedding 重新解释成双曲向量，也不替代现有 BM25/dense/learned-sparse/graph 通道。当前持久 ext4 warm smoke 仅为共享虚拟盘证据，原生 ARM64、物理 HDD、领域质量和 SIMD 消融仍开放，详见[双曲向量验证](docs/HYPERBOLIC_VECTOR_VERIFICATION.md)。

[ADR-0289](docs/adr/0289-complete-p0-vector-distance-semantics.md)已补齐 L2-square、Inner Product 与 `none/on_write/query_time/on_write_and_query` 四种显式归一化策略。统一数值内核贯通图候选、ANN 精排、分页 external build/range scan/rerank/delta；图 v3 持久化完整语义并兼容读取 v1/v2，不支持新语义的量化后端在资源准入前失败关闭。production 持久盘 smoke 与完整软件门禁已通过，物理 HDD、原生 ARM64 和领域质量仍是发布硬门禁，详见[P0 向量距离验证](docs/P0_VECTOR_METRIC_VERIFICATION.md)。

[ADR-0279](docs/adr/0279-rust-learned-sparse-retrieval.md)已交付Rust learned-sparse producer SPI、provider-neutral typed query/document/mutation、runtime内存治理入口、离线模型bundle/受治理推理adapter、SPLADE后处理、独立resident加权posting/base+delta语义oracle，以及不接收原始通道分数的有界RRF共通模块；现有text/vector融合不再混加BM25 overlap或cosine分值。[ADR-0293](docs/adr/0293-bounded-fair-learned-sparse-inference.md)进一步交付对象安全batch、启动预付资源的有界session pool、FIFO公平/队列上限/同deadline/RAII归还、统一metrics快照，以及在线与追平连续upsert切批和Delete顺序屏障。[ADR-0282](docs/adr/0282-learned-sparse-paged-artifact.md)继续交付raw posting页、term/document小根分页目录、连续extent读取、canonical meta、buffered四文件oracle、分页查询和按[ADR-0283](docs/adr/0283-paged-sparse-delta-provider.md)实现的受父池约束resident delta组合层；[ADR-0284](docs/adr/0284-learned-sparse-provider-adapter.md)已接入typed/range Provider及runtime门禁，[ADR-0285](docs/adr/0285-learned-sparse-full-semantic-scrub.md)进一步交付受内存/I/O/deadline治理的四文件强摘要和term/posting/document交叉语义`FullArtifact` scrub。[ADR-0291](docs/adr/0291-learned-sparse-external-generation.md)已交付typed逐条source、受限run/merge、多遍四文件final和source消费前容量门禁；Engine的`claim-sparse`生产generation现使用O(1)额外内存shape pass与External原子发布。[ADR-0292](docs/adr/0292-index-artifact-staging-recovery.md)把全部发布器统一到可协调的私有staging/no-replace协议，并以真实多run构建关闭Error、panic和独立进程退出软件矩阵。[ADR-0286](docs/adr/0286-engine-learned-sparse-generation.md)还接入可选离线Engine runtime、激活/同模型回滚、在线typed同步、受限重启追平和当前快照查询通道；BM25/dense/sparse预融合生成图种子，graph proximity独立排名并进入最终四通道RRF，typed `strict | best_effort`模式明确管理已激活可选通道的完整性。真实模型全生命周期E2E、native allocation/RSS、中文质量、物理HDD与双原生证据仍开放，因此保持`Partial`。边界见[learned-sparse foundation验证](docs/LEARNED_SPARSE_FOUNDATION_VERIFICATION.md)。

服务、维护命令与长稳工具通过同一个`--learned-sparse-config` / `COGNIVIUM_LEARNED_SPARSE_CONFIG`加载离线稀疏配置。部署入口和完整schema示例见[离线运行时配置](docs/LEARNED_SPARSE_RUNTIME_CONFIGURATION.md)。默认不加载模型，显式启用时严格校验配置与计划身份；示例摘要是占位值，不是可执行模型。本项已通过隔离软件门禁、尚待合并验收，不代替真实推理、质量和生产长稳证据。

learned-sparse External run reader现使用纳入merge峰值计划的配置化顺序窗口。10k documents × 16 nnz × 30次持久ext4复测中，scratch read calls从4,140,458降至862，build P50/P95从3.545/3.690 s降至1.884/2.021 s，artifact字节与查询结果保持稳定；设备仍是共享Virtual Disk且physical read近零，不能替代物理HDD或原生ARM64认证。原始证据见[learned-sparse foundation验证](docs/LEARNED_SPARSE_FOUNDATION_VERIFICATION.md)。

当前仓库交付的是可运行的 Production Preview。它已实现分段 WAL、带可扩展列目录/32 KiB校验页/MVCC安全延迟物化的列式v3 multi-Base checkpoint、Columnar v2只读兼容、可配置raw/adaptive Zstandard页、兼容 v1～v5 且带有序 ResourceID 范围目录、分区覆盖水位和 typed projection runtime proof 的 Manifest v6、持久 delta run、自动 freeze、稳定 k-way MVCC 批量扫描、流式分层 compaction、数据库级有界 row-group cache、选择性点查解码和有序 group 目录 seek、有界反压、reader/backup lease、启动 orphan 协调、两阶段隔离回收与 bytes/entry 空间 admission、幂等摄取、租户隔离、确定性知识晋升、双时态查询、证据约束、可预算混合检索、类型化 Resource/Entity/Artifact/Chunk、带版本历史与联合检索的持久 Agent Memory、外部来源与执行回执、带 durable consumer cursor 的 CDC/Outbox、Context 内容证明与 named-node semantic safe profile、generation 化 Shape 写门禁、受控 Ontology 闭包/推理、versioned canonical semantic document，以及 typed projection shadow build/CAS/materialization/A-B read、参数化只读查询与 Explain/Analyze 子集。查询执行已覆盖 typed equality/number-or-string range/string prefix predicate、typed `SUBJECT`/`OBJECT`/`EVIDENCED_BY` 一跳关系、`RELATED*1..N` 有界路径、Evidence 引用授权、双侧安全过滤、稳定投影、多键 `ORDER BY`、`SKIP`、streaming `COUNT(*)` 与显式 scan/join/frontier/edge/sort 预算；独立 StatisticsProvider/PhysicalPlanner SPI 使用与 durable commit 同步的 tenant/versioned 增量统计目录，在两种 Resource join 策略间真实分派。provider-neutral access path 已覆盖 current Claim exact、current Resource exact/string-range/numeric-range/prefix/temporal、Memory text/agent/kind/event-time 联合交集，以及 `SUBJECT`/`OBJECT` 双向关系端点 seek；Memory current 查询使用独立 FullText/Scalar generation 和 Memory domain，历史查询从 system interval 权威扫描，TTL/tenant/全部 predicate 始终由固定快照复核。数值 key 使用独立精确十进制全序，负数、小数、指数和大整数不经浮点近似，Unicode prefix 共享 lexical bound 并在 tenant/field typed ordered posting 内范围 seek，旧 generation 缺少显式能力时安全回退。驱动谓词与动态端点使用同一 capability/watermark/candidate budget 协议；prefix 与 temporal 等非 ID-major 路径共用稳定候选收集器。所有索引候选仍回到权威状态复核，任一分支异常时丢弃整个组合并从头回退，trace 报告每路候选数、端点候选数、统计来源、权威复核量和实际算子。统计写入以原子 delta 原地提交，字段读取使用复合键范围；typed number/string range 与 valid-time start/end 通过可复用带权有序聚合树做 `O(log NDV)` 精确累计估算，旧统计字段按需精确回退并惰性补建。current Resource temporal provider 使用按租户隔离、带 subtree maximum-end 剪枝的可验证区间树做 `O(log N + K)` 点刺候选访问，Claim exact provider 使用可校验倒排表。Claim 图 provider 使用独立可复用 CSR/CSC 拓扑、持久 generation 和有界 base+delta 双向展开；GraphRAG 只在 current snapshot 与水位匹配时采用它，并在 trace 报告 generation、实际算子和 adjacency 访问量，历史或故障场景完整回退到确定性权威遍历。Engine 已按知识、语义、资源、索引、查询、持久化和运维职责拆分，CI 对 Rust 源码执行单文件 3,000 行上限。索引层提供可注册 Analyzer、VectorAlgorithm、IndexProvider 和 ArtifactStore，支持持久 BM25/ANN/Claim 图/Memory generation 的不可变发布、校验打开、增量追平、原子切换、回滚、备份恢复、损坏隔离、lease-aware 回收，以及 delta 超限后的精确降级和自动 shadow rebuild。完整 typed property 列、完整语义标准 profile、完整管理面 SDK、部署级外部栅栏证明、自动failover、共识、分片和长期稳定性认证仍在路线图中；精确状态以 [需求追踪矩阵](docs/REQUIREMENTS_TRACEABILITY.md) 为准。

[ADR-0277](docs/adr/0277-bounded-semantic-safe-profile-export.md)补齐当前named-node安全profile的compacted JSON-LD与N-Quads导出：历史snapshot固定原提交Context，compact结果必须用同一Context重新展开并与canonical bytes/digest逐字节相等，N-Quads严格转义、去重和排序；HTTP使用真实媒体类型、proof headers、deadline及1～64 MiB输出硬上限。anonymous/null等不可无损映射值失败关闭，该能力不冒充完整JSON-LD/RDF标准实现。证据见[语义导出验证记录](docs/SEMANTIC_EXPORT_VERIFICATION.md)。

上段路线图中的“跨语言 SDK”指完整管理面与可发布制品；当前版本化 Rust/Go/Java 8 SDK 已交付 ingest/query/GraphRAG/verification/Resource/Memory联合检索、Memory TTL维护、Artifact Retention逻辑回收、Deletion Ledger精确读、双人hold治理与Outbox核心纵向切片、共享golden contract和同一production服务E2E。Python 3.10+ sync/async与Node.js 20+ TypeScript ESM首个生产切片另已交付共享端点清单、受限分页、ingest/query/GraphRAG/Memory/Memory反馈与巩固/Outbox/Context/Semantic Document/semantic export核心helper、GraphRAG完整typed response、可复现wheel/sdist/npm tarball及两种semantic export E2E；两者现还在真实production daemon完成普通/reviewed feedback、GET/search、Lesson巩固、proof/派生Memory读回和同key幂等重放，Python async复核相同耐久结果。五种语言还以公开治理helper及独立签名双主体完成同一production daemon上的六通道删除hold治理，Python同步/异步分别验证，中途重启后状态保持；证据见[签名SDK治理验证](docs/SIGNED_SDK_GOVERNANCE_VERIFICATION.md)。npm包运行时零依赖且无安装脚本。C ABI v1.6以尾部追加的25个稳定operation ID、opaque handle、受治理buffer、shared/static C consumer和sanitizer门禁交付核心纵向切片；原1～19的数值不变，20～25覆盖Memory feedback与consolidation。使用与验证入口见[SDK文档](sdk/README.md)、[SDK验证记录](docs/CLIENT_SDK_VERIFICATION.md)、[C ABI验证记录](docs/CLIENT_ABI_VERIFICATION.md)、[Memory反馈与巩固验证](docs/MEMORY_FEEDBACK_CONSOLIDATION_VERIFICATION.md)及[Deletion Governance验证](docs/DELETION_GOVERNANCE_API_VERIFICATION.md)。跨语言源码纳入单文件3,000行门禁。Python/TypeScript其余成功响应与管理API的完整typed helper、Arrow streaming、包仓SBOM/签名和长期兼容矩阵仍不计为已完成。

[ADR-0281](docs/adr/0281-agent-mcp-server.md)已交付独立Rust `cognivium-mcp` stdio纵向切片，固定MCP `2026-07-28`并经稳定HTTP client访问数据库，不打开数据目录或依赖Engine/index/storage。默认暴露query、GraphRAG、Memory search、Memory feedback search和带媒体类型/长度/proof头校验的semantic export；ingest、Memory upsert、普通/reviewed feedback写入及显式巩固必须显式加入allowlist，所有mutation都要求调用方稳定幂等键；capability、tool schema和动态readiness通过有界resource提供。所有调用受单帧/请求/结果、JSON复杂度、最大并发、deadline和显式取消限制，协议stdout与脱敏审计stderr分离。[ADR-0336](docs/adr/0336-mcp-stdio-admission-and-adversarial-framing.md)进一步把最大并发收紧为tool/动态health共用的非阻塞硬准入，饱和tool立即返回可重试`SERVER_BUSY`而不保留无界等待future；正常EOF作为输入半关闭允许默认2秒的有界响应排空，读取错误、超限或reader drop立即取消上游；deadline/cancel/断连归还、1,024组字节/read分片oracle、256组畸形/合法stdio拆帧和2,048请求突发门禁均已通过。[ADR-0337](docs/adr/0337-mcp-real-process-rss-and-throughput-gate.md)又用60个独立production进程完成本机曲线：饱和场景122,880个响应全部为成功或`SERVER_BUSY`、每样本上游peak精确为8，RSS增量最大12.64 MiB。`--list-capabilities`无需secret，`--check-config`在联网前验证origin、secret与预算。mock互操作、query/semantic export/resource以及显式Memory feedback/consolidation真实production daemon E2E均已通过；后者完成两类authority、幂等重放、数据库verify和同目录重启读回。部署与客户端配置见[MCP Server使用指南](docs/MCP_SERVER.md)，证据和开放门禁见[MCP Server验证记录](docs/MCP_SERVER_VERIFICATION.md)。长时间coverage-guided fuzz/长稳、远程transport、独占主机SLA、制品签名/SBOM和当前提交原生ARM64仍开放。

[ADR-0509](docs/adr/0509-mcp-private-approval-broker.md)新增默认关闭的删除保留建立/解除工具及可替换
`ApprovalProvider` SPI。模型只持有绑定工具、删除ID、规范请求摘要与一小时时间窗的随机引用；
独立审批Bearer由0600/0400 grant在启动时一次加载，普通查询不读取文件或解析审批，错配/过期
在上游前失败。production MCP进程双Bearer、私有文件反例、strict与规定ARM64交叉已通过，
见[使用说明](docs/MCP_SERVER.md#私有双审批治理)和[验证](docs/MCP_PRIVATE_APPROVAL_VERIFICATION.md)；
[ADR-0510](docs/adr/0510-signed-dual-approval-production-e2e.md)进一步用同一不可变provider lease验证
两份凭据，并在真实production daemon/MCP上完成随机Ed25519签发、真实Deletion Ledger、建立/
幂等重试、解除、两次TERM重启、trust失败关闭/升代撤钥和秘密扫描，见
[production验证](docs/SIGNED_DUAL_APPROVAL_PRODUCTION_VERIFICATION.md)。[ADR-0511](docs/adr/0511-five-language-signed-governance-e2e.md)
又让Rust、Go、Java 8、Python sync/async和TypeScript以独立initiator/approver/reader签名凭据，
在同一真实production daemon及六条DeletionRecord上完成建立/重放/解除/重放，并在中点TERM
重启后继续验证全局提交序号、最小权限、audit和统一秘密扫描；完整客户端、MCP回归及规定
GCC 14.2.0 ARM64 workspace交叉均通过，见[五语言验证](docs/SIGNED_SDK_GOVERNANCE_VERIFICATION.md)。
远程OIDC的scoped production E2E与32 issuer最大配置门禁已经通过；入站TLS 1.3/mTLS服务端
基础、工作负载身份交集与热轮换已有真实daemon E2E。Rust、Go、Java 8、Python sync/async、
TypeScript和MCP也已用同一四字段安全合同接入，并在同一个mandatory-mTLS production daemon
完成真实读写组合；CRL签名/时效/防回滚、真实到期、同socket HTTP/2代际栅栏及两CA联合轮换/
重启也已完成专项认证；见[客户端mTLS验证](docs/CLIENT_MTLS_VERIFICATION.md)和
[入站TLS验证](docs/INBOUND_TLS_VERIFICATION.md)。握手/复用性能、parser fuzz、双原生运行、
24小时轮换、物理HDD、完整L3及全产品生产就绪仍保持开放。

[ADR-0338](docs/adr/0338-mcp-coverage-guided-fuzzing.md)又把MCP生产line-length状态机和迭代JSON validator直接接入
钉住工具链的ASan coverage-guided fuzz。绑定干净提交的本地x86-64有限campaign共2,000,000次、
零failure artifact；独立workflow已配置默认LSan开启的x86-64/ARM64原生每周campaign。远程job尚未形成实际
成功记录，因此不会由本场有限运行关闭长期、LSan或ARM64门禁。

[ADR-0341](docs/adr/0341-resumable-production-soak-certification.md)至[ADR-0346](docs/adr/0346-mergeable-operation-latency-evidence.md)已交付可恢复长稳控制面、独立有界Process executor、Core Durable真实worker、不可变最终报告及可合并逐操作延迟证据：固定控制wire、event/失败attempt摘要链、单写者/只读inspect、耐久请求复用、常量内存pipe、独立进程组TERM/KILL/wait均位于safe Rust模块。真实worker执行稳定多tenant ingest重放、current/历史/Strict retrieval、checkpoint、Full verify和backup/restore，并以query/write/maintenance三类1,024桶整数直方图记录成功逻辑操作；13,312字节receipt v1.1经监督器验证后不变投影为event v1.2，report v1.1在同一次authority扫描中checked merge并输出P50/P95/P99上界，环境不能伪造availability。非tmpfs ext4三窗口、收据丢失重放及`report/inspect/reject-run/re-report`进程E2E通过；30样本production CPU记录开销P95为36 ns/op，持久ext4 event发布P95为75.626203 ms。

[ADR-0347](docs/adr/0347-dual-slot-soak-authority-accelerator.md)进一步交付非权威双槽加速状态、PLAN v1.1有界尾部重放/周期全扫和共享typed转换：普通重开与运行期聚合不再读取完整历史，`inspect`、最终报告和到期复核仍扫描原始authority。128-event、30对持久ext4消融中，快速重开与O(1)聚合P50分别比完整路径快约54.2×和2,492×；设备为热缓存Virtual Disk，不能替代物理HDD认证，详见[专项验证](docs/SOAK_AUTHORITY_ACCELERATOR_VERIFICATION.md)。[ADR-0348](docs/adr/0348-soak-authority-state-publication-fault-matrix.md)又以3个损坏双槽清理点、7个后继发布点的10×Error、10×panic和10×独立进程exit矩阵证明已提交authority不丢失、完整inspect一致且同根可继续写入；进程exit不冒充硬件掉电。

[ADR-0349](docs/adr/0349-core-durable-business-boundary-fault-matrix.md)再为真实worker交付backup/restore确定性私有staging、受限清理、完整验证、no-replace发布、父目录sync和最终复核，并以660个真实进程场景覆盖部分ingest、checkpoint、backup、restore的业务与下层持久边界，分别注入Error、panic、独立exit、SIGTERM和SIGKILL。每个场景均在原目录以同一耐久请求恢复唯一成功event，并复核精确head、操作计数、最终摘要和无staging残留；默认产品依赖图不含测试controller。精确证据见[业务持久边界验证](docs/SOAK_BUSINESS_BOUNDARY_VERIFICATION.md)。当前仍不把短测试冒充长稳证书：该profile只允许Smoke，完整Memory/Graph/index/retention/fault集合、双原生、硬件断电、物理HDD及24小时/7天/30天仍开放。使用方法见[长稳运行手册](docs/SOAK_RUNBOOK.md)，其余边界与证据见[长稳控制面验证](docs/SOAK_CERTIFICATION_VERIFICATION.md)、[Process Executor验证](docs/SOAK_PROCESS_EXECUTOR_VERIFICATION.md)、[根长稳Worker验证](docs/SOAK_PRODUCT_WORKER_VERIFICATION.md)、[最终报告验证](docs/SOAK_FINAL_REPORT_VERIFICATION.md)和[逐操作延迟验证](docs/SOAK_OPERATION_LATENCY_VERIFICATION.md)。

[ADR-0331](docs/adr/0331-governed-memory-consolidation-plan.md)进一步把显式Memory巩固接入process retained-memory父池：
两遍计划先验证完整feedback权威，再按借用ID去重和唯一输出形状准入；proof摘要流式计算，完整DurableRecord在任何
authority mutation或WAL写入前检查64 MiB payload硬上限。默认子池512 MiB，可通过CLI/env配置并由metrics观测。
该操作预算不代表Engine State或全进程RSS已经完成治理；64×256 resident计划已有证据，但完整事务、物理HDD、
受控RSS和双原生规模认证仍保持开放。

[ADR-0332](docs/adr/0332-borrowed-memory-consolidation-replay.md)消除巩固恢复校验中的大对象重复：回放从持久record借用
content/text/source，复用确定性策略核并直接逐字段比较，不再构造恢复request或第二份期望record；content规范JSON与
proof都直接写入BLAKE3 sink。字段级篡改oracle覆盖两个持久对象的身份、集合、策略、摘要、MVCC和派生关系。规范ID集合
仍物化一次，完整启动受控RSS证据保持开放。

[ADR-0333](docs/adr/0333-parent-governed-memory-consolidation-replay.md)把该规范ID工作集接入独立replay child和process
retained-memory父池；它不受在线额度影响，按恢复实际容器/字符串/规范遍历工作集计费，资源不足保留为可重试
backpressure。64×256 production-profile resident回放30样本的wall/CPU P95为19.727/18.749 ms，计划峰值
43,765,516 bytes且父/子池归零；计时路径无physical I/O，不能外推为物理HDD或完整启动RSS认证。

[ADR-0334](docs/adr/0334-memory-consolidation-durable-pipeline-gate.md)再以正式API构建可重启64×256夹具并执行完整
DurableRecord编码、Storage逻辑publication及WAL `sync_data`事务：30个最大合法提交的wall P95/P99为260.849/270.725 ms，合计观测到
43,671,552 physical write bytes；30次warm/mixed完整重开P95/P99为2.752/2.976秒，并逐次复核全部proof与派生
Memory。报告介质是持久ext4 Virtual Disk且重开physical read为0，因此不冒充物理HDD cold-read认证。

[ADR-0133](docs/adr/0133-version-bound-artifact-evidence-reference.md)为 Evidence 增加可选的 Artifact 强绑定：写入在 WAL 前从 tenant-local 文件权威解析当前 Artifact，并逐项核对类型、URI 与内容摘要；持久绑定保存 Artifact ID、版本和 `system_from`，所以 Artifact 后续更新或 tombstone 不会改变历史证据语义。review promotion 会重新解析并拒绝审核期间的版本漂移。旧记录保持兼容，绑定字段可用于 Evidence 关系查询；实现、恢复、备份与 HTTP 证据见 [验证记录](docs/ARTIFACT_EVIDENCE_VERIFICATION.md)。保留策略 worker、法规物理擦除、legal hold 与 backup 删除证明仍是独立开放门禁。

[ADR-0134](docs/adr/0134-bounded-artifact-retention-worker.md)已冻结Artifact保留策略的有界调度、反向依赖、原子事务及物理擦除边界。第一阶段完成`retention_until`严格新写入/旧持久格式兼容、Provider-neutral SPI和内存oracle合同；[基础验证记录](docs/ARTIFACT_RETENTION_FOUNDATION_VERIFICATION.md)明确列出测试与剩余门禁。后续已交付HDD分页base Provider、受治理delta快照/apply内核、base+delta查询合并、Engine耐久提交连续追平内核、独立Retention Catalog状态机、统一WAL恢复、规范配置/I/O前准入、Active制品两阶段安装与逐提交同步/fencing，以及原子worker和管理API。[ADR-0153](docs/adr/0153-durable-deletion-ledger.md)进一步把确定性Deletion Intent、流式目标摘要及七域fail-closed obligation与逻辑回收同事务持久化，并提供不扫描State/WAL的磁盘精确点查；ADR-0155～0157又交付单域revision CAS、可扩展proof registry、只接受verified token的Engine reconcile，以及同批原子维护的六域有序pending schedule记录。[ADR-0158](docs/adr/0158-storage-lower-bound-range-cursor.md)再交付Columnar/Delta真实lower-bound、MVCC安全半开范围和受rows/bytes/deadline硬约束的Storage分页基础，避免后续页重扫已消费前缀；[ADR-0159](docs/adr/0159-fixed-head-deletion-schedule-selector.md)进一步实现按物理域/due范围的固定head选择器，并在锁外I/O后逐项交叉验证同snapshot Ledger；[ADR-0160](docs/adr/0160-request-local-storage-read-receipt.md)再以并发隔离observer贯穿range、point、filter、metadata和延迟payload，并向成功页返回分层Storage读收据，验证见[请求级读收据记录](docs/STORAGE_READ_RECEIPT_VERIFICATION.md)。[ADR-0161](docs/adr/0161-durable-deletion-sweep-worker.md)现已交付固定候选自动sweep、WAL/Storage耐久retry overlay、指数退避、双worker CAS、备份恢复和请求级I/O/provider收据聚合，验证见[Deletion Sweep Worker记录](docs/DELETION_SWEEP_WORKER_VERIFICATION.md)。[ADR-0162](docs/adr/0162-deletion-legal-hold-transitions.md)进一步交付Deletion Ledger legal hold建立/解除、schedule/retry原子冻结、备份恢复及hold与锁外provider竞态fence；[ADR-0163](docs/adr/0163-dual-control-deletion-governance-api.md)再交付独立`deletion.govern`、双主体HTTP/OpenAPI、三语言SDK和C ABI治理入口，验证见[Deletion Governance记录](docs/DELETION_GOVERNANCE_API_VERIFICATION.md)。六个实际物理provider、外部WORM审计、双原生架构和物理HDD认证尚未完成，因此不能把逻辑回收声称为可证明物理擦除。

[ADR-0154](docs/adr/0154-retention-artifact-backup-and-deletion-restore.md)补齐Catalog驱动的Retention不可变制品备份：它复用通用ArtifactStore export view、逐文件强摘要、BackupPlan和bulk I/O治理；恢复E2E证明active runtime、剩余due集合、Deletion ID/digest/obligations及逻辑不可见状态不变。backup inventory、备份到期删除确认与restore-before-read deletion manifest仍是开放门禁。

[ADR-0135](docs/adr/0135-paged-retention-generation-format.md)进一步冻结八文件generation、精确B+tree、版本化页codec、三层完整性、base+delta追平和有界external build；[ADR-0136](docs/adr/0136-bounded-retention-tree-file.md)冻结无回填、无全量locator常驻的分层tree构建，[ADR-0137](docs/adr/0137-retention-range-reader-and-scrub.md)冻结HDD范围读取与有界完整校验，[ADR-0138](docs/adr/0138-bounded-retention-leaf-cursor.md)进一步冻结真正的lower-bound、跨leaf证明及不可伪造的语义范围，[ADR-0139](docs/adr/0139-governed-retention-locator-scratch.md)冻结受父内存和共通workspace治理的块式locator scratch，[ADR-0140](docs/adr/0140-retention-generation-workspace-kernel.md)冻结四表八文件容量、父内存、scratch生命周期及验证深度，[ADR-0141](docs/adr/0141-authoritative-retention-external-sort.md)把强类型snapshot投影、逐表HDD外排和可重开sorted-output lease固化为生产合同，[ADR-0142](docs/adr/0142-durable-authority-retention-projection.md)进一步交付单次pin的磁盘权威四表投影，[ADR-0143](docs/adr/0143-retention-final-readback-and-generation-scrub.md)交付Provider-neutral final-staging强摘要回读、规范八文件注册表及代际级FullArtifact，[ADR-0144](docs/adr/0144-governed-typed-workspace-publication.md)再以通用受治理workspace SPI、本地Store-owned原子发布和类型化Retention receipt绑定Manifest seed、authority head/source digest、构建及完整校验，[ADR-0145](docs/adr/0145-retention-bounded-data-read-coalescing.md)增加受页数、字节、record、candidate、I/O及deadline共同约束的相邻`.data` extent读取，并在一次backend调用后逐页独立完成CRC、codec、record及完整键证明，[ADR-0146](docs/adr/0146-immutable-paged-retention-provider.md)再交付强绑定Manifest/descriptor/watermark的不可变base Provider、打开/operation父内存计划、exclusive continuation以及dependency先完整验证后sink的失败原子性，[ADR-0147](docs/adr/0147-governed-retention-delta-kernel.md)进一步交付严格逐commit、四表原子发布、受父内存治理的不可变持久AVL delta内核及`O(log N)` lower-bound游标，[ADR-0148](docs/adr/0148-paged-retention-base-delta-overlay.md)再以固定delta snapshot、规范key双路流式merge和tombstone覆盖交付base+delta组合Provider，[ADR-0149](docs/adr/0149-durable-retention-catch-up-and-catalog.md)进一步以连续durable-record批量读取、old/new authority差分、source/lineage双链证明和独立Catalog状态机交付可恢复追平内核，[ADR-0150](docs/adr/0150-durable-retention-catalog-events.md)再以六类显式Retention事件接入统一WAL、checkpoint、recovery pack与backup/restore，并禁止普通commit自动推进Retention watermark；[ADR-0151](docs/adr/0151-active-retention-runtime-open-and-config-wire.md)进一步交付规范配置golden、artifact I/O前descriptor/codec/内存准入、固定Retention namespace与Manifest identity、锁外全制品scrub、连续catch-up、Catalog/head二次复核、原子安装和逐提交同步/fencing。当前完成四表保序key/value、data page、两遍顺序`.data`流、多遍有界`.tree`流、root-pinned格式读取、有界合并data range读取、tree/data文件对完整校验、带双预算的schedule/relationship跨leaf语义游标，以及locator scratch、generation workspace和四表external-sort generation内核。外排路径强制重复键拒绝，复用共通多run归并、CRC、codec、device governor与父内存账户；final run可由独立reader多遍顺扫而不复制第二份spool，合计内存少1字节会在权威source执行pass前拒绝。Engine authority port以256行批次从固定LocalStorage snapshot流式交付current Resource/Evidence/Claim，并能按连续commit key有界读取耐久记录；四个base source共享同一coverage head/digest和文件lease，不读取或收集Engine State HashMap，capture后的新提交也不会漂移profile/execution输入。final-staging回读受父内存与device governor治理，代际校验依次执行Manifest/八文件强摘要、四个文件对顺序scrub及schedule根驱动的可达关系证明，并分别计量顺序与seek-heavy流量；只有全部完成才声明`FullArtifact`，仍明确要求Engine authority交叉证明历史引用真实性。Provider在任何Artifact I/O前预留四表open峰值，成功后只持有root charge；due/dependency/verify分别在查询I/O前预留checked operation峰值，codec/hash仍由同一父账户中的真实owner计费。delta批次先完成连续序号、规范记录、重复key和最终entry预检，再在影子root上执行`O(M log N)`路径复制，任一多表后段内存失败均不发布；规范batch lineage还绑定空commit及排序后的Put/Delete内容，使重试能交叉证明已发布prefix。组合Provider对schedule及三类relationship原始表做流式有序覆盖，Evidence桥接不丢失；dependency仍在完整收集、排序、去重和公共合同验证后才触发sink，delta错误绝不降级成base-only结果。Engine追平器从base authority digest重放到固定head，对每个commit执行前后authority投影并核对最终coverage；预算中断只留下可验证连续prefix。Retention Catalog事件在恢复时重放同一CAS/状态机，普通提交允许Active watermark落后而不伪造覆盖。runtime以单独`config/open/state/projection_sync`模块在Engine状态锁外打开真实八文件，成功安装后每笔WAL提交只接受连续next-seq并更新overlay；代际切换完整重开，已耐久后的任何同步错误都fence句柄和写入就绪。[格式基础验证记录](docs/PAGED_RETENTION_FORMAT_VERIFICATION.md)与[运行时验证记录](docs/RETENTION_RUNTIME_VERIFICATION.md)分别保存格式/构建及Active安装/在线同步证据。原子worker、物理artifact backup回收及物理HDD/ARM64认证仍未完成。

ADR-0135～0151段落末尾的“原子worker未完成”是其阶段性结论；当前状态由ADR-0152/0153及[worker验证记录](docs/ARTIFACT_RETENTION_WORKER_VERIFICATION.md)取代：原子worker与Deletion Intent已经交付，尚未完成的是六个物理域proof、物理artifact backup回收及物理HDD/ARM64认证。

[ADR-0480](docs/adr/0480-plan-bound-recomputable-sort-runs.md)为Retention固定authority构建增加显式、计划绑定的可重算中间run策略。默认仍为Durable且保持既有计划/外排摘要；只有声明固定authority全量重建能力的物理调用方才能启用Recomputable。该模式只跳过已完整flush并重开验证的私有run同步，owner/root以及最终八文件、Manifest、FullArtifact和Ready WAL耐久不变；精确sync/skip收据、故障后清理重建和最终字节等价已经通过软件L1/L2及ARM64交叉门禁。当前开关仍是受控opt-in；后续30对formal已执行但数值候选被拒绝，物理HDD、原生双架构、规模/RSS/P99、断电和长稳仍未完成，不能据此切换默认或宣称发布就绪，详见[专项验证](docs/RETENTION_RECOMPUTABLE_RUNS_VERIFICATION.md)。

[ADR-0481](docs/adr/0481-recomputable-run-paired-acceptance.md)新增不进入持久/wire身份的物理构建观察、独立AB/BA进程矩阵和有界离线裁决。冻结production程序的三类各30对共180 actor已经完整执行；external效果和68次metadata差分成立，但空集/驻留控制组与I/O PSI资格失败，离线裁决拒绝数值候选，全部硬件门禁仍开放，故默认仍为Durable，详见[配对验证](docs/RETENTION_RECOMPUTABLE_PAIRED_VERIFICATION.md)。

[ADR-0086](docs/adr/0086-versioned-memory-retrieval-indexes.md)冻结并实现了Memory独立domain、历史authority、`memory-fulltext`/`memory-temporal`可替换索引和text/agent/kind/event-time联合检索。持久虚拟ext4的100k production A/B在默认2 GiB Provider子池中完成构建、发布和重开；选择性current查询P95相对authority scan加速43.95倍、复核0.1%行，构建内存峰值从旧模型的27.51 GB降为1.67 GB。原始不利原型和最终30对样本均保留在[验证记录](docs/MEMORY_RETRIEVAL_VERIFICATION.md)。该结果是warm resident路径，1m/低选择率/干扰、物理HDD和原生ARM64性能仍保持开放。

[ADR-0103](docs/adr/0103-bounded-durable-memory-ttl-reaper.md)增加租户优先的有序到期目录与`memory.manage`维护操作。每个到期Working Memory都在锁内复核版本/expiry后通过独立strict WAL事务写入tombstone、audit和Outbox；目录由durable authority确定性重建，不是第二份磁盘权威。100k、10%到期、四种batch的30对算法门禁中，目录选择P95 wall/CPU最多为全扫描的1.080%/1.095%；[验证记录](docs/MEMORY_TTL_REAPER_VERIFICATION.md)明确该结果是Virtual Disk上的resident CPU证据，物理HDD逐项fsync吞吐、1m/多租户/干扰和原生ARM64仍未关闭。

[ADR-0188](docs/adr/0188-bounded-observation-quarantine-ttl.md)为ReviewRequired/Rejected Observation固化独立期限，并以tenant/time有序、键/载荷双向复核且受Storage页CRC保护的持久schedule执行有界分页选择；Expired仅是逻辑终态，不级联删除Claim/Evidence，promotion与reaper在同一commit lock内以磁盘authority CAS裁决。[ADR-0189](docs/adr/0189-bounded-atomic-observation-expiry-batch.md)将每页最多256项规范化为一个WAL/storage原子batch，混合stale项在锁内过滤，schedule/closure/object/audit/Outbox同commit发布。相同3,000条、100条/页、30页的持久ext4复测中P95由3.784 s降至47.299 ms（改善98.75%），完整运行进程写入减少46.12%；[验证记录](docs/OBSERVATION_QUARANTINE_TTL_VERIFICATION.md)保留被拒绝基线与优化报告。设备为Virtual Disk且physical read为零，故物理HDD、百万级混合负载和原生ARM64仍是硬门禁，也不据此启用新的SIMD、`io_uring`或Direct I/O。

[ADR-0190](docs/adr/0190-versioned-graph-analytics-generations.md)增加独立可替换图分析kernel与持久Node-domain派生generation：支持PageRank、PPR、WCC、Louvain、带连通refinement的Leiden、五类centrality及Jaccard/Cosine/Adamic-Adar similarity；命名job绑定source snapshot/generation、过滤、算法版本、配置摘要、seed、实际迭代和近似性。结果按tenant隔离，Raw/LZ4/Zstandard有界页同时验证encoded/decoded CRC及文件强摘要；写入只将active generation标记stale并进入统一重建，不自动生成或晋升Claim。HTTP分页、build/activate、重建、restart和backup/restore由[验证记录](docs/GRAPH_ANALYTICS_VERIFICATION.md)持续跟踪；物理HDD规模性能和当前提交原生ARM64仍是硬门禁。

[ADR-0191](docs/adr/0191-disk-scalable-graph-analytics-v2.md)冻结图分析v2磁盘规模路径：磁盘authority external source经有界endpoint/edge runs、固定fan-in归并和稳定ordinal双路join构建CSR/CSC；算法通过顺序邻接与受治理scratch vectors执行；六文件二进制B+tree目录支持小根verified range-open、tenant/job结果页和ID页合并extent读取。v1保持兼容，新paged provider使用独立identity；External故障、磁盘算法、range生命周期、Engine代际全生命周期与双原生产物互认门禁已经实现，但远端ARM64尚无当前提交成功证据，十亿边/cgroup/物理HDD仍开放，因此不切换默认。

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

活跃 memtable 使用共享不可变有序树，捕获快照不复制全表；点查、扫描和维护共享行生命周期。`--memtable-retained-bytes`（默认 2 GiB）限制同一数据库的新旧 memtable 节点/payload 保留估计，快照释放后归还额度。Delta 候选在 WAL 前完成实际预留，容量不足返回可重试 503，不新增事务。memtable、WAL recovery、recovery proof、page codec、索引制品/Provider、query result/wire、row-group/filter cache 和 transient group decode 都派生自 `--process-retained-memory-bytes`（默认 4 GiB）的同一个父池；WAL 原始 frame、proof 页/规范化缓冲、codec session、cache miss、索引制品原始 bytes、Provider 解码/构建/apply 峰值和查询 JSON wire buffer 都在实际分配前取得额度，并由最后实际 owner 释放。Engine State、解码后的完整 DurableRecord 集合、查询中间集合、其他 endpoint 响应、socket/TLS、客户端复制和其他 scratch 尚未全部接入父池，因此仍不能称为完整进程内存上限；精确边界见[架构与边界](docs/ARCHITECTURE.md)及[运维限制](docs/OPERATIONS.md)。

```bash
cargo build --release
COGNIVIUM_API_KEYS='demo-key=tenant-a' \
  cargo run --release --bin cogniviumd -- serve --data-dir ./data --listen 127.0.0.1:8080
```

从一致物理备份生成全新、逐文件校验并耐久发布的副本 generation，再以只读角色启动：

```bash
cargo run --release --bin cogniviumd -- replica-seed \
  --source ./backups/snapshot-1 --output ./replica-generation
COGNIVIUM_API_KEYS='reader-key=tenant-a|roles=reader|allow=knowledge.read+query.execute' \
COGNIVIUM_ACCESS_MODE=read-only-replica \
  cargo run --release --bin cogniviumd -- serve --data-dir ./replica-generation --listen 127.0.0.1:8081
```

`replica-seed` 要求目标不存在，拒绝源/目标嵌套，并复用备份的容量准入、顺序复制、写后回读与完成标记协议。
Rust Engine API另提供显式source启用、固定WAL范围的canonical package导出、耐久来源进度与重启续传；package可显式选择Raw、adaptive
LZ4 fast或adaptive Zstandard level 1并逐页安全回退Raw，encoded BLAKE3与decoded CRC/record coverage分层验证，默认仍为Raw；启用后的物理备份携带来源控制
文件和最后package恢复锚，并已提供从强验证备份建立受管初始generation及以根级lease、不可写数据库锁打开CURRENT的接口。来源服务还提供由独立
`replication.read` capability保护的status、精确next manifest与单页HTTP分发；manifest/page响应拥有独立硬内存与并发额度，额度持续到响应最后一个
owner释放，未知包/页失败关闭，下载成功不产生副本确认。不要把仍由主库
写入的目录直接交给副本进程；Engine API还提供停服安装入口：先冻结连续package与资源计划，再在容量预准入的私有staging中顺序clone、
canonical WAL批量追加、正常恢复、完整逻辑/物理复核，并以新不可变generation原子推进CURRENT。正式`cognivium-replication-mirror`提供HTTPS来源到本地spool的
单次或常驻可恢复镜像：耐久游标绑定origin/source/term/seed/摘要链，资源预算在整包下载前准入，崩溃后从已sync页继续，token只从权限收紧的文件读取；
它不执行CURRENT切换或主从提升，因此连续复制仍是Partial。正式`cognivium-replica-admin`提供离线`seed`、本地spool连续`install`、远端差异`repair`、CURRENT全量`verify`和受外部隔离授权约束的`promote`，
强制只读副本配置、绝对路径、deadline、冻结计划资源上限与机器可读回执；晋升以新lineage重播种，不把本地人工确认冒充远端旧主隔离。受管generation现在可显式选择V1、Flat V2或版本化Merkle V2：seed与advance共用单遍构建入口，serve、online refresh和promotion共用注入算法注册表与父内存治理；物理HDD和双原生门禁通过前默认严格保持V1。具体命令见[运维手册](docs/OPERATIONS.md)，证据边界见[受管副本晋升验证](docs/REPLICA_PROMOTION_VERIFICATION.md)。Rust传输库已提供可恢复镜像编排：本地sink以稳定单写者锁、canonical manifest、逐页
payload sync和自校验ledger保存耐久页边界，重开顺序复验已完成前缀、截断未记账尾部，并在完成时同文件系统rename发布而不重写完整payload；
暂存数量、总字节、年龄、容量、成员类型与符号链接均失败关闭或按可证明规则清理。格式、资源与HDD门禁见[ADR-0214](docs/adr/0214-versioned-replication-page-codecs.md)和
[ADR-0217](docs/adr/0217-crash-resumable-replication-staging.md)，
精确完成边界见[连续复制验证记录](docs/CONTINUOUS_REPLICATION_VERIFICATION.md)；物理 HDD 六场景的输入格式、独占宿主要求和生产命令见[运行手册](docs/REPLICATION_HDD_OPERATIONAL_RUNBOOK.md)。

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
- 服务仅监听显式地址；非loopback监听必须启用原生TLS 1.3，生产工作负载应使用mandatory
  mTLS模式并继续携带最小权限Bearer。
- 日志不记录 token、原文或向量。

`key=tenant` 是无停机升级兼容格式，会授予该租户 owner 能力并在启动日志计数；生产最小权限配置应使用扩展记录。生产部署优先让编排系统把完整配置写入绝对路径、非符号链接且权限精确为 `0400` 或 `0600` 的私有文件，再使用：

```bash
cogniviumd serve \
  --data-dir /srv/cognivium/data \
  --api-keys-file /run/secrets/cognivium-api-keys \
  --api-keys-reload-interval-ms 1000
```

`--api-keys-file` 与兼容入口 `--api-keys`/`COGNIVIUM_API_KEYS` 严格二选一。文件内容仍使用 `key=tenant|subject=...|roles=...|policy_generation=N`：集合以 `+` 分隔，记录以 `,` 分隔。可用角色为 `reader`、`writer`、`schema_admin`、`index_admin`、`auditor`、`operator`、`owner`；`allow` 与角色能力取交集，`deny` 始终优先。声明 `purposes` 或 `workspaces` 后，请求必须分别携带 `X-Cognivium-Purpose` 或 `X-Cognivium-Workspace`。索引管理还会由 Engine 复核保留的 `system` 管理身份。

轮换必须完整写入同目录私有临时文件、同步文件、原子 rename 到固定路径并同步父目录，且新内容的非零 `policy_generation` 必须严格递增。daemon 默认每秒检查一次，可配置为 250～300000 毫秒；请求热路径不读取文件。缺失、权限错误、半写、解析失败或代次不递增会立即令新业务请求返回可重试 503 `AUTHORIZATION_PROVIDER_UNAVAILABLE`，并让 readiness 返回 503；live 仍只表示进程存活。修复为最后良好内容或更高代完整快照后自动恢复。完整格式、拒绝顺序和未完成安全边界见 [ADR-0085](docs/adr/0085-extensible-request-authorization-boundary.md)；轮换合同见 [ADR-0506](docs/adr/0506-reloadable-authorization-snapshot-source.md)。

入站TLS使用独立的严格快照。下面是mandatory mTLS最小配置；配置及所有引用文件必须使用绝对
UTF-8路径、非符号链接普通文件和精确`0400`或`0600`权限：

```json
{
  "format": "cognivium.transport-tls.v1",
  "generation": 1,
  "mode": "mutual-spiffe",
  "certificateChainFile": "/run/secrets/cognivium-server.pem",
  "privateKeyFile": "/run/secrets/cognivium-server.key",
  "clientCaFile": "/run/secrets/cognivium-client-ca.pem",
  "clientCrlFile": "/run/secrets/cognivium-client.crl.pem",
  "trustDomains": ["example.org"],
  "bindings": [{
    "identity": "spiffe://example.org/agents/reader",
    "tenants": ["tenant-a"],
    "subjects": ["agent-a"],
    "actions": ["knowledge.read", "metrics.read"]
  }],
  "connections": {
    "maximumConcurrent": 512,
    "maximumPerIp": 128
  },
  "handshake": {
    "timeoutMillis": 5000,
    "maximumConcurrent": 256,
    "acceptedQueue": 256
  }
}
```

```bash
cogniviumd serve \
  --data-dir /srv/cognivium/data \
  --listen 0.0.0.0:8443 \
  --api-keys-file /run/secrets/cognivium-api-keys \
  --tls-config-file /run/secrets/cognivium-transport-tls.json \
  --tls-reload-interval-ms 1000

curl --fail --cacert /run/secrets/cognivium-server-ca.pem \
  --cert /run/secrets/agent-reader.pem \
  --key /run/secrets/agent-reader.key \
  -H 'authorization: Bearer <short-lived-token>' \
  https://db.example.org:8443/metrics
```

五语言SDK统一使用`server CA file + client certificate file + client private key file + server name`
四个概念字段；MCP对应`--server-ca-file`、`--client-certificate-file`、
`--client-private-key-file`和`--server-name`。显式CA替换平台根，server name必须与URL规范主机
完全相同。各语言字段、环境变量和构造示例见[SDK指南](sdk/README.md#tls-13与mtls)，MCP部署见
[MCP使用指南](docs/MCP_SERVER.md#tls-13与mtls)。

客户端叶证书必须由当前CA验证、具备客户端用途且恰好含一个允许trust domain下的规范SPIFFE
URI SAN；CN、DNS SAN、socket地址和HTTP身份header均不参与工作负载授权。证书绑定只收窄
Bearer已授予的tenant、subject和action。仅需服务端认证时可设`mode`为`server`并省略
`clientCaFile`、`trustDomains`和`bindings`，但该模式不提供工作负载身份。

`connections`限制从TCP accept到HTTP/1.1或HTTP/2连接销毁的完整生命周期，而非只限制TLS
握手；`maximumConcurrent`和`maximumPerIp`均为1～4,096，后者不得超过前者。握手并发和成功
队列也不得超过总连接上限。Linux会为数据库、日志和管理操作保留256个open-file额度，并把跨
热更新代次的listener总连接数限制在`min(4,096, soft nofile - 256)`内；额度不足或
`/proc/self/limits`不可解析时拒绝启动/激活。反向代理或NAT会让多个客户端共享来源IP，部署时应
按拓扑显式设置per-IP上限，但它不能替代内核backlog、网络速率限制或上游DDoS防护。

轮换时先以新文件名写入并同步证书、私钥、CA/CRL，最后以更高非零`generation`原子替换配置
根并同步父目录。任一候选失败会拒绝新握手、令readiness与业务失败关闭；liveness仍反映进程
存活。CRL在激活前验证当前CA签名、`thisUpdate`/`nextUpdate`、scope和单调number；到达最早
`nextUpdate`后已有连接请求、readiness和新握手统一失败关闭。相交trust authority不能降号、
同号换内容或移除旧scope，完全更换CA的联合高代快照才可清除旧scope。同内容仅能在尚未到期时
恢复；更高代完整快照原子生效，旧keep-alive连接在下一请求被代际门禁拒绝。完整合同和当前未
关闭门禁见[基础设计](docs/adr/0515-inbound-tls13-mtls-workload-identity.md)、
[撤销与轮换设计](docs/adr/0518-crl-monotonicity-http2-and-joint-rotation.md)及
[验证记录](docs/INBOUND_TLS_VERIFICATION.md)。

需要由受管 OIDC issuer 远程轮换验证公钥时，使用第四个互斥入口：

```bash
cogniviumd serve \
  --data-dir /srv/cognivium/data \
  --oidc-authorization-file /run/secrets/cognivium-oidc.json \
  --authorization-reload-interval-ms 1000
```

配置文件必须是绝对路径、非符号链接且权限精确为`0400`或`0600`。最小完整示例为：

```json
{
  "format": "cognivium.authorization-oidc.v1",
  "policy_epoch": 1,
  "refresh": {
    "minimum_seconds": 30,
    "maximum_seconds": 300,
    "stale_if_error_seconds": 3600,
    "connect_timeout_millis": 1000,
    "request_timeout_millis": 5000,
    "failure_backoff_initial_millis": 500,
    "failure_backoff_maximum_seconds": 60,
    "failure_jitter_percent": 20,
    "maximum_parallel_fetches": 4
  },
  "network": {
    "address_scope": "public",
    "cache_directory": "/var/lib/cognivium/oidc-cache"
  },
  "issuers": [{
    "issuer": "https://identity.example/tenant",
    "audiences": ["cogniviumdb"],
    "algorithms": ["EdDSA"],
    "maximum_lifetime_seconds": 300,
    "clock_skew_seconds": 5,
    "capability_ceiling": ["knowledge.read"],
    "workspace_required": false,
    "purpose_required": false
  }]
}
```

私网 issuer 必须显式使用`"address_scope":"private"`；私有 CA 通过同一`network`对象的
`additional_root_ca_file`指向另一份绝对、私有、最大1 MiB的 PEM bundle。Discovery issuer 必须
逐字节等于配置值；可选`jwks_uri`可进一步固定精确地址。`policy_epoch`只在本地授权策略变化时严格
递增，纯远端换钥由耐久缓存自动分配单调 generation。未知`kid`不会触发网络，请求路径只读取不可变
provider 快照。该入口只取得验证公钥，不实现登录或签发，也不会把任意 OIDC access token 自动变成
Cognivium capability token；token 仍须满足现有 claims、audience、生命周期和 capability ceiling
合同。完整设计与已验证边界见[ADR-0512](docs/adr/0512-bounded-remote-oidc-jwks-source.md)及
[验证记录](docs/OIDC_AUTHORIZATION_SOURCE_VERIFICATION.md)。

## 工程质量

[ADR-0057](docs/adr/0057-bounded-recovery-proof-and-streamed-replay.md) 将恢复对照拆成有界分页指纹、checkpoint 顺扫与两遍历史重放；[ADR-0058](docs/adr/0058-checkpoint-recovery-pack-and-wal-retention.md)进一步用顺序不可变 recovery pack 固定 `1..D`，WAL v3 只保留 `D+1..H`，并接入三方交叉证明、备份、旧/新根故障恢复和未引用文件回收。[恢复包验证记录](docs/RECOVERY_PACK_VERIFICATION.md)保留全部故障与性能证据；Engine State 等剩余 owner、真实 HDD、远端保留目标和双原生 CI 仍为未完成门禁，不代表全产品生产认证。

HDD 存储与性能验收以 [ADR-0048](docs/adr/0048-hdd-profile-and-checksum-codec-kernels.md) 为规格：控制 source/page/回表与维护债务，区分真实 HDD、虚拟持久盘和热缓存。[ADR-0066](docs/adr/0066-versioned-page-codec-registry-and-work-accounting.md) 已增加独立版本化页 codec 注册表、可复用 session、显式文件格式映射及 codec/CRC 工作量账本；[ADR-0068](docs/adr/0068-parent-governed-columnar-read-cache.md)进一步把 row-group/filter cache 和 cache miss 全组解码纳入父预算；[ADR-0069](docs/adr/0069-parent-governed-source-and-lazy-extent-memory.md)继续治理文件 source buffer、lazy metadata、decoded extent 和单页 decode scratch；[ADR-0070](docs/adr/0070-governed-streaming-columnar-writer-memory.md)把 writer buffered/scratch、decoded-byte 分组和 Base/Run 全部生产组合路径接到相同父池，并以 128 KiB 有界合并/大块 vectored 发射消除大 group 完整副本；[ADR-0078](docs/adr/0078-safe-lz4-page-codec-and-hdd-gates.md)再增加受父预算约束的可选 LZ4 fast block codec、恢复包适配和固定跨架构 digest，[验证记录](docs/LZ4_CODEC_VERIFICATION.md)保留 CPU 与持久盘 30 样本。[ADR-0079](docs/adr/0079-versioned-adaptive-compression-probe.md)进一步以版本化、可扩展且有界的共通探测器修复周期与部分噪声页假阴性，并在 Columnar/recovery pack 共用相同策略；[探测器验证记录](docs/COMPRESSION_PROBE_VERIFICATION.md)保存被门禁拒绝的原型结论、最终 CPU 硬门禁和持久文件证据。[ADR-0124](docs/adr/0124-positioned-io-kernel-and-backend-evidence.md)再把 Storage/Index artifact 的 positioned-read 状态机收口到无分配共通内核，指标分离逻辑 source、backend attempt、governor 和 leaf block 层；[验证记录](docs/POSITIONED_IO_VERIFICATION.md)保留持久卷 30 对软件消融及其非物理 HDD 边界。[ADR-0164](docs/adr/0164-deadline-indexed-device-io-scheduler.md)进一步将同class调度改为deadline窗口内的workload公平轮转，并以严格有界的按workload ticket索引消除总waiter重扫；[验证记录](docs/DEADLINE_IO_SCHEDULER_VERIFICATION.md)保留两轮被拒绝的回归原型及最终软件消融。CRC 保持跨架构 IEEE 格式，支持共通 auto/portable/hardware 内核；Raw 页去重校验，压缩页仍有双 CRC。默认压缩仍为 Raw，未完成物理 HDD 和原生 ARM64 性能认证的算法或 I/O 后端不会自动启用。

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
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-targets --all-features
COGNIVIUM_EXPECTED_NATIVE_ARCH=x86-64 ./scripts/check-native-architecture.sh
./scripts/test-native-architecture.sh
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

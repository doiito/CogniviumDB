# 需求追踪与验收矩阵

状态：Living document。每个 `Complete` 必须同时有实现、自动化测试和运维边界；只有 SPI 或设计不得标记完成。

## 2026-09-24 新增需求：量化、learned-sparse、SDK 与 MCP

以下项目已完成设计冻结，不得从 ADR 或 SPI 的存在推断完整实现：

- [ADR-0278](adr/0278-portable-rabitq-quantization.md)，`Partial`：[RaBitQ 1-bit foundation 验证](RABITQ_1BIT_FOUNDATION_VERIFICATION.md)已实现可扩展量化 SPI/registry、safe Rust portable codec/估计器、完整性 artifact、独立量化候选图，并接入 `index-ann` 的 FP32 精排与 recall 激活门禁。Extended 4/7-bit、SIMD、双原生、真实领域质量集和持久盘性能尚未完成；压缩收益按总 artifact/常驻内存实测，不使用理论位载荷冒充整索引收益。
- [ADR-0279](adr/0279-rust-learned-sparse-retrieval.md)，`Partial`：[learned-sparse foundation 验证](LEARNED_SPARSE_FOUNDATION_VERIFICATION.md)已实现独立 producer registry、规范稀疏输出、provider-neutral typed query/document/mutation与fail-closed index扩展、runtime内存治理、Rust SPLADE 后处理、离线模型 bundle、受治理 Rust 推理 adapter、resident/分页加权posting/base+delta、四文件artifact和完整Engine lifecycle。BM25/dense/learned-sparse预融合生成图种子，graph proximity独立排名后再做四通道有界RRF，并提供typed `strict | best_effort`完整性模式。生产路径不含 Python、远程推理或模型下载。真实模型全生命周期 E2E、External sparse generation、目标语种质量/性能和双原生仍未完成。
- [ADR-0280](adr/0280-python-typescript-sdk.md)/[ADR-0287](adr/0287-sdk-typed-retrieval-response.md)，`Partial`：Python 3.10+ sync/async与Node.js 20+ TypeScript ESM已交付共享端点清单、严格配置/错误/凭据边界、可注入transport、redirect/retry关闭、受限流式读取、semantic export二进制证明和受限分页；Python wheel/sdist与零运行时依赖npm tarball均通过双构建逐字节对拍、成员allowlist和离线安装。两者的GraphRAG现返回运行时验证的完整EvidenceBundle/Claim/Evidence/contradiction/trace类型，公开learned-sparse候选、generation、watermark与降级来源，未知字段通过raw保真；Python拒绝bool-as-int，TypeScript拒绝unsafe integer。两者在同一production daemon的写入、typed GraphRAG、真实continuation、Memory、Outbox、Context/Semantic Document和两种semantic export E2E已通过。其他成功响应的完整typed覆盖、全部旧SDK清单覆盖、SBOM/签名及当前提交双原生结果仍开放。
- [ADR-0281](adr/0281-agent-mcp-server.md)，`Partial`：[MCP Server验证](MCP_SERVER_VERIFICATION.md)已冻结 MCP `2026-07-28`与官方Rust SDK版本，交付独立stdio binary、无状态discover/逐请求元数据、只读默认/写入显式allowlist、写入幂等键、单帧/JSON复杂度/响应字节/deadline/显式取消/最大并发、脱敏审计，以及capability/tool-schema/动态readiness resource。query及带proof校验的semantic export真实production daemon E2E已通过，且架构门禁禁止依赖Engine/storage/index。长时间压力与随机framing fuzz、远程transport、制品SBOM/签名及当前提交原生ARM64仍开放。
- [ADR-0282](adr/0282-learned-sparse-paged-artifact.md)/[ADR-0283](adr/0283-paged-sparse-delta-provider.md)/[ADR-0284](adr/0284-learned-sparse-provider-adapter.md)/[ADR-0285](adr/0285-learned-sparse-full-semantic-scrub.md)，`Partial`：已实现独立raw weighted-posting page、term/document小根分页目录、连续extent、双层I/O预算、canonical meta、硬上限buffered四文件builder、跨架构golden，以及带共享父池内存所有权、连续原子apply、base遮蔽和resident逐bitoracle的分页base+delta语义层；通用typed query/build/apply合同、受治理runtime入口、buffered/range Provider、完整Engine lifecycle和`FullArtifact`交叉语义scrub已交付。External build及真实模型/非功能证据仍未完成；不得将buffered builder的成功外推为大数据生产构建能力。
- [ADR-0286](adr/0286-engine-learned-sparse-generation.md)，`Partial`：已交付先于目录副作用校验的可选离线Rust模型runtime、摘要固定ONNX Runtime与bundle的共用加载预算、共享父内存下的inference/query/generation/mutation/catch-up子域、模型身份绑定、`builtin.sparse.paged`条件注册、typed Claim投影，以及`claim-sparse`的显式snapshot水位、buffered build、原子发布、verified-range重开、FullArtifact后Ready、激活/同模型回滚、逐commit在线同步、受限restart追平与当前快照typed查询。候选经两阶段有界四通道RRF、typed strict/best-effort完整性语义与权威复核。默认disabled保持零模型I/O；ADR-0287已关闭Python/TypeScript GraphRAG typed explain/provenance。External build、真实模型全生命周期E2E和非功能证据仍开放。
- [ADR-0288](adr/0288-hyperbolic-vector-metrics.md)，`Partial`：[双曲向量验证](HYPERBOLIC_VECTOR_VERIFICATION.md)已交付独立 metric kernel SPI、Poincaré Ball/Lorentz Hyperboloid严格验证、可配置曲率、稳定精确测地距离、模型等距互转、真实双曲距离图 ANN，以及分页 artifact 的零分配精确扫描/重排、delta和重开；旧图格式兼容，RaBitQ 对双曲配置在准入前失败关闭。当前 x86-64 持久 ext4 warm smoke 显示超越函数使 Poincaré/Lorentz 扫描 P50 分别为 Cosine 的 1.94x/1.73x；设备为共享Virtual Disk且physical read为0。原生 ARM64、物理 HDD cold/warm、领域层级质量集、SIMD消融和 DiskANN 切空间候选仍开放。
- [ADR-0289](adr/0289-complete-p0-vector-distance-semantics.md)，`Partial`：[P0 向量距离验证](P0_VECTOR_METRIC_VERIFICATION.md)已补齐 L2-square、Inner Product 与四种显式 normalization，统一 scalar/页字节 authority，并贯通图 ANN、FP32 精排、分页 external/range/delta、v1/v2 图兼容和量化失败关闭。全工作区测试、strict Clippy、架构/正式文档门禁通过；持久 ext production smoke 覆盖七种 metric/策略 case，但环境为共享 x86-64 Virtual Disk、physical read 为零。原生 ARM64、物理 HDD cold/warm/mixed、领域质量和硬件 kernel 消融仍开放。
- [ADR-0290](adr/0290-portable-fp16-bf16-sq8-quantizers.md)，`Partial`：[可移植标量量化验证](SCALAR_QUANTIZATION_VERIFICATION.md)已交付 FP16/BF16 ties-to-even 与 generation-segment SQ8、统一小端强校验 artifact、四种欧氏 metric、无分配估计、内存合同、独立量化图和 ANN FP32 精排/Recall 门禁。本机 4,096×128 production profile 的完整 artifact/raw 为 0.5001/0.5001/0.2505，合成 mean Recall@10 为 1.000/1.000/0.975；portable 全扫描均慢于 exact FP32，因此不宣称查询加速。PQ/OPQ/Binary、真实领域质量、原生 ARM64、物理介质和 SIMD 仍开放。

所有新增生产代码继续使用 Rust 1.98.1；Linux x86-64 与原生 ARM64 是发布硬门禁。持久性能测试不得位于 `/tmp`/tmpfs，物理 HDD 结论必须来自物理机械盘 cold/warm/mixed 证据。

ADR-0187及[整数块编码验证](INTEGER_CODEC_VERIFICATION.md)新增独立、可扩展的整数codec/kernel架构：
128-value FOR-BitPack/Raw64独立块、块级encoded/decoded CRC、容器强摘要、选择性解码、typed v1/v2兼容
和高熵完整成本回退均已实现。x86-64持久Virtual Disk五分布×30对证明可压缩分布减少46.05%～96.05%
字节，但portable encode/decode CPU和普遍write+sync收益门禁失败，故默认仍为FixedWidth且Hardware失败关闭。
该证据不关闭物理HDD cold/warm/mixed、原生ARM64/NEON、跨架构互换或默认启用门禁；也不授权
Direct I/O或`io_uring`。

ADR-0177 的[Engine Typed 分页验证](ENGINE_TYPED_PAGINATION_VERIFICATION.md)已将固定 storage snapshot
分页串联到 Resource/Claim authority 查询，COUNT 不保留行，默认顺序用逻辑 ID 全局 Top-N，显式
排序继续受 `max_sort_rows` 限制；跨页 work 求和、内存峰值、backend unknown 和 continuation trace
均有独立合同。300 行高位 `SKIP` 回归及全量测试通过；4,096 行三 codec×七场景×30 对持久虚拟盘
报告实际形成2～5页且无 admission fallback。ADR-0272再交付有界HTTP结果分页：只执行一次原子查询，
在既有结果父池内持有最终有序结果，以tenant绑定、绝对TTL、容量上限、幂等重放和两代token回收的随机
capability切片；默认顺序、显式排序、关系、聚合与SKIP/LIMIT均与原查询一致，wire编码失败回滚新会话。
ADR-0273再交付失败安全的分层read observer、Storage phase收据、Engine跨页聚合及普通/分页首请求HTTP
`query_receipt_v1`；失败不返回业务行、不发布capability，校验/认证失败不伪造执行工作。该项仍为 Partial：
ADR-0274已增加独立受治理的追加式逻辑身份AVL目录、连续commit水位和固定root，符合资格的单一
Claim/Resource查询可按逻辑ID进行常量结果内存流式分页；authority固定快照逐项复核完整语义，SKIP/LIMIT、
扫描预算和绝对deadline跨页累计，续页失败返回部分工作收据，显式不合格请求失败关闭而auto只在源读取前
回退。ADR-0275将该目录固定为advisory index：retryable在线同步或启动重建失败不影响readiness与其他索引，
水位缺口不被越过，显式streaming稳定拒绝而auto在读取前回退；既有固定root会话跨目录降级以及checkpoint/
compaction全部9个Storage发布点的Error/Panic共36个故障场景保持逐值一致，低预算重启保持普通查询可用并可在
提高预算后完整重建。10,000行×30对持久ext4首页与完整40页报告已证明逐值等价、批量点查及结果池峰值降低
97.03%以上。ADR-0276进一步交付稳定`id@version`、对象安全Provider构建SPI、不可替换注册表、Runtime注入和
daemon显式选择；未知key在数据目录副作用前拒绝，rebuild/empty/apply的Provider身份及水位均在安装或推进时
复核，注入Provider的启动、提交、streaming、指标和低预算降级测试通过。当前提交原生ARM64及物理HDD
cold/mixed认证尚未完成。显式排序、聚合和关系仍使用有界
materialized路径，warm-cache `read_bytes=0`不冒充物理HDD证据。

ADR-0178 的[Authority Key-Space 准入验证](AUTHORITY_KEYSPACE_ADMISSION_VERIFICATION.md)将内部物理键
grammar和字节公式绑定到typed schema/version；未知合同在I/O前回退，collector继续核对实际分配。
4,096行、三codec、七场景、每臂30样本的持久复测保持全部结果、页链和逻辑/backend I/O不变，
candidate admitted由1,062,944 B降至33,145 B（-96.88%），retained仍为31,008 B。共享warm虚拟盘
跨轮P50波动不用于速度结论；物理HDD、当前提交双原生和全进程结果父池仍保持发布硬门禁。

ADR-0179 的[Engine 查询结果内存验证](ENGINE_QUERY_RESULT_MEMORY_VERIFICATION.md)以进程 retained-memory
父池的独立 child 治理最终结果树。typed、authority fallback、index、普通/双向索引 relationship、
Evidence 和 `RELATED` path 已统一进入先准入后投影的 `QueryRowCollector`；COUNT、全局逻辑 Top-N、
显式排序、父池竞争、失败守恒和 response 生命周期均有自动化门禁。该项仍为 Partial：当前提交原生
ARM64 尚未完成；HTTP encoder buffer、查询中间集合与调用方复制是独立
开放内存域，不能将本项描述为完整进程 RSS 或 HTTP response 上限。x86-64持久ext4的4,096源行、
两臂各30样本CPU驻留消融的P95比值为1.7231、绝对增量136 ns/源行，已通过P95≤2倍且
绝对增量≤250 ns/源行的组合门禁；该报告没有storage I/O，
不冒充物理HDD认证。

ADR-0180已实现查询HTTP wire buffer的独立父池子域、两遍计数/准入/有界编码、最后bytes owner释放、
稳定背压和指标合同。配置与CLI在创建目录前失败关闭；query handler保持JSON协议并设置精确长度，低额度、
并发body、收集后bytes生命周期和重试均有自动化测试。绑定`a5b3afc`的x86-64持久ext4 30对CPU消融
以2.0604倍P95与1 ns/encoded-byte增量通过组合门禁；原生ARM64门禁仍待关闭。其他HTTP endpoint、
socket/TLS buffer与客户端复制明确保持开放。

ADR-0181～0183及[索引故障与 Typed Pack 验证](INDEX_FAILURE_TYPED_PACK_VERIFICATION.md)关闭了索引可降级
故障直接跳回常驻全量 authority 的旁路：执行器释放索引锁后，在编译时固定 snapshot 上优先执行分页 typed
storage authority；deadline、损坏和资源上限不被伪装为可降级。小于等于64 KiB的typed pack使用一次受父级
内存准入的positioned read，大pack保持三段选择性读取；SelectiveV2仍只信任directory和目标entry的独立
CRC，未请求extent损坏不扩大故障域。4,096行三codec×七workload端到端报告将candidate source调用降低
40%；clean revision的3,220-byte pack同进程30对因果A/B将调用降低66.67%、字节增加126.76%，wall
paired均值改善4.66%，95%区间为-5.60%～-3.61%。该证据来自warm非独占Virtual Disk，真实物理HDD
cold/warm/mixed、QD 1/2/4、当前提交原生x86-64/ARM64和长稳仍保持发布硬门禁。

ADR-0057 的[有界恢复对照设计](adr/0057-bounded-recovery-proof-and-streamed-replay.md)新增共通分页摘要表与流式序列化摘要、打开前 visitor、checkpoint 顺扫核对及两遍历史重放，移除生产启动全量 payload 对照/排序；ADR-0058 再实现顺序不可变 recovery pack、WAL v3 anchor、pack+tail 重放/verify/backup、三方交叉证明和安全物理回收。ADR-0080 已治理索引原始 artifact 加载/交接，ADR-0081 继续治理 Provider 解码、构建、增量变更和常驻 handle；Engine State 与其他剩余 owner 仍非全进程有界。此项仍为 Partial：远端归档/PITR/CDC/legal-hold lease、真实 HDD 冷读和双原生完整验证必须单独提供。

前一阶段证据见[有界恢复验证](RECOVERY_STREAM_VERIFICATION.md)；新增 [recovery pack 验证](RECOVERY_PACK_VERIFICATION.md)覆盖 provider/WAL/Engine 故障、28 个独立进程退出点、旧 Manifest 建模分支、备份与三轮各 12 case×30 对持久路径性能报告。最终 x64 warm-cache 虚拟盘结果没有证明 Raw 全面回归；高度可压缩输入下 adaptive 空间约 -97.9% 且部分 case 更快，但不足以更改 Raw 默认。真实 HDD、ARM64 和双向互换仍未完成，CI 付款/额度外部阻塞不降低门禁。

ADR-0109 的[恢复包命名空间验证](RECOVERY_PACK_NAMESPACE_VERIFICATION.md)进一步覆盖 O(1) publisher inventory、64-entry metadata量子、reader verified open、先证后删reconcile和Engine专项指标。64/4,096/65,536项的30对持久虚拟ext4 warm A/B中，大目录算法状态模型降低98.44%/99.90%，35,040次metadata准入守恒；计时区间物理I/O为零，故物理HDD cold/reconcile/fsync、干扰和原生ARM64门禁仍为Partial。

ADR-0110 的[WAL 命名空间验证](WAL_NAMESPACE_VERIFICATION.md)进一步覆盖 WAL open/rotation/retention/verify 的 O(1) inventory、64-entry metadata 量子、verified open 以及 orphan segment/Manifest temporary 的先证后删 reconcile。64/4,096/65,536 项的 30 对持久虚拟 ext4 warm A/B 中，大目录状态模型降低 98.44%/99.90%，35,136 次 metadata admission 守恒；计时区间 physical I/O 为零，故物理 HDD cold/reconcile/fsync、干扰和当前提交原生 ARM64 门禁仍为 Partial。

ADR-0111 的[WAL 恢复内存验证](WAL_RECOVERY_MEMORY_VERIFICATION.md)将 reader buffer、原始 frame payload 和 compatibility collection 接入进程 retained-memory 父池；首遍 proof、二遍 replay、verify、backup 与 checkpoint 共用同一 capability，逐 frame reservation 随唯一 owner 保留。128 B～1 MiB 四组各 30 对持久虚拟 ext4 warm A/B 的内存守恒及 wall/CPU P95 门槛通过；physical I/O 为零，且 Engine State、解码后完整 record collection、物理 HDD cold 与当前提交原生 ARM64 仍为 Partial。

ADR-0113 的[Engine State 迁移验证](ENGINE_STATE_MIGRATION_VERIFICATION.md)先固定磁盘权威最终边界，并完成行为保持型领域拆分：组合根不再拥有单体业务集合，Knowledge、Semantic、Resource、Delivery、Catalog 分属独立模块。Resource/Claim 查询随后切换到对象安全、Provider-neutral 的 repository/snapshot capability。ADR-0114 再固定 Knowledge 对象/closure、epoch coverage、受治有界外排和 HDD/CPU 边界，并已将 Observation、Evidence、Claim 的在线写入纳入 DurableRecord 同批原子投影；promotion 和 Resource/Claim transition 前任均从固定磁盘快照读取。ADR-0115 的共通 external-sort crate 已交付 checked plan、带固定 golden digest/每记录 CRC/整 run digest/fence 的先验后读 codec，以及全操作内存/同设备容量预准入、受治 workspace、顺序 spill、固定 fan-in 多轮 merge、跨 run 重复策略、批量 sink、二阶段 transform 和 owned iterator。`ScratchRoot` 以 owner marker、独占 capability、固定父预算和两遍先证后删协调真实 `exit(86)` orphan，非保留文件不受影响并可同 root 重做。ADR-0116 再把同根 scratch 接入数据库写锁内的 startup，以 identity event→physical row 两阶段受限外排重建 Resource/Observation/Evidence/Claim 全历史和 closure，并将固定二进制 epoch-2 coverage、domain digest、source hash chain 与对象同一 Manifest 发布；在线提交和恢复 proof 均验证 source chain。ADR-0117 公开无业务标识的 A/B shape、plan digest、run/pass/live-file、pipeline memory/scratch 上界和耗时快照。ADR-0118 又为共通外排的13个排序和3个reconcile持久化边界完成Error/unwind/独立exit矩阵，任一点后均可回收并同根重做；真实 epoch-1 Base/checkpoint/WAL tail 的上层16-case进程矩阵也逐点恢复四域历史和coverage；控制器不进入默认依赖图。ADR-0119再以独立capability精确报告外排logical read/write、seek/flush、metadata、file/directory sync、生命周期和actual live-run peak，两阶段共享一个收据且不对全局governor做污染差分。该证据仍不关闭完整迁移/块设备physical I/O、上层全量切读、全历史内存恢复、超内存/cgroup、物理 HDD 和双原生认证。

ADR-0124 新增格式无关、无分配的共通 positioned-read 完整读取内核，并由 Storage 与 Index artifact 生产文件 source 复用；可控 seam 覆盖短进展、中断、零进展、EOF 与溢出，外层 max-request 分块测试证明 source logical、backend attempt 与 governor 三层守恒。Engine 指标兼容增加 backend calls/interrupts/short-progress，不能把 page-cache 命中的 syscall 当作 HDD seek 或 leaf block I/O。该实现不改变格式、CRC 或 codec 默认；物理 HDD cold/warm/mixed 30 对和原生 x86-64/ARM64 仍是 `io_uring`、Direct I/O 或其他后端进入生产前的硬门禁。

ADR-0125 将 LocalArtifactStore 创建的 verified-range 与 External scratch 文件 source 接入独立进程级总账本；logical call/bytes/error、backend call/interrupt/short-progress/failure 在 source/generation/Provider 释放后仍可由 Engine 嵌套指标观测。越界与 governor 拒绝不会伪造 backend failure，digest verify 失败前的真实工作不会因 fallback 丢失，计数饱和且无业务高基数标签。buffered eager、metadata/publish、远端 source 和 leaf block I/O 仍分层；物理 HDD 与双原生后端裁决保持 Partial。

ADR-0126 对 Range I/O 总账本增加零增量无 CAS 快路、八线程精确守恒与持久卷 30 对消融。32 KiB/1 MiB 的 mean wall 变化为 -0.240%/-1.329%，95% 上界 +1.727%/+0.755%，分别通过预设 +5%/+3% 门槛；两臂 checksum/backend 收据相同，candidate 31,680 calls 与 1.875 GiB 精确入账。schedstat 分辨率不足被明确记录，物理读取为零且介质是非独占 Virtual Disk，故只关闭 warm 软件开销，不改变物理 HDD、双原生或 I/O backend 的 Partial 状态。

ADR-0127 将外排序私有的 mount→partition-parent→slave→leaf 解析、设备属性、Linux block stat checked delta 和物理 HDD 通用拒绝条件抽为 testkit 共通模块，并接入 Range A/B。绑定 `9219beb` 的报告从 `8:49` 正确解析到 `sdd`，保存零 leaf physical reads，并因 Virtual model/非独占宿主稳定拒绝认证；32 KiB/1 MiB wall 上界 +1.887%/+1.837% 继续通过软件门禁。模块全部 target 的 ARM64 musl 交叉检查通过，但全 workspace 因本机缺少目标 C sysroot 未完成，物理 HDD/cold/mixed/完整双原生仍为 Partial。

ADR-0164及[Deadline设备I/O调度器验证记录](DEADLINE_IO_SCHEDULER_VERIFICATION.md)扩展“HDD存储与资源约束”“可观测/可复现”和“性能”行：同class现只比较各workload FIFO head，以最早deadline加可配置slack形成eligible窗口并在窗口内轮转；四个class使用严格受当前queue cap约束的ordered ticket索引，正常选择从扫描总waiter的`O(Q log W)`收敛为`O(W)`。snapshot新增slack和每class promotion计数。4,096 waiter的production resident-CPU 30对消融保留两轮回归原型；最终1/64/4,096 workload配对均值分别改善99.35%/99.39%/95.01%。该证据不含设备I/O，环境为非独占x86-64 Virtual Disk，因此原生ARM64、物理HDD queue depth 1/2/4、query+maintenance、deadline miss、cold-cache和长稳仍为Partial，也不授权默认压缩、手写SIMD、Direct I/O或io_uring。

ADR-0218新增可恢复复制的物理HDD精细门禁：16 KiB～16 MiB页、三codec/三熵、六条轮换durability arm，分离decode/CRC、append、payload sync、ledger发布、恢复重验与最终rename；25%/50%/75%重开及payload已sync但ledger未推进的精确故障arm都保存实际verified页和重传bytes。阶段observer已实现零时钟关闭快路、纳秒/bytes/成功事件和panic隔离，并通过恢复、exit与网络E2E回归。配对工具保存总wall原始样本、线程CPU、process I/O、leaf block delta、CRC backend与阶段分位，拒绝tmpfs/跨mount/覆盖报告及不完整认证声明；schema v2流式重建确定性Raw/LZ4/Zstandard×低/混合/高熵页，记录probe/编码、实际回退和压缩比，不缓存GiB package。64 MiB最大原子record以64 MiB+16 B frame独立默认case运行且不得拆分。认证另要求编译target、原生kernel与Rust host规范化后一致，未知或仿真身份进入platform拒绝。所有Virtual Disk smoke均只验证工具与守恒，不能冒充HDD结论。认证要求每case至少30对、1 GiB、真实rotational leaf、cache与干扰声明，以及原生x86-64/ARM64互换。额外SIMD、默认codec、Direct I/O与io_uring均有端到端P95/P99、CPU、写放大和故障恢复阈值；干扰、cold-cache及物理双架构报告完成前不授权生产开关。

双原生聚合器现严格验证两个有界非symlink报告的clean revision、互补原生身份、空拒绝、完整63×30×6矩阵和逐sample package digest等价，输入及矩阵以BLAKE3绑定并create-new输出。基础聚合状态仅为组件通过；认证入口还强制读取两份方向互补的artifact消费回执。独立warm/cold、idle/query/checkpoint三类干扰和部署SLO缺失时固定拒绝`production_hdd_certified`。

跨架构artifact协议现以生产store生成已发布package和真实中断ledger，控制清单绑定原生身份、clean revision、两个manifest及树摘要；consumer在打开store前验证树，随后逐record消费完整package、从对端ledger的三页前缀只续传后三页并再次全量验证，create-new回执保存恢复守恒。同架构状态机回归已通过，回执已接入聚合器；当前环境尚未取得真实双原生两向回执，因此生产认证仍关闭。

聚合器已要求两份互补方向回执与组件同revision、不同fixture树、有效package/tree摘要和非零恢复守恒；通过后只将artifact consumption标为完成。当前环境仍未产生真实双原生回执，且warm/cold、三类干扰与SLO未完成，生产认证继续关闭。

ADR-0219冻结下一门禁的模块与证据契约：基础矩阵只负责广度选型，确定性选择清单绑定当前默认与candidate；每个原生架构必须提供
`warm/cold × idle/query/checkpoint`六份独立报告。warm执行不计时预读强校验，cold要求独占Linux cache控制收据与实际leaf读；query/checkpoint使用真实数据库路径并保存正确性与逐操作延迟。部署方必须提供无默认放行值的版本化SLO，聚合器逐条保存actual/limit后才能决定生产状态。六条复制arm已抽取为共享执行内核，统一可恢复前缀、未入账尾页、重传、强校验和阶段事件，并提供不计入复制计时的失败关闭hook；原矩阵已切换到同一内核。真实query/checkpoint workload driver、独占cold控制器、单sample组合器、平衡配对矩阵协调器与严格六场景报告生成器均已实现，生产CLI和fixture生成已完成，真实双架构执行仍为Partial。

运行场景纯契约与SLO求值现已实现：有界非symlink输入、精确双架构六场景集合、36 case、至少30样本、选择配置/逻辑package/设备拓扑绑定及cache、恢复、前台守恒均机器校验；
求值采用每case最坏尾延迟和current/candidate逐样本配对回归，合成证据及多类mutation测试通过。真实query逐次oracle验证、真实事务+checkpoint并重开verify的workload driver已实现；warm预读和独占Linux cold控制器已实现强校验、显式授权、内核锁、root/mount namespace、syncfs、boot身份及leaf sector收据。单sample组合器已串联封闭持久package源、cache、ready/stop barrier、前台收据和六arm内核；持久源篡改在计时前失败且保留诊断现场。严格生成器要求完整36-case×30-sample、分别绑定逻辑/实际编码bytes、cache身份、工作量守恒及精确区间CPU/run-delay/I/O/sync测量，并以有界同目录create-new方式发布；合成报告已与独立读取器互认。完整矩阵协调器轮换arm/熵并交替current/candidate先后，checkpoint跨sample幂等键不复用。平台证据改为共享探测器采集原始target/kernel/Rust host、filesystem、mount和递归leaf topology；读取器重算摘要并拒绝cross-compile、非规范拓扑、非旋转或虚拟设备，不能再用调用参数自报。真实持久盘场景E2E和双原生实测仍未完成，因此状态保持Partial且当前不能生成生产认证。

最终合并状态机与opt-in脚本已实现：严格基础聚合、双向互换、选择清单、两个架构六场景全集和部署SLO全部成功时才允许生产标志为true；规范场景目录拒绝缺失、额外文件和
symlink，输出create-new且不得写入证据目录。生产运行CLI、逻辑package与超cache查询fixture生成均已完成，物理宿主运行尚未完成；当前没有真实报告可通过该状态机，整体仍为Partial。ADR-0221另增加受管副本离线seed/install/verify CLI，真实backup→seed→package apply→verify进程E2E与重复安装幂等已通过；ADR-0222再增加来源身份与摘要链绑定的耐久HTTP镜像、整包预算、单写者锁和单次/常驻CLI，真实服务→独立进程spool的首次、零包重复与后续推进E2E已通过。ADR-0223～0225继续交付在线query lease、多代认证Manifest链追赶、跨进程数据库锁pin、可恢复旧generation回收，以及namespace删除证明与完整payload scrub分层；这些能力仍不代表在线failover。

ADR-0227～0236已交付Generation V2、版本化分块Merkle sidecar、持久渐进scrub、分页reader、固定内存external builder、分层差异报告、generation动作计划、物理执行准入、耐久repair workspace，以及Flat/Merkle复用、替换、范围patch和混合恢复。ADR-0237继续交付常量空间attempt coverage、冻结文件身份、版本化语义profile/receipt、严格`VerifyingGeneration`/`ReadyToPublish`转换，以及workspace外journal的固定bootstrap、双槽状态机和本地最终发布/恢复；ADR-0265将execution plan升级为v7，新增固定最新audit原子发布/readback、journal私有rename、三成员有界删除、256项启动上限和认证后代迁移。同一尝试不重复payload强Hash，碰撞与重启各形成一次当前尝试完整证明；41个发布持久故障case均通过Error/panic/独立进程退出与幂等恢复。ADR-0260～0262进一步交付真实Engine适配器、远端Manifest/HTTP extent和有界Merkle规划。ADR-0263增加单一库/CLI编排、确定性workspace恢复和全局deadline约束，真实socket在首个extent中断后由独立CLI恢复并只读重开。ADR-0264又以6个执行故障点的Error/panic和36个独立进程exit case证明三个稀疏range、最终文件checkpoint及双槽边界均可恢复，并完成真实HTTP range执行/语义证明/发布。ADR-0266新增生产语义认证入口和有界syscall审计；远端原生x86-64 ext4的正常/损坏/锁负路径零写矩阵通过。ADR-0267再把CURRENT/Manifest/generation完整性读取纳入独立只读observer。ADR-0268继续封印完整repair的本地规划/workspace/publication读写、来源extent逻辑传输和父内存峰值；真实socket覆盖恢复发布、幂等零写及data/metadata/内存少一。ADR-0269再将Manifest/extent的HTTP应用层请求body、响应header/body、非密钥配置摘要和layer/配置漂移门禁纳入版本2资源回执。ADR-0270进一步以有界bootstrap capability封印repair与Engine语义子操作的首次设备身份解析，并将域建立后的解析接入同一observer；资源回执升级为版本3并分别保存resolver和bootstrap总量。ADR-0271再以发送前硬上限和v2 transfer receipt封印Manifest/extent的Request HeaderMap，顶层资源回执升级为版本4。Host/代理自动字段、HTTP framing、DNS、socket/TLS/TCP、普通堆、非repair直接metadata仍未形成全产品认证；ARM64同门禁因CI账户付款/额度阻塞没有获得runner。生产启用还必须取得物理HDD 30对及x86-64/ARM64双原生门禁证据。

ADR-0238/0239已把只读WAL、索引artifact和Storage打开接入Engine，WAL尾部改为受限内存重放；本机
持久卷测试对正常候选执行打开、verify、查询前后的完整目录树内容与成员对拍，低内存、orphan、非空
quarantine、符号链接和不可恢复尾部均失败关闭且不执行清理。ADR-0240又使活动索引缺失/损坏和
已回收artifact残留在只读启动时失败关闭，同时保持可写恢复的隔离与回退。ADR-0241使物理备份按
IndexCatalog非回收artifact枚举，Memory全文索引备份恢复E2E已验证；受管副本只读打开与安装前
双向比较provider权威物理清单和generation Manifest的路径、长度、head及已有摘要，不重复全量
payload Hash。ADR-0242为一次性受管副本验证提供只读共享root锁，本机持久卷V2独立进程
`verify`的clean、缺失/符号链接root锁全线程系统调用跟踪与候选目录树对拍通过；此证据不覆盖
repair workspace或WAL/索引损坏分支。ADR-0243交付同设备域独立操作I/O账本、累计准入硬上限、
operation deadline及外部父内存数据库根；同设备bootstrap治理I/O可通过严格operation runtime归属，
本机只读Engine注入和极小预算拒绝测试通过。ADR-0260已接入真实repair workspace语义适配器；ADR-0270再把repair
顶层和Engine语义子操作的resolver bootstrap纳入有deadline的次数上限，并让设备域建立后的再次解析进入observer。
非repair入口、其他直接metadata/直接I/O、双原生及物理HDD门禁仍未完成，故此需求域仍为Partial。
ADR-0254把 generation/repair 候选清单枚举从整棵目录一次元数据计费改为目录打开、
每次迭代、类型与长度查询逐操作准入；持久路径的预算少一拒绝、候选字节不变及
全工作区回归通过。这只覆盖清单的受控逻辑元数据操作；repair resolver已由ADR-0270独立分层，其他Engine直接
元数据调用、内存峰值或物理 syscall 收据仍不能由该清单计数替代。
ADR-0255进一步将 Engine 物理成员冻结的路径元数据、只读打开、fd 元数据分别准入；
持久路径精确 3/2 元数据配额、长度/符号链接拒绝和全工作区回归通过。物理备份计划
其他来源枚举仍含直接元数据访问，不将此局部改动记为完整 repair 收据。
ADR-0256把物理备份计划中无上游完整性证明的WAL来源长度读取改为源设备操作级
元数据准入，拒绝符号链接/特殊文件；带可信证明的来源不增加冗余stat。持久路径的
一次额度与后续少一拒绝、真实repair候选及全工作区回归通过。其他provider视图、
计划内存、Engine打开/查询的资源归属与最终语义receipt继续保持开放。
ADR-0244进一步将已验证artifact的`INDEX_DELTA_LIMIT`与损坏分开，只读模式受预算降级，
本机持久卷定向测试逐字节证明候选树不变，完整E2E通过最终backup→seed→只读服务；
未知catch-up错误和artifact损坏仍失败关闭，不将容量降级推广成任意错误吞没。
ADR-0245将governed设备数据按read/write/unclassified分账，并在只读观测句柄的设备
准入前拒绝write与unclassified；真实只读Engine测试的已完成governed数据均为read。
这仍未覆盖metadata写系统调用、resolver和直接I/O，不能将该局部read计数充作完整repair
`backend_read_bytes`或零写入认证。
ADR-0246已把repair admission的整笔resident预留转换为原父预算赞助的预付费子账本，
正常验证、恢复和同名碰撞共享同一父能力而每次调用独立计量峰值；通用端口拒绝独立根、
低报峰值或验证器返回后仍持有allocation。common及replication-local单元和发布故障
矩阵验证此合同。真实Engine验证器的所有堆分配、metadata和直接I/O尚未接入完整收据，
故不能据此认定全链路资源或生产级repair已完成。
ADR-0247进一步交付内部只读Engine候选核心证明：复用候选namespace校验、单次receiver
envelope校验、真实Engine verify、installed head和provider权威数据库清单双向比较，
最后封闭同一governor操作账本。本机持久卷真实backup→seed测试对正常与失败分支的
候选目录树做字节对拍。ADR-0248在同一预检中加入固定head的Resource/Claim权威
见证、两个领域的空域证明、资源索引`Exact(id)`候选复核及版本化摘要，本机持久卷
真实seed覆盖正例、全空、限额及目录树对拍。ADR-0249进一步把真实格式、
Manifest中已验证数据库成员、Engine/索引scrub和查询见证绑定为版本化数据库
权威身份，仅增量Hash成员元数据。该核心证明仍不包含repair-control内容验证、全部
metadata/直接I/O与实际堆分配计费；ADR-0260虽将它封装为发布所需语义收据，该收据仍不是
全链路资源认证。
ADR-0250将repair核心预检的同一绝对deadline传播到索引scrub、Storage活跃文件、
观察到期表及WAL/pack历史记录循环；打开阶段和单页CPU仍需单独覆盖。

ADR-0237的资源准入切片现已进一步落地，ADR-0265再将execution plan升级为v7：固定768-byte bootstrap v3完整绑定语义
profile；resident峰值、backend读取、metadata和elapsed上限分别进入父内存、设备I/O、操作数和全程deadline
门禁，resume在解析可变JSON前恢复同一profile；640-byte journal、双槽、CURRENT和最坏恢复pass已逐项进入
allocation与设备读写上界；v7再计入audit旧值/读回、独立写入及回收metadata，不再使用固定余量。ADR-0260已完成真实Engine适配；全资源、物理/双原生性能认证仍未完成。

ADR-0257新增持读租约的本地generation repair extent来源：请求必须匹配Manifest成员身份，
payload/sidecar按治理I/O流式读取，Merkle范围以固定buffer预计算声明摘要，流末复核
文件身份与内容；两个独立受管root上的真实repair workspace文件执行及覆盖检查已通过。
这只是可复用来源SPI的本地实现；ADR-0259/0260已分别补充远端HTTP extent和真实Engine
语义验证；ADR-0261已用二者完成真实socket Flat repair发布E2E，ADR-0262又完成远端Merkle差异
规划和稀疏range选择，ADR-0263完成可恢复的一次调用编排，ADR-0264完成跨进程range故障矩阵和真实HTTP稀疏range发布；这些证据仍不等于物理HDD性能或ARM64生产认证。
ADR-0258进一步增加显式批次读会话，把同一批extent的root布局枚举与Manifest读取
从逐请求降为一次；Reader独立延长租约直到准确EOF或关闭。持久路径三次同一extent请求的
受观测元数据操作数严格少于逐请求打开，跨root workspace已使用批次会话。
尚未取得真实物理HDD延迟分布、会话空闲阻塞策略或远端HTTP故障矩阵证据。
ADR-0259已加入仅受管只读副本当前服务代可用的repair extent HTTP端点和严格
同步流客户端；Bearer `replication.read`在JSON解析前门禁，extent响应不全量收集入内存，
每流固定64 KiB读槽、两个通道槽及发送中分块由共享transfer池预留256 KiB，
并与package传输共用非排队并发上限。真实loopback socket覆盖Flat、Merkle
range/sidecar、错误权限/generation、主库拒绝、错误摘要、重复/超限头、截断和
超时，并逐字节证明源root不变。ADR-0260已独立交付来源代绑定的真实Engine语义
适配器：资源child策略进入profile摘要，本地完整Flat repair从head 1发布至2并只读重开，
来源generation逐字节不变。ADR-0261又交付与服务handle同代的严格Manifest发现，并在同一
真实socket E2E中组合远端extent、真实语义收据和最终发布；ADR-0262在相同严格extent客户端上
增加有界远端Merkle sidecar规划；ADR-0263再交付库/CLI自动运行入口和确定性workspace恢复。ADR-0266已取得x86-64真实repair语义验证的系统调用零写证明，ADR-0267已封印认证入口的generation读取与父内存资源，ADR-0268已封印完整repair的本地读写和extent逻辑传输，ADR-0269/0271已封印Manifest/extent的HTTP应用层请求header/body与响应header/body分项，ADR-0270已封印repair resolver bootstrap和域内后续解析；这些证据不替代跨主机TLS/证书运营、Host/代理自动字段、HTTP framing、DNS/socket/TLS/TCP资源、物理HDD吞吐/尾延迟或ARM64认证。

repair发布准备进一步以完整namespace文件身份摘要包围语义调用，拒绝验证器增删改候选；Manifest通过唯一
`GENERATION.json.next`执行create/write/sync、no-replace安装和目录sync，五个Error/panic边界均可重开恢复。
Ready ledger严格接续Verifying，重开Ready必须重做语义验证，但不会在同一尝试重复payload内容Hash。
workspace外journal通过固定bootstrap与严格双槽推进到`CurrentVisible`；control删除、generation移动与
CURRENT切换的合法一阶段事实领先窗口可由真实重开恢复。对目标同名碰撞先校验Manifest/namespace，再对
内容和语义形成独立完整证明；同长度损坏与跨两阶段跳跃拒绝切换CURRENT。ADR-0265已以固定最新audit、
原子replace/readback和严格私有GC关闭终态journal的无界累积，并覆盖41个Error/panic/exit发布case、损坏负例与认证后代迁移。

## 功能验收

| 需求域 | 状态 | 当前证据 | 下一硬门禁 |
|---|---|---|---|
| Engine 查询结果内存 | Partial | ADR-0179：默认256 MiB独立child共享进程父池；不可复制response lease；typed/authority/index/relationship/Evidence/path统一collector；源对象上界先准入、owned JSON递归缩账；COUNT零扫描行、全局逻辑Top-N、显式排序前置上限；配置、精确边界、并发竞争、失败/替换/drop守恒及源码旁路门禁；x86-64持久ext4 4,096源行×30对CPU消融通过组合门禁；ADR-0180另行治理query HTTP wire | 当前提交原生ARM64 accounting golden与E2E；join/frontier/access candidate等中间集合治理；物理HDD完整查询、cgroup/RSS长稳 |
| 查询 HTTP wire buffer | Partial | ADR-0180：默认256 MiB独立child共享进程父池；无输出精确计数、两倍容量上界预准入、固定slice第二遍编码；不可复制owner把reservation绑定到最后body/Bytes；配置/CLI/metrics、精确字节/header、1-byte-short、并发竞争、503稳定错误、失败/drop守恒测试；x86-64持久ext4 4,096行×30对CPU消融以P95 2.0604倍、1 ns/encoded-byte通过组合门禁 | 当前提交原生x86-64/ARM64相同golden、完整测试/build/E2E；取消/unwind进程级门禁；其他endpoint、socket/TLS和客户端复制另行治理 |
| WAL 恢复内存 | Partial | ADR-0111：默认128 MiB、最大1 GiB父级child；reader与frame在payload allocation/read前准入，reservation-owned不可复制frame、fallible payload/collection allocation；Engine proof/replay/verify/backup/checkpoint同域，配置前置失败、父子竞争/拒绝重试/drop守恒；四payload×30对clean x86-64持久warm A/B全部通过，合计401,920次frame admission且峰值精确为reader+单frame | Engine State、完整`Vec<DurableRecord>`及Manifest owner父级治理；超内存/cgroup-RSS；物理HDD cold/warm/多segment/尾修复/混合干扰；当前提交原生x86-64与ARM64功能、格式互换、性能和E2E |
| 恢复证明内存 | Partial | ADR-0112：proof目录/page及8 KiB borrowed canonical buffer先准入后fallible allocation；prefix/tail与open/checkpoint共享父级child，配置建目录前校验；父池竞争同实例重试、drop两级归零、实时/启动指标；recovery拆为协调/proof/memory三模块；1～262,144 entries×30对持久ext4消融通过绝对/相对wall与线程CPU门禁，首次错误微比例门禁失败证据保留 | Engine State、解码对象/集合、Manifest与cgroup/RSS组合超内存；物理HDD WAL-only/pack+tail cold/warm及混合干扰；当前提交原生x86-64/ARM64功能、互换、E2E与性能 |
| Engine State 磁盘权威 | Partial | ADR-0113～0122：磁盘权威、受治外排、故障认证与操作级 I/O 收据已实现；块式可扩展 run codec、共享 PageCodecRuntime、Raw/LZ4/Zstandard 自适应准入、分层 CRC/强摘要与候选级 HDD 认证工具已接入生产迁移。干净提交的持久虚拟 ext4 四分布×三臂×30样本保持输出一致，压缩分布 logical scratch write 降低78.43%～95.30%，高熵不增加；wall 有噪声回归且介质为 Virtual Disk，故默认不变且不能声称物理 HDD 认证 | 原生双架构 golden/收据/故障矩阵；完整 Engine 与块设备 physical I/O、独占物理 HDD cold/warm 消融；Evidence/Claim 上层全量切读；其余领域投影；全历史父预算、cgroup 与长稳认证 |
| Claim/Evidence/Observation 账本 | Complete | durable transaction、状态迁移、证据回读、恢复测试 | 继续扩展质量维度 |
| Resource/Entity/Artifact/Chunk 生命周期 | Partial | durable object、乐观版本、tombstone、历史快照、Chunk→Artifact 同租户约束；ADR-0133增加Evidence→Artifact的tenant-local精确版本绑定；ADR-0134～0157交付typed retention deadline、四表HDD generation/runtime、原子worker/API/SDK/E2E、与逻辑删除同一WAL/Storage批次的磁盘权威Deletion Intent、流式目标摘要、固定七域fail-closed obligation和跨重启精确点查、Catalog引用制品及Ledger一致备份恢复；共通revision内核强制intent不变、revision/commit严格单调、单域ack、proof不可回退/替换及future-proof拒绝；内部durable CAS及可扩展proof registry绑定domain/provider/kind、固定head、target digest、deadline和I/O工作量，只有verified token可提交；同批六域有序pending schedule及ack后6→5/其余revision推进通过WAL、重启和备份恢复E2E；ADR-0158增加Columnar/Delta真实lower-bound、MVCC安全半开范围和受rows/bytes/deadline约束的Storage分页基础；ADR-0159增加物理域/due半开范围、固定head选择、锁外I/O及逐项Ledger revision交叉证明；ADR-0160以同一请求observer覆盖schedule range与Ledger point并返回分层source/backend/CRC/codec收据；ADR-0161增加单域有界自动sweep、固定候选head/revision复核、耐久retry overlay、指数退避、双worker CAS、备份恢复、ack同批清理和聚合I/O/provider收据；ADR-0162增加legal hold建立/解除、单变化revision、reason摘要、schedule/retry原子冻结、幂等管理内核、备份恢复和hold/provider竞态head fence；ADR-0163增加独立`deletion.govern`、同tenant/同policy generation的双主体授权、HTTP/OpenAPI、Rust/Go/Java 8 SDK与C ABI v1.5建立/解除入口 | authority/WAL/index/cache/lease/backup六个实际物理provider、production socket级hold正向E2E、外部工单/签章与WORM审计、backup inventory与restore-before-read、leaf-device物理I/O证据、物理HDD及当前提交双原生门禁 |
| 双时态当前与历史读 | Complete | Claim version interval 与 snapshot/valid-time 测试 | 新资源类型复用相同语义 |
| staging/review/晋升/撤销/替代 | Partial | review、promotion、单项 claim transition 已持久化；ADR-0123 抽离六状态/十合法边的共通转换内核，在线、replay、authority 与 migration 同规则 fail closed，补齐 `Contested -> Verified`，replacement 限同租户当前 active 同事实槽；ADR-0185交付最多64项的原子批量拒绝/失效；ADR-0186再交付稳定Contradiction关系、显式support/refute Evidence、Open/reopen/三类resolution、多开放关系状态保护和端点有界目录，关系/必要Claim/audit/Outbox以一个commit/WAL/authority batch提交，replay、retention、migration、固定快照、备份、HTTP和三语言SDK已通过；ADR-0188/0189交付ReviewRequired/Rejected绝对TTL、tenant/time有序持久schedule、固定head分页、磁盘CAS、Expired逻辑终态、独立`knowledge.manage`、最多256项原子batch及双向verify；3,000条×30页持久ext4复测P95改善98.75%、完整运行进程写入减少46.12% | batch/关系/TTL路径的物理HDD cold/warm、百万级混合干扰、长稳及当前提交原生ARM64认证；物理字节擦除仍由Deletion治理独立完成 |
| JSON-LD/Context/Shape/Ontology | Partial | tenant Context 编译证明、named-node safe-profile、ShapeSet 门禁；Ontology DAG/闭包/alias/same-as/domain/range 推理；versioned canonical document、派生证明；ProjectionSet shadow build、failed/ready/active/retired、CAS、typed rows、A/B read、WAL/checkpoint/backup recovery；ADR-0277增加固定历史Context的确定性compaction、再展开canonical/digest复核、named-node排序N-Quads、严格转义、输出/deadline硬上限、真实媒体类型与proof headers，kernel/Engine/HTTP/restart/E2E覆盖 | 标准全量用例、blank-node dataset canonicalization、完整 Shape Core/标准语法、选定规则增量 dependency tracking、全库流式与derived provenance graph导出、独立共享内存owner |
| 图/中文全文/向量/标量/时间联合检索 | Partial | 可注册 Analyzer、VectorAlgorithm、IndexProvider；中文 unigram/bigram 与 Latin position/offset；持久 eager BM25 tenant postings/Any/All/Phrase/base+delta；独立分页BM25组件具备共享确定性核心、三文件分层目录、term extent/document metadata、range open、Raw/LZ4/Zstandard双CRC、合并读取、查询/设备预算和有界overlay，并与eager score bits对拍；分页BM25生产External入口具备source/run/directory外排、固定fan-in归并、流式三文件final、Analyzer/source内存shape和失败不发布合同，并已接入Claim/Memory generation、追平、fallback、独立内存/I/O指标、backup/restart及HTTP管理/检索E2E；clean-tree 1m Raw单样本在默认2 GiB Runtime内以65.03 MiB峰值完成83 runs/3 passes并保持scratch/final守恒；持久 ANN tenant 分层图、独立精确向量表、exact rerank/Recall gate/base+delta；可扩展 exact/string-range/numeric-range/prefix/temporal provider；独立 `graph-topology` 的可验证 CSR/CSC 与持久 Claim graph provider，覆盖 tenant/type/valid-time、source-only、自环、多重边、双向 base+delta 稳定展开、artifact reopen、GraphRAG current-snapshot 接入、权威历史/故障回退、generation 生命周期、HTTP restart E2E 和 100k oracle 基线；graph analytics v1覆盖PageRank/PPR/WCC/Louvain/Leiden、五类centrality、三类similarity、tenant隔离、source/config/seed身份、Raw/LZ4/Zstandard有界页双CRC、stale重建、HTTP、restart、backup/restore及零自动Claim；graph analytics v2已交付生产External入口、endpoint集合run/固定fan-in merge、全局ordinal双路join、CSR/CSC对称证明、磁盘算法、逐tenant有界执行、结果在线compaction、六文件写后全量回读/control封印、连续extent range-open、分页query、六文件摘要加四数据文件全页语义scrub和持久LocalArtifactStore发布/重开E2E，并覆盖空图完整代际、scoped作业查询、缺失tenant失败不发布、容量拒绝不读source、软件partial-write ENOSPC/short-write以及通用workspace各I/O阶段失败不发布；ADR-0206再将V2接入Engine注册/白名单、authority External source、provider-schema source generation绑定、显式查询I/O预算、build/activate/stale maintenance/restart/backup restore与HTTP E2E，同时保留V1兼容；所有已接入Engine的候选由权威状态复核 | v2真实near-full/延迟分配写回/断电、十亿边与cgroup超内存证明；分页BM25与图分析物理HDD cold/warm 30样本及当前提交双原生认证；任意 property graph schema、跨 domain 边、联合成本模型、偏斜高出度/冷缓存分层认证 |
| EvidenceBundle/answer verification | Complete | strict evidence linkage、conflict/missing/degradation、verify-answer；ADR-0186增加有界结构化Contradiction关系、refuting Claim IDs和关系IDs，同时保留旧字符串字段兼容 | 评测集持续回归；物理HDD及原生ARM64认证 |
| ExternalProvenanceRef/ExecutionReceipt | Complete | 不透明来源、digest/时间/快照校验、同租户引用、回读与恢复测试 | 持续做兼容回归 |
| durable Agent memory | Partial | ADR-0086～0088：Working/Episodic/Procedural/Reflective、TTL、来源、版本/tombstone/恢复；兼容event time和固定snapshot历史system-interval authority；独立Memory domain的`memory-fulltext`/`memory-temporal`可替换Provider、唯一delta投影、commit/catch-up/build/activate/rollback/restart；text any/all、agent/kind/event半开区间联合交集、稳定排序、deadline/candidate hard limit、整组故障从authority起点回退；ADR-0103增加tenant优先expiry目录、`O(log N+batch)`有界选择、锁内版本复核、逐项strict WAL tombstone、audit/Outbox、恢复投影校验、`memory.manage`、OpenAPI/SDK/C ABI和进程E2E；100k×10%到期的四batch 30对中目录P95 wall/CPU最多为全扫描1.080%/1.095% | 1m、0/1/90%到期、1000 tenant、低选择率/并发干扰和物理HDD cold/warm逐项sync性能、当前提交原生ARM64结果；记忆巩固/反馈、法规可证明擦除及backup删除追踪 |
| CDC/Transactional Outbox | Complete | 与知识事务共提交、tenant+consumer cursor、单调幂等 ack、lag metric、恢复测试 | 持续做多消费者压测 |
| 活跃 memtable 共享快照与保留预算 | Partial | ADR-0046：独立 persistent-map、共享预算/RAII、O(1) root snapshot、MVCC floor、路径 AVL、失败原子性、共享 lazy row/cursor；维护不全量复制 delta payload，跨旧 reader 共用 retained hard limit。ADR-0047：WAL 前真实候选预留、owned permit、无二次 admission 发布、取消释放/维护互斥、HTTP 503 retryable；六类提交入口验证拒绝后 WAL byte/head/幂等不变及 ready 成功，pin 释放后同 key 重试；完整文件/E2E 与 30 样本 prepare/publish/cancel 分项 | 全 scan/维护并发与 30 样本回归、100k/超内存、ARM64 性能、全进程 governor；纯写入节点分配回退仍需优化 |
| 备份/恢复/校验/迁移 | Partial | 分段 WAL、checkpoint recovery pack、WAL v3 anchor/回收、持久索引 artifact 强校验复制、pack+tail backup/verify 与恢复 E2E；ADR-0105将allocation-unit payload、精确Manifest和namespace envelope接入目标device共享容量账本，容量拒绝先于目标根创建，同/跨设备归属与permit释放已验证；ADR-0108再以namespace guard和逐次allocation-growth permit治理恢复包顺序输出，容量背压保持旧WAL anchor且释放后checkpoint可重试；ADR-0109以O(1)最大id fold、64-entry metadata量子、verified open和先证后删reconcile治理恢复包namespace；ADR-0110以相同结构治理WAL open/rotation/retention/verify/reconcile，孤儿segment与Manifest temporary分项回收，未知项失败时零删除 | 专用 migrate、远端归档/PITR/CDC/legal-hold 保留策略、恢复包延迟分配/真实ENOSPC、WAL/恢复包物理HDD cold/reconcile/fsync、双原生认证 |
| Manifest 发布不确定性与恢复隔离 | Partial | ADR-0053：共通 sticky publication capability；五条发布的预检/安装协议、storage/Engine 准入隔离、非重试 503/readiness、恢复回收前文件与目录同步；180 个错误组合、20 个 unwind 组合、100 个进程 exit 组合、四组真实 HTTP、WAL 前后时序；默认 344 测试与六组 E2E 通过，30 对准入及重开成本详见发布验证记录 | 最终提交双原生架构门禁；真实断电、ENOSPC/介质错误、维护下点查 P99、WAL 自身和所有 artifact 发布协议仍独立待验 |
| Delta-LSM/列式基座/compaction | Partial | 独立`storage-columnar`/`storage-delta` foundation；Columnar Base v3与v2只读兼容、Delta Run v1、Manifest v6有序Base range/连续coverage及v1～v5只读迁移；v3稳定descriptor、object-safe codec registry、未知optional/required契约、32 KiB paged payload、encoded/decoded双CRC、raw/adaptive Zstandard/LZ4、1 MiB合并extent、MVCC安全延迟物化与可证明full-decode快路；有界原子memtable、incremental encoder、稳定k-way batch、流式compaction/multi-Base checkpoint、选择性point、有序group lower-bound、数据库级hard-budget cache、backpressure、backup/reader lease、orphan协调、两阶段回收与空间admission；ADR-0075增加兼容provider fallback、有界batch planner、同group metadata单读、共享页物化和不跨稀疏gap的extent合并；ADR-0158增加row-group目录与持久AVL的真实lower-bound、保留boundary版本的lazy k-way MVCC range merge、半开范围/exclusive cursor及LocalStorage rows/bytes/deadline硬门禁；ADR-0160增加并发隔离的range/point/filter/metadata/payload请求级I/O与CRC/codec收据；ADR-0165～0170增加Resource/Claim portable typed projection、pack v2选择性字段extent、独立强校验statistics pack、可扩展scalar predicate/may-match、有界物理扫描、候选/解码/I/O收据，新Base/Run canonical registry proof与旧/不匹配source的authority-only回退，及ordinal→ResourceID/fallback全补集、跨Base/Run/delta受预算去重、固定快照point winner和当前projector/predicate权威复算；ADR-0171进一步接入无relationship/no-access-path的Engine Resource/Claim scan，在锁外执行tenant typed候选并复用authority identity/历史closure，保留全部时态/谓词/投影门禁和分层成功收据；ADR-0172再提供三codec、七场景、30对交替、四层I/O证据和物理HDD fail-closed声明的Engine认证工具，本机最小production smoke完成1,260次oracle且如实暴露655/671 fallback和压缩只减字节未减wall；ADR-0173实现注册表/digest绑定的源schema剪枝、目标tombstone补集、保守admission及分项收据，同规模持久盘对拍将physical/fallback候选从671/655降至55/39；ADR-0174再从已校验authority派生32-type/8-KiB有界驻留摘要，覆盖Put/Delete、v2/v3 full/deferred与旧minor，整组负向证明接入candidate admission和Local/Engine收据；同规模两轮production smoke均跳过4组/512行，candidate source由14次/65,811 B降至10次/34,901 B，header由6次/59,351 B降至2次/28,441 B；ADR-0176新增绑定snapshot/Manifest/双registry/query摘要的进程内不透明typed continuation、单source逐group lower-bound/ID边界停止及跨Base/Run/delta全局K+1有界窗口，串页与原子authority oracle等价且后页不重扫完整游标前缀；三codec 30对持久warm A/B均将source calls由448降至19，第二页精确跳过2组/128行，Raw/LZ4/Zstandard bytes分别由1,409,024/397,874/381,670降至47,360/15,761/15,134；ADR-0181～0183进一步将可降级索引故障接到固定快照分页typed authority，并以64 KiB自适应整包读取将Engine candidate source calls降低40%；ADR-0273补齐Columnar短进度、Storage phase、Engine跨页与HTTP错误详情的失败部分工作收据；同进程持久A/B的单pack调用降低66.67%，wall paired 95%区间为-5.60%～-3.61%，同时保留大pack窄extent和未请求字段故障隔离；1m页尺寸、100k大payload选择率、批量点查、LZ4及typed剪枝30样本门禁已在持久工作盘通过 | continuation并发/受控冷缓存/更多故障点/磁盘满；首次打开元数据成为瓶颈后的联合持久目录；指定物理HDD与NVMe矩阵；adaptive压缩和typed扫描默认启用前的物理HDD与双原生架构性能认证 |
| Rust/Go/Java 8/Python/TypeScript SDK/C ABI | Partial | ADR-0077：服务端 `/v1` 双向 protocol header/未知版本前置拒绝；独立 Rust async SDK 与 Transport SPI、Go 1.22 context/net-http SDK、Java 8/major-52/AutoCloseable SDK；三者共享 golden path/error corpus，默认 HTTPS、无 redirect/retry、显式幂等、有界 request/response/deadline 和凭据脱敏；真实 production 服务上完成同实例 Resource 幂等/读回、Memory联合检索、Outbox/ack 与鉴权负路径，TTL维护、Artifact Retention逻辑回收及Deletion Ledger精确读raw helper/golden contract已同步；ADR-0163再加入双人hold typed helper、第二敏感Bearer、普通endpoint拒绝误带及路由到WAL/Storage的成功集成测试。ADR-0280增加Python 3.10+ sync/async与Node.js 20+ ESM SDK、可注入transport、共享端点清单、受限响应、稳定错误、核心helper、semantic export证明、受限分页、可复现wheel/sdist/npm tarball和真实服务写入/分页/Memory/Outbox/Context/Semantic Document/两种semantic export E2E；npm运行时零依赖且无安装脚本。C ABI v1.5以兼容追加的19个稳定operation ID覆盖相同核心路径和双人hold，原1～17不变；opaque handle/受治理buffer/输入结果与retained hard limit、C11/C++17 header、symbol allowlist、shared/static consumer、并发close与sanitizer门禁均已落地；原生x86-64/ARM64 quality job同门禁 | Python/TypeScript完整typed response、production socket级hold正向E2E、Arrow C Stream、全部管理 API typed model/helper、包仓SBOM/签名、跨版本 consumer fixture 与长期兼容矩阵；远端原生双架构新门禁需实际成功 |
| 范围局部 checkpoint | Partial | ADR-0052：共通不可变半开水位图、行头先选择的物理 merge、Manifest v5、Base/Run 唯一物理归属与独立全局连续覆盖；不相交冷 Base 复用、残余 Run/空覆盖、完整历史、预算/旧 pin/并发/备份/重开、全局维护兼容；独立 SPI/管理 CLI/指标；原生双向备份门禁使用非均匀 v5 | 全量验证及性能证据见局部维护记录；独立列组水位、历史 GC/冷段、热度调度、逐 fsync/断电/磁盘满与超缓存/真实 HDD/受控 ARM64/长期债务仍待完成 |
| 文件快照权威读与全进程内存预算 | Partial | ADR-0045：Resource/Claim 的规范化对象版本、closure 与 coverage 同 WAL 派生事务原子发布；通用有序历史增补/冲突 byte identity/流式 multi-Base 原子迁移，支持旧 record-only Base/Run/WAL tail；Resource 点查/索引候选复核/历史搜索及 Claim 当前历史列表接入固定文件快照；物理 commit/type/schema/tenant/ID 核对、storage lag 拒绝、释放 Engine guard 后 I/O、有界结果保留、清空内存历史测试；HTTP E2E 断言 Resource GET 的 storage point 增量 | 其余对象域、Cypher/GraphRAG/provider 共享文件权威；移除恢复/写入验证/索引构建的全量 payload 与历史引用排序；全局预算覆盖恢复、目录、payload、全文/图/向量/Schema/Catalog；超内存 HTTP E2E 和 cgroup 峰值门禁 |
| 查询语言/优化器/Explain | Partial | 独立 parser/binder/logical/physical-plan crate；typed `=`、`<`、`<=`、`>`、`>=`、`STARTS WITH` AST、参数类型门禁、digest 区分和统一 Claim/Resource/Evidence evaluator；可注入 StatisticsProvider/PhysicalPlanner SPI；durable-record 同步 tenant/versioned 增量目录以 checked delta 原子原地维护 domain rows、typed exact、string/number range/prefix weighted aggregates、Claim degree 与 typed valid-time start/end 有序聚合，typed scalar/时间输出基数均为 `O(log NDV)` 精确累计，覆盖类型隔离、Unicode 边界、旧状态字段级惰性补建、Claim/Resource、兼容回退、恢复 digest 对拍和 10k/100k 基线；current 字段范围规划、历史 scan 回退和统计来源 trace；Resource join 双策略；provider-neutral current Claim exact 及 Resource exact/string-range/numeric-range/prefix/temporal lookup 覆盖独立 `NumericRange` capability/watermark 门禁、精确十进制全序、类型隔离、同字段最严格上下界规范化与单次 bounded lookup、Unicode prefix typed ordered range seek、按租户增广 temporal interval tree、`O(log N + K)` 点刺访问、共享稳定 ID collector、budget/deadline 早停、租户/时态权威复核、旧代际回退、brute-force oracle、HTTP/restart E2E 与 10k/100k 基线；最多三路跨约束同 ID 域 `CandidateIntersect` 覆盖稳定成本枚举、每路 trace 和整组失败回退；结构化 `RelationshipAccessPlan` 已实现 `SUBJECT`/`OBJECT` Claim/Resource 双向端点 seek、ResourceID/canonical identity、旧 generation capability 回退、历史 authority、故障/预算整组回退和 10k+10k oracle/性能基线；另有 typed 关系、N≤8 路径、多键排序、SKIP、固定 JSON 全序、streaming count 和执行预算 | 完整兼容与更多 100k 关系/并发认证、统计驱动多索引联合成本模型 |
| 在线索引重建/generation 切换 | Partial | durable catalog、固定快照 shadow build、provider 配置摘要校验、CAS 激活、Arc reader lease/切换并发压力、retained rollback、durable reclaimed 终态、commit-age/保留数策略、两阶段 quarantine/purge、orphan 恢复、逐索引 sync failure 隔离、精确 fallback、合并 rebuild queue、有界自动/手动 maintenance、失败退避、provider artifact publish/open/verify、WAL/checkpoint/backup 恢复与 HTTP E2E；Memory fulltext/temporal接入相同build/activate/rollback/catch-up/restart生命周期；ADR-0209及[目录绑定索引制品恢复验证](INDEX_ARTIFACT_RECOVERY_VERIFICATION.md)把静态制品验证与增量追平类型化分离，追平容量失败不再物理隔离catalog绑定制品，低overlay自愈→继续写→重启→精确降级→最终备份/restore/副本seed全链路通过；ADR-0087/0088将100k组合构建声明peak从27.51 GB收敛至1.67 GB并通过默认2 GiB准入；ADR-0092完成1m分页全文External单样本容量/资源门禁 | 偏斜/并发External全文、目录与隔离状态原子持久化、磁盘/数据规模admission backpressure、1k generation扫描与前台干扰基准、物理HDD与当前提交原生双架构认证 |
| 高可用/只读副本/分片 | Partial | ADR-0207/0208及[验证记录](READ_ONLY_REPLICA_VERIFICATION.md)：显式ReadWrite/ReadOnlyReplica角色；内核commit与WAL双重写栅栏；verify/backup/权威快照独立一致读屏障；空目录零写入失败关闭；经完整源验证、冻结摘要、容量准入、顺序复制、写后回读与最终复核的初始snapshot seed；ADR-0210～0225及[连续复制验证](CONTINUOUS_REPLICATION_VERIFICATION.md)新增独立协议状态机、三codec canonical package、受治理来源HTTP和严格HTTPS客户端、必需副本确认/安全回收、不可变generation安装、provider-neutral可恢复sink、生产镜像编排、在线切换/query lease、多代认证Manifest链追赶与旧generation回收；本地下载以稳定锁、canonical manifest、自校验ledger、逐页sync检查点、重开全前缀验证/尾部截断、finalize-ready协调及同文件系统no-replace发布实现最多重传一页；镜像游标另绑定origin、source、term、seed、bootstrap摘要与单调head，整包预算准入、常驻退避和token文件门禁失败关闭；安装发布锁与服务锁分离，稳态仅轮询有界CURRENT，最终候选完整校验后以每请求Router/Database Arc lease切换，在途旧查询不阻塞发布；回收器以服务活动代/CURRENT fence、metadata namespace删除证明、跨进程数据库共享/独占锁、私有rename和双目录sync证明安全，不重复读取待删payload，五个耐久边界的error/panic/独立exit均可恢复；真实服务进程E2E覆盖head=1连续安装到head=3、外部旧代pin、自动切换、释放后物理回收与写栅栏；下载25个耐久边界的Error/panic/独立exit合计75-case只恢复安全状态并可补齐验证；503/短body超时/404竞态均保持断点，64 MiB最大原子record完成中断重开；ADR-0226及[晋升验证记录](REPLICA_PROMOTION_VERIFICATION.md)新增object-safe外部栅栏authority、绑定旧generation/receiver与新seed的规范challenge、不可变`PROMOTION.json`、新lineage重播种、私有workspace/no-replace发布和人工CLI；集成与独立进程E2E证明晋升后可写、备份恢复、继续复制、幂等重试，并拒绝旧lineage package；ADR-0227冻结generation v2与外排路线，并已交付独立通用分块完整性树内核：typed proof、版本化算法SPI、checked计划、规范sidecar、范围验证、full scrub、差异叶区间、固定golden及逐bit失败关闭 | 独立TCP reset、长稳、滞后SLO、跨主机backup/legal-hold引用协调、部署级旧主隔离证明及晋升逐边界进程exit矩阵；generation v2接入、外排构建、持久scrub cursor、差异同步故障矩阵和默认策略仍须经物理HDD 30对及原生双架构门禁；默认压缩、额外SIMD、Direct I/O或io_uring也不得绕过对应证据；mTLS、同步复制、自动failover、共识和分片另行实现 |
| x86-64/ARM64 平台兼容 | Partial | canonical little-endian 格式、checked arithmetic、portable scalar authority、固定 segment/run/Manifest digest；CI 使用 `ubuntu-24.04` x86-64 与原生 `ubuntu-24.04-arm` ARM64 阻断矩阵，两侧执行 architecture/fmt/strict Clippy/full test/locked production build/HTTP checkpoint/backup/restart E2E；ADR-0038 的双向 backup artifact producer/consumer DAG 已落地；ADR-0175再要求producer/consumer分别以kernel machine与Rust host双重自证，并将Rust质量命令收紧为workspace/all-targets/all-features；ADR-0205增加Graph Analytics V2双原生六文件producer、Manifest逐字节确定性比较、对端全页scrub和七类查询；本地x86 producer及模拟标签consumer控制流通过，但不冒充ARM64；文件随机访问source落地后的提交 `1b4b070` 在 2026-09-09 run `34312168465` 中两种原生 quality、audit与双向互换五项全部成功 | 包含ADR-0205的最终提交需在账户runner恢复后实际通过两种原生quality、audit、双向backup和Graph V2 consumer；旧版本→当前版本互换、受控双架构 nightly 性能 runner |

## 非功能验收

| 验收面 | 状态 | 当前证据 | 未完成门禁 |
|---|---|---|---|
| HDD 存储与资源约束 | Partial | ADR-0048/0049 的 positioned source、32 KiB 页、1 MiB extent、delta WAL 前真实预留与不可变 FileReadView；ADR-0104将包含audit/幂等/Outbox的exact WAL frame及rotation Manifest/envelope接入同device capacity账本，六类Engine提交容量拒绝零副作用，clean x86-64持久ext4的30对×2,048次门禁中governed P95 wall/CPU为2.352/2.228 µs且61,440次permit归零；ADR-0105将逐文件allocation-unit、精确Manifest和namespace envelope接入备份目标device，同设备共享竞争、跨设备目标归属及拒绝零副作用已验证，三个shape的governed P95 wall为1.100～3.231 µs且23,040次permit归零；ADR-0050 可选全键分区过滤与独立算法注册；ADR-0051 每完整 ID 的持久 Run 范围 soft/hard 与保留全历史归并；ADR-0059～0065 的进程 governor、有界流 I/O、备份/索引/根元数据和设备 identity；ADR-0066/0067 的版本化 codec、工作量账本和共享 session；ADR-0068/0069 的 row-group/filter/source/lazy 内存父预算；ADR-0070 的 writer buffered/scratch、decoded-byte 分组、全部 Base/Run 生产组合路径、启动预检、分片发射和失败精确释放；ADR-0071 的 Base/Run staging、storage Manifest、恢复 seal 全耐久边界治理；ADR-0072 的 storage path metadata、64-entry 有界目录量子、单遍 generation、容量与 orphan/quarantine/reclaim 分类治理；ADR-0073 的 `O(64)` 派生扫描、受父池计费的完整 preflight collection、255-byte name policy、配置预检及 memory metrics；ADR-0074 的操作级单遍 capacity/generation inventory、staged 前峰值准入、actual-byte 推进和 scan/admission/reuse metrics；ADR-0106再把Manifest guard与逐Base/Run真实文件系统容量permit接入同device账本，显式/自动维护拒绝语义、释放后重试及clean x86-64持久ext4的568,320次准入守恒已验证；ADR-0108以namespace guard和顺序allocation-growth permit补齐恢复包输出，容量拒绝保持旧WAL anchor且11,808,000次持久ext4准入守恒；ADR-0075 的有界批量点查、同 group metadata 单读、请求页共享物化和稀疏 gap 禁读；ADR-0078 的有界LZ4候选、恢复包适配、固定跨架构digest及持久盘30样本；ADR-0080/0081 分别治理索引原始制品与 Provider 解码/构建/操作内存。ADR-0084 已实现CRC绑定的v3 minor-1 metadata-prefix、minor-0兼容、受父预算连续tail read、full/deferred双重shape复核及Engine指标；ADR-0093分离External scratch/final与同时占盘workspace上界，ADR-0095再以可扩展O(1) profiler、Analyzer输出shape、source-bound Projection和构建期复核收紧分页全文生命周期计划；clean-tree 1m计划由50.06 GB降至7.50 GB并保持制品/查询摘要不变；ADR-0096的四类20k偏斜与双10k并发门禁证明Projection覆盖实际workspace、hot旧估算run硬帽不足、5.758 GB同设备permit确定性重叠并完整释放；ADR-0097以有界distinct-term证明在输出不变时将hot/multilingual/并发容量分别降低48.34%/95.29%/48.22%，并将shape临时内存接入父池。无filter新格式每group call由6降至3的自动化及持久虚拟ext4门禁通过，读取字节每group减少32 bytes。读写拒绝都先准入并可重试，resident/上游 owner 不伪造重复释放 | 完成ADR-0084物理HDD cold/warm、1,024-group、完整Database和双原生架构性能认证；验证恢复包延迟分配可见性和真实ENOSPC；继续接入其他组件path metadata、Engine State和部分eager中间列；复杂RAID/LVM拓扑映射、分级按需权威目录、专用冷索引/向量读取、1/2/4 GiB与超缓存规模、原生双架构及真实HDD冷热混合/维护干扰/24h-7d-30d债务有界认证 |
| 索引制品加载内存 | Partial | ADR-0080：Manifest 按实际 encoded length 瞬时准入，完整 snapshot 在首 payload byte 前按 checked charge 一次准入；opaque owner 跨 clone/provider 交接共享并在最后 drop 释放；配置在建目录前预检；`ARTIFACT_MEMORY` 可重试且启动不隔离健康 active generation；used/peak/limit、Manifest/snapshot admissions、rejections 指标；1/64/4,096 文件各 30 次持久 warm open 与父子 reservation 消融，P95 57.2～61.9 ns/次 | Engine State 与调用方输出的剩余全进程边界；原生 ARM64、目标物理 HDD cold/warm、超内存启动、query+rebuild 干扰与完整 RTO |
| Provider 索引内存 | Partial | ADR-0081：`index-api` 强制 build/open/apply 峰值/常驻合同，独立 `index-runtime` 在 Provider 调用前从进程父池准入；五类 Provider 完成 checked charge、`O(1)` 常驻查询、Noop 快路径与最后 owner 释放；Engine 启动/在线/激活/回滚/catch-up/apply 统一接入；图新格式的 shape header 受 decoder 分配前校验且兼容旧格式；x86-64 build/warm-open 性能门禁通过 | memory/scalar/graph 单条 apply 3% 尾部门禁；原生 ARM64、物理 HDD cold/warm、超内存 reopen、query+rebuild 干扰与长稳 |
| 索引外部构建 | Partial | ADR-0083：向后兼容的Buffered/External SPI、冻结source/plan/receipt、零retained峰值预留；source shape声明总records/bytes、最大单record和最大单text，Store逐条复核，Analyzer提供单调内存上界供source I/O前准入；本地Store同设备不透明scratch、受治理顺序I/O、文件/entry上界、final同步与Manifest no-replace发布；提前停止、伪造receipt、越界、逐I/O错误和panic均不产生可见generation且清理owned staging；Runtime在Provider/Store变更前绑定descriptor/config/generation/snapshot并预留父预算；分页向量Provider声明External，Raw run v1含完整键fence/页IEEE CRC/文件BLAKE3、受限chunk winner和固定fan-in多轮最小堆归并，最终去tombstone，不同chunk/fan-in结果同字节，reader调用为`2+2×pages`；checked计划器冻结run/merge轮数、scratch/final/entry和三阶段内存上界并由builder在I/O前重算绑定；最终data使用单记录有序cursor及流式tenant-location sink，最终归并内联常数级plan，layout/final两遍对完整data、location和统计摘要失败关闭；tenant layout/branch scratch逐页CRC/外层BLAKE3/严格重解析，direct与hierarchical链路均与Buffered多leaf目录逐字节相同；完整producer生成data/directory/metadata，三final复核后清理scratch，空路径零scratch，非空三文件差分和计划篡改前置拒绝通过；Raw/LZ4/Zstandard持久工作区build/publish/Manifest/range-open/query E2E通过；分页BM25也已声明External，tagged source/data/directory run、固定fan-in归并和流式data/directory/metadata与buffered oracle三文件逐字节一致，重复投影/shape低报/计划篡改均不发布，并已完成Claim/Memory Engine generation与backup/restart功能闭环；ADR-0095增加provider-neutral O(1) profiler/Projection扩展点、Unicode Analyzer输出shape、Provider/config/source摘要绑定和builder实际展开复核，分页全文按主run/目录run/final生命周期收紧workspace，缺少Projection时兼容回退；Engine用持有State读锁的两遍惰性source逐条计算shape/emit，External同步发布和range-open/verify/head catch-up成功后才提交Ready Catalog，激活/查询/重启及external admission E2E通过；Store在staging前单次观测文件系统可用空间，并按device identity共享workspace+Manifest+紧急余量RAII预留，容量拒绝不消费source且错误/unwind/成功后归零，Engine与registry快照暴露容量证据；Runtime snapshot累计成功发布收据的source/output、spill/merge、scratch峰值、final字节及成功/失败墙钟，失败不污染成功逻辑量；Store返回validated单workspace scratch write/open/read/remove calls/字节与final writes并由Runtime累计；1,000×64的六case×30持久虚拟盘smoke完成180次账本/查询oracle，Raw/LZ4/Zstandard结果一致；分页BM25 Projection clean-tree 1m在2 GiB Runtime内保持旧基线三文件、run-chain、查询摘要、83 runs/3 passes完全相同，workspace计划由50.06 GB降至7.50 GB并覆盖1.22 GB实际峰值；ADR-0096的四类20k门禁覆盖hot/unique/multilingual/Delete-Noop，双10k构建证明5.758 GB同设备容量同时预留并释放，hot实际30 runs证明有效Projection不能退回19-run旧估算；ADR-0097增加Analyzer distinct上界与shape临时内存合同、Engine父池准入及目录实际record/payload复核，保持输出不变并将hot/multilingual/双并发计划降低48.34%/95.29%/48.22%；ADR-0099/0100分别完成分页BM25真实故障矩阵与六阶段Provider构建账本；ADR-0107将buffered/streaming/External三类generation按allocation unit、Manifest与namespace统一准入，旧pin由`f_bavail`计入，新增长在staging/source前预留，Engine pin竞争拒绝保持Catalog/WAL/旧lease且同key可重试 | WAL/Outbox、备份目标、Storage维护/导入输出和generation增长已由ADR-0104～0107接入；更大偏斜三文件差分与阶段指标30对开关消融；物理HDD query+build干扰、真实ENOSPC、原生x86-64/ARM64格式互换及长稳 |
| HDD 分页向量冷层 | Partial | ADR-0082：Provider-neutral verified-range source、本地 governed positioned read、打开时有界 BLAKE3、页内双 CRC、tenant分级目录与连续页、Raw/LZ4/Zstandard、bounded exact top-k/overlay、查询内存预准入、流式 producer/publisher及 Engine generation/backup/restart E2E；direct root超过4 MiB自动使用minor-1 top→branch→leaf，minor-0字节兼容、top常驻与leaf总数解耦且branch/leaf分阶段预算；data minor-1用原始首末ResourceID、双摘要和整页头CRC绑定完整key fence并保留minor-0 fixture读取；Engine权威版本区间生成向量前置条件，O(log overlay)精确维护新增/替换/删除基数且缺失提示修改前失败；256 KiB～4 MiB顺序extent不跨tenant且保持逐页错误边界；Provider共享原子指标经Engine暴露目录/data extent、读取/成功验证页、编解码/CRC字节、页型、扫描量和预算/deadline/CRC失败；100k×64持久ext的30样本将scan calls从219降至2～29，fence增加字节精确可解释且不增加调用；本机auto CRC选择`x86_pclmulqdq`；ADR-0083已接入分页向量External构建；ADR-0128～0130已实现format 1.1四文件、tenant-local完整键fence B+tree、`VectorRerank`、候选归组去重、相邻extent、零复制候选范围与前向child访问；ADR-0131全树route/data一一对应深度scrub已接入管理verify/备份恢复 | 超内存/偏斜维度/1-4-16并发/query+rebuild-backup、受控cold cache、物理HDD大目录、当前格式原生双架构性能和长稳 |
| 校验、压缩与硬件加速 | Partial | ADR-0048/0066/0067/0078：统一 common CRC-32/IEEE 内核、运行时 auto/portable/hardware、自检与 capability 失败、独立 slicing-by-8/逐 bit oracle；独立 `page-codec` SPI、有界版本注册表与可复用 session；安全LZ4 fast block `(3,1)`、16 KiB表计费、checked length、Columnar/recovery pack适配及旧Raw/Zstandard digest回归；WAL/Base/Run/恢复包校验收口，Raw 页一次 CRC 同时验证双声明，压缩页保留双校验，eager/lazy 共用有界 decoder；Columnar 与恢复包精确统计 Raw/压缩/回退页及 codec/CRC calls/bytes；codec 声明/实测 retained 契约、共享父子 reservation、并发/拒绝/unwind 零泄漏和 Engine peak 指标；CI扩为双架构 auto/portable × Raw/Zstandard/LZ4 E2E 与跨架构LZ4列式备份门禁；当前x86-64报告中`auto`选择PCLMULQDQ，4 KiB～1 MiB相对portable平均减少约96.5%～96.8% CPU时间且区间不跨零；ADR-0094的分页全文两分布×三codec clean-tree 100k×30矩阵完成180次，结果摘要/CRC/账本通过，但重复文本query和多样文本artifact/build门槛拒绝两候选成为默认 | 目标物理 HDD 和原生ARM64分项/端到端性能；字典压缩/整数 SIMD 的独立算法设计与对照；调用方输出缓冲治理、低频 CPU 阶段采样；未达到收益/回归阈值不得切换默认压缩或启用 io_uring/Direct I/O |
| 自适应压缩探测 | Partial | ADR-0079：object-safe版本化SPI、256项有界注册表、扩展ID隔离与共享前注册；Columnar/recovery pack共用 `(1,1)`，未知key在namespace/session前失败，reader不依赖探测器；无heap/unsafe/手写SIMD的常数有界算法；period251/mixed真实压缩，random保持Raw；calls/input/reject/attempt/accept/fallback完整计账；probe-only、完整writer CPU和持久ext4三份30对报告，随机writer均值≤3.37%、95%上界≤4.92% | 原生ARM64决策与性能、双向结构化备份消费、目标物理HDD cold/warm/超内存/并发维护/长稳；完成前默认保持Raw，不授权io_uring、Direct I/O或自定义SIMD |
| 经验证时序点查与负路径 | Partial | ADR-0049 全历史/并发/维护/损坏与 HTTP memtable 零文件读取门禁；ADR-0050 开关/预算不足/v2-v3/伪造 CRC 与强摘要/完整历史对拍；14 份每 case 30 样本的相同持久文件/构建 A/B：过滤预热的组内缺失读取 17→0，冷过滤页仍 17 次；六组 HTTP E2E；ADR-0051 将范围 cap 与全局文件数区分，并记录归并输入/输出/时间及规划预算；ADR-0075 覆盖 Delta/Run/Base、重复/顺序、tombstone、旧 pin、v2/v3、Raw/压缩、cache/filter、限额/deadline/损坏和稀疏 gap，并归档 30 对批量 A/B | 原热 cache 缺失/Base 回归继续追踪；新过滤命中、零预算与打开成本存在已记录回归，保持默认 off；目标 ARM64 性能、真实 HDD、超缓存规模与端到端尾延迟认证仍待完成 |
| strict commit/crash recovery | Partial | ADR-0054/0058：sticky I/O fence、完整 vectored frame、Manifest/head/帧数校验、恢复包三方证明、WAL v3 原子 anchor、pack+tail verify/backup、验证后 orphan/segment 回收；原 WAL 矩阵外新增 56 个 Engine Error/Panic 分支与 28 个进程退出/旧 Manifest 分支 | 最终提交双原生与双向 pack+WAL backup 门禁；真实 ENOSPC/设备写回失败、断电、远端保留 lease、全进程恢复预算、冷 HDD/并发 P99 |
| snapshot/read-your-writes/index lag | Partial | 单提交器、实际 handle watermark 校验、持久 base 后 delta catch-up、reader/activation 并发压测、delta 超限时精确替换并自动 shadow rebuild、损坏/落后时权威重建或查询回退 | 大规模 stale generation 与持续写入 rebuild 压测 |
| 安全与治理 | Partial | ADR-0085：object-safe AuthorizationProvider、静态摘要凭证、23个细粒度action、7类角色、role/allow交集与deny优先、token时间/purpose/workspace/resource-domain约束、policy generation、canonical security-context digest、48个业务handler pre-body授权结构门禁、401/403安全header与低基数metrics；ADR-0103把`memory.manage`与read/write分离，operator/显式allow可维护而writer非法body在解析前拒绝；legacy `key=tenant` owner兼容并启动告警；tenant/时态/管理权仍由Engine权威复核。固定`cargo-audit`版本并以发布lock安装、每次push对提交的`Cargo.lock`执行deny-warnings扫描，提交`18b3be4`的远端run `34248253187`全绿 | mTLS/OIDC/短期 token、热更新/撤销、对象与关系级 ABAC/planner rewrite、加密/KMS、删除保留/legal hold、外部不可变审计、break-glass双审批、SBOM/签名/渗透及原生ARM64证据 |
| 可观测/可复现 | Partial | 结构化trace、全文/向量/Claim图/Memory generation与watermark；Memory各路候选/交集/authority examined+matched/过期/fallback及search/plan/deadline/budget累计；Memory expiry目录entries、reaper run/candidate/reaped/concurrent-skip/deadline/failure及最后cutoff/sequence；artifact open/fallback/quarantine、artifact load memory used/peak/limit/Manifest与snapshot准入/rejection metrics、artifact buffered/streaming/external capacity admissions、rejections及最后/最大请求、Provider index memory used/peak/limit、build/open/apply admissions、rejections与contract violations、storage水位/run/debt/lease/quarantine/purge/活动与受管bytes/物理放大、metadata scan memory used/peak/limit/rejections、row-group cache occupancy及resident/transient memory used/peak/limit/load/rejection、filter cache parented used/peak/limit、v2/v3及file/memory/other reader数、source read calls/bytes/errors、lazy metadata calls/bytes、payload materializations/pages/extents/cache hits、encoded source bytes、decoded/available/materialized bytes和错误数；批量点查 request/input/unique/deduplicated/rejection/result bytes及lazy call/ID/group；Columnar与recovery pack的压缩预筛选/尝试/接受/回退、Raw/压缩页、codec/CRC calls/bytes/failures；recovery pack namespace/growth capacity admissions、rejections及最后/最大growth请求；WAL namespace inventory/reconcile passes、entries、quanta、verified opens、temporary删除与admission failures；page codec session used/peak/limit、reservation bytes、rejection和contract failure；分页全文External Provider总计及六阶段attempt/completion/failure/累计与最大墙钟；固定snapshot与benchmark payload/compression参数；共通严格Linux线程schedstat报告；Storage Manifest/file容量准入、拒绝、最后/最大请求与共享device容量归零指标 | 全链路与低频采样 CPU 阶段耗时、policy/config digest、其他Provider阶段计时、跨 reader 生命周期的持久累计导出 |
| 性能 | Partial | production profile索引基线及`/dev-data` ROTA=1持久工作盘100k/1m Columnar/Run；v3对1m的16/32/64 KiB page选择32 KiB，Base point P95为65 µs、scan P95为355.6 ms，相对v2 scan约回退3.1%；100k×4 KiB的1%类型选择率相对全选择率，Base scan P95从461.102降至23.401 ms、累计source bytes下降72.1%；adaptive Zstandard在可压缩4 KiB样本把Base约414.93 MB降至6.14 MB、checkpoint 4.330降至0.738 s、选择性payload读取196.608降至0.389 MB；LZ4对2.12 MB repeated group的16/32/64 KiB页文件约减97.8%/98.2%/98.4%，持久写+sync相对Raw均值改善49.98%/46.36%/46.69%，warm重开改善40.93%/44.61%/37.72%，但Zstandard压缩比更好且64 KiB整体更优；随机页回退raw后文件不膨胀；受治理codec session CPU A/B中成功压缩页16/32/64 KiB均值变化为+1.73%/+1.75%/+1.96%，95%区间上界均≤3.29%，Raw单CRC均值改善31.0%～36.8%；父预算cache复测覆盖20配置×30交替样本，resident峰值≤17,289,216 bytes、transient单组峰值≤540,288 bytes且drop归零，16-source 4 KiB planned P95为40.0～48.5 µs；100k-bound 目录流式峰值从31,920,464降至20,416 B，4,096-entry延迟变化区间上界1.71%；批量点查 dense 16/128/1,024 的配对均值分别下降92.16%/98.41%/99.06%，sparse 对应下降79.63%/93.41%/98.40%，单 ID 回退10.06%而保持独立单点路径；Provider 内存治理的五类 build 与三类 warm open 过 5% 门禁，BM25/ANN 单条 apply 过 3% 门禁，memory/scalar/graph 仍未过；100k Memory联合查询30对resident A/B的P95加速46.86倍、authority复核0.1%，持久artifact build/publish/open与不利原型均归档；100k×10%到期TTL目录选择四batch 30对P95 wall/CPU最多为全扫描1.080%/1.095%，但不含WAL sync；备份容量准入三个shape的P95 wall/CPU最高3.231/3.240 µs、相对raw最高1.224/1.226倍；Storage输出容量准入1/16/128文件的P95 wall/CPU最高1.202/1.210 µs、相对raw最高1.323/1.324倍；索引generation三路径×1/16/128/4,096文件的P95 wall/CPU最高2.633/2.649 µs、相对raw最高1.291/1.304倍；恢复包4 MiB～1 GiB三种模拟增长的P95 wall/CPU最高1.029/1.029 µs、相对raw最高1.225/1.225倍；四份容量报告都仅含warm metadata且physical I/O为0；默认仍raw | Memory默认2 GiB build admission、1m/低选择率/干扰；TTL物理HDD逐项sync/连续sweep；超内存/偏斜/并发/受控cold-cache、恢复包延迟分配、备份/compaction下P99、x86-64/ARM64分架构30样本与95%区间、指定目标HDD/NVMe SLA；通过门槛前不默认启用adaptive压缩、自有SIMD、mmap/direct I/O或io_uring |
| 长稳和升级 | Missing | CI 单次门禁 | 30 天 soak、磁盘满、密钥轮换、上一版本升级/回滚 |

ADR-0160新增[Storage请求级读收据验证记录](STORAGE_READ_RECEIPT_VERIFICATION.md)：request-owned observer并发隔离地覆盖range、point、membership filter、V2兼容读取、V3 metadata与延迟payload，LocalStorage页返回source/backend/lazy/CRC/codec分层收据，Deletion selector用同一账户覆盖schedule和Ledger验证。File backend精确汇总governor分块后的positioned-read进度，resident/Delta为已知零，未观测自定义source为unknown；全工作区回归通过。backend完成字节不是leaf-device物理读取，本批没有性能A/B，因此物理HDD、可靠设备层计量和原生双架构门禁仍保持开放。

ADR-0098补充“索引外部构建”容量证据：Projection驱动的run内存只在整个阶段可装入时收缩，大输出仍保持32 MiB且不增加run/pass；clean-tree四类20k复测保持制品、查询和并发结果不变，将Delete/Noop workspace计划降低54.88%，全部容量与父资源归零。该证据不改变物理HDD、cold-cache、原生双架构和长稳门禁的Partial状态。

ADR-0099关闭分页BM25的Provider专项逻辑故障矩阵：真实多run builder与Store组合覆盖13个source/scratch/final错误及1个unwind，旧generation始终可读、新generation不可见、owned staging清理且资源归零，随后健康重建成功。真实ENOSPC/设备写回故障、断电、物理HDD、原生ARM64及长期混合干扰仍保持未完成。

ADR-0100补充分页BM25 Provider内部构建阶段可观测性：既有Engine `paged_fulltext_io`快照兼容增加总账本及plan复核、source spill、source merge、目录布局、目录merge、final发射/复核/回收六阶段attempt/completion/failure/累计与最大微秒。真实多run健康、13个普通错误、1个unwind和Engine重启E2E已证明低频计量、错误归因与进程内语义；两轮clean-tree虚拟ext4 30对消融的CPU区间上界0.897%/0.850%通过单项门槛，逐样本阶段分布把非CPU长尾定位到final耐久写和Provider外Store/Manifest发布，但wall P95仍回归10.75%，组合门禁失败。独占物理HDD和原生双架构性能仍未完成，不能据此改变算法默认。

ADR-0101复用生产`DeviceIoGovernor`完成External构建耐久I/O归因，没有增加Store热路径计时器。第三轮clean-tree 30对保持每次1,941个data、35个metadata请求、105,558,123 completed bytes及制品/receipt/workspace完全相同，wait和错误/残留为零；CPU区间上界0.654%通过但100 Hz P95量化回归2.13%，wall P95仅回归0.20%但区间上界5.05%仍失败，device-service P95两侧接近且无固定长尾方向。schedstat CPU复测、指定物理HDD/NVMe独占wall复测、原生双架构及干扰矩阵继续作为硬门禁。

ADR-0102把Linux性能门禁CPU权威改为当前线程schedstat execution纳秒，严格解析/单调测试与v2报告已落地。clean-tree 30对精确CPU区间上界1.347%、P95回归2.942%，wall区间上界45.49%；最大wall长尾与3.125 s permit内device service同步而CPU/run-delay/wait正常。当前共享虚拟盘未通过1%门禁，独占物理HDD/NVMe、固定电源频率与原生x86-64/ARM64复测不得降级。

ADR-0103完成有界持久Memory TTL reaper：tenant优先expiry目录由durable authority重建，每项锁内复核后独立提交tombstone/audit/Outbox，WAL不确定性、双worker、checkpoint/backup/restart、pre-body `memory.manage`、OpenAPI/SDK/C ABI与HTTP E2E通过。绑定`e093b3a`的100k×10%到期、四batch×30对resident报告全部通过5倍门禁，最大batch的P95 wall/CPU仅为全扫描1.080%/1.095%；计时physical I/O为零且设备是Virtual Disk，因此物理HDD逐项sync、扩大分布和原生ARM64保持开放。

ADR-0105新增[备份目标设备容量验证记录](BACKUP_DEVICE_CAPACITY_VERIFICATION.md)：备份目标按allocation unit、精确Manifest和每namespace object 64 KiB包络做共享device capacity准入；目标满盘拒绝在namespace创建前，Engine源状态不变，同/跨设备归属、普通错误、unwind和重试均已验证。clean x86-64持久虚拟ext4三个shape各30对的governed P95 wall/CPU最高3.231/3.240 µs、相对raw最高1.224/1.226倍，23,040次permit归零。physical I/O为0且没有原生ARM64结果，因此物理HDD完整copy/fsync/readback、near-full与混合干扰、双原生和跨架构恢复保持Partial。

ADR-0106新增[Storage输出设备容量验证记录](STORAGE_OUTPUT_DEVICE_CAPACITY_VERIFICATION.md)：freeze、compaction、global/history/range checkpoint及导入触发的自动freeze共享操作期Manifest guard和逐Base/Run file permit，准入发生在本项namespace mutation前并持有到sync、重开验证与binding。确定性满盘、自动freeze、multi-Base、错误/unwind、Engine映射、配置/CLI/metrics和释放后重试已验证。clean x86-64持久虚拟ext4的1/16/128输出各30对中，governed P95 wall/CPU最高1.202/1.210 µs、相对raw最高1.323/1.324倍，568,320次permit归零。physical I/O为0且没有原生ARM64结果，因此物理HDD完整写入/sync/reopen、near-full、真实ENOSPC/断电、混合干扰和双原生仍保持Partial。

ADR-0108新增[恢复包输出设备容量验证记录](RECOVERY_PACK_OUTPUT_CAPACITY_VERIFICATION.md)：恢复包以发布期namespace guard和逐次allocation-growth permit共享同device账本，准入发生在目录/temporary/producer及每次真实内层write之前。确定性namespace/growth拒绝、orphan reconcile、全部Error/Panic故障点、Engine旧WAL anchor保持、配置/CLI/metrics及释放后重试已验证。clean x86-64持久虚拟ext4的三种增长形态各30对中，governed P95 wall/CPU最高1.029/1.029 µs、相对raw最高1.225/1.225倍，11,808,000次共享admission归零。physical I/O为0且未验证延迟分配或原生ARM64，因此物理HDD完整payload/fsync/reopen、near-full、真实ENOSPC/断电、混合干扰和双原生仍保持Partial。

ADR-0110新增[WAL 命名空间流式治理验证记录](WAL_NAMESPACE_VERIFICATION.md)：open、rotation、retention、verify 与 reconcile 使用 O(1) inventory、64-entry metadata 量子和 verified open；两遍 reconcile 在任何删除前完整验证 namespace，并分项处理孤儿 segment 与 Manifest temporary。clean x86-64 持久虚拟 ext4 的 64/4,096/65,536 项各 30 对中，大目录 governed/raw P95 wall 为 0.801/0.688，CPU 为 0.801/0.688，状态模型降低 98.438%/99.902%，35,136 次 metadata admission 归零。physical I/O 为零且当前提交无原生 ARM64 结果，因此物理 HDD cold/reconcile/fsync、混合干扰和双原生仍保持 Partial。

## 完成规则

ADR-0054 的[WAL 验证记录](WAL_RECOVERY_VERIFICATION.md)单独追踪日志自身的故障原子性、内核锁与顺序 I/O 成本；源码 `11e07f2` 的本地 368 默认测试、六组 E2E 和五项原生 CI 全部通过。128 B/4 KiB/64 KiB 各 30 对 strict 追加的均值区间均跨零，新路径样本 P95 更高，没有证明 HDD 提速；轮转、open/只读 verifier、实际进程 I/O 分项完整保留。ADR-0053 中原 WAL 待办由此续接，不代表所有 artifact、硬件耐久或全产品认证完成。

ADR-0055 的 [WAL v2 验证](WAL_V2_VERIFICATION.md)续接 v1 长度头缺少独立 CRC 的问题：新校验头/sequence、Manifest v2、旧分段 WAL 原子切换、旧尾部歧义拒绝、显式预算/版本指标、独立旧夹具、实际旧 writer 拒绝、历史幂等和备份门禁已实现。源码 `5fe39ac` 的 379 默认测试、六组 E2E 和五项原生 CI 通过；30 样本 v2 成本及原始数据独立归档，不能复用 v1 成绩。正常写调用 48→16/批，但三种 payload 的追加延迟区间均跨零，没有证明 HDD 提速；头 CRC/sequence 的 CPU 成本亦完整保留。真实设备故障、备份发布耐久性、WAL 保留/回收与全局恢复预算仍为 Partial，不因格式切换收窄全产品验收目标。

ADR-0053 的[发布恢复验证记录](PUBLICATION_RECOVERY_VERIFICATION.md)保留逐位置故障、独立进程与 HTTP、默认 feature 隔离和 30 样本的适用边界：正常准入增加约 2.1 ns/次，但不能据此推断维护锁下点查尾延迟或真实 HDD 成本已经通过。

ADR-0071 的 [Storage 发布验证记录](STORAGE_PUBLICATION_VERIFICATION.md)补齐 Base/Run staging、storage Manifest 和恢复 seal 的设备治理及 workload 分类。持久卷 4 KiB/1 MiB 各 30 对 raw/governed 样本保持相同调用和 physical write bytes，两个延迟区间均跨零；这不关闭原生 ARM64、物理机械盘和断电门禁。

ADR-0072 的 [Storage 元数据验证记录](STORAGE_METADATA_VERIFICATION.md)补齐 storage root/source/Manifest、目录量子、generation、容量与生命周期 metadata。持久卷 64/4,096 entries 的 30 对 warm A/B 区间跨零，空目录记录约 0.3 µs 固定治理成本；该证据不关闭其他组件 metadata/目录内存、原生双架构、真实 HDD cold/warm 与长期回收债务门禁。

ADR-0073 的 [Storage 目录内存验证记录](STORAGE_DIRECTORY_MEMORY_VERIFICATION.md)把 capacity/metrics/generation 收敛为单量子流式 fold，并对 startup/purge 的完整集合建立父级 reservation。100,000-entry 配置下峰值由 31,920,464 B 降至 20,416 B（1,563.5 倍），4,096-entry 配对平均延迟 +0.93%、95% 区间约 -0.005%～+1.71%；报告来自持久 ext4 的 warm cache，不关闭物理 HDD、原生 ARM64、其他组件目录和全进程剩余 owner 门禁。

ADR-0074 的 [Storage 容量清单验证记录](STORAGE_CAPACITY_INVENTORY_VERIFICATION.md)把每个维护操作的 capacity/generation 收敛为一次 root+quarantine scan，后续输出按实际 bytes 常数时间推进。4,096-entry 下 16/128 次准入的配对均值下降 91.73%/98.87%，metadata operation 由 2,001,840/16,231,680 降为 124,890；physical read bytes 为零，所以证据仅关闭持久 ext4 warm-cache metadata 重扫问题，不关闭物理 HDD cold/warm、混合干扰和原生 ARM64 门禁。

ADR-0075 的 [Storage 批量点查验证记录](STORAGE_POINT_BATCH_VERIFICATION.md)把 API fallback、MVCC source 路由、group metadata 和 payload page 物化拆为独立边界，以 4,096-row/256 MiB 默认上限约束 planner 与最终展开。持久 ext4 的 30 对 A/B 在 dense/sparse 16～1,024 ID 均满足区间门槛，同 group metadata 由逐 ID 降为每 group 一次且稀疏页不跨 gap；单 ID 固定开销约 10%，所以不替换 `get_row`。physical read bytes 为零，因此不关闭物理 HDD cold/warm、维护干扰、超内存和原生 ARM64 门禁。

ADR-0076 的 [Storage 延迟打开验证记录](STORAGE_DEFERRED_OPEN_VERIFICATION.md)扩展“Delta-LSM/列式基座”“HDD 存储与资源约束”“校验、压缩与硬件加速”“可观测/可复现”和“性能”行：Manifest-bound v3 Base/Run inner 只在 open 时读取强校验 metadata/page directory，命中页仍做双阶段 CRC，管理 verify/backup/publication 保持 full verification；指标区分 full/deferred 和跳过页/bytes。持久 ext4 30 对 A/B 的 16/128-group source bytes 为 full 的 Raw 0.94%/0.94%、adaptive 1.25%/1.24%，区间门槛通过；source calls 增至 5～5.85 倍且 physical read 为零，故真实 HDD cold/warm、完整 Engine RTO、分级目录、混合维护、超内存和原生 ARM64 仍为 Partial。

ADR-0078 的 [LZ4 页 codec 验证记录](LZ4_CODEC_VERIFICATION.md)扩展“Delta-LSM/列式基座”“HDD 存储与资源约束”“校验、压缩与硬件加速”和“性能”行：安全有界LZ4 `(3,1)` 已贯通Columnar、recovery pack、资源预检、CLI、固定digest和auto/portable CRC E2E。三份原始报告覆盖CPU和持久ext4每case 30样本；可压缩group显著减字节并改善本机写/重开，但该环境是WSL2 Virtual Disk且read physical bytes为零，未证明LZ4全面优于Zstandard，也不关闭物理HDD、原生ARM64、超缓存、维护干扰和长稳门禁，默认继续Raw。

ADR-0079 的[自适应压缩探测器验证记录](COMPRESSION_PROBE_VERIFICATION.md)新增独立验收行：共通版本化探测器已贯通Columnar/recovery pack并保持reader格式独立，period251/mixed文件减少15.7%～98.5%，随机页不调用codec。完整writer CPU六项均通过5%/10%门禁；首个约+23.9%回归原型被明确拒绝。完整本地生产门禁通过，但虚拟盘read physical bytes为零且没有本轮原生ARM64成功记录，因此物理HDD、双架构性能和默认策略仍为Partial/Raw。

ADR-0080 的[索引制品加载内存验证记录](INDEX_ARTIFACT_MEMORY_VERIFICATION.md)新增独立验收行：原始 Manifest/snapshot 已接入进程父池，预算拒绝先于内容/payload read，clone 只持有一次 charge，启动资源压力保留 active artifact，在线孤儿可用同一幂等键和 generation 重试。持久 ext4 的 1/64/4,096 文件各 30 次 warm open 保存完整样本，父子 reservation P95 为 57.2～61.9 ns/次；physical read 为零，因此原生 ARM64、物理 HDD、完整启动 RTO 和并发维护仍为 Partial。Provider 常驻内存由下述 ADR-0081 验收行继续追踪。

ADR-0081 的[索引 Provider 内存验证记录](INDEX_PROVIDER_MEMORY_VERIFICATION.md)新增独立验收行：原始制品与 decoded handle 拥有分离子池，build/open/apply 在 Provider 调用前准入，合同低报失败关闭，Engine 资源背压不隔离健康制品。持久 ext4 warm-cache 的五类 build 与三类 open 均过 5% 门禁，图 open estimator 由格式 shape header 降至约 0.6 µs；BM25/ANN 单条 apply 过 3% 门禁，memory/scalar/graph 仍未过。physical read bytes 为零，故原生 ARM64、物理 HDD cold/warm、超内存、并发重建和长稳仍为 Partial，也不授权启用 SIMD、io_uring 或 Direct I/O。

ADR-0051 的[范围来源预算验证记录](RANGE_SOURCE_VERIFICATION.md)保存实现 SHA、本地 317 项测试/六组 HTTP E2E、Raw/adaptive 各 30 对点查样本及一次文件形成全成本。缺失读取 17→5 与历史读取 2→2.125、形成时间 2.70×/2.18× 同时记录；这不改变本矩阵的生产性能、长稳或全局预算 `Partial/Missing` 状态。

局部范围覆盖的后续实现以 ADR-0052 和[局部维护记录](RANGE_CHECKPOINT_VERIFICATION.md)为准：全部列同步推进与物理唯一归属已接通，独立列组覆盖及上述生产门禁没有因此转为完成。HDD 行中原局部 coverage 待办由该独立验收行继续追踪。

局部维护实测绑定 `e18147f`：Raw/adaptive 各三组 30 对，热点复用 7/8 Base、平均耗时约 -64%/-62%；单大 Base 边界反而约 +43%/+53%，稠密组无全面收益。334 项本地测试与六组 E2E 通过。完整样本、进程写量、缓存/虚拟介质限制及 CI 证据均保存于上述记录，真实 HDD、内存和长期债务仍为未完成硬门禁。

1. 以本矩阵而非 README 功能列表判定范围。
2. 一个功能只有在正常路径、跨租户、幂等、恢复、损坏和限额测试都具备时才能转为 `Complete`。
3. 30 天 soak、独立安全审计和目标介质性能证据必须保留原始报告，不得用单元测试替代。
ADR-0056 的[备份验证记录](BACKUP_VERIFICATION.md)追踪独立有界 copy/readback、backup-local、metadata-only 索引导出、storage lease 文件证明、逐帧 WAL snapshot 校验和只读 `verify-backup`。393 项全量测试、六组 E2E、故障/进程/权限门禁及新增实际旧备份夹具通过；两层 30 样本数据完整归档，未证明延迟改善。源码 `1781600` 两种原生 quality 与 audit 通过，但双向互换任务因 GitHub 付款/消费额度限制未启动，最终五项门禁未完成。增量归档、外部对象一致性点、加密/删除策略、全局内存和真实介质 RPO/RTO 仍为 Partial，不收窄全产品要求。

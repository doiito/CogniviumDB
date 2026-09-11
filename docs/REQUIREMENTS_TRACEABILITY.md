# 需求追踪与验收矩阵

状态：Living document。每个 `Complete` 必须同时有实现、自动化测试和运维边界；只有 SPI 或设计不得标记完成。

ADR-0057 的[有界恢复对照设计](adr/0057-bounded-recovery-proof-and-streamed-replay.md)新增共通分页摘要表与流式序列化摘要、打开前 visitor、checkpoint 顺扫核对及两遍历史重放，移除生产启动全量 payload 对照/排序；ADR-0058 再实现顺序不可变 recovery pack、WAL v3 anchor、pack+tail 重放/verify/backup、三方交叉证明和安全物理回收。此项仍为 Partial：State/索引尚非全进程有界，远端归档/PITR/CDC/legal-hold lease、真实 HDD 冷读和双原生完整验证必须单独提供。

前一阶段证据见[有界恢复验证](RECOVERY_STREAM_VERIFICATION.md)；新增 [recovery pack 验证](RECOVERY_PACK_VERIFICATION.md)覆盖 provider/WAL/Engine 故障、28 个独立进程退出点、旧 Manifest 建模分支、备份与三轮各 12 case×30 对持久路径性能报告。最终 x64 warm-cache 虚拟盘结果没有证明 Raw 全面回归；高度可压缩输入下 adaptive 空间约 -97.9% 且部分 case 更快，但不足以更改 Raw 默认。真实 HDD、ARM64 和双向互换仍未完成，CI 付款/额度外部阻塞不降低门禁。

## 功能验收

| 需求域 | 状态 | 当前证据 | 下一硬门禁 |
|---|---|---|---|
| Claim/Evidence/Observation 账本 | Complete | durable transaction、状态迁移、证据回读、恢复测试 | 继续扩展质量维度 |
| Resource/Entity/Artifact/Chunk 生命周期 | Partial | durable object、乐观版本、tombstone、历史快照、Chunk→Artifact 同租户约束 | 保留策略 worker、Artifact 与 Evidence 直接关联 |
| 双时态当前与历史读 | Complete | Claim version interval 与 snapshot/valid-time 测试 | 新资源类型复用相同语义 |
| staging/review/晋升/撤销/替代 | Partial | review、promotion、claim transition 已持久化 | 批量撤销、冲突边、quarantine TTL |
| JSON-LD/Context/Shape/Ontology | Partial | tenant Context 编译证明、named-node safe-profile、ShapeSet 门禁；Ontology DAG/闭包/alias/same-as/domain/range 推理；versioned canonical document、派生证明；ProjectionSet shadow build、failed/ready/active/retired、CAS、typed rows、A/B read、WAL/checkpoint/backup recovery | 标准全量用例、blank-node dataset canonicalization、完整 Shape Core/标准语法、选定规则增量 dependency tracking、compacted/N-Quads export |
| 图/中文全文/向量/标量/时间联合检索 | Partial | 可注册 Analyzer、VectorAlgorithm、IndexProvider；中文 unigram/bigram 与 Latin position/offset；持久 BM25 tenant postings/Any/All/Phrase/base+delta；持久 ANN tenant 分层图、独立精确向量表、exact rerank/Recall gate/base+delta；可扩展 exact/string-range/numeric-range/prefix/temporal provider；独立 `graph-topology` 的可验证 CSR/CSC 与持久 Claim graph provider，覆盖 tenant/type/valid-time、source-only、自环、多重边、双向 base+delta 稳定展开、artifact reopen、GraphRAG current-snapshot 接入、权威历史/故障回退、generation 生命周期、HTTP restart E2E 和 100k oracle 基线；所有候选由 Engine 权威复核 | 任意 property graph schema、跨 domain 边、联合成本模型、偏斜高出度/1m/超内存/并发/冷缓存分层认证 |
| EvidenceBundle/answer verification | Complete | strict evidence linkage、conflict/missing/degradation、verify-answer | 评测集持续回归 |
| ExternalProvenanceRef/ExecutionReceipt | Complete | 不透明来源、digest/时间/快照校验、同租户引用、回读与恢复测试 | 持续做兼容回归 |
| durable Agent memory | Partial | Working/Episodic/Procedural/Reflective 类型、TTL 权威过滤、来源、版本/tombstone/恢复 | 记忆全文和时间索引、历史查询 |
| CDC/Transactional Outbox | Complete | 与知识事务共提交、tenant+consumer cursor、单调幂等 ack、lag metric、恢复测试 | 持续做多消费者压测 |
| 活跃 memtable 共享快照与保留预算 | Partial | ADR-0046：独立 persistent-map、共享预算/RAII、O(1) root snapshot、MVCC floor、路径 AVL、失败原子性、共享 lazy row/cursor；维护不全量复制 delta payload，跨旧 reader 共用 retained hard limit。ADR-0047：WAL 前真实候选预留、owned permit、无二次 admission 发布、取消释放/维护互斥、HTTP 503 retryable；六类提交入口验证拒绝后 WAL byte/head/幂等不变及 ready 成功，pin 释放后同 key 重试；完整文件/E2E 与 30 样本 prepare/publish/cancel 分项 | 全 scan/维护并发与 30 样本回归、100k/超内存、ARM64 性能、全进程 governor；纯写入节点分配回退仍需优化 |
| 备份/恢复/校验/迁移 | Partial | 分段 WAL、checkpoint recovery pack、WAL v3 anchor/回收、持久索引 artifact 强校验复制、pack+tail backup/verify 与恢复 E2E | 专用 migrate、远端归档/PITR/CDC/legal-hold 保留策略、双原生与真实 HDD 认证 |
| Manifest 发布不确定性与恢复隔离 | Partial | ADR-0053：共通 sticky publication capability；五条发布的预检/安装协议、storage/Engine 准入隔离、非重试 503/readiness、恢复回收前文件与目录同步；180 个错误组合、20 个 unwind 组合、100 个进程 exit 组合、四组真实 HTTP、WAL 前后时序；默认 344 测试与六组 E2E 通过，30 对准入及重开成本详见发布验证记录 | 最终提交双原生架构门禁；真实断电、ENOSPC/介质错误、维护下点查 P99、WAL 自身和所有 artifact 发布协议仍独立待验 |
| Delta-LSM/列式基座/compaction | Partial | 独立`storage-columnar`/`storage-delta` foundation；Columnar Base v3与v2只读兼容、Delta Run v1、Manifest v4有序Base range/连续coverage；v3稳定descriptor、object-safe codec registry、未知optional/required契约、32 KiB paged payload、encoded/decoded双CRC、raw/adaptive Zstandard、1 MiB合并extent、MVCC安全延迟物化与可证明full-decode快路；有界原子memtable、incremental encoder、稳定k-way batch、流式compaction/multi-Base checkpoint、选择性point、有序group lower-bound、数据库级hard-budget cache、backpressure、backup/reader lease、orphan协调、两阶段回收、空间admission及v1/v2/v3→v4迁移；1m页尺寸和100k大payload选择率门禁已在持久工作盘通过 | typed Resource/Claim property列、并发/受控冷缓存/故障点/磁盘满/指定HDD与NVMe矩阵；adaptive压缩默认启用前的30样本与双架构性能认证 |
| Rust/Go/Java 8 SDK/C ABI | Missing | Rust crate 仅为内部 API | 版本化客户端与 ABI 兼容测试 |
| 范围局部 checkpoint | Partial | ADR-0052：共通不可变半开水位图、行头先选择的物理 merge、Manifest v5、Base/Run 唯一物理归属与独立全局连续覆盖；不相交冷 Base 复用、残余 Run/空覆盖、完整历史、预算/旧 pin/并发/备份/重开、全局维护兼容；独立 SPI/管理 CLI/指标；原生双向备份门禁使用非均匀 v5 | 全量验证及性能证据见局部维护记录；独立列组水位、历史 GC/冷段、热度调度、逐 fsync/断电/磁盘满与超缓存/真实 HDD/受控 ARM64/长期债务仍待完成 |
| 文件快照权威读与全进程内存预算 | Partial | ADR-0045：Resource/Claim 的规范化对象版本、closure 与 coverage 同 WAL 派生事务原子发布；通用有序历史增补/冲突 byte identity/流式 multi-Base 原子迁移，支持旧 record-only Base/Run/WAL tail；Resource 点查/索引候选复核/历史搜索及 Claim 当前历史列表接入固定文件快照；物理 commit/type/schema/tenant/ID 核对、storage lag 拒绝、释放 Engine guard 后 I/O、有界结果保留、清空内存历史测试；HTTP E2E 断言 Resource GET 的 storage point 增量 | 其余对象域、Cypher/GraphRAG/provider 共享文件权威；移除恢复/写入验证/索引构建的全量 payload 与历史引用排序；全局预算覆盖恢复、目录、payload、全文/图/向量/Schema/Catalog；超内存 HTTP E2E 和 cgroup 峰值门禁 |
| 查询语言/优化器/Explain | Partial | 独立 parser/binder/logical/physical-plan crate；typed `=`、`<`、`<=`、`>`、`>=`、`STARTS WITH` AST、参数类型门禁、digest 区分和统一 Claim/Resource/Evidence evaluator；可注入 StatisticsProvider/PhysicalPlanner SPI；durable-record 同步 tenant/versioned 增量目录以 checked delta 原子原地维护 domain rows、typed exact、string/number range/prefix weighted aggregates、Claim degree 与 typed valid-time start/end 有序聚合，typed scalar/时间输出基数均为 `O(log NDV)` 精确累计，覆盖类型隔离、Unicode 边界、旧状态字段级惰性补建、Claim/Resource、兼容回退、恢复 digest 对拍和 10k/100k 基线；current 字段范围规划、历史 scan 回退和统计来源 trace；Resource join 双策略；provider-neutral current Claim exact 及 Resource exact/string-range/numeric-range/prefix/temporal lookup 覆盖独立 `NumericRange` capability/watermark 门禁、精确十进制全序、类型隔离、同字段最严格上下界规范化与单次 bounded lookup、Unicode prefix typed ordered range seek、按租户增广 temporal interval tree、`O(log N + K)` 点刺访问、共享稳定 ID collector、budget/deadline 早停、租户/时态权威复核、旧代际回退、brute-force oracle、HTTP/restart E2E 与 10k/100k 基线；最多三路跨约束同 ID 域 `CandidateIntersect` 覆盖稳定成本枚举、每路 trace 和整组失败回退；结构化 `RelationshipAccessPlan` 已实现 `SUBJECT`/`OBJECT` Claim/Resource 双向端点 seek、ResourceID/canonical identity、旧 generation capability 回退、历史 authority、故障/预算整组回退和 10k+10k oracle/性能基线；另有 typed 关系、N≤8 路径、多键排序、SKIP、固定 JSON 全序、streaming count 和执行预算 | 完整兼容与更多 100k 关系/并发认证、统计驱动多索引联合成本模型 |
| 在线索引重建/generation 切换 | Partial | durable catalog、固定快照 shadow build、provider 配置摘要校验、CAS 激活、Arc reader lease/切换并发压力、retained rollback、durable reclaimed 终态、commit-age/保留数策略、两阶段 quarantine/purge、orphan 恢复、逐索引 sync failure 隔离、精确 fallback、合并 rebuild queue、有界自动/手动 maintenance、失败退避、provider artifact publish/open/verify、WAL/checkpoint/backup 恢复与 HTTP E2E | 磁盘/数据规模 admission backpressure、1k generation 扫描与前台干扰基准 |
| 高可用/只读副本/分片 | Missing | 单 writer 锁 | 同步协议、fencing、failover 故障矩阵 |
| x86-64/ARM64 平台兼容 | Partial | canonical little-endian 格式、checked arithmetic、portable scalar authority、固定 segment/run/Manifest digest；CI 使用 `ubuntu-24.04` x86-64 与原生 `ubuntu-24.04-arm` ARM64 阻断矩阵，两侧执行 architecture/fmt/clippy/full test/locked production build/HTTP checkpoint/backup/restart E2E；ADR-0038 的双向 backup artifact producer/consumer DAG 已落地；文件随机访问source落地后的提交 `1b4b070` 在 2026-09-09 run `34312168465` 中两种原生 quality、audit、`portable-x86-64-to-arm64` 与 `portable-arm64-to-x86-64` 五项全部成功 | 旧版本→当前版本互换、受控双架构 nightly 性能 runner |

## 非功能验收

| 验收面 | 状态 | 当前证据 | 未完成门禁 |
|---|---|---|---|
| HDD 存储与资源约束 | Partial | ADR-0048/0049 的 positioned source、32 KiB 页、1 MiB extent、delta WAL 前真实预留与不可变 FileReadView；ADR-0050 可选全键分区过滤与独立算法注册；ADR-0051 每完整 ID 的持久 Run 范围 soft/hard 与保留全历史归并；ADR-0059～0065 的进程 governor、有界流 I/O、备份/索引/根元数据和设备 identity；ADR-0066/0067 的版本化 codec、工作量账本和共享 session；ADR-0068/0069 的 row-group/filter/source/lazy 内存父预算；ADR-0070 的 writer buffered/scratch、decoded-byte 分组、全部 Base/Run 生产组合路径、启动预检、分片发射和失败精确释放；ADR-0071 的 Base/Run staging、storage Manifest、恢复 seal 全耐久边界治理；ADR-0072 的 storage path metadata、64-entry 有界目录量子、单遍 generation、容量与 orphan/quarantine/reclaim 分类治理。读写拒绝都先准入并可重试，resident/上游 owner 不伪造重复释放 | 继续接入其他组件 path metadata、State/索引、调用方最终行/payload/页/列/响应缓冲和部分 eager 中间列；复杂 RAID/LVM 拓扑映射、分级按需权威目录、专用冷索引/向量读取、1/2/4 GiB 与超缓存规模、原生双架构及真实 HDD 冷热混合/维护干扰/24h-7d-30d 债务有界认证 |
| 校验、压缩与硬件加速 | Partial | ADR-0048/0066/0067：统一 common CRC-32/IEEE 内核、运行时 auto/portable/hardware、自检与 capability 失败、独立 slicing-by-8/逐 bit oracle；独立 `page-codec` SPI、有界版本注册表与可复用 session；WAL/Base/Run/恢复包校验收口，Raw 页一次 CRC 同时验证双声明，压缩页保留双校验，eager/lazy 共用有界 decoder；Columnar 与恢复包精确统计 Raw/压缩/回退页及 codec/CRC calls/bytes；codec 声明/实测 retained 契约、共享父子 reservation、并发/拒绝/unwind 零泄漏和 Engine peak 指标；双架构 auto/portable × Raw/adaptive E2E 与跨 kernel 备份硬门禁 | 目标 HDD 和 ARM64 分项/端到端性能；LZ4/字典压缩/整数 SIMD 的独立算法设计与对照；调用方输出缓冲治理、低频 CPU 阶段采样；未达到收益/回归阈值不得切换默认压缩或启用 io_uring/Direct I/O |
| 经验证时序点查与负路径 | Partial | ADR-0049 全历史/并发/维护/损坏与 HTTP memtable 零文件读取门禁；ADR-0050 开关/预算不足/v2-v3/伪造 CRC 与强摘要/完整历史对拍；14 份每 case 30 样本的相同持久文件/构建 A/B：过滤预热的组内缺失读取 17→0，冷过滤页仍 17 次；六组 HTTP E2E；ADR-0051 将范围 cap 与全局文件数区分，并记录归并输入/输出/时间及规划预算；详见分区过滤验证记录和范围预算 ADR | 原热 cache 缺失/Base 回归继续追踪；新过滤命中、零预算与打开成本存在已记录回归，保持默认 off；目标 ARM64 性能、真实 HDD、超缓存规模与端到端尾延迟认证仍待完成 |
| strict commit/crash recovery | Partial | ADR-0054/0058：sticky I/O fence、完整 vectored frame、Manifest/head/帧数校验、恢复包三方证明、WAL v3 原子 anchor、pack+tail verify/backup、验证后 orphan/segment 回收；原 WAL 矩阵外新增 56 个 Engine Error/Panic 分支与 28 个进程退出/旧 Manifest 分支 | 最终提交双原生与双向 pack+WAL backup 门禁；真实 ENOSPC/设备写回失败、断电、远端保留 lease、全进程恢复预算、冷 HDD/并发 P99 |
| snapshot/read-your-writes/index lag | Partial | 单提交器、实际 handle watermark 校验、持久 base 后 delta catch-up、reader/activation 并发压测、delta 超限时精确替换并自动 shadow rebuild、损坏/落后时权威重建或查询回退 | 大规模 stale generation 与持续写入 rebuild 压测 |
| 安全与治理 | Partial | bearer 租户映射、定长比较、输入上限、远程 Context 拒绝；固定 `cargo-audit` 版本并以发布 lock 安装、每次 push 对提交的 `Cargo.lock` 执行 deny-warnings 扫描，提交 `18b3be4` 的远端 run `34248253187` 全绿 | capability/RBAC/ABAC、加密/KMS、删除保留、SBOM/签名/渗透 |
| 可观测/可复现 | Partial | 结构化trace、全文/向量/Claim图generation与watermark、artifact open/fallback/quarantine metrics、storage水位/run/debt/lease/quarantine/purge/活动与受管bytes/物理放大、row-group cache occupancy及resident/transient memory used/peak/limit/load/rejection、filter cache parented used/peak/limit、v2/v3及file/memory/other reader数、source read calls/bytes/errors、lazy metadata calls/bytes、payload materializations/pages/extents/cache hits、encoded source bytes、decoded/available/materialized bytes和错误数；Columnar 与 recovery pack 的压缩预筛选/尝试/接受/回退、Raw/压缩页、codec/CRC calls/bytes/failures；page codec session used/peak/limit、reservation bytes、rejection和contract failure；固定snapshot与benchmark payload/compression参数 | 全链路与低频采样 CPU 阶段耗时、policy/config digest、更细provider阶段计时、跨 reader 生命周期的持久累计导出 |
| 性能 | Partial | production profile索引基线及`/dev-data` ROTA=1持久工作盘100k/1m Columnar/Run；v3对1m的16/32/64 KiB page选择32 KiB，Base point P95为65 µs、scan P95为355.6 ms，相对v2 scan约回退3.1%；100k×4 KiB的1%类型选择率相对全选择率，Base scan P95从461.102降至23.401 ms、累计source bytes下降72.1%；adaptive Zstandard在可压缩4 KiB样本把Base约414.93 MB降至6.14 MB、checkpoint 4.330降至0.738 s、选择性payload读取196.608降至0.389 MB；随机页回退raw后文件不膨胀；受治理codec session CPU A/B中成功压缩页16/32/64 KiB均值变化为+1.73%/+1.75%/+1.96%，95%区间上界均≤3.29%，Raw单CRC均值改善31.0%～36.8%；父预算cache复测覆盖20配置×30交替样本，resident峰值≤17,289,216 bytes、transient单组峰值≤540,288 bytes且drop归零，16-source 4 KiB planned P95为40.0～48.5 µs；默认仍raw | 超内存/偏斜/并发/受控cold-cache、备份/compaction下P99、x86-64/ARM64分架构30样本与95%区间、指定目标HDD/NVMe SLA；通过门槛前不默认启用adaptive压缩、自有SIMD、mmap/direct I/O或io_uring |
| 长稳和升级 | Missing | CI 单次门禁 | 30 天 soak、磁盘满、密钥轮换、上一版本升级/回滚 |

## 完成规则

ADR-0054 的[WAL 验证记录](WAL_RECOVERY_VERIFICATION.md)单独追踪日志自身的故障原子性、内核锁与顺序 I/O 成本；源码 `11e07f2` 的本地 368 默认测试、六组 E2E 和五项原生 CI 全部通过。128 B/4 KiB/64 KiB 各 30 对 strict 追加的均值区间均跨零，新路径样本 P95 更高，没有证明 HDD 提速；轮转、open/只读 verifier、实际进程 I/O 分项完整保留。ADR-0053 中原 WAL 待办由此续接，不代表所有 artifact、硬件耐久或全产品认证完成。

ADR-0055 的 [WAL v2 验证](WAL_V2_VERIFICATION.md)续接 v1 长度头缺少独立 CRC 的问题：新校验头/sequence、Manifest v2、旧分段 WAL 原子切换、旧尾部歧义拒绝、显式预算/版本指标、独立旧夹具、实际旧 writer 拒绝、历史幂等和备份门禁已实现。源码 `5fe39ac` 的 379 默认测试、六组 E2E 和五项原生 CI 通过；30 样本 v2 成本及原始数据独立归档，不能复用 v1 成绩。正常写调用 48→16/批，但三种 payload 的追加延迟区间均跨零，没有证明 HDD 提速；头 CRC/sequence 的 CPU 成本亦完整保留。真实设备故障、备份发布耐久性、WAL 保留/回收与全局恢复预算仍为 Partial，不因格式切换收窄全产品验收目标。

ADR-0053 的[发布恢复验证记录](PUBLICATION_RECOVERY_VERIFICATION.md)保留逐位置故障、独立进程与 HTTP、默认 feature 隔离和 30 样本的适用边界：正常准入增加约 2.1 ns/次，但不能据此推断维护锁下点查尾延迟或真实 HDD 成本已经通过。

ADR-0071 的 [Storage 发布验证记录](STORAGE_PUBLICATION_VERIFICATION.md)补齐 Base/Run staging、storage Manifest 和恢复 seal 的设备治理及 workload 分类。持久卷 4 KiB/1 MiB 各 30 对 raw/governed 样本保持相同调用和 physical write bytes，两个延迟区间均跨零；这不关闭原生 ARM64、物理机械盘和断电门禁。

ADR-0072 的 [Storage 元数据验证记录](STORAGE_METADATA_VERIFICATION.md)补齐 storage root/source/Manifest、目录量子、generation、容量与生命周期 metadata。持久卷 64/4,096 entries 的 30 对 warm A/B 区间跨零，空目录记录约 0.3 µs 固定治理成本；该证据不关闭其他组件 metadata、全进程目录内存、原生双架构、真实 HDD cold/warm 与长期回收债务门禁。

ADR-0051 的[范围来源预算验证记录](RANGE_SOURCE_VERIFICATION.md)保存实现 SHA、本地 317 项测试/六组 HTTP E2E、Raw/adaptive 各 30 对点查样本及一次文件形成全成本。缺失读取 17→5 与历史读取 2→2.125、形成时间 2.70×/2.18× 同时记录；这不改变本矩阵的生产性能、长稳或全局预算 `Partial/Missing` 状态。

局部范围覆盖的后续实现以 ADR-0052 和[局部维护记录](RANGE_CHECKPOINT_VERIFICATION.md)为准：全部列同步推进与物理唯一归属已接通，独立列组覆盖及上述生产门禁没有因此转为完成。HDD 行中原局部 coverage 待办由该独立验收行继续追踪。

局部维护实测绑定 `e18147f`：Raw/adaptive 各三组 30 对，热点复用 7/8 Base、平均耗时约 -64%/-62%；单大 Base 边界反而约 +43%/+53%，稠密组无全面收益。334 项本地测试与六组 E2E 通过。完整样本、进程写量、缓存/虚拟介质限制及 CI 证据均保存于上述记录，真实 HDD、内存和长期债务仍为未完成硬门禁。

1. 以本矩阵而非 README 功能列表判定范围。
2. 一个功能只有在正常路径、跨租户、幂等、恢复、损坏和限额测试都具备时才能转为 `Complete`。
3. 30 天 soak、独立安全审计和目标介质性能证据必须保留原始报告，不得用单元测试替代。
ADR-0056 的[备份验证记录](BACKUP_VERIFICATION.md)追踪独立有界 copy/readback、backup-local、metadata-only 索引导出、storage lease 文件证明、逐帧 WAL snapshot 校验和只读 `verify-backup`。393 项全量测试、六组 E2E、故障/进程/权限门禁及新增实际旧备份夹具通过；两层 30 样本数据完整归档，未证明延迟改善。源码 `1781600` 两种原生 quality 与 audit 通过，但双向互换任务因 GitHub 付款/消费额度限制未启动，最终五项门禁未完成。增量归档、外部对象一致性点、加密/删除策略、全局内存和真实介质 RPO/RTO 仍为 Partial，不收窄全产品要求。

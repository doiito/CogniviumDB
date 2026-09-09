# 需求追踪与验收矩阵

状态：Living document。每个 `Complete` 必须同时有实现、自动化测试和运维边界；只有 SPI 或设计不得标记完成。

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
| 备份/恢复/校验/迁移 | Partial | 分段 WAL、checkpoint、持久索引 artifact 强校验复制、backup/verify 与恢复 E2E | 专用 migrate、保留策略与 WAL 安全回收 |
| Delta-LSM/列式基座/compaction | Partial | 独立 `storage-columnar`/`storage-delta` foundation；Columnar Base v2、Delta Run v1、Manifest v4 有序 Base range/连续 coverage；有界原子 memtable、incremental sorted encoder、owned cursor、稳定 k-way MVCC batch、流式 compaction/multi-Base checkpoint、选择性 point decode、有序 group 目录 lower-bound、内容寻址数据库级 row-group cache、活动集合整体准入与双维度 hard budget、hard backpressure、backup/reader lease、Manifest view 差集、启动 orphan 协调、两阶段 bounded quarantine/purge、目录 bytes/entry admission、任意 target residual、v1/v2/v3→v4；ADR-0039/0040完成Base/Run有界文件sink与RAII无覆盖发布，ADR-0041/0042完成共享region、可扩展`ByteSource`、Linux positioned file backend、单句柄Manifest/格式校验融合、单次group深验、预分配门禁及source指标，1m峰值降至16,800–17,112 KiB；ADR-0043已冻结v3 descriptor、paged payload、MVCC安全延迟物化及HDD page/extent分层设计 | 完成v3损坏/随机/跨架构门禁、可扩展codec registry、typed Resource/Claim property列、并发/受控冷缓存/故障点/磁盘满/指定HDD与NVMe矩阵 |
| Rust/Go/Java 8 SDK/C ABI | Missing | Rust crate 仅为内部 API | 版本化客户端与 ABI 兼容测试 |
| 查询语言/优化器/Explain | Partial | 独立 parser/binder/logical/physical-plan crate；typed `=`、`<`、`<=`、`>`、`>=`、`STARTS WITH` AST、参数类型门禁、digest 区分和统一 Claim/Resource/Evidence evaluator；可注入 StatisticsProvider/PhysicalPlanner SPI；durable-record 同步 tenant/versioned 增量目录以 checked delta 原子原地维护 domain rows、typed exact、string/number range/prefix weighted aggregates、Claim degree 与 typed valid-time start/end 有序聚合，typed scalar/时间输出基数均为 `O(log NDV)` 精确累计，覆盖类型隔离、Unicode 边界、旧状态字段级惰性补建、Claim/Resource、兼容回退、恢复 digest 对拍和 10k/100k 基线；current 字段范围规划、历史 scan 回退和统计来源 trace；Resource join 双策略；provider-neutral current Claim exact 及 Resource exact/string-range/numeric-range/prefix/temporal lookup 覆盖独立 `NumericRange` capability/watermark 门禁、精确十进制全序、类型隔离、同字段最严格上下界规范化与单次 bounded lookup、Unicode prefix typed ordered range seek、按租户增广 temporal interval tree、`O(log N + K)` 点刺访问、共享稳定 ID collector、budget/deadline 早停、租户/时态权威复核、旧代际回退、brute-force oracle、HTTP/restart E2E 与 10k/100k 基线；最多三路跨约束同 ID 域 `CandidateIntersect` 覆盖稳定成本枚举、每路 trace 和整组失败回退；结构化 `RelationshipAccessPlan` 已实现 `SUBJECT`/`OBJECT` Claim/Resource 双向端点 seek、ResourceID/canonical identity、旧 generation capability 回退、历史 authority、故障/预算整组回退和 10k+10k oracle/性能基线；另有 typed 关系、N≤8 路径、多键排序、SKIP、固定 JSON 全序、streaming count 和执行预算 | 完整兼容与更多 100k 关系/并发认证、统计驱动多索引联合成本模型 |
| 在线索引重建/generation 切换 | Partial | durable catalog、固定快照 shadow build、provider 配置摘要校验、CAS 激活、Arc reader lease/切换并发压力、retained rollback、durable reclaimed 终态、commit-age/保留数策略、两阶段 quarantine/purge、orphan 恢复、逐索引 sync failure 隔离、精确 fallback、合并 rebuild queue、有界自动/手动 maintenance、失败退避、provider artifact publish/open/verify、WAL/checkpoint/backup 恢复与 HTTP E2E | 磁盘/数据规模 admission backpressure、1k generation 扫描与前台干扰基准 |
| 高可用/只读副本/分片 | Missing | 单 writer 锁 | 同步协议、fencing、failover 故障矩阵 |
| x86-64/ARM64 平台兼容 | Partial | canonical little-endian 格式、checked arithmetic、portable scalar authority、固定 segment/run/Manifest digest；CI 使用 `ubuntu-24.04` x86-64 与原生 `ubuntu-24.04-arm` ARM64 阻断矩阵，两侧执行 architecture/fmt/clippy/full test/locked production build/HTTP checkpoint/backup/restart E2E；ADR-0038 的双向 backup artifact producer/consumer DAG 已落地；文件随机访问source落地后的提交 `1b4b070` 在 2026-09-09 run `34312168465` 中两种原生 quality、audit、`portable-x86-64-to-arm64` 与 `portable-arm64-to-x86-64` 五项全部成功 | 旧版本→当前版本互换、受控双架构 nightly 性能 runner |

## 非功能验收

| 验收面 | 状态 | 当前证据 | 未完成门禁 |
|---|---|---|---|
| strict commit/crash recovery | Partial | frame CRC/marker、sealed hash chain、tail truncation、checkpoint/WAL 对比 | 每个 fsync/rename 故障点矩阵、断电环境 |
| snapshot/read-your-writes/index lag | Partial | 单提交器、实际 handle watermark 校验、持久 base 后 delta catch-up、reader/activation 并发压测、delta 超限时精确替换并自动 shadow rebuild、损坏/落后时权威重建或查询回退 | 大规模 stale generation 与持续写入 rebuild 压测 |
| 安全与治理 | Partial | bearer 租户映射、定长比较、输入上限、远程 Context 拒绝；固定 `cargo-audit` 版本并以发布 lock 安装、每次 push 对提交的 `Cargo.lock` 执行 deny-warnings 扫描，提交 `18b3be4` 的远端 run `34248253187` 全绿 | capability/RBAC/ABAC、加密/KMS、删除保留、SBOM/签名/渗透 |
| 可观测/可复现 | Partial | 结构化 trace、全文/向量/Claim 图 generation 与 watermark、artifact open/fallback/quarantine metrics、storage 水位/run/debt/lease/quarantine/purge/活动与受管 bytes/物理放大、row-group cache及file/memory/other source reader数、source read calls/bytes/errors，固定 snapshot、GraphRAG 实际算子与 adjacency 访问量；v3已设计metadata/payload extent、encoded/decoded bytes、checksum/decompress CPU及错误计数 | 落地v3全部I/O/codec指标、全链路阶段耗时、policy/config digest、更细 provider 阶段计时 |
| 性能 | Partial | production profile 的索引基线及 `/dev-data` ROTA=1持久工作盘100k/1m Columnar/Run；ADR-0042以4,096行group样本违反point门禁后测量512/1,024/2,048并选择2,048；校验融合后两次1m为publish 40.09/41.69k/s、checkpoint 2.371/2.372 s、Run point P95 92/92 µs、Base 91/90 µs、scan P95 350/348及345/345 ms、峰值RSS 17,112/16,800 KiB、物理放大1.000×且oracle一致；相对共享region 492,536 KiB峰值约降96.5%，point更快，scan相对既有基线回退约4.5–5.2%并通过10%门禁；Base open source bytes精确等于175,206,958文件bytes；ADR-0043明确16/32/64 KiB page与256 KiB–1 MiB extent独立调优、相邻读合并和4 MiB hard cap | v3全选择率/选择性回归门禁、压缩候选端到端A/B、超内存/偏斜/并发/受控冷缓存、备份/compaction下P99、x86-64/ARM64分架构30样本、指定目标HDD/NVMe SLA；满足至少10%门槛前不启用自有SIMD、mmap/direct I/O/io_uring |
| 长稳和升级 | Missing | CI 单次门禁 | 30 天 soak、磁盘满、密钥轮换、上一版本升级/回滚 |

## 完成规则

1. 以本矩阵而非 README 功能列表判定范围。
2. 一个功能只有在正常路径、跨租户、幂等、恢复、损坏和限额测试都具备时才能转为 `Complete`。
3. 30 天 soak、独立安全审计和目标介质性能证据必须保留原始报告，不得用单元测试替代。

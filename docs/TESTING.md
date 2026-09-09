# 测试与发布门禁

## 自动化层级

- 单元：模型校验、Analyzer 中文 unigram/bigram 与 Latin/offset/限额、BM25 公式和精确扫描对拍、cosine/L2 数值边界、确定性分层向量图、ANN exact rerank/Recall gate/delta exact/图与向量表交叉证明、内存 exact posting 覆盖写/Delete/tenant/非单调 batch、精确十进制 `OrderedNumber` 的负数/小数/指数/大整数/传递性、Unicode lexical prefix 上界 oracle、标量 string/number posting 类型隔离和 batch 原子性、prefix seek 的租户/字段/类型隔离/更新删除/稳定 limit、共享候选收集器的去重/budget/deadline/单次扣减、带权有序树的 BTree oracle/排列/旋转/序列化/完整 u64 weight/溢出/失败不变、增广区间 AVL 的旋转/替换/删除/极值/无限 end/visitor 中止/结构校验和随机 brute-force oracle、temporal posting 的 tenant/稳定 limit/budget/deadline/整批失败不变、统计 delta overflow/underflow 原子性、typed string/number range/prefix 的 Unicode 边界/规范化别名/旧状态回退/字段级惰性补建、typed valid-time 半开边界/极值/替换删除/兼容回退；CSR/CSC foundation 覆盖 source-only/self-loop/多重边/损坏 parts/随机有序 oracle，graph provider 覆盖双向 base+delta、tenant/type/半开有效时间、稳定多跳、candidate/I/O/deadline、原子 admission 和 overlay limit；WAL codec/CRC。
- 状态机：幂等、提交序列、review/reject/verified、资源版本/tombstone、Memory TTL、CDC cursor、Ontology/ProjectionSet generation 与 CAS、索引 retired/reclaimed 终态、租户隔离。
- 恢复：正常重放、尾部半帧、CRC损坏、重启后索引一致性；Columnar v3覆盖v2 fixture只读、稳定descriptor、codec registry重复/能力拒绝、unknown optional跳过与required拒绝、dictionary/ordinal、delta-varint、RLE、bitmap、offset、header/block/footer/page-directory CRC和强摘要、encoded/decoded page双CRC、adaptive压缩确定性摘要、不可压缩raw回退、解压膨胀上限、页篡改延迟检测、metadata单extent、payload多页单extent与extent复用、MVCC lazy/full差分、安全full-decode快路、选择性point、有序目录seek、数据库级cache、并发duplicate decode、双维度hard budget、incremental encoder identity、非零sink region、memory/file sink逐字节恒等、`ByteSource` EOF/overflow/短读、超大group预分配拒绝、并发positioned read、同句柄完整性、path replacement pin/truncate、staged abandon/race清理、hard-link瞬时admission和随机MVCC oracle；Delta Run/Manifest v4覆盖独立envelope、outer/inner共享source、连续coverage、有序互斥Base range、跨source重复key、freeze/多层compaction/multi-Base checkpoint、early-stop、backpressure、snapshot/backup lease、orphan、bounded quarantine/purge、symlink/非UTF-8/总entry fail-closed、空间反压、residual、损坏及v1 JSON/扁平v2/v3→v4迁移；索引artifact与BM25/ANN/Claim图继续覆盖不可变发布、校验、lease、隔离、恢复和查询等价。
- 集成：真实临时目录中的 ingest、查询、verify、backup/restore。
- E2E：启动服务进程，用 HTTP 完成鉴权、Context 证明、canonical semantic transaction、ShapeSet 写门禁、Ontology inference、Projection shadow build/activate/materialization、参数化双时态查询/Explain、provider-neutral exact/单侧与 bounded string/numeric range/prefix/temporal index access、多谓词 candidate intersection、双向关系端点 seek 与 restart 等价性、知识、Resource/Artifact/Chunk、Memory、Provenance、ExecutionReceipt、CDC cursor、BM25/ANN/Claim 图 shadow build/activate、Claim 图 delta、GraphRAG CSR/CSC trace 与重启等价、delta 超限精确降级与 maintenance 自愈、retired generation reclaim、checkpoint、artifact-aware backup 和重启恢复。
- 跨架构：每个native x86-64/ARM64 quality job分别以默认raw和adaptive Zstandard执行完整HTTP E2E，并从raw E2E导出已校验backup；下游`test-portable-backup.sh`只用对端架构本机production binary执行离线verify、只读HTTP authority/semantic/index查询及退出后二次verify。固定raw与压缩字节摘要、两种本地E2E和两个backup方向都是push/PR阻断门禁。
- 非功能：固定数据集的写入和查询吞吐、P50/P95/P99、恢复时间与数据库尺寸；`cognivium-query-access-bench`、关系/时态/图基准分别对拍authority oracle；`cognivium-columnar-storage-bench`在生产数据所在持久介质路径以100k/1m MVCC行验证publish/freeze/多层compaction/run reopen/point/k-way scan/checkpoint/pinned lease/reclaim/Base reopen/base+delta、v3 source/lazy I/O指标、物理放大和digest oracle，并可显式扫描row-group、16/32/64 KiB page、extent、raw/adaptive压缩、可压缩/确定性随机payload与1%/100%选择率。`/tmp`/tmpfs结果只能作算法对照，不能替代HDD/NVMe认证。所有基准逐轮校验结果、实际算子、候选或结构访问量，而不只计时。

## 合并门禁

ADR-0044 增加跨 source/group deferred point、逐 snapshot 随机历史独立 oracle、被更新版本覆盖的重复 commit、tombstone/内存 winner 零文件 payload、metadata/胜出 payload CRC 与短读拒绝、v2/v3 一致性、缓存 pin 和真实文件 freeze/checkpoint/reopen 测试。压缩 HTTP E2E 以 `COGNIVIUM_ROW_GROUP_CACHE_BYTES=1` 验证缓存零驻留/零插入以及 v3 reader 恢复。服务尚未直接使用文件 point 作为查询权威路径；不能把该 E2E 或存储组件 A/B 当作超内存 HTTP 服务验收。

手动文件点查 A/B：设置 `COGNIVIUM_POINT_BENCH_ROOT` 为持久盘目录、`COGNIVIUM_POINT_BENCH_REPORT` 为尚不存在的 JSON 路径，运行 `cargo test --locked --offline -p cognivium-storage-local --profile production point_bench::persistent_point_history_ab -- --ignored --nocapture`。使用生产 positioned source，20 个配置各含 30 组交替次序的 eager/planned 对照；每组 128 次 point，逐次与预先生成的完整行对拍。报告包括原始批次纳秒、P50/P95/P99、配对 bootstrap 区间、source/metadata/encoded/decoded bytes、结果及文件摘要和介质环境。这个 ignored 测试必须显式执行，普通 CI 的测试总数不能充当其性能证据。

`fmt`、`clippy -D warnings`、全部测试和 E2E 必须在 Linux x86-64 与原生 Linux ARM64 两个 Tier 1 job 通过；locked production 构建不得出现未提交生成物。WAL/模型格式变化必须增加兼容或明确拒绝测试。segment/run/Manifest golden digest 在两架构必须相同。性能结果必须同时记录样本量、构建模式、机器信息、正确性校验和延迟分位数。

CLI 的 E2E 断言必须先等待命令成功并完整捕获 stdout，再检查 JSON 契约。禁止把 Rust CLI 直接接到 `grep -q`：消费者命中后提前关闭 pipe 会使生产者收到 `EPIPE`，其是否在 flush 前退出受调度和架构影响，不能作为产品失败。服务 readiness 必须同时观察进程存活；超时或进程提前退出时输出服务日志后失败。该规则属于跨架构测试 harness 的确定性要求，不改变被测命令的退出码或响应断言。

依赖安全审计按 [ADR-0035](adr/0035-reproducible-dependency-audit-gate.md) 固定审计器版本并锁定其安装依赖，再扫描仓库 `Cargo.lock`。工具安装、advisory database 获取和扫描任一失败都阻断合并；不得用忽略列表把工具链漂移或未知扫描状态转换为绿灯。

## 尚需外部认证

30 天混合负载、断电级故障、磁盘满、文件系统差异、KMS/密钥轮换、漏洞扫描、渗透测试和跨版本滚动升级需要独立环境与时间窗口。通过这些门禁前版本标识保持 Production Preview。

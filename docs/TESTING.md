# 测试与发布门禁

## 自动化层级

- 单元：模型校验、Analyzer 中文 unigram/bigram 与 Latin/offset/限额、BM25 公式和精确扫描对拍、cosine/L2 数值边界、确定性分层向量图、ANN exact rerank/Recall gate/delta exact/图与向量表交叉证明、内存 exact posting 覆盖写/Delete/tenant/非单调 batch、精确十进制 `OrderedNumber` 的负数/小数/指数/大整数/传递性、Unicode lexical prefix 上界 oracle、标量 string/number posting 类型隔离和 batch 原子性、prefix seek 的租户/字段/类型隔离/更新删除/稳定 limit、共享候选收集器的去重/budget/deadline/单次扣减、带权有序树的 BTree oracle/排列/旋转/序列化/完整 u64 weight/溢出/失败不变、增广区间 AVL 的旋转/替换/删除/极值/无限 end/visitor 中止/结构校验和随机 brute-force oracle、temporal posting 的 tenant/稳定 limit/budget/deadline/整批失败不变、统计 delta overflow/underflow 原子性、typed string/number range/prefix 的 Unicode 边界/规范化别名/旧状态回退/字段级惰性补建、typed valid-time 半开边界/极值/替换删除/兼容回退；CSR/CSC foundation 覆盖 source-only/self-loop/多重边/损坏 parts/随机有序 oracle，graph provider 覆盖双向 base+delta、tenant/type/半开有效时间、稳定多跳、candidate/I/O/deadline、原子 admission 和 overlay limit；WAL codec/CRC。
- 状态机：幂等、提交序列、review/reject/verified、资源版本/tombstone、Memory TTL、CDC cursor、Ontology/ProjectionSet generation 与 CAS、索引 retired/reclaimed 终态、租户隔离。
- 恢复：正常重放、尾部半帧、CRC 损坏、重启后索引一致性；Columnar Base v2 覆盖 dictionary/ordinal、delta-varint、RLE、bitmap、offset、header/block/footer CRC、强摘要、选择性 point/full decode 差分、有序目录 seek 边界、数据库级 content-key cache、重复 reader 注册、pinned eviction bypass、8-thread duplicate decode 发布、双维度 hard budget、incremental encoder canonical identity、非零sink region、memory/file sink逐字节恒等、`ByteSource` EOF/overflow/短读、单次group deep decode、超大group预分配拒绝、并发positioned read、同句柄完整性、path replacement pin/truncate、staged abandon/race清理、hard-link瞬时entry与bytes admission和随机MVCC oracle；Delta Run/Manifest v4 覆盖独立 envelope、outer/inner共享source strong-count、连续 commit coverage、有序互斥 Base range、跨 source 重复 key、自动 freeze、L0→L1→L2、流式 k-way compaction/multi-Base checkpoint、early-stop、hard backpressure、pinned Base/run snapshot、backup maintenance lease、Manifest view 差集、启动 orphan、grace/file/byte bounded quarantine/purge、未知文件/base 或 entry symlink/非 UTF-8/总 entry fail-closed、空间反压失败不切换及 lease 释放后恢复、任意 target residual、Manifest/segment/run 损坏以及 v1 JSON/扁平 v2/v3→v4 迁移；索引制品覆盖 file/directory sync、rename 故障注入、半成品不可见、manifest/file 篡改、符号链接、quarantine 和受限 purge；BM25/ANN/Claim 图覆盖确定性二进制 artifact 往返、provider 结构复核、查询等价、reader lease、orphan 协调与回收后备份恢复。
- 集成：真实临时目录中的 ingest、查询、verify、backup/restore。
- E2E：启动服务进程，用 HTTP 完成鉴权、Context 证明、canonical semantic transaction、ShapeSet 写门禁、Ontology inference、Projection shadow build/activate/materialization、参数化双时态查询/Explain、provider-neutral exact/单侧与 bounded string/numeric range/prefix/temporal index access、多谓词 candidate intersection、双向关系端点 seek 与 restart 等价性、知识、Resource/Artifact/Chunk、Memory、Provenance、ExecutionReceipt、CDC cursor、BM25/ANN/Claim 图 shadow build/activate、Claim 图 delta、GraphRAG CSR/CSC trace 与重启等价、delta 超限精确降级与 maintenance 自愈、retired generation reclaim、checkpoint、artifact-aware backup 和重启恢复。
- 跨架构：每个 native x86-64/ARM64 quality job 从完整 E2E 导出已校验 backup，下游 `test-portable-backup.sh` 只用对端架构本机 production binary 执行离线 verify、只读 HTTP authority/semantic/index 查询及退出后二次 verify；两个方向都是 push/PR 阻断门禁。
- 非功能：固定数据集的写入和查询吞吐、P50/P95/P99、恢复时间与数据库尺寸；`cognivium-query-access-bench` 对拍 exact/prefix/单侧与 bounded string/numeric range/temporal/intersection 与 authority，`cognivium-relationship-access-bench` 在 10k+10k 数据上逐轮对拍双向 endpoint seek 与 historical authority oracle；`cognivium-valid-time-statistics-bench` 以 100k 区间/200k distinct endpoint 分离测量规划累计统计、100 次真实 temporal 执行和重启恢复；`cognivium-graph-access-bench` 以 100k Claim 对拍持久 CSR/CSC 2-hop 与每次重建全量 adjacency 的 oracle；`cognivium-columnar-storage-bench` 在与生产数据相同的持久介质路径以 100k/1m MVCC 行验证 publish/freeze/多层 compaction/run reopen/point/k-way scan/checkpoint/pinned lease/reclaim/Base reopen/base+delta、source backend/read calls/read bytes/read errors、物理放大和 digest oracle，并允许显式扫描row-group粒度。`/tmp`/tmpfs 结果只能作算法对照，不能替代 HDD/NVMe 认证。所有基准逐轮校验结果、实际算子、候选或结构访问量，而不只计时。

## 合并门禁

`fmt`、`clippy -D warnings`、全部测试和 E2E 必须在 Linux x86-64 与原生 Linux ARM64 两个 Tier 1 job 通过；locked production 构建不得出现未提交生成物。WAL/模型格式变化必须增加兼容或明确拒绝测试。segment/run/Manifest golden digest 在两架构必须相同。性能结果必须同时记录样本量、构建模式、机器信息、正确性校验和延迟分位数。

CLI 的 E2E 断言必须先等待命令成功并完整捕获 stdout，再检查 JSON 契约。禁止把 Rust CLI 直接接到 `grep -q`：消费者命中后提前关闭 pipe 会使生产者收到 `EPIPE`，其是否在 flush 前退出受调度和架构影响，不能作为产品失败。服务 readiness 必须同时观察进程存活；超时或进程提前退出时输出服务日志后失败。该规则属于跨架构测试 harness 的确定性要求，不改变被测命令的退出码或响应断言。

依赖安全审计按 [ADR-0035](adr/0035-reproducible-dependency-audit-gate.md) 固定审计器版本并锁定其安装依赖，再扫描仓库 `Cargo.lock`。工具安装、advisory database 获取和扫描任一失败都阻断合并；不得用忽略列表把工具链漂移或未知扫描状态转换为绿灯。

## 尚需外部认证

30 天混合负载、断电级故障、磁盘满、文件系统差异、KMS/密钥轮换、漏洞扫描、渗透测试和跨版本滚动升级需要独立环境与时间窗口。通过这些门禁前版本标识保持 Production Preview。

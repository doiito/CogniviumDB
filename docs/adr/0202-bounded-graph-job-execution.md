# ADR-0202：有界磁盘图作业执行与确定性结果编排

- 状态：Accepted（实现进行中）
- 日期：2026-09-16
- 关联：ADR-0194、0196～0201

## 问题

最终 v2 producer 必须在已发布前的 `vertices.bin` 与 `topology.bin` 上执行全部配置作业，同时满足：不构造全图内存副本、
不把全部 tenant 目录常驻内存、结果顺序与线程及平台无关、每次图读取和算法临时内存都有冻结上界，并且社区算法使用的
weighted scratch 不得重入正在写 staging run 的 workspace。

如果 producer 直接在一个大函数中分派算法、解析命名顶点、写 run 和累计 metadata，任何新增算法都会同时改变 I/O、资源合同和
最终格式逻辑，也无法分别验证。仅把 `u64::MAX` 传给算法不是预算；按结果行数估计 PageRank、BFS 或 community 的重复读也不是
有效的 HDD 上界。

## 决策

新增独立 job execution 模块，并保持下列边界：

1. `TenantCatalog` 只保留 PPR/Similarity 明确引用的 tenant。全局作业按 vertex root 的 canonical tenant 顺序逐 span 回调；任意时刻
   只持有当前 span。
2. job 先按 length-first UTF-8 ID 排序。每个 `(job, tenant)` 独立产生一个有序 staging run，立即送入 score 或 membership 在线
   compactor；最终顺序固定为 `(job, tenant, result-kind, ordinal)`，与 source 分块、fan-in 和架构无关。
3. PPR 与 Similarity 在执行前只扫描目标 tenant 的 vertex ordinal 范围，把配置中的名字解析为全局 ordinal；缺失、重复或跨 tenant
   身份在产生结果前失败关闭。
4. PageRank、WCC、degree、BFS centrality 与 similarity 通过 `ResultStreamProducer` 直接写入受校验的 run sink。Louvain/Leiden 先在
   workspace 外层完成 hierarchy 并回收 weighted level，再把单 tenant 的 membership stream 写入 run；禁止 emitter 回调重入
   workspace。
5. 算法收据统一折叠为 job accumulator：输出行、迭代、近似标志、图 I/O units、解码字节/边、scratch peak、community levels、
   初始 run 与归并轮数。所有加法使用 checked arithmetic；metadata 的 job 行数之和必须等于两个最终结果文件的记录数。
6. 空图仍产生四个带显式空 root 的数据文件和两个 control 文件；全局作业产生零 run、零行的成功收据。带 scoped tenant 的作业在
   空图或 tenant 不存在时失败，不能静默发布语义不同的空结果。

## 算法预算

预算由已重开验证的 topology root、tenant span、算法配置和文件 page bound 推导，在算法输出前完成：

- 单次最坏扫描的 I/O units 不超过 topology data route 数；解码字节不超过 route 数乘 page payload；匹配/解码边不超过 topology
  root 的方向边数。
- PageRank 的扫描倍率为 `max_iterations + 1`；degree 至多 2；WCC 为 1；community 由 level、local pass、refinement 与聚合读取的
  明确上界组成。
- BFS centrality 按 source 数和 tenant 顶点数推导最坏 frontier 轮数；Similarity 按 batch 数、端点数及 Adamic-Adar 的二次邻接读取
  推导。任一乘法溢出、公共 plan 内存不足或超过策略即在结果 run 写入前失败。
- heap scratch 以算法实现的真实向量/邻接所有权公式为准，并计入 provider `IndexMemoryEstimate.peak_bytes`。workspace scratch 与 heap
  scratch 分开计量，不能互相抵扣；两者的生命周期峰值均进入计划。

预算可以保守而不能偏小。后续算法实现必须提供自己的预算模型并返回统一收据，不能在 runner 中加入无法验证的特殊旁路。

## HDD、CRC、压缩与平台

runner 只依赖 `GraphAccess`、版本化 page codec registry 和连续 extent reader。CRC-32/ISO-HDLC 继续使用经过 self-test 的 runtime
dispatch：x86-64 可选择 PCLMUL，little-endian ARM64 可选择 CRC 指令，无能力时使用 portable slicing-by-8；三者的持久字节和错误
语义完全一致。Raw/LZ4/Zstandard 由 file spec 和 registry 选择，压缩失败或膨胀按既有确定性 Raw 回退。

作业按 tenant 顺序读取、结果按大块顺序写及固定 fan-in 合并，优先减少机械盘寻道。`io_uring`、Direct I/O、额外手写 SIMD 或默认
codec 只能在相同正确性、内存和故障合同下，通过目标 x86-64 与 ARM64、真实物理 HDD cold/warm、超 page-cache 数据和前台干扰
A/B 后启用；`/tmp`、tmpfs、warm 虚拟盘和仅 CPU microbenchmark 不得关闭该门禁。

## 验证门禁

- 每种算法与内存 oracle 逐行/逐 bit 对拍；多 tenant、空 tenant、单点、孤立点、重边、自环、偏斜图及命名顶点错误。
- exact-minus-one 的 page、decoded byte、edge、heap scratch、result rows、run entries 和 merge pass 失败测试。
- fan-in 边界、运行中损坏/短写、non-convergence、算法中途失败、workspace 清理和 generation 未发布证明。
- x86-64/ARM64 producer-consumer golden、CRC/codec backend differential、原生构建测试。
- 持久非 tmpfs 功能 E2E；物理 HDD cold/warm、P50/P95/P99、backend reads/bytes、写放大、CPU、RSS、并发查询+构建与长稳报告。


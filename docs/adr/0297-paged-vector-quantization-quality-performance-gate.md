# ADR 0297：分页向量量化候选的质量与持久介质性能门禁

- 状态：Accepted；基准与合成回归门禁已设计，领域金标和物理 HDD 认证仍需独立证据
- 日期：2026-09-27
- 关联：ADR-0129、ADR-0294、ADR-0295、ADR-0296

## 问题

分页向量 1.2 已能用共享模型的 4-bit/7-bit 量化码顺序扫描候选，再读取 FP32 authority
做精确重排。单元测试可以证明格式、预算、损坏拒绝和最终分数语义，却不能回答三个生产
决策问题：候选召回是否足够、减少了多少 FP32 读取、额外四个文件和查询 CPU 是否值得。
仅测试内存内核，或只报告理论 bit 数，都会掩盖目录、路由、页头、校验与精排的真实成本。

## 决策

新增独立、默认忽略的持久介质基准，使用同一确定性语料和查询集构建三个相互隔离的
generation：精确 FP32、Segmented RaBitQ 4-bit 和 7-bit。三臂必须使用相同 metric、分页、
压缩、top-k 和资源预算；量化臂只允许改变 provider 和候选 oversampling。

基准默认使用 16 KiB authority 页和 8 倍 oversampling：精确臂仍由顺序 reader 合并为至少
256 KiB extent，而分散候选不再因单个命中读取 256 KiB。两项都可由环境参数覆盖，以便形成
页大小和 oversampling 曲线；每份报告必须保存实际值。256 KiB 首轮校准读取了与全扫相同的
FP32 字节，属于明确拒绝的配置，不得作为量化默认收益证据。

候选页可能在资源 ID 顺序中离散。量化配置因此增加 `rerank_max_gap_bytes`：extent planner
可把间隔不超过该值、且从首字节到末字节不超过既有 scan extent 上限的相邻候选页合并为一次
positioned read。被跨过的字节计入 I/O 预算和 source metrics，但只解析、校验目标 fence；目标
页仍逐页 CRC/shape 校验。I/O 最坏上界按每候选“页上限 + gap 上限”预付，query-memory 仍按
单个完整 extent 预付。该字段默认 0 且不序列化，保持既有配置摘要和严格连续合并行为；基准
默认显式使用 32 KiB，并保存 extent 减少和额外字节，设备可据寻道成本选择 0 或更高值。

基准分成两个阶段：

1. 质量阶段先运行全部查询，以精确臂的稳定 top-k 为 oracle，逐查询记录 Recall@K 和
   NDCG@K。每个量化结果还要从确定性原始向量重新计算分数并逐 bit 对拍，证明公开分数来自
   FP32 authority，而不是量化估计。
2. 性能阶段轮转三臂和查询次序，保存 P50/P95/P99、线程 CPU/run-delay、range source
   calls/bytes、量化码 records/pages/extents/bytes、FP32 rerank pages/extents/bytes、进程 I/O、
   制品总量与分文件字节、runtime/query-memory peak。每臂结果摘要在重复样本间必须稳定。

量化候选质量采用确定性合成难例作为持续回归门禁，但不能替代领域金标。合成门禁要求：

- 4-bit mean Recall@K 不低于 0.90，7-bit 不低于 0.95；
- 7-bit mean Recall@K 不得低于 4-bit；
- 两者 mean NDCG@K 不低于各自 Recall 阈值；
- 所有最终分数通过 FP32 重算，读取/校验/预算错误为零，查询内存归零；
- 每个量化查询确实扫描量化码并执行有界 FP32 重排。

这些阈值只阻止实现退化，不授权默认启用。真实业务必须提交领域金标的 Recall/NDCG 与
oversampling 曲线，并由产品 SLO 选择阈值。

## 介质与认证边界

基准目录必须 canonicalize 到非 tmpfs、非 `/tmp`/`/dev/shm` 的持久文件系统。普通运行标记为
`persistent-smoke`。只有同时满足以下条件才可标记 `physical-hdd-candidate`：递归 leaf 均为
非虚拟旋转设备、独占宿主、明确 cold 或 warm cache 协议、至少 30 样本、至少 100,000 条
64 维向量、源码干净、计时区间 leaf sectors read 非零，并通过质量与性能阈值。申请认证但
任一条件失败时必须输出完整拒绝原因并令测试失败。

物理性能门禁要求 4-bit 和 7-bit 的 FP32 authority source bytes/query 均比精确臂至少减少
70%，总 source bytes/query 至少减少 40%，P95/P99 不得分别回退超过 10%/15%。阈值按 cold、
warm 分报告，不允许混合样本；suite 级块计数包含构建/打开，非独占宿主不能据此归因。

## 可扩展性与复用

基准只依赖 `SegmentedVectorQuantizerRegistry`、provider ID 和公共分页配置，不读取算法私有
bitplane。未来 PQ、OPQ 或新布局可作为第四臂接入同一质量/性能结构。指标差分必须覆盖
分页 provider 的全部量化字段；新增字段未进入报告应由代码审查和测试发现。

数据生成、oracle、统计和报告保持在独立集成测试文件内，不扩大生产模块。输出采用版本化
JSON schema、绑定实现 revision 和环境探测；报告目标必须显式给出，禁止把临时路径结果提交
为生产证据。

## 不采用的方案

- 只比较量化内核吞吐：无法包含持久 I/O、页校验和精排成本。
- 用量化结果自己作 oracle：无法发现召回退化和候选排序错误。
- 仅比较 `bits × dimensions`：遗漏模型、目录、路由、页头和对齐成本。
- 清空全机 page cache 后混跑：影响共享宿主，且不能形成可审计的单臂 cache 状态。
- 用持久虚拟盘 smoke 宣称 HDD 加速：块层 cache 和共享噪声无法证明物理介质收益。

## 结果

该门禁把“算法可运行”提升为可复核的质量、空间、I/O 与尾延迟证据，同时保留算法 SPI
边界。合成证据可以在本地持续运行；领域质量、原生 ARM64 和独占物理 HDD 仍是默认启用前
不可跳过的独立门禁。

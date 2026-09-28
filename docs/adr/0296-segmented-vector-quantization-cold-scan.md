# ADR 0296：共享模型的分段向量量化与 HDD 冷层候选扫描

> 历史集成说明：本ADR定义的分段量化SPI仍有效，但其中format 1.2磁盘集成已由ADR-0320/0328退役并从
> 生产代码删除。当前分页向量仅通过format 1.3六文件分区布局使用该SPI。

- 状态：Accepted；SPI、Extended RaBitQ 适配和分页冷层 1.2 已实现，生产默认激活仍受质量与物理介质门禁约束
- 日期：2026-09-27
- 关联：ADR-0278、ADR-0294、ADR-0295、分页向量 1.1、HDD 存储最终设计

## 问题

现有 `VectorQuantizer` 面向一个完整且可整体打开的 artifact，适合内存 ANN
图，但不适合 HDD 冷层。若分页索引为每页独立训练中心和旋转，查询必须对每页重复
预处理，页间估计也不再位于同一量化空间；若把完整量化集合常驻内存，又违反冷层
按页、按预算读取的目标。

HDD 上的正确优化目标不是模拟随机访问延迟，而是减少原始 FP32 全扫描 I/O：对租户
范围内紧凑的量化码执行顺序读和批量估计，产生受预算约束的候选，再复用 1.1 已有
page route 对候选位置排序、合并连续 extent，并从 FP32 authority 做精确重排。近似码不能
成为最终距离或持久数据权威。

## 决策

### Provider-neutral 分段量化 SPI

新增与 `VectorQuantizer` 并列的 `SegmentedVectorQuantizer`，不让分页存储依赖具体算法。
SPI 分为四个生命周期：

1. `ReplayableVectorSource`：报告确定 shape，并允许训练器从头访问多次；调用方可以重开
   已排序的外部 run，不要求把训练集装入内存。
2. `train_model`：在显式内存预算下训练一次共享模型，产出 portable model artifact。
3. `encode_page`：使用已打开模型编码一个有界页，产出独立校验、可 range-read 的 page
   artifact；页不得改变中心、旋转或码本。
4. `prepare_query` / `open_page` / `estimate`：查询仅对共享模型预处理一次，随后可扫描任意
   绑定到该模型的页。

模型、prepared query 和页都携带 provider ID、格式、dimension、metric 与 model digest。
任何错配都必须在读码前失败关闭。registry 使用非替换注册，避免运行中同 ID 实现漂移。
能力显式声明支持的 metric、位宽、portable artifact 与误差证据；未证明的误差只能用于
排序，不得用于安全剪枝。

### Artifact 与完整性

共享模型和每个码页是不同 artifact。模型 digest 覆盖算法身份、规范和完整模型字节；页头
绑定该 digest，并覆盖 vector count、dimension、ordinal 范围和编码布局。各 section 使用
快速 CRC 做局部损坏定位，同时用密码学 digest 做发布、重开和 scrub 身份校验。读取器先
验证长度与整数溢出，再分配；所有解码、查询 scratch、页 resident 和训练峰值都必须由
`IndexMemoryEstimate` 与 `ResourceBudget` 提前收费。

模型与码页格式是 little-endian、无宿主 padding，x86-64 与 ARM64 必须生成相同 golden。
硬件查询内核只能改变执行路径，不能改变 artifact identity、估计 bit pattern 或排序 tie-break。

### 分页向量 1.2 集成

分页向量 1.2 增加可选 candidate quantization 配置和四类可选文件：model、code directory、
code route、code data。未配置时继续构建和执行 1.1 精确路径；1.0/1.1 仍可读，旧配置 JSON
和 config digest 不因默认字段改变。

构建先生成排序后的最终 run，再由可重放 source 训练一次模型，并按目标码页大小顺序编码。
code directory 保持 tenant、resource ID、ordinal 与页位置的确定映射；code data 按租户和
ordinal 聚簇。禁止为训练或编码把完整向量集重新装入内存。

查询执行顺序固定为：

1. 先应用租户、安全、模型和可下推过滤；
2. 小候选集合直接走现有 exact SIMD/routed rerank；
3. 超过阈值时对目标租户的码 extent 顺序批读，查询只预处理一次；
4. 维护固定容量、稳定 `(distance, resource_id)` tie-break 的候选堆，oversampling 和最大候选
   数受请求/配置预算约束；
5. 使用现有 page route 排序候选、去重 FP32 页并合并 extent，做 exact FP32 rerank；
6. delta overlay 继续以 exact 距离参与合并，删除和 snapshot 语义不降级。

近似模式必须由配置显式启用，并在响应诊断中可观测；不得把近似结果伪装为 exact。查询
deadline、I/O bytes、页数、候选数和 scratch 任一预算耗尽都返回稳定错误，不静默缩小搜索。

### 算法扩展

首个实现使用 Extended RaBitQ 4/7-bit，但分页索引只解析 SPI 与 artifact manifest，不解析
其位平面。后续 PQ、OPQ、标量量化或新的批量码布局以不同 provider/format 注册；若采用
跨向量转置的 FastScan 布局，必须是新 page format，不覆盖逐向量页的兼容语义。

共享模型把中心、确定性正交变换与量化参数保存一次。页仅保存 scale/offset、bitplanes 和
必要的误差项。查询在模型层完成中心化与旋转一次，页估计调用 ADR-0295 的冻结内核；这
避免逐页变换，也允许在不读取 FP32 的情况下产生高质量候选。

## 不采用的方案

- 每页独立模型：页间估计不可比，重复查询变换，模型开销随页数增长。
- 把所有量化码常驻内存：无法证明 HDD 冷层 resident 上界，也绕过 I/O 预算。
- 用量化距离直接返回最终 top-k：误差会泄漏为用户可见距离并破坏 exact rerank 合同。
- 在普通 HDD 上照搬随机图遍历：随机寻道放大，不能从其他介质的论文结果推导本系统延迟。
- 以 Merkle tree 替代页 CRC：Merkle tree 适合增量身份/远程证明，不能替代读取页时的廉价
  局部损坏检测；发布 manifest 的 digest 与分段校验已经避免重复全量 hash 扫描。

## 激活和质量门禁

- 单元/属性/fuzz：畸形长度、溢出、截断、CRC/digest、NaN/Inf、错模型、错 provider、错
  metric、空页、最大 dimension、预算不足全部失败关闭。
- 精度：按领域金标集报告 Recall@k、NDCG/距离误差以及候选 oversampling 曲线；默认激活
  阈值必须写入需求并由 CI fixture 阻止退化。最终命中和距离逐项来自 FP32 rerank。
- 性能：在持久硬盘路径报告 cold/warm cache、P50/P95/P99、读放大、顺序吞吐、CPU、峰值
  RSS；内存 profile 只能证明计算内核，不能标注为 HDD 性能。
- 架构：x86-64 与 ARM64 均通过 artifact golden、打开/扫描/重排、故障注入和原生性能门禁；
  cross compile 不能替代 ARM64 真机门禁。
- 兼容：1.0/1.1 fixture 与旧 config digest 不变；1.2 未启用量化时结果和 I/O 路径与 1.1
  等价。
- 生产发布：只有精度、资源、断电恢复、scrub、E2E 和持久硬盘 A/B 同时通过，Engine 才能
  提供默认启用选项。此前 SPI 和 provider 可合入，但冷层配置保持关闭。

## 结果

该边界使量化算法、码页物理布局、分页 FP32 authority 与查询规划可以独立演进。它减少冷层
原始向量 I/O，同时保留 exact 最终语义、稳定资源上界和跨架构 artifact 兼容；代价是增加
model/page 两级格式、训练重放和质量门禁，属于生产冷层必须承担的复杂度。

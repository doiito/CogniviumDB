# ADR 0288：可验证双曲向量空间与精确距离

- 状态：Complete（功能范围）；非功能认证保持开放
- 日期：2026-09-25
- 关联：方案 16.2、16.4，ADR-0278，向量索引 SPI

## 结论与适用边界

Poincaré Ball 与 Lorentz Hyperboloid 对树、分类体系、本体层级和具有指数增长邻域的知识图具有明确价值：
它们能在较低维度表达层级深度和祖先/后代分叉，作为 GraphRAG 的结构向量通道可减少普通欧氏空间对层级关系的失真。
两种模型描述同一负常曲率空间；Poincaré 坐标直观、适合交换与展示，Lorentz 坐标通常在深层和靠近球边界时具有更好的数值条件。

该能力不作为默认 dense metric。普通文本 embedding 若未用相同模型、坐标约定和曲率训练，不能被重新解释成双曲向量。
代价包括：每次距离含 `asinh`/`acosh` 等超越函数，吞吐低于 L2/dot；Poincaré 靠近边界会放大舍入误差；
Lorentz 多一个时间坐标并要求双曲面约束；曲率、模型和坐标类型不匹配会产生无意义排名。因此它适合作为显式 opt-in 的
层级/本体检索能力，并与 BM25、普通 dense、learned-sparse 和图邻近通道融合，而不是取代这些通道。

## 设计

新增独立 `vector-metric` 模块作为向量几何信任边界，索引实现不复制公式。核心配置由 metric 与有限正曲率绝对值
`curvature` 组成；Cosine/L2 要求 canonical curvature `1.0`，双曲 metric 将它解释为常曲率 `-curvature`。
模块提供：

- Poincaré Ball 与 future-sheet Lorentz 坐标的严格验证；
- 使用 `f64` 累积、稳定 `asinh` 形式的精确测地距离；Lorentz 使用等价的 Minkowski 差分弦长，避免深层相近点在直接内积中的灾难性消减，并只在最终索引 score 边界转回 `f32`；
- Poincaré/Lorentz 双向转换，用于同模型差分验证，不在写入时隐式投影或修复用户数据；
- 可注册的 `VectorMetricKernel` SPI 与内建 portable exact kernel，后续 SIMD/GPU kernel 必须与它差分；
- 相同向量得分最高、所有距离非负、有限且确定性 tie-break 的统一 score 语义。

现有 `VectorMetric` 兼容追加 `poincare` 与 `lorentz`。ANN 配置、图构建规范和分页向量配置显式持久化曲率；旧配置通过
serde default 保持 canonical `1.0`。图 artifact 使用新版本写入 metric 与曲率，读取旧版本时只允许 Cosine/L2 且映射到
canonical curvature。分页 artifact 继续由 canonical config digest 和 descriptor digest 绑定曲率，metric tag 兼容追加且未知值
失败关闭。

`builtin.vector.graph` 使用真实双曲距离构图、遍历和最终 FP32 authority table 精排，因此交付的是双曲 HNSW-like 候选图，
不是切空间等价声明。`builtin.vector.paged` 提供持久页上的精确全扫描和候选重排 oracle。RaBitQ、binary/PQ 或未来
DiskANN 后端只有在 capability 明确声明双曲 metric 后才能启用，不用欧氏量化分数冒充双曲距离。ADR-0323进一步为
format 1.3增加无粗筛的single-partition和exact-FP32 segmented provider，作为不损失召回的六文件正确性基线；它不改变
RaBitQ的拒绝边界。

## 数值与安全门禁

- 拒绝空向量、维度不等、NaN/Inf、非正或非有限曲率；
- Poincaré 要求 `c * ||x||² < 1 - epsilon`，边界输入不自动裁剪；
- Lorentz 使用 `(-,+,...,+)`，要求 `x0 > 0` 且 Minkowski norm 在适合 FP32 持久坐标的相对/绝对容差内等于 `-1/c`；
- `acosh` 参数只允许对可解释的浮点舍入误差钳到 `1`，明显违反几何约束仍报错；
- artifact 打开、delta apply、query、build、verify 和 exact rerank 必须复用同一验证与距离实现；
- 所有新文件受 3,000 行门禁，safe Rust，Rust 1.98.1；x86-64 与原生 ARM64 执行相同正确性门禁。

## 性能决策

精确 portable kernel 是 correctness oracle 和默认后端。点积、范数与差平方可以批量/SIMD 化，但超越函数、归约顺序和
边界误差会影响邻居次序；在双原生架构差分、Recall/NDCG 与吞吐消融完成前不启用额外 SIMD。分页扫描直接从页字节流
累积，不为每个候选分配向量。HDD 性能实验必须位于仓库或显式持久盘路径，不能在 `/tmp`/tmpfs，并分别报告 cold/warm、
介质和 physical-read 证据。

## 验收

1. 公式基准、对称性、同一性、模型转换等距、曲率缩放及全部非法边界单元/属性测试通过；
2. 图 ANN 对 Poincaré/Lorentz 完成 build/open/search/verify、旧 artifact 兼容和 recall 激活门禁；
3. 分页 provider 对两种空间完成 build/open/delta/restart 精确 top-k 与损坏/错配失败关闭；
4. 不支持的量化算法对双曲 metric 在构建前稳定拒绝；
5. workspace test、strict Clippy、架构和正式文档门禁通过；双原生及物理 HDD 未取得真实证据前保持组合需求 `Partial`。

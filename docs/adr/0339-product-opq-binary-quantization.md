# ADR 0339：PQ、Block-OPQ 与 Binary 候选量化

- 状态：Accepted；软件切片已实现，生产认证Partial
- 日期：2026-09-30
- 关联：ADR-0278、ADR-0290、ADR-0296、ADR-0309、ADR-0328

## 背景

现有量化注册表已经交付FP16、BF16、SQ8、RaBitQ 1/4/7-bit和format 1.3固定宽候选码端口，但原始量化矩阵中的
PQ、OPQ+PQ与传统Binary仍未实现。它们解决的目标不同：PQ面向大规模低字节候选扫描，OPQ通过可逆正交变换降低
子空间量化误差，Binary只适用于经独立质量证明的模型或数据分布。三者都不能替代FP32 authority，也不能仅凭理论
bit数成为默认算法。

把这些算法写入分页索引会破坏量化SPI；把任意算法参数加入公共`VectorQuantizationSpec`又会改变已经冻结的provider
artifact身份。首批实现因此以独立provider身份冻结参数，并复用`SegmentedVectorQuantizer`、
`FixedWidthVectorCodeModel`和不可替换registry。分页存储只持有不透明固定宽码与模型摘要。

## 决策

### Provider与参数身份

新增独立crate和三个显式opt-in provider：

- `builtin.vector.segmented-pq8-d12`：每个12维子空间使用256项、8-bit codebook；维度向上补齐到12的倍数；
- `builtin.vector.segmented-opq8-d12-b48`：每48维块使用一个正交变换，再按12维子空间执行同一PQ8编码；维度向上
  补齐到48的倍数；
- `builtin.vector.segmented-binary`：共享中心、由seed生成的确定性正交变换、每向量有限非负scale和逐维符号码。

provider ID、format version和implementation字符串是参数身份的一部分。子空间宽度、码本大小、训练样本上限、
Lloyd迭代数、OPQ迭代数与块宽都写入模型header并在打开时精确校验。改变任一参数必须使用新provider或新format，
不得在原身份下静默漂移。默认format 1.3配置继续选择已经验证的RaBitQ4；新provider只有显式配置并通过质量门禁
后才能使用。

### 输入、训练样本与空集合

三者只支持L2、L2Squared、Cosine和InnerProduct；Poincaré/Lorentz在provider准入时拒绝。所有输入必须维度一致且
有限，Cosine在训练、编码和查询时使用同一规范单位化并拒绝零向量。补齐维固定为零。

PQ/OPQ从规范可重放authority中按`build_seed + ordinal`计算64-bit优先级，保留固定上限的最小优先级样本；以
`(priority, ordinal)`稳定排序后训练。模型保存训练总数、采样数和所选`ordinal + canonical FP32 bits`的BLAKE3，
满足codebook generation与训练集身份审计。样本、码本、累加器、旋转矩阵和最终artifact全部进入
`train_memory`上界。来源序号不连续、实际数量漂移或内存算术溢出均失败关闭。

空authority产生唯一规范模型：PQ码本和OPQ码本为零，OPQ变换为单位阵，Binary中心为零；它只用于空代际重开，
Cosine空模型本身合法，但仍拒绝后续零查询或零向量编码。

### PQ与ADC

PQ使用确定性Lloyd训练。每个子空间的初始中心从稳定样本序列等距选择；样本少于256时允许重复初始化；空簇由同一
等距规则修复。距离与累加顺序固定，中心以f64累加并在每轮末尾检查后落为有限f32。相同spec、seed和authority必须
逐字节产生相同模型。

编码为每子空间一个u8 centroid ordinal。查询准备阶段一次生成`subspace_count × 256`的ADC表：

- L2Squared累加平方距离，L2在最终累加后开方；
- InnerProduct累加负点积；
- Cosine对规范单位向量累加点积并返回`1 - dot`，数值舍入仅允许规范夹断到非负范围。

逐码估计只进行有界表查找和固定顺序累加，不分配内存。近似值没有可证明误差下界，不能用于安全剪枝或作为公开
score；format 1.3查询仍用FP32 authority精排。

### Block-OPQ

全维OPQ矩阵的常驻与训练成本为O(D²)，不适合允许高维embedding的通用默认路径。本实现冻结48维块对角OPQ：每块
混合四个12维PQ子空间，将矩阵成本限制为O(48D)，同时保留跨子空间重新分配量化误差的能力。

训练从单位阵开始，交替执行PQ训练/重构和分块正交Procrustes更新。Procrustes使用固定sweep的对称Jacobi特征分解
与极分解，不依赖平台BLAS；特征值下限、退化块回退、正交误差和全部有限值均验证。模型保存完整规范little-endian
矩阵及其版本。编码和query只做同方向正交变换；L2/L2Squared与内积语义因此保持不变。任何变换不满足冻结的正交
误差门槛都拒绝发布模型。

### Binary

Binary先以f64固定顺序训练共享中心，再对中心化向量执行seed绑定的符号翻转与归一化Hadamard变换。每条码保存
`scale = mean(abs(rotated residual))`及符号bit；尾部padding bit必须为零。query准备保存同空间的中心化旋转向量、
query范数项和原query到中心的点积项。估计使用符号点积和scale重构近似向量，并按metric生成候选距离。

这一路径是传统Binary基线，不等同于带误差补偿的RaBitQ，也不宣称32倍完整artifact或端到端收益。它必须使用独立
领域质量门禁，不能成为任意dense模型的自动替代。

### Artifact、页面与完整性

模型和独立码页均使用固定小端header、全零保留区、精确长度、header CRC、section CRC与完整BLAKE3。模型header
绑定provider kind、metric、dimension、padded dimension、seed、训练参数、训练/采样计数、sample digest、各section
offset/length及固定码宽。模型digest覆盖完整artifact并绑定format 1.3数据文件；码页再绑定模型digest、record count
和record width。

解析顺序固定为shape/checked arithmetic、精确长度、header、CRC/digest、spec/算法身份、数值、正交矩阵与码值。
在所有长度与资源上限验证前不得按artifact字段分配。unknown version、尾随字节、非零reserved、非有限数、错误模型、
非法centroid ordinal或Binary尾bit全部失败关闭。

### 模块边界

- `config`：冻结provider参数和checked shape；
- `sampling`：有界稳定priority sample及sample digest；
- `kmeans`：portable PQ训练、编码与ADC oracle；
- `opq`：块变换、Procrustes和正交验证；
- `binary`：中心/FHT/sign-scale编码与估计；
- `format`：唯一模型/page wire codec，不含训练策略；
- `model`与`page`：SPI生命周期、query绑定和资源计费；
- `tests`与独立performance target：golden、损坏、质量、资源及持久介质证据。

所有生产Rust文件尽量保持在3000行以内。portable safe Rust是语义oracle；后续ADC FastScan、AVX2/AVX-512或NEON
必须经profile和x86-64/ARM64逐结果对拍后，以新kernel或新转置码provider接入，不能改写现有逐向量wire。

## 实施顺序

1. 冻结本ADR、provider身份、format与精确资源公式；
2. 实现共享采样、PQ8训练/ADC、模型/page/fixed-width端口及完整负面测试；
3. 实现Block-OPQ训练、正交证明和相对PQ质量对照；
4. 实现Binary sign-scale路径及独立质量拒绝门禁；
5. 注册到Engine的分段量化registry，以显式format 1.3配置完成build/open/query/restart/scrub/backup E2E；
6. 如需热层ANN，再通过独立的segmented-to-whole adapter接入`VectorQuantizer`，不得复制算法wire；
7. 在真实领域集、原生x86-64/ARM64和目标HDD/NVMe上完成质量与性能认证，再决定默认策略或SIMD布局。

## 实现快照

步骤1～5已经由提交`c2f28f8a605302c0f47ed653cbead6281f7d550f`实现。独立crate、三个provider、训练与
wire、fixed-width端口、Engine registry和format 1.3 build/query/scrub/restart E2E均已落地；证据见
[PQ、Block-OPQ与Binary候选量化验证](../PRODUCT_QUANTIZATION_VERIFICATION.md)。步骤6仍为按需能力，步骤7的
领域集、物理介质和双原生证据是首次发布硬门禁，因此本ADR不能标记为生产认证Complete，也不改变默认RaBitQ4。

## 验收与硬门禁

- 确定性/golden：同spec和authority逐字节相同，x86-64与ARM64互产互读；
- oracle：PQ/OPQ ADC逐bit等于解码重构的portable计算，Binary等于显式sign-scale重构；
- 完整性：逐section/逐字段损坏、截断、尾随、极值、错spec/model/provider、NaN/Inf和预算少1失败关闭；
- 资源：实际训练/open/query/encode峰值不超过事前合同，空源和最大维度均不产生不受限分配；
- 质量：分别报告Recall@K、NDCG、Evidence Coverage、群体切片和oversampling曲线；OPQ必须相对同码宽PQ在冻结领域集
  不退化，否则不提供OPQ生产激活；Binary单独达标，不借用PQ/RaBitQ结果；
- 性能：报告完整model/codes/FP32 authority、build CPU/RSS、cold/warm P50/P95/P99、source bytes、extent、精排放大和
  query+rebuild干扰；理论payload比例不算通过；
- 集成：format 1.3六文件build、发布后FullArtifact scrub、重启、overlay、备份恢复和错误注入均使用公共Engine路径；
- 架构：原生x86-64与ARM64功能、golden、互换、sanitizer/fuzz和性能门禁全部通过。

## 不采用

- 不把PQ/OPQ/Binary分支写入分页存储或根据provider字符串解析私有码；
- 不引入无上限全维OPQ矩阵；
- 不以近似码替代FP32 authority或公开最终距离；
- 不把Binary称为RaBitQ，也不因1-bit理论宽度默认启用；
- 不在逐向量wire上偷偷使用需要转置块布局的FastScan；
- 不在缺少真实领域、物理介质和双原生证据时宣称生产性能认证完成。

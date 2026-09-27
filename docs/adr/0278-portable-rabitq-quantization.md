# ADR 0278：可移植 RaBitQ 量化与候选检索架构

- 状态：Accepted；按独立可验证切片实施
- 日期：2026-09-24
- 关联：VectorIndex SPI、热层 ANN、分页向量、SIMD、x86-64/ARM64、精确重排

## 背景与判断

RaBitQ 对 CogniviumDB 有较高优化价值，但不能把二值符号量化、普通 Hamming 检索或未经证明的压缩比称为 RaBitQ。1-bit 路径除每维符号位外，还需要质心/残差语义、确定性正交变换以及每向量距离估计和误差校正因子；Extended RaBitQ 还包含额外位平面、缩放和对应的估计器。候选距离与精确距离不是同一权威层。

“相对 FP32 压缩 32 倍”只描述忽略元数据时的理论位载荷。实际每向量还包含校正因子、对齐、标识和图拓扑；相对 SQ8 的理论位载荷约为 8 倍。因此不得预先宣称热层总内存节省 4 倍或冷层 I/O 收益，必须由真实 artifact、常驻内存和端到端查询报告证明。

现有 `VectorAlgorithm`/`VectorAlgorithmRegistry` 已能替换候选图算法，`index-ann` 又保存 FP32 authority 并执行精确重排。新增量化层应扩展而不是绕过这些边界。

## 决策

### 分离算法、量化器与执行内核

新增 provider-neutral `VectorQuantizer` SPI 和不可替换注册表，至少暴露：

- 稳定 `quantizer_id@format_version`、能力集、规范配置摘要；
- build/open 内存上界、原始/填充维度、metric、seed 和 artifact shape；
- 有界批量训练/编码、查询准备、候选距离下界或估计、逐记录验证；
- portable scalar 权威内核以及可选的运行时分派加速内核；
- artifact encode/open/full scrub，不依赖具体 HNSW、paged vector 或 Engine。

`VectorAlgorithm` 通过量化器 ID 使用该 SPI。首个 `builtin.vector.graph-rabitq1` 可以复用确定性分层图的拓扑策略，但量化编码、距离估计和格式必须位于独立 crate；不得在 `vector-graph` 中堆叠条件分支。后续 4-bit/7-bit、IVF 或磁盘图只注册新能力/格式，不修改调用者。

### 1-bit 数学与确定性

构建必须绑定：原始维度、64 位对齐后的填充维度、metric、质心策略、变换算法和 seed。零填充发生在变换前约定的位置，并纳入格式版本。变换必须可由固定 seed 重建或以强摘要绑定；跨 x86-64/ARM64 对相同 artifact 的解码、候选集合和稳定 tie-break 一致。

每个非零残差编码至少保存 packed sign code、`f_add`、`f_rescale`、`f_error`；零残差使用规范编码。所有输入、质心、因子和估计结果必须有限；维度、乘法、offset 与 allocation 使用 checked arithmetic。候选剪枝只有在误差界证明不会丢失目标时才能使用，否则误差只用于排序提示。

首个生产路径保持 FP32 authority table，并以量化图召回 `limit * rerank_factor` 后执行现有 scalar 精确重排。因此 RaBitQ 只改变候选阶段；直接输出 top-k 必须作为后续独立模式，以数据集 Recall、误差界和失败关闭门禁启用，不能偷换默认语义。

### artifact 与兼容

量化 artifact 使用小端版本化容器，header 绑定算法/量化器/metric/dimension/padded dimension/seed/point count/config digest，payload 按独立 section 保存变换元数据、质心、因子和位平面。每 section 有长度、CRC 和强摘要覆盖；open 先验证 shape/预算，再分配和解码，full scrub 遍历全部记录并重算容器摘要。

升级不原地改写 generation。未知 major、量化器缺失、CPU 能力不足、摘要错误、非有限因子或 recall 低于配置门槛均拒绝激活新 generation，旧 generation 保持可读。artifact 的 portable 格式不带平台私有向量布局。

### SIMD 与双架构

portable scalar 内核是语义 oracle。x86-64 依次允许 AVX2、AVX-512；ARM64 允许 NEON。只可通过编译目标隔离和运行时 feature detection 分派，不能让 build 主机能力写入 artifact。每个加速内核必须与 scalar 在随机、边界、NaN/Inf 拒绝、非 64 倍维度及跨架构 golden 上差分；bit-exact 不可行的浮点估计必须在冻结误差包络内产生相同候选/重排结果。

项目安全核心继续 `forbid(unsafe_code)`。手写 intrinsic 若确有收益，只能进入独立受审计 kernel adapter，逐块说明安全前置条件；在双架构数据证明前保持未启用。编译器自动向量化的 safe Rust portable kernel 优先。

### Extended RaBitQ 与冷层

4-bit/7-bit 是新格式和能力，不是把 1-bit code 简单重复。实现必须具有独立论文/参考 oracle、位平面 golden、量化误差与查询差分测试。分页/磁盘层接入前还必须支持 range-readable section、页级校验、受限解码和合并读取；不得把当前 paged-exact provider 描述为 DiskANN。

## 实施顺序

1. 提交本设计及需求门禁。
2. 实现量化 SPI、registry、1-bit portable codec/estimator、参考向量和属性测试。
3. 实现独立量化候选图算法并接入 `index-ann` 的 FP32 精确重排、recall 激活门禁与 artifact 生命周期。
4. 在持久磁盘完成常驻内存、artifact 大小、构建、warm/cold 查询和并发重建 A/B；结果决定是否作为可选配置发布。
5. 仅在 scalar profile 证明热点后实现 AVX2/AVX-512/NEON，并完成双原生差分和性能门禁。
6. 另行实现 Extended 4/7-bit 与分页冷层，不复用 1-bit 完成状态。Extended portable scalar 已由 [ADR-0294](0294-extended-rabitq-quantization.md) 独立交付，分页冷层继续开放。

## 验证门禁

- 算法：固定 oracle、随机属性、极值/零残差、维度边界、L2/Cosine、估计误差界、稳定排序。
- 正确性：量化候选 + FP32 重排与 exact top-k 的 Recall@k 达到配置；失败 generation 不激活；重启/备份/恢复一致。
- 资源：build/open/query 在首个大分配前准入；最大维度/点数、恶意 artifact、取消、deadline 和并发父池守恒。
- 格式：截断、重复 section、offset 溢出、CRC/摘要、非有限因子、未知版本、跨 endian golden、full scrub。
- 性能：以实际总 artifact 和总常驻字节报告压缩比；同机同数据至少 30 对样本，报告 P50/P95/P99、CPU、候选数、重排 I/O 和 Recall。
- 平台：Linux x86-64 与原生 ARM64 均通过 build/test/E2E；cross/QEMU 不关闭原生门禁。
- 介质：性能目录必须位于持久块设备；`/tmp`/tmpfs 不形成 HDD 结论。物理 HDD cold/warm/mixed 与 QD 结果单独记录。

## 不采用的方案

- 不把 sign bits + popcount 命名为 RaBitQ。
- 不以理论 payload 比例声称整索引压缩比。
- 不直接绑定仅覆盖单一 CPU ISA、外部 ABI 或 OpenMP 生命周期的实现作为生产权威。
- 不以近似分数替换现有精确重排，除非独立 direct 模式完成误差与 Recall 门禁。
- 不因为 SIMD、`io_uring` 或 Direct I/O 技术先进就默认启用；只依据瓶颈和因果 A/B。

## 当前完成判定

本 ADR 的第 2、3 步已有独立可验证切片：`VectorQuantizer` SPI/不可替换 registry、safe Rust portable 1-bit codec/估计器、完整性 artifact、独立量化候选图，以及 `index-ann` 的 FP32 精排和 recall 激活门禁均已实现，证据见 [RaBitQ 1-bit foundation 验证](../RABITQ_1BIT_FOUNDATION_VERIFICATION.md)。Extended 4/7-bit portable scalar 由 [ADR-0294](0294-extended-rabitq-quantization.md) 与[验证记录](../EXTENDED_RABITQ_VERIFICATION.md)交付；bit-exact AVX2/NEON runtime adapter由[ADR-0295](0295-extended-rabitq-query-kernels.md)与[查询内核验证](../RABITQ_QUERY_KERNEL_VERIFICATION.md)交付，当前仅x86-64完成性能裁决。这不表示组合需求完成：真实领域质量集、持久盘并发构建、原生ARM64 NEON和分页冷层仍分别开放，默认ANN算法仍不切换。

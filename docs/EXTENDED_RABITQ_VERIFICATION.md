# Extended RaBitQ 4-bit/7-bit 验证记录

## 完成边界

[ADR-0294](adr/0294-extended-rabitq-quantization.md)已交付两个固定身份的 portable provider：`builtin.vector.rabitq4@1.0` 与 `builtin.vector.rabitq7@1.0`。它们通过既有 `VectorQuantizer` SPI 驱动同一量化候选图，Engine 注册的显式算法 ID 为 `builtin.vector.graph-rabitq4` 和 `builtin.vector.graph-rabitq7`。

实现没有修改 `builtin.vector.rabitq1@1.0` 的格式或 golden。4/7-bit 使用独立小端容器和 bit-plane-major 记录：每个向量保存总位宽对应的位平面及三个校正因子；header 绑定位宽、metric、原始/填充维度、seed、记录数和精确 section shape。质心、变换元数据、记录分别有 CRC，完整 payload 另有 BLAKE3。打开先验证全部 shape/长度/保留位/摘要和有限因子，再复制 artifact。

构建采用确定性最小堆事件扫描寻找幅值码缩放值，距离估计直接按位平面加权累计，不为每个候选重建 code 数组。portable scalar 是冻结的语义oracle；生产Engine现通过独立、受审计的运行时内核适配层选择硬件后端。候选分数仍不直接返回给用户：ANN 保存 FP32 authority table、扩大候选并精确重排，构建后的 Recall@K 门禁仍决定 generation 是否可激活。

## 模块与资源合同

- `extended.rs` 只负责两个固定 provider 的 SPI 生命周期、checked memory estimate 与查询状态；
- `extended_math.rs` 冻结缩放搜索、编码、因子和估计的标量 oracle；
- `bitplanes.rs` 冻结规范位序和无分配查询点积；
- `extended_format.rs` 独立处理持久格式和完整性，避免改变 1-bit 兼容面；
- 通用 `vector-rabitq-graph` 无位宽分支，只依赖量化 SPI。

新增文件均低于 3,000 行；`engine.rs` 为 1,359 行，最大的相关拆分文件 `engine/indexes.rs` 为 2,382 行。构建内存合同包含最终 artifact、构建中 records 副本、质心累计、旋转/残差/幅值/编码和事件堆的保守峰值；open 合同覆盖 artifact 副本、质心和变换元数据。查询逐候选消费调用方预算并检查 deadline。

## 自动验证

自动化覆盖：

- 4/7-bit 固定 provider identity/capability、L2/Cosine、65→128 维填充、零残差和错误 metric；
- 确定性最优缩放、规范位平面字节、中心化点积和 7-bit/4-bit 固定残差误差对照；
- artifact round-trip、跨位宽身份隔离、payload 损坏、候选预算耗尽、build/open/resident memory 合同；
- 4-bit 与 7-bit 独立跨架构 artifact BLAKE3 golden，同时保留既有 1-bit golden；
- 三种 RaBitQ 候选图均完成 ANN build/open/search、FP32 exact rerank、`min_recall=1.0` 激活门禁和 full verify；
- workspace all-feature check、目标 strict Clippy、格式及单文件行数门禁。

## x86-64 合成 production profile

原始报告为 [rabitq-extended-x86_64.json](performance-reports/rabitq-extended-x86_64.json)。它在仓库所在的持久 `/dev-data` 路径生成，使用 release 优化、256 个 128 维确定性 Cosine 向量、8 个查询和 30 轮；未使用 `/tmp`。结果如下：

| provider | artifact/raw | resident bytes | build P50/P95 | scan P50/P95 | Recall@10 | 平均绝对距离误差 |
|---|---:|---:|---:|---:|---:|---:|
| 1-bit | 0.0601 | 8,456 | 1,383.1 / 1,426.0 µs | 62.1 / 78.7 µs | 0.925 | 0.044935 |
| 4-bit | 0.1539 | 20,752 | 3,944.0 / 3,996.6 µs | 1,098.9 / 1,166.9 µs | 0.975 | 0.005725 |
| 7-bit | 0.2477 | 33,040 | 7,146.6 / 16,651.9 µs | 801.1 / 817.1 µs | 1.000 | 0.000644 |

同报告的 exact FP32 全扫描 P50/P95 为 134.6/142.2 µs。该基线定位了位平面标量热点；后续硬件内核的设计、bit-exact证据与成对性能见[查询内核验证记录](RABITQ_QUERY_KERNEL_VERIFICATION.md)。Extended ANN仍保持显式opt-in，不能以更高Recall、更小artifact或单一CPU profile声称默认算法已切换。

## 未关闭门禁

- 合成小语料不是领域金标、百万规模、并发重建或端到端尾延迟证据。
- 报告是内存 CPU profile；没有进行 cold-cache、物理 HDD/NVMe、重排 I/O 或分页 range-read 测量。
- 尚无当前提交的原生 ARM64 结果；NEON已交叉编译但不能替代原生执行，x86-64/ARM64 双原生发布硬门禁保持开放。
- AVX2/NEON运行时内核已经实现；AVX-512及跨向量转置页仍需独立设计和相对现有Auto的因果收益证明。
- 不支持用概率误差安全剪枝或直接输出近似 top-k；默认 ANN 算法没有切换。

# ADR 0290：可移植 FP16、BF16 与分段 SQ8 量化器

- 状态：Implemented（软件切片）；硬件与领域认证开放
- 日期：2026-09-25
- 关联：ADR-0278、VectorQuantizer SPI、ANN 精确重排、x86-64/ARM64

## 背景与差距

向量量化注册表和 1-bit 候选路径已经存在，但原始量化矩阵中的 FP16、BF16 与 SQ8 尚无实现。继续把所有近似表示写进一个量化器，或让 ANN 根据字符串分支，会破坏算法可替换性和 artifact 兼容边界。本批先完成三种不需要训练样本选择的确定性量化器；PQ、OPQ 与 Binary 仍作为后续独立格式交付。

## 决策

新增独立 `vector-quantized` crate，并通过现有 `VectorQuantizer` SPI 暴露三个不可替换 provider：

- `builtin.vector.fp16`：IEEE binary16，小端逐维编码；
- `builtin.vector.bf16`：round-to-nearest-ties-to-even 的 bfloat16，小端逐维编码；
- `builtin.vector.sq8`：一个 artifact generation 作为一个 segment，逐维保存 `minimum + scale * code`，code 为无符号 8 位；常量维使用 `scale=0, code=0`。

三者支持 L2、L2-square、Cosine 和 Inner Product，不支持双曲空间。近似距离只负责候选排序；`index-ann` 继续以 FP32 authority table 精确重排并执行 Recall 门禁。Inner Product 延续统一距离语义 `-dot`。量化器不得改变 normalize-on-write/query-time 策略；当前量化候选图只接受 `normalization=none`，其他策略在准入前失败关闭。

## 数值与格式

artifact 使用独立 magic、固定小端 header、算法 kind、metric、dimension、count、seed、metadata/record 长度、分段 CRC、payload BLAKE3 与 header CRC。open/inspect 在复制前完成 checked shape、完整长度、CRC、强摘要、保留位和所有解码数值验证。未知 major/minor、算法身份或 metric 一律拒绝。

输入必须维度一致且全部有限。FP16 对无法表示为有限 binary16 的值失败，不静默生成无穷；BF16 舍入后也必须有限。SQ8 的 min/max 使用固定顺序扫描，范围差在 f64 中计算并以 f32 落盘，scale 必须有限且非负。查询状态只保存规范 FP32 小端值；每次 estimate 无堆分配，以 f64 固定顺序累计并返回有限 f32。

空集合允许生成只有 header/metadata 的规范 artifact。所有乘法、offset、容量和架构转换均使用 checked arithmetic。`build_memory`、`open_memory` 和 `resident_memory_bytes` 必须覆盖实际 artifact、解码 metadata 与构建 scratch；不得用理论每维位数冒充总常驻收益。

## 模块边界

- `codec`：唯一的持久格式编码、inspect 和记录定位；
- `float16`：FP16/BF16 位级舍入与解码 oracle；
- `math`：无分配距离内核与 prepared-query 校验；
- `scalar`：共享量化器实现及 SQ8 训练/编码；
- `tests`：格式、数值、预算、损坏、registry/graph 集成和跨架构 golden。

任何单文件保持 3000 行以内。portable safe Rust 是语义权威；不在没有 profile 和双架构差分证据时增加手写 SIMD。

## 门禁

- FP16/BF16 位模式与已知边界、ties-to-even、subnormal、最大有限值对拍；
- 四种 metric 的量化 estimate 与解码 FP32 oracle bit-level 对拍；
- SQ8 常量维、动态范围、零向量、空集合和极值；
- artifact 截断、尾随字节、header/payload CRC、摘要、错误 spec、非有限 metadata/code 失败关闭；
- build/open/query 内存估算覆盖，candidate budget 与 deadline 生效；
- 三个量化候选图接入 ANN，最终结果仍由 FP32 精确重排；
- workspace test、strict Clippy、格式/架构门禁通过；原生 ARM64 和物理 HDD 性能仍是独立发布硬门禁。

## 不采用

- 不将 FP16/BF16 当作 Rust 原生 ABI 或写入平台相关内存布局；
- 不给 SQ8 使用逐向量 scale 冒充既定的 segment 参数；
- 不在量化分数上直接返回权威 top-k；
- 不把理论 2x/4x payload 比例描述为完整索引压缩收益；
- 不因技术可用就默认启用 SIMD、Direct I/O 或 `io_uring`。

## 当前完成判定

上述软件切片已实现，证据见[可移植标量量化验证](../SCALAR_QUANTIZATION_VERIFICATION.md)。三个 provider、统一 artifact、完整性检查、四种 metric、量化图、ANN FP32 精排、Recall 激活门禁、跨架构 golden 和 production profile 均已落地。当前 x86-64 合成报告只证明 artifact 总字节、portable CPU 路径和合成 Recall；不关闭真实领域质量、原生 ARM64、物理 HDD/NVMe、并发重建或 SIMD 门禁。PQ、OPQ、Binary 与 Extended 4/7-bit 仍是独立未完成需求。

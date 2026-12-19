# ADR 0294：Extended RaBitQ 4-bit/7-bit 量化

- 状态：Accepted；先交付 portable scalar 权威实现
- 日期：2026-09-25
- 关联：ADR-0278、VectorQuantizer SPI、量化候选图、x86-64/ARM64、SIMD、分页向量

## 背景与目标

1-bit RaBitQ 已能以独立量化器驱动候选图，但它在较难数据上的距离近似误差可能扩大候选集和 FP32 精排 I/O。Extended RaBitQ 用一个符号位和额外幅值位描述旋转后残差；本阶段实现总位宽 4 和 7，目标是在不改变精确结果权威层的前提下提供可选的质量/空间折中。

4-bit/7-bit 不是现有 1-bit artifact 的兼容升级。现有 `builtin.vector.rabitq1@1.0` 的字节、golden 和读取行为保持不变；新增独立 provider、格式身份和候选图算法 ID。理论位宽不代表整索引压缩率，默认算法也不因功能落地而切换。

## 模块边界

- `extended` 实现共用的 4/7-bit quantizer 生命周期、内存估算和 SPI 适配；公开的 `PortableRaBitQ4`、`PortableRaBitQ7` 是固定参数类型，调用者不能注入未验证位宽。
- `extended_math` 是 safe Rust 标量语义 oracle，负责最优缩放事件扫描、编码、距离因子和估计；不得依赖宿主 ISA 或构建主机特征。
- `bitplanes` 定义规范位序以及 allocation-free 的位平面点积；后续 SIMD 内核只能替换该计算内核，不能改变 artifact。
- `extended_format` 独立拥有小端容器、shape、section 完整性和逐记录读取；不修改或复用 1-bit magic/version。
- 现有 `QuantizedLayeredGraph` 继续只依赖 `VectorQuantizer` SPI。运行时注册 `builtin.vector.graph-rabitq4` 和 `builtin.vector.graph-rabitq7`，ANN 仍保存 FP32 authority table、扩大候选集并精确重排。

各实现文件保持单一职责并低于 3000 行。正式文档和公开接口不暴露参考代码库名称或外部 ABI。

## 数学语义

总位宽 `B` 为 4 或 7，幅值位 `E=B-1`。构建先沿用 1-bit 已冻结的确定性 FHT/Kac 旋转和质心策略。对非零残差 `r`：

1. 计算归一化幅值 `a_i=|r_i|/||r||`。
2. 在冻结区间内对所有量化状态变化事件做确定性最小堆扫描，选择最大化 `sum(a_i*(k_i+0.5))/sqrt(sum((k_i+0.5)^2))` 的最早缩放值；相等时不替换，保证稳定 tie-break。
3. 幅值码 `k_i=floor(t*a_i)` 截断到 `2^E-1`；非正残差反转幅值位，再将正号写入最高位。
4. 以中心偏移 `c_B=-(2^B-1)/2` 得到有符号码 `u_i=code_i+c_B`，计算逐向量 `f_add`、`f_rescale`、`f_error`。
5. 查询估计为 `f_add + query_add + f_rescale * dot(u, rotated_query)`；概率误差为 `f_error * query_error`，不得作为可证明下界或安全剪枝依据。

零残差使用全零规范码、零缩放/误差因子。所有累计使用 `f64`，落盘因子使用已检查的有限 `f32`。Cosine 仍先单位化；本格式只声明 L2/Cosine，其他 metric 在内存准入前失败关闭。

## Artifact 格式

4-bit/7-bit 共用一套独立容器格式，但 header 必须绑定总位宽、metric、原始/填充维度、seed、vector count 和所有 section 长度。provider 身份还由 SPI/外层图 artifact 绑定，打开方要求请求位宽与 header 完全一致。

每条记录按 bit-plane-major 保存 `B` 个平面，每平面 `padded_dimension/8` 字节；平面内坐标 `i` 使用字节 `i/8` 的 bit `i%8`。其后是三个小端 `f32` 因子。该布局具备以下性质：

- 4/7-bit 均无跨记录尾位，任一记录和位平面可独立 range-read；
- 标量查询无需重建逐维 `u8` 数组，可直接按位平面加权累计；
- 后续 x86-64 AVX2/AVX-512、ARM64 NEON 或按页渐进读取不改变持久格式。

header、质心、变换符号和记录 section 分别校验 CRC，完整 payload 使用 BLAKE3。open 在复制 artifact 前验证版本、保留位、checked shape、精确总长度、摘要、有限质心及全部记录因子。未知位宽、截断、尾随字节、非有限值或身份不匹配均失败关闭。

## 资源与执行门禁

- `build_memory` 精确覆盖保留 artifact，并保守覆盖质心累计、旋转/残差/幅值/编码、最小堆和记录 payload 峰值；所有乘加 checked。
- `open_memory` 覆盖 artifact 副本、解码质心和变换元数据；查询准备复用既有 ResourceBudget deadline，逐候选消费 candidate budget。
- 候选图只返回候选 ID；最终排序始终使用 ANN 的 FP32 authority table。近似分数不能直接作为用户结果。
- 新算法仅能显式选择；构建后的 Recall@K 激活门禁保持有效。未通过质量门禁的 generation 不发布。

## SIMD 与性能决策

本阶段先冻结 scalar oracle 和 artifact，再以持久块设备上的 profile 决定加速内核。事件扫描是构建期分支密集路径；查询期位平面点积是优先 SIMD 候选。后续[ADR-0295](0295-extended-rabitq-query-kernels.md)已按该边界交付独立kernel adapter、运行时feature detection和portable差分，不改变本ADR格式。

x86-64 与 ARM64 的 portable build/test 是硬门禁；AVX2/AVX-512 与 NEON 分别需要对应真机证据。当前AVX2已有本机成对证据并由Engine Auto启用，NEON仅完成交叉编译，原生ARM64门禁仍开放。性能报告必须使用 `${PERSISTENT_DIR}` 或明确识别的持久设备，不使用 `/tmp`/tmpfs 形成 HDD 结论。

## 验证门禁

- 固定 scale-search/bit-plane/factor oracle，4-bit/7-bit 跨架构 artifact golden；现有 1-bit digest 不变。
- L2/Cosine、零残差、非 64 倍维度、空集合、NaN/Inf、最大合法 shape 和算术溢出。
- header/质心/变换/记录逐 section 损坏、强摘要、错误 seed/metric/dimension/bit width、截断和尾随数据。
- 准备查询身份隔离、candidate budget 精确耗尽、打开后 full verify、resident/build/open memory 合同。
- 同一确定性语料上报告 1/4/7-bit 总 artifact、平均绝对估计误差、候选 Recall@K 和精确重排结果；质量关系是实测结果而非硬编码数学承诺。
- `builtin.vector.graph-rabitq4`、`builtin.vector.graph-rabitq7` 完成 build/open/search、FP32 精排、recall 激活和重开集成测试。

## 明确不在本切片冒充完成的项目

- 原生ARM64 NEON与尚未实现的AVX-512真机加速收益；
- 物理 HDD/NVMe cold/warm/QD 基准和分页冷层按位平面读取；
- 真实领域金标集及默认算法切换；
- 用概率误差直接输出 top-k 或安全剪枝。

这些项目保持独立可追踪门禁，不能由 4/7-bit codec 的单元测试代替。

# ADR 0295：Extended RaBitQ 热层查询内核与运行时分派

- 状态：Accepted；按 bit-exact 内核和因果 A/B 实施
- 日期：2026-09-27
- 关联：ADR-0278、ADR-0294、x86-64/ARM64、AVX2、NEON、查询内存、分页冷层

## 问题与实测依据

ADR-0294 的 x86-64 production profile 显示，4/7-bit artifact 与估计质量达到预期，但逐候选直接遍历位平面的 P50 分别为 exact FP32 全扫描的 8.16 倍和 5.95 倍。位平面分支和每一位对查询向量的重复遍历是已测热点，因此查询内核具有优化价值。

批量 FastScan 类算法依赖跨多个向量转置的码块和量化查询 LUT。当前候选图按邻接随机访问单个 ordinal，ADR-0294 artifact 又按记录保存可独立 range-read 的位平面。直接替换为跨 32 向量布局会改变格式、放大随机候选 gather，并削弱未来冷层的局部读取能力，不能仅凭算法名称采用。

## 决策

### Artifact 与常驻状态不变

ADR-0294 的 4/7-bit artifact、provider ID、格式版本、跨架构 golden 和 resident shape 保持不变。硬件内核直接消费每条记录的位平面，不派生逐维 `u8` 缓存，因此不增加 `vector_count * dimension` 常驻内存，也不改变打开准入。

每个位平面按 8 个坐标一字节，天然适合一次生成 8-lane 选择掩码。AVX2/NEON 只向量化查询值加载、掩码选择和 `f32→f64` 转换；位平面顺序、每平面的坐标顺序以及最终加权顺序与既有 portable 实现一致。分页冷层未来也可对单条 range-read 记录复用同一内核。若后续实现跨向量转置页或量化 LUT FastScan，应注册独立冷层格式/执行能力，不改变本合同。

### 独立内核适配层

新增低层 `vector-rabitq-kernel` crate，仅接收已经验证的有限查询切片、合法位平面和固定 4/7 位宽。它不理解 provider、artifact、图、租户或资源预算。公开能力为：

- `portable`：safe Rust、`f64` 逐坐标语义 oracle；
- `x86_avx2`：运行时检测 AVX2 后，把一个位平面字节扩展为 8-lane 掩码，对 8 个 `f32` 查询值执行选择和 `f64` 转换；
- `arm_neon`：运行时检测 NEON 后，对两个 4-lane 半块执行等价掩码选择和转换；
- `auto`：只选择当前二进制内已实现且运行时可用的内核，否则回退 portable。

硬件内核把每组被选查询值写入固定栈数组，再严格按原坐标顺序用 `f64` 累加。禁止树形归约或 `f32` 累加；未选 lane 写规范 `+0`，不会改变有限输入的顺序和舍入。平面加权与中心偏移计算继续由共通层按原顺序执行，因此结果必须与 portable `to_bits()` 完全相同，而不是只满足误差容忍。bit-exact 使候选排序、tie-break 和跨架构结果不随内核变化。

硬件 intrinsic 所需 `unsafe` 只能位于该 crate 的架构专用模块。安全入口先完成长度、位宽、有限值和 CPU feature 检查；填充维度是 64 的倍数，因此内核循环只处理已证明的 8 元素块。架构脚本禁止其他模块出现 unsafe，并以 `unsafe_op_in_unsafe_fn=deny` 强制每个操作显式审计。

### 策略与身份

公开 `RaBitQKernelPolicy` 只有 `Portable` 和 `Auto`。默认 Engine 使用 `Auto`；测试和诊断可以显式选择 `Portable`。策略不改变 artifact identity，因为所有后端 bit-exact，且 provider 的 `implementation` 字符串继续描述持久 codec/数学语义而非宿主 CPU。

打开后的集合冻结一次所选内核，查询期间不读取环境变量、不重新检测硬件、不因线程变化切换。未知/强制不可用硬件策略不静默回退；当前公共策略不提供强制 AVX2/NEON 的生产配置，专项测试通过低层 API验证不可用拒绝。

## 为什么当前不实现 AVX-512

AVX-512 不是自动优于 AVX2：本内核必须按坐标顺序归约，向量宽度只加速掩码选择/转换；更宽寄存器还可能带来降频。当前物理布局每组 8 个坐标天然适配 AVX2。先以 AVX2 对 portable 的因果 A/B 验证收益；只有独立 AVX-512 实现相对 AVX2 在目标 x86-64 机器上通过 P50/P95、CPU 和无降频回归门禁才注册。缺失 AVX-512 不影响 x86-64 功能或格式兼容。

## 验证门禁

- exhaustive 位平面字节、随机 4/7-bit、±0、subnormal、极值有限 `f32` 对 portable/可用硬件逐 bit 对拍；NaN/Inf、长度和位宽失败关闭。
- x86-64 无 AVX2 时 `Auto` 回退 portable；ARM64 无 NEON 时相同。不得执行未检测的指令。
- kernel 不分配堆内存、不修改 query/位平面，并覆盖空集、最大维度及错误 shape。
- ANN 1/4/7-bit 的 Recall 激活、FP32 精排、重开和候选预算结果保持不变。
- production profile 至少 30 轮，在同一 artifact/query 上交替比较 `Portable` 与 `Auto`，报告 P50/P95/P99、backend、结果 digest和既有exact FP32对照。
- 当前提交必须通过 native x86-64；ARM64 功能发布仍由原生 CI/真机门禁证明，cross/QEMU 只证明可编译和基本互换。

## 激活规则

若 `Auto` 相对 portable 未证明查询收益，Engine 保持 Portable；若两者 bit-exact 且本机 A/B 通过，则可启用 Auto，但不得据此声称物理 HDD、端到端图搜索或 ARM64 性能已认证。

## 当前激活证据

x86-64 production在同一artifact/query上的100对交替测试已逐轮校验结果一致。4-bit的portable→AVX2 P50/P95为431.9/531.3→98.4/184.9 µs，提升4.39×/2.87×；7-bit为772.6/1,407.0→127.2/322.6 µs，提升6.07×/4.36×。因此Engine对4/7-bit显式选择`Auto`，公开无参数构造器仍保持portable，默认ANN算法也不切换。ARM64内核与上层依赖图已交叉检查，但NEON仍须原生机器完成逐bit、ANN/E2E与性能门禁。

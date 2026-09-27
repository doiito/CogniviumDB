# Extended RaBitQ 查询内核验证记录

## 交付边界

[ADR-0295](adr/0295-extended-rabitq-query-kernels.md)交付独立的 `vector-rabitq-kernel` 适配层，以及 4-bit/7-bit Extended RaBitQ 的 `Portable | Auto` 运行时策略。生产 Engine 对这两个 provider 显式选择 `Auto`；公开 `new()` 仍选择 portable，便于跨机器复现、诊断和合同测试。1-bit 路径、provider identity、artifact 格式、跨架构 golden、常驻内存 shape 和 FP32 权威精排均未改变。

当前硬件实现为 x86-64 AVX2 与 ARM64 NEON。入口先验证 4/7 位宽、非空且为 8 倍数的查询长度、精确位平面长度、有限数值和运行时 CPU feature；不可用的强制 backend 失败关闭，`Auto` 才允许回退 portable。打开量化集合时只分派一次，查询期间不读取环境变量或重新选择。

## 模块与安全边界

- `vector-rabitq-kernel::portable` 是 safe Rust、逐坐标 `f64` 语义 oracle；
- `x86.rs` 与 `arm.rs` 是仅有的 intrinsic/unsafe 模块，公开给上层的入口仍为 safe；
- 架构脚本枚举并锁定这两个 unsafe 文件，同时禁止 `lib.rs`、portable oracle 及整个上层量化/ANN/Engine 出现 unsafe；
- `unsafe_op_in_unsafe_fn=deny` 要求加载、存储和 target-feature 调用逐处显式标注安全前置条件；
- 内核直接读取单记录位平面，只使用固定栈 lane，不建立逐维 decoded cache，不增加 artifact 或常驻内存。

AVX2/NEON 只把位平面字节扩展为 lane mask，并加速查询值选择与 `f32→f64` 转换。每组结果写回固定栈数组，随后仍按原坐标顺序、原平面顺序做 `f64` 累加；未选 lane 是规范 `+0`。因此目标不是误差近似，而是与 portable 的 `to_bits()` 完全一致。

## 正确性与集成验证

自动化覆盖以下门禁：

- 4/7-bit、8/64/128/768 维确定性随机样本和全部 256 种单字节位平面；
- `+0/-0`、subnormal、最大有限值等数值边界逐 bit 对拍；NaN/Inf、错误位宽、长度和不可用 ISA 失败关闭；
- 相同 artifact 在 portable/Auto 量化器合同下，对 17 个 129 维向量、3 个查询和全部候选逐结果 bit-exact；
- Auto 量化候选图继续通过 build/open/search、`min_recall=1.0` 激活、FP32 exact rerank 和 full verify；
- `aarch64-unknown-linux-gnu` 目标下，内核crate直接交叉编译成功，量化与ANN依赖图以纯Rust摘要后端交叉检查成功；native x86-64 tests、strict Clippy、架构门禁通过。

交叉编译只证明 ARM64 源码和 intrinsic API 可构建，不代替原生 ARM64 指令执行、差分、E2E 或性能认证。

## x86-64 成对 production profile

原始报告为 [rabitq-query-kernels-x86_64.json](performance-reports/rabitq-query-kernels-x86_64.json)。报告在仓库所在持久 `/dev-data` 生成，使用 release 优化、256 个 128 维确定性 Cosine 向量；质量统计使用8个查询，内核因果A/B固定其中一个查询执行100对样本。每一对在同一artifact/query上交替portable与Auto顺序，并要求结果校验和相同。

| 位宽 | Auto backend | portable P50/P95 | Auto P50/P95 | P50/P95 加速 |
|---:|---|---:|---:|---:|
| 4 | x86 AVX2 | 431.9 / 531.3 µs | 98.4 / 184.9 µs | 4.39× / 2.87× |
| 7 | x86 AVX2 | 772.6 / 1,407.0 µs | 127.2 / 322.6 µs | 6.07× / 4.36× |

同次报告的 exact FP32 全扫描 P50/P95 为81.2/87.2 µs。共享主机的绝对尾延迟不能作为SLA，但交替顺序下的P50/P95相对收益都成立。Auto显著缩小portable热点，且不改变4/7-bit的Recall@10 0.975/1.000、平均绝对误差0.005725/0.000644或artifact摘要。该数据满足本机Engine启用Auto的因果门禁，但不支持切换默认ANN算法或绕过FP32精排。

## 未关闭门禁

- 原生 ARM64 的 NEON bit-exact、ANN/E2E 与 30 对性能报告尚未完成；双原生发布硬门禁仍开放。
- 合成小语料不是领域金标、百万规模、超内存、并发重建或长稳证据。
- 这是内存 CPU profile，不是物理 HDD/NVMe cold/warm、分页 range-read 或精排 I/O 证据。
- AVX-512 尚未实现；当前 8-coordinate 字节布局天然匹配 AVX2，只有相对 AVX2 的独立因果数据证明收益且无降频回归后才允许注册。
- 跨向量转置码块/LUT 扫描需要独立分页格式和执行能力，不能破坏当前单记录随机访问与 range-readable artifact。

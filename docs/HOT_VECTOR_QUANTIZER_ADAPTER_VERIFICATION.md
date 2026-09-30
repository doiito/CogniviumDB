# 热层向量量化通用适配器验证

日期：2026-09-30

设计：[ADR-0340](adr/0340-segmented-whole-quantizer-adapter.md)

实现提交：`05bfaaee0e650a2809d809072bff3c31de7c5145`

状态：软件功能与本地x86-64门禁通过；领域质量、物理介质、独立热图性能与双原生发布门禁开放

## 已实现边界

独立safe Rust crate `vector-quantizer-adapter`把任意满足固定宽码合同的
`SegmentedVectorQuantizer`组合成`VectorQuantizer`，不复制算法实现，也不让ANN或Engine解析provider私有wire。
外层256字节小端container绑定整库/分段provider身份、完整spec、嵌套模型摘要、码宽、计数、精确长度、CRC和
BLAKE3。打开时在发布set之前重开真实模型并逐码执行provider语义验证；不提供验证端口的新provider默认失败关闭。

`PreparedQuantizedQuery`现同时支持原有字节状态和仅限进程内的typed state。typed state不序列化、不进入artifact，
`Debug`只报告是否存在及字节长度；clone共享同一不可变状态，逐候选估计不重复prepare或分配。

以下显式身份已注册到生产Engine：

| 整库量化provider | 热图algorithm |
|---|---|
| `builtin.vector.pq8-d12` | `builtin.vector.graph-pq8-d12` |
| `builtin.vector.opq8-d12-b48` | `builtin.vector.graph-opq8-d12-b48` |
| `builtin.vector.binary` | `builtin.vector.graph-binary` |

三条路径均复用ADR-0339的分段模型和固定宽码实现。ANN图只保存候选拓扑和量化artifact，公开结果仍由
`index-ann`的FP32 authority精排；构建时的Recall门禁、租户隔离、预算和稳定tie-break保持不变。默认ANN算法没有
改变，三种算法都必须显式选择。

## 自动化证据

- `cognivium-index-api`：42个测试通过，包含typed query共享、身份相等性和Debug脱敏；
- `cognivium-vector-quantizer-adapter`：4个测试通过，覆盖固定golden、精确oracle、预算、截断/尾随、身份/spec、
  外层各完整性域，以及重新签名外层后仍含NaN的私有码拒绝；
- `cognivium-vector-product-quantized`：9个测试通过，三个整库provider逐一完成build/open/prepare/estimate/verify；
- `cognivium-vector-segmented-exact`：2个测试通过，固定宽FP32码新增有限值语义验证；
- Engine根库：462个测试通过、0失败、5个显式opt-in测试未运行；新增E2E依次构建、Recall激活并查询三个热图，
  随后验证数据库重启和完整备份恢复仍使用最后激活代际；
- format 1.3分页向量库142个测试、4个故障矩阵测试和2,034-case对抗变异门禁继续通过；
- `cargo test --locked --offline --workspace --all-targets --all-features`整体退出码为0；
- workspace/all-targets/all-features strict Clippy、架构门禁、正式文档门禁及`git diff --check`通过；
- 适配器、产品量化crate使用`aarch64-unknown-linux-gnu`和`blake3/no_neon`完成全target交叉检查。交叉编译不替代
  ARM64原生运行、NEON或跨机互产互读。

关键复现命令：

```bash
cargo test --locked --offline -p cognivium-vector-quantizer-adapter --all-targets --all-features
cargo test --locked --offline -p cognivium-vector-product-quantized --all-targets --all-features
cargo test --locked --offline --lib \
  engine::vector_quantization_tests::product_quantized_hot_ann_generations_activate_restart_and_restore \
  -- --exact
cargo test --locked --offline --workspace --all-targets --all-features
cargo clippy --locked --offline --workspace --all-targets --all-features -- -D warnings
cargo check --locked --offline --target aarch64-unknown-linux-gnu \
  -p cognivium-vector-quantizer-adapter -p cognivium-vector-product-quantized \
  --all-targets --features blake3/no_neon
./scripts/check-architecture.sh
./scripts/check-formal-docs.sh
```

## 仍开放的生产门禁

- 用真实领域数据分别报告三个热图的Recall@K、NDCG、构建时间、查询P50/P95/P99、访问数和FP32精排放大；
- 在进程RSS报告中拆分图拓扑、量化artifact、打开模型、FP32 authority表和临时查询内存，不能以候选码宽推导总ANN压缩；
- 指定物理HDD/NVMe的构建、重开、备份恢复及query+rebuild干扰矩阵；热层查询本身主要是内存路径，磁盘报告不得
  冒充其CPU/RSS证据；
- 原生x86-64与ARM64分别生成和互读artifact，并执行sanitizer、长期fuzz及30样本性能分布；
- 若PQ ADC或Binary估计成为热点，先以独立portable oracle验证AVX2/AVX-512/NEON或转置码布局，再决定是否新增
  kernel/provider身份；不得在既有身份下静默改变结果bit pattern或持久格式。

因此ADR-0340保持`Partial`：热层软件闭环已经实现，但尚未完成生产发布所需的领域、物理与双原生非功能认证。

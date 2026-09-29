# 可移植 FP16、BF16 与 SQ8 量化验证

日期：2026-09-25
设计：[ADR-0290](adr/0290-portable-fp16-bf16-sq8-quantizers.md)
状态：软件实现与本机证据通过；生产发布硬件/领域门禁开放

## 实现边界

`vector-quantized` 通过通用 `VectorQuantizer` SPI 提供三个独立身份：

- `builtin.vector.fp16` / `builtin.vector.graph-fp16`；
- `builtin.vector.bf16` / `builtin.vector.graph-bf16`；
- `builtin.vector.sq8` / `builtin.vector.graph-sq8`。

FP16/BF16 使用明确的小端位模式和 round-to-nearest-ties-to-even；FP16 有限范围溢出、BF16 舍入为无穷、NaN/Inf 均失败关闭。SQ8 以完整 generation 为 segment，逐维持久化 minimum/scale，常量维采用规范零 scale。三者支持 L2、L2-square、Cosine、Inner Product，并在准入阶段拒绝 Poincaré/Lorentz。

量化候选图只改变 candidate ordering。ANN artifact 仍保存独立 FP32 authority table，最终 top-k 使用统一精确 metric 重排，build/activate 继续执行 Recall@K 门禁。默认算法没有切换。

## 格式与资源证据

- 128-byte 固定小端 header 绑定 kind、metric、dimension、count、seed、section shape；metadata/records 分别有 CRC，完整 payload 有 BLAKE3，header 有 CRC；
- inspect/open 拒绝截断、尾随字节、错误 spec、保留位、CRC/摘要、非有限解码值和 cosine 零范数；
- query preparation 生成 provider-bound opaque state；逐 candidate estimate 无堆分配并消费 candidate budget；
- build/open/resident 内存合同覆盖最终 artifact、同时存活的编码 payload、SQ8 参数和构建 scratch；
- 固定 artifact golden 覆盖三种格式，x86-64/ARM64 应读取相同字节；当前仅取得本机 x86-64 结果。

自动化门禁覆盖 binary16 subnormal/最大有限值/ties-to-even、bfloat16 ties-to-even、空集合、SQ8 常量维、四 metric 的解码 FP32 oracle bit 对拍、错误 provider query、预算耗尽、损坏和 registry non-replacement。`index-ann` 集成测试以四种 metric 验证 FP16/BF16/SQ8 generation 达到配置 Recall 并由 FP32 精排返回自命中。

## 本机 production profile

原始报告：[2026-09-25-scalar-quantizers.json](performance-reports/2026-09-25-scalar-quantizers.json)
SHA-256：`f3462782d2d1f3d2a501dcd630d84a8ef753b7597360e0d86b2dc74f1c64cdfb`

配置为 x86-64 production profile、4,096 个 128 维确定性合成向量、30 样本、8 个查询的 Recall@10。原始 FP32 payload 为 2,097,152 bytes：

| provider | 完整 artifact | artifact/raw | build P50 | 全扫描 P50 | mean Recall@10 |
|---|---:|---:|---:|---:|---:|
| FP16 | 1,048,704 B | 0.5001 | 3.092 ms | 1.942 ms | 1.000 |
| BF16 | 1,048,704 B | 0.5001 | 2.476 ms | 1.703 ms | 1.000 |
| SQ8 | 525,440 B | 0.2505 | 3.180 ms | 3.918 ms | 0.975 |
| exact FP32 | 2,097,152 B payload | 1.0000 | — | 1.323 ms | 1.000 |

结果表明当前 portable 解码扫描以容量换 CPU，SQ8 尤其不应被描述为查询加速。实际产品路径依赖候选图缩小精排集合；本报告没有测量磁盘读取，也没有证明端到端索引总内存按理论比例下降。

## 复现

```bash
COGNIVIUM_QUANTIZED_PERF_REPORT=/persistent/path/report.json \
cargo test --locked --offline --profile production \
  -p cognivium-vector-quantized --test performance -- \
  --ignored --exact persistent_scalar_quantizer_profile --nocapture
```

测试拒绝把报告写入 `/tmp`。相对路径由测试二进制工作目录解释，认证时应使用持久卷绝对路径。

## 开放门禁

- 目标语种/领域 embedding 金标上的 Recall、NDCG、Evidence Coverage 与群体偏差；
- 原生 Linux ARM64 的相同 golden、功能、E2E 和 30 样本性能；
- 指定物理 HDD/NVMe 的 cold/warm、query+rebuild、并发和尾延迟；
- profile 证明热点后才评估 AVX2/AVX-512/NEON；
- Extended 4/7-bit 的独立发布门禁；PQ、OPQ与Binary的软件切片已由
  [ADR-0339](adr/0339-product-opq-binary-quantization.md)交付，但其领域、物理介质和双原生认证仍独立开放。

上述证据完成前，三种算法保持显式 opt-in，不能替代发布硬门禁。

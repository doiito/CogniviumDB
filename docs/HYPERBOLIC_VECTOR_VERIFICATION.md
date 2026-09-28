# 双曲向量实现与验证记录

- 日期：2026-09-25
- 设计：[ADR-0288](adr/0288-hyperbolic-vector-metrics.md)、[ADR-0323](adr/0323-format-1-3-hyperbolic-exact-baseline.md)
- 范围：Poincaré Ball、Lorentz Hyperboloid、精确距离、图 ANN、format 1.3六文件精确候选/重排
- 工具链：Rust 1.98.1，safe Rust

## 价值与限制判断

双曲空间适合树、分类体系、本体层级和指数增长邻域。Poincaré 坐标直观且同维表达能力强；Lorentz 增加一个时间坐标，
但深层点和接近 Poincaré 球边界时通常具有更好的数值条件。两者通过等距转换描述同一空间，可用作差分 oracle。

它们不适合直接替代通用文本向量。embedding 必须由匹配的双曲模型、坐标约定和曲率生成；错误地把 Cosine embedding
解释为双曲坐标不会获得层级语义。精确距离还需要 `asinh`/`acosh`，吞吐明显低于 dot/L2；Poincaré 靠近边界会放大
误差，Lorentz 需要额外坐标和双曲面约束。因此本实现是显式 opt-in，并保留 BM25、普通 dense、learned-sparse 和图通道。

## 已实现

- 独立 `cognivium-vector-metric` crate：`VectorMetricSpec`、portable exact kernel、可注册 kernel registry；
- 有限正曲率及其有限倒数、维度、NaN/Inf、Cosine 零向量、Poincaré 球边界、Lorentz future sheet/Minkowski norm 全验证；
- Poincaré 使用稳定 `asinh` 等价距离，Lorentz 使用数学等价的 Minkowski 差分弦长 `asinh` 形式以避免深层相近点的直接内积消减；内部 `f64` 累积后只在索引 score 边界转 `f32`；
- Poincaré/Lorentz 双向等距转换，不隐式裁剪、投影或修复用户输入；
- `builtin.vector.graph` 以真实双曲距离构图、遍历和候选排序，ANN 的 FP32 authority table 再用同一 metric 精排；
- `builtin.vector.paged` 对 resident、overlay 和 little-endian 页记录使用同一精确语义；页路径不为每个候选分配解码向量；
- `VectorPartitioningSpec`、`VectorQuantizationSpec`、provider artifact和prepared query全部绑定canonical曲率位，
  不同曲率模型/查询不可混用；六种metric capability可由registry发现；
- `builtin.vector.partition.single`提供无粗筛漏召回的单分区及确定性locality key；
  `builtin.vector.segmented-exact-fp32`以固定宽度小端FP32 code直接调用统一精确距离，误差为零；
- 两个provider经生产external builder生成format 1.3六文件，完成Store发布、range重开、候选扫描、FP32精排、delta
  overlay、Engine registry激活/重启和FullArtifact管理校验；
- ANN、分页 config 与临时 external-run 格式绑定曲率；图 v2 artifact 持久化曲率，v1 Cosine/L2 artifact 按 canonical `1.0` 兼容读取；
- RaBitQ capability 不声明双曲 metric，validate/build-memory 在构建和内存准入前稳定拒绝。

## 正确性证据

定向测试覆盖：

- 已知解析值 `d(0, 0.5) = ln(3)`、曲率缩放、Lorentz 距离 2，以及深层 FP32 Lorentz 自距离零回归；
- 非负、对称、同一性、Poincaré/Lorentz 转换往返及等距；
- 球边界、错误 sheet、双曲面偏离、非有限值、维度和曲率负路径；
- 图 build/open/search/verify、旧 artifact、ANN Recall@K 激活门禁；
- 分页 build/publish/range-open/exact scan/delta、页字节核与 scalar authority bit-exact 对拍；
- Poincaré/Lorentz format 1.3 external build/reopen的完整排序逐bit等于oracle，且metrics证明实际扫描quantized
  records/pages/bytes而非绕过候选路径；Engine分别完成代际激活、真实检索、六文件scrub和重启重开；
- 不支持量化后端的准入前失败关闭，以及既有 Cosine/L2 bit-exact 回归。

本地命令：

```text
cargo test -p cognivium-vector-metric -p cognivium-vector-graph -p cognivium-index-ann \
  -p cognivium-index-vector-paged -p cognivium-vector-rabitq -p cognivium-vector-rabitq-graph
```

结果：上述相关 crate 全部通过；分页 provider 72 个普通测试通过，2 个需显式介质路径的性能测试默认 ignored。

## 持久盘 warm smoke

使用 release build、2,000 条 64 维向量、Raw 页、每种 metric 30 次单租户精确扫描。测试目录位于仓库
`target/hyperbolic-perf/root` 对应的持久 ext4 挂载，不在 `/tmp`/tmpfs。每次扫描从 governed positioned file source
读取 570,750 bytes，read amplification 约 1.0001。

| Metric | Query P50 | Query P95 | 相对 Cosine P50 | 相对 Cosine P95 |
|---|---:|---:|---:|---:|
| Cosine | 0.390 ms | 0.460 ms | 1.00x | 1.00x |
| Poincaré | 0.758 ms | 0.795 ms | 1.94x | 1.73x |
| Lorentz | 0.673 ms | 0.712 ms | 1.73x | 1.55x |

该结果只用于确认实现量级和回归入口。环境是共享 WSL2、ROTA=1 的 `Virtual Disk`，30 次查询的
`storage_read_bytes=0`，说明是 warm page-cache 测试；它不能认证物理 HDD cold latency，也不能外推生产吞吐。

## 性能与后续门禁

format 1.3精确基线会保存接近额外一份FP32候选code，并扫描目标tenant的单一partition；这是无召回损失的首次发布
fallback，不是压缩率或ANN吞吐结论。当前不启用专用 SIMD：内积/范数 reduction 可以向 AVX2/AVX-512/NEON 优化，
但超越函数仍占成本，且不同归约顺序可能改变
边界排序。`VectorMetricKernel` SPI 已隔离替换点；只有 x86-64 与原生 ARM64 对 portable oracle 的误差、Recall/NDCG、
吞吐和功耗消融均通过后才可激活硬件 kernel。

尚未关闭：原生 ARM64 当前提交、物理机械盘 cold/warm/mixed、领域层级金标质量、长稳/并发、专用 SIMD，以及
DiskANN 切空间候选加真实双曲重排。后者只能作为近似候选后端，不能宣称与原生双曲图等价。

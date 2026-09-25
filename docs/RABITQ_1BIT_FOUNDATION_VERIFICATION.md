# RaBitQ 1-bit foundation 验证记录

## 完成边界

本切片实现 `index-api::quantization` 中与候选算法无关的 `VectorQuantizer`、`QuantizedVectorSet`、能力/shape/内存合同和不可替换 registry。`vector-rabitq` 提供 safe Rust portable 1-bit 实现，`vector-rabitq-graph` 只拥有租户隔离候选拓扑；Engine 同时注册原精确图和可选 `builtin.vector.graph-rabitq1`，默认配置保持 `builtin.vector.graph`。

量化图已经进入真实 `index-ann` 生命周期：build/open、逐点原向量摘要交叉验证、Recall@K 激活门禁、查询候选预算，以及最终 FP32 scalar 精排均复用既有路径。配置显式选择方式为：

```json
{
  "algorithm_id": "builtin.vector.graph-rabitq1",
  "dimension": 768
}
```

当前 1-bit provider 接受 64～65,536 维。Cosine 输入先以有限正范数规范化，再与 L2 一样进入确定性旋转；零 Cosine 向量失败关闭。候选估计不替代公开精确分数。

## 数学和格式

- 旋转元数据由 `build_seed`、填充维度和固定 domain separator 确定性生成；64 倍填充、四轮归一 FHT 与非 2 次幂 Kac mixing 都由标量 oracle 实现，不写入 CPU 私有布局。
- 每个向量保存 `bits - 0.5` 中心化符号码及 `f_add`、`f_rescale`、`f_error`。查询用旋转实值向量直接计算中心化内积，不使用 Hamming 距离冒充该算法。
- `f_error` 的 1.9 系数属于概率误差模型。公开结果将其标为 `estimated_absolute_error`，`proven_lower_bound` 保持 `None`，因此当前图不按该值做安全剪枝。
- 量化 artifact 绑定版本、metric、原始/填充维度、seed 和记录数；质心、旋转元数据、记录区分别有 CRC，完整 payload 另有 BLAKE3。打开在分配前检查 checked length/count，随后检查全量有限因子。
- 图 artifact 另以强摘要绑定 quantizer identity/spec、拓扑和量化 section；节点只保存 tenant、ResourceId、原 FP32 摘要、level 与邻接。打开后与 FP32 authority table 逐点核对。

## 自动验证

自动化覆盖：

- 64/65/128/768/1024 维旋转确定性和范数保持、不同 seed 分离；
- L2/Cosine、零残差规范因子、轴向精确 oracle、非有限值与零 Cosine 拒绝；
- artifact round-trip、错误 spec/seed、payload 篡改、候选预算耗尽和 memory shape；
- registry 重复注册不替换、tenant 隔离、拓扑/量化计数一致和原向量摘要保持；
- `index-ann` 纵向集成以 `min_recall=1.0` 构建 generation，经量化候选后执行 FP32 精排并通过激活门禁；
- workspace all-target check、目标 crate strict Clippy、架构/正式文档和单文件 3,000 行门禁。

所有实现均 `forbid(unsafe_code)`。当前本机结果只覆盖 x86-64 portable scalar，不可表述为 ARM64 原生或 SIMD 通过。

## 未关闭门禁

- 尚未在领域金标与百万级数据上建立 Recall@K、build/query latency、并发重建和失败 generation 不影响 active generation 的完整矩阵。
- 尚未在非 tmpfs 的指定持久 HDD/NVMe 上完成至少 30 对 warm/cold/mixed A/B；不得从 1-bit payload 推导整索引 32 倍或热层 4 倍收益。
- 未实现 AVX2、AVX-512 或 ARM64 NEON。只有 scalar profile 证明热点、差分结果满足冻结误差包络且两种原生架构门禁通过后才可启用。
- Extended 4-bit/7-bit 已由独立 [ADR-0294](adr/0294-extended-rabitq-quantization.md) 和[验证记录](EXTENDED_RABITQ_VERIFICATION.md)交付，不改变本切片格式；分页 range-readable 冷层和 direct approximate top-k 仍是独立后续项目。

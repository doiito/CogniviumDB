# ADR 0279：Rust learned-sparse 推理、加权倒排与混合检索

- 状态：Accepted；按独立可验证切片实施
- 日期：2026-09-24
- 关联：SPLADE、BM25、Hybrid Ranking、模型供应链、x86-64/ARM64

## 背景与判断

SPLADE 能补充 BM25 的词面精确匹配，尤其适合作为 hybrid ranking 的 learned-sparse 通道；它不能替代 dense vector，也不应伪装成现有 lexical `Analyzer`。`Analyzer` 输出字符串 term、position 和 source offset，用于 BM25/phrase；SPLADE 输出模型词表 ordinal 与浮点权重，不具有同样的位置语义。直接令 token ID 等于现有 Analyzer term 会混淆命名空间、评分和迁移。

加权稀疏结果可以复用 tenant 隔离、base+delta、分页 extent、合并读取和发布恢复等倒排基础设施，但文档模型、posting payload 和评分必须独立。默认英文 SPLADE 模型也不能证明中文质量；中文需选择明确支持该语言的模型并在金标集验证。

用户要求 Rust 语言保持不变。因此生产 daemon、推理、tokenization、后处理、索引和查询全部为 Rust。非 Rust 项目只可用于理解算法、生成固定 oracle 或离线差分测试，不成为服务依赖、子进程或网络旁路。

## 决策

### 独立 learned-sparse SPI

在 foundation 层新增对象安全 `SparseEmbeddingProducer` 与不可替换 registry，而不是扩展 `Analyzer`：

```text
SparseModelIdentity
  provider_id + format_version
  model_digest + tokenizer_digest + vocabulary_digest
  output_transform + vocabulary_size

SparseEmbeddingInput
  role: document | query
  UTF-8 text + deadline/resource budget

SparseEmbedding
  sorted unique entries: (term_id: u32, weight: f32)
  model identity + accounted usage
```

输出只接受严格递增且小于词表大小的 ID、有限正权重、受配置约束的 `nnz`；零值被规范移除，重复 ID 在 producer 边界失败而不是隐式求和。document/query 可使用不同图或后处理，但必须绑定同一兼容 identity。SPI 提供 batch shape、预估/实际内存、取消和 deadline 合同。

### Rust 推理边界

新增独立 Rust adapter crate，负责 tokenizer、张量 shape、ONNX 推理调用和 SPLADE 后处理。后处理固定为模型 manifest 指定的变换；经典 SPLADE 文档路径为有限 logits 上的 `log1p(relu(x))`，应用 attention mask 后沿 token 轴 max pooling，再提取非零 vocabulary ordinal。输入名、输出名、dtype、opset、最大 tokens、batch、线程和 execution provider 均由 manifest 冻结。

生产运行时禁止 Python、shell、远程模型 API 和首次请求下载。模型以预置只读 bundle 安装；manifest 逐文件记录相对规范路径、大小、BLAKE3/SHA-256、许可证、模型/tokenizer/vocab identity。open 在创建推理 session 前完成目录边界、symlink、总大小、摘要和 shape 校验。缺失或不匹配时 readiness 明确失败或该可选通道保持 disabled，绝不静默换模型。

Rust adapter 可以使用受版本锁定的 Rust ONNX Runtime binding，但 native runtime 是显式供应链制品：x86-64/ARM64 的版本、哈希、许可证、CPU feature 和动态库搜索路径必须校验。C/C++ API 不暴露到 Engine；项目源码不引入 Python 运行时。若依赖无法满足 Rust 1.98.1、离线构建、双架构和漏洞门禁，则保持 provider unavailable，而不是降级到外部进程。

### 加权 posting 与存储复用

从分页全文实现中抽取 provider-neutral 的 posting page primitives（tenant/field/term ordinal、document ID、weight、source commit），复用页 codec、双 CRC、强摘要、directory、range reader、base+delta overlay、external build 和 full scrub。BM25 positions posting 与 learned-sparse weighted posting 使用不同 record kind/format major，禁止互读。

learned-sparse score 为查询/文档稀疏向量的有限 dot product；累加顺序按 term ID 固定，tie-break 为 Resource ID。权重的磁盘编码首版使用 canonical FP32；FP16/定点压缩只有在分数误差、排名和跨架构 golden 门禁通过后增加新 codec。查询只读取 query `nnz` 对应的 posting extent，并受候选、I/O、内存和 deadline 四类预算约束。

### Hybrid Ranking

BM25、learned-sparse、dense 和 graph proximity 保持独立通道。默认融合使用有界 RRF，因为不同分数尺度不可直接相加；每通道声明候选上限、rank 常数和权重，输出携带通道 provenance。训练/校准后的线性融合是独立版本化 ranker，不复用 RRF 配置。

任一可选通道超时、损坏或模型不可用时，严格模式失败；显式 best-effort 模式可在响应中列明缺失通道，不能静默返回看似完整的结果。tenant、snapshot、policy generation 与 authority 复核规则对所有通道一致。

## 实施顺序

1. 提交本设计、需求和模型供应链门禁。
2. 实现 sparse 类型/SPI/registry、规范验证、确定性 fixture producer 和模型 manifest validator。
3. 抽取加权 posting core，实现 resident oracle 和 paged provider，覆盖 generation/overlay/scrub/备份恢复。
4. 实现 Rust SPLADE adapter、离线 bundle、固定非 Rust oracle vectors 与 Rust-only E2E。
5. 接入 hybrid RRF、API/SDK/explain/provenance，并完成英文及目标中文模型金标评估。
6. 完成双原生、持久磁盘性能、并发和长稳后才允许生产启用。

## 验证门禁

- 模型一致性：tokenizer special token/truncation/padding、mask、logits shape、pooling、稀疏 ID/权重与固定 oracle 比较。
- 鲁棒性：空/Unicode/超长输入、NaN/Inf logits、重复/越界 ID、nnz/batch/token 上限、取消/deadline、OOM 准入。
- 供应链：offline/locked build；无运行期网络；bundle 截断、篡改、symlink escape、错误架构、未知 opset/EP 均失败关闭。
- 索引：resident/paged 与朴素 dot-product oracle 一致；base+delta/delete/replay/restart/full scrub/故障发布不丢失旧 generation。
- 检索：BM25、sparse、dense、graph 单通道与 RRF 的候选/分数/provenance 可解释且稳定；跨 tenant/snapshot 不泄漏。
- 质量：目标语种金标集报告 Recall@k、MRR/nDCG 和相对 BM25/dense/hybrid；未测语种不得声称提升。
- 平台/性能：Rust 1.98.1；原生 x86-64/ARM64；持久磁盘报告 tokenize/infer/postprocess/index/query 的 P50/P95/P99、RSS、I/O 和吞吐。

## 不采用的方案

- 不把 learned-sparse 塞入 lexical `Analyzer` 或 BM25 term namespace。
- 不将 Python 服务、命令行程序或远程推理纳入生产请求路径。
- 不在首次查询下载模型，不接受未绑定 digest 的缓存目录。
- 不以英文 SPLADE 默认模型宣称中文效果。
- 不直接相加未经校准的 BM25、sparse 和 dense 原始分数。

## 当前完成判定

本 ADR 只冻结设计。只有 Rust 推理、加权索引、hybrid 集成、模型供应链、双架构和质量/性能证据全部完成后，learned-sparse 才能标记为生产完成。

截至 2026-09-25，独立SPI/registry、对象安全batch、Rust SPLADE max-pooling、摘要绑定离线bundle、受治理ONNX Runtime adapter、resident/分页加权posting base+delta、四文件artifact、External sparse build、Engine generation/同步/重启/查询生命周期已实现。ADR-0293进一步交付启动预付资源的有界session pool、FIFO公平/队列上限/同deadline/RAII归还，以及在线与catch-up连续upsert切批。检索使用不接收原始分数的有界RRF：BM25/dense/learned-sparse先生成图种子，graph proximity独立排名后再做四通道融合；`strict | best_effort`模式显式约束已激活可选通道的缺失语义。详见 [learned-sparse foundation 验证](../LEARNED_SPARSE_FOUNDATION_VERIFICATION.md)。尚无真实模型全生命周期E2E、native allocation/RSS、双原生目标语种质量与物理磁盘性能证据，因此本项仍为`Partial`。

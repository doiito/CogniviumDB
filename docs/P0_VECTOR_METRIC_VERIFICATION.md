# P0 向量距离与归一化验证

- 日期：2026-09-25
- 设计：[ADR-0289](adr/0289-complete-p0-vector-distance-semantics.md)
- 范围：L2-square、Inner Product、角色化单位归一化、图 ANN、分页精确扫描与量化失败关闭
- 结论：软件功能证据通过；物理 HDD 与原生 ARM64 性能认证仍开放

## 实现边界

`vector-metric` 是统一数值信任边界。L2-square 返回平方距离；Inner Product 对图候选层返回负点积，
对公开排名返回点积。`none | on_write | query_time | on_write_and_query` 四种策略区分持久向量与查询向量角色，
双曲 metric 拒绝欧氏单位归一化，零向量在 Cosine 或任何实际归一化路径失败关闭。

ANN 的 buffered build、delta apply、图构建和 FP32 authority table 保存相同 prepared bits；查询在候选遍历前准备一次，
候选层与精排使用相同坐标。分页 buffered/external build、overlay、range scan 和 candidate rerank 使用同一合同；查询临时
buffer 在首个 artifact I/O 前计入 query-memory reservation。little-endian 页扫描对 L2-square 与 Inner Product 使用各自的
单统计量零分配 kernel，不执行双曲通用路径中无关的范数和差分计算。

图 writer 使用 v3 header 持久化 metric、曲率和 normalization；v1/v2 reader 映射为 `none`。分页 config digest、data
metric tag 与 external-run v1.2 header 绑定新语义。未知 tag、非单位 on-write artifact 和配置错配均失败关闭。
现有 1-bit 量化后端未证明新增 metric 或通用 normalization 语义，因此在 build/memory admission 前显式拒绝。

## 自动化证据

- 解析值覆盖 L2 `5`、L2-square `25`、Inner Product ordering `-16` 与 score `16`；scalar 与页字节 score 逐 bit 对拍。
- 四种角色策略、幂等 prepared 输入、零范数、双曲非法组合及 persisted unit-norm 复核通过。
- 图完成新增 metric 的 build/open/search/verify、prepared digest、v1/v2 兼容和 v3 round-trip。
- ANN 完成新增 metric、非默认 normalization、Recall@K 激活、exact rerank 与 delta 路径。
- 分页 provider 完成 external build、verified range reopen、exact scan、overlay apply、重开验证及 scratch header golden。
- 量化 provider 对 L2-square、Inner Product、Poincaré、Lorentz 和非默认图 normalization 在准入前拒绝。
- `cargo test --workspace`、`cargo clippy --workspace --all-targets -- -D warnings`、架构与正式文档门禁通过。
- Rust 源文件最大 2,819 行，低于单文件 3,000 行硬门禁。

## 持久盘 production smoke

最终原始报告：[2026-09-25-p0-vector-metrics-optimized.json](performance-reports/2026-09-25-p0-vector-metrics-optimized.json)，
SHA-256 `049c6b2107337e60a873fa221b5b1952c0f335d4a96ac0a84799e7ea3142a687`。production profile，3,000 个
128 维向量，每个 metric 30 次完整 tenant warm scan；数据和报告都位于 `/dev-data` 的持久 ext 文件系统，未使用
`/tmp`、tmpfs 或 ramfs。每次扫描读取约 1.624 MiB verified range，read amplification 约 1.00004。

| metric | normalization | P50 | P95 |
|---|---|---:|---:|
| Cosine | none | 0.772 ms | 1.661 ms |
| L2 | none | 0.770 ms | 0.833 ms |
| L2-square | none | 1.007 ms | 1.080 ms |
| Inner Product | none | 0.918 ms | 1.009 ms |
| Inner Product | on-write-and-query | 0.912 ms | 1.158 ms |
| Poincaré | none | 1.836 ms | 1.892 ms |
| Lorentz | none | 1.753 ms | 2.747 ms |

专用页扫描前的诊断报告
[2026-09-25-p0-vector-metrics.json](performance-reports/2026-09-25-p0-vector-metrics.json)记录 L2-square/Inner Product
P50 为 1.381/1.512 ms；移除无关统计量后分别为 1.007/0.918 ms。两轮不是交错配对样本，只作为实现选择的诊断证据，
不作为稳定收益承诺。

## 未关闭的发布门禁

本机是共享 x86-64 WSL2 Virtual Disk，报告的 physical read bytes 为零，计时窗口是 warm page cache；3,000 条规模只属于
smoke。它不能认证物理机械盘 cold/warm/mixed 延迟、并发维护 P99、原生 ARM64 性能或领域 Recall/NDCG。当前没有证据支持
为该路径启用手写 SIMD、Direct I/O 或 `io_uring`；专用单统计量 kernel 已保留稳定 portable authority，后续只有在 x86-64
与 ARM64 原生差分、精度和端到端收益同时通过时才增加硬件 kernel。上述门禁未关闭前，组合需求维持 `Partial`。

复现时将 `COGNIVIUM_VECTOR_METRIC_HDD_ROOT` 和尚不存在的 `COGNIVIUM_VECTOR_METRIC_HDD_REPORT` 指向持久盘，设置可选的
`COGNIVIUM_VECTOR_METRIC_DOCUMENTS/DIMENSION/PAGE_BYTES`，再执行
`cargo test --locked --offline --profile production -p cognivium-index-vector-paged performance_tests::persistent_vector_metric_exact_scan_profile -- --ignored --exact`。

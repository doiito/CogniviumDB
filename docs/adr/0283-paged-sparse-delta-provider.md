# ADR 0283：learned-sparse 分页 base、resident delta 与 Provider 边界

- 状态：Partial；base+delta、buffered/range Provider与Engine在线生命周期已实现，External构建路径仍开放
- 日期：2026-09-24
- 关联：ADR-0279、ADR-0282、IndexProvider、ArtifactStore、ResourceBudget

## 决策目标

分页 learned-sparse generation 必须在不把 base postings 或 document 表全量载入内存的前提下，提供与 resident oracle 相同的 current-snapshot 语义。实现拆成不可变 `PagedSparseBase`、独立 `SparseDeltaOverlay`、组合 `PagedSparseIndex` 和后续 `IndexProvider` adapter；格式读取、delta 状态、生命周期适配不得合并为单一大文件。

通用层使用独立强类型 `SparseIndexQuery`、`SparseDocument` 和 `SparseMutation`；不得把 vocabulary ordinal/weight 编码进字符串 fields，也不得在 index 内部重复执行模型推理。`Index`、`MutableIndex`、`IndexBuilder` 与 `IndexProvider` 分别提供 sparse query、受治理 apply、typed ingest 与 build-memory 扩展点；未实现者必须稳定返回 unsupported/contract-required，不能静默转入 generic fields。运行时的 build/apply 内存门禁和健康熔断必须同样覆盖这些扩展点。

## 状态与原子 apply

overlay 保存连续 watermark、按 `(tenant, ResourceId)` 排序的 change map、按 `(tenant, term_id)` 排序的 weighted postings、有效文档/稀疏项总数和真实 resident bytes。每个 change 同时保存首次触达时从 base document 目录读取的 source commit/entry count/digest，以及当前 replacement；delete 以 `current=None` 表示，不能删除 change 记录后重新暴露 base。

一个 commit 必须严格等于当前 watermark 加一。批次先拒绝重复 document key，再在影子 overlay 中完成模型身份、term 全序、有限正权重、base membership、文档数、稀疏项数、changed document 数、overlay posting 数和 resident bytes 校验；全部成功后一次替换 live `Arc`。失败、deadline、I/O 错误、容量拒绝或 panic 前不得改变 live watermark。`Noop` 推进连续 watermark，但不产生 document I/O。

首次触达某 key 时只按需读取一个 document 目录叶页。后续 commit 复用已保存的 base witness，不重复读取。base witness 的 digest 不用于重建原始 embedding；它用于成员/计数证明和后续 scrub。upsert payload 始终来自已经绑定同一 `SparseModelIdentity` 的 Rust inference 输出。

## 查询组合

查询先验证 identity、query nnz、limit 和 current watermark，再从共享父池预留最坏目录页、单 extent、解码 posting、候选 score map 和结果内存。查询持有一个不可变 overlay `Arc` 快照：

1. 对每个 query term 按需读取 base term 叶和连续 posting extent；change map 中出现的任何 document 均遮蔽 base posting。
2. 读取同 term 的 overlay posting，并与未遮蔽 base 使用相同 f64 累加器。
3. 每个唯一 ResourceId 在 map 增长前同时检查 provider/caller候选上限，成功完成后只扣一次 caller candidate budget。
4. source commit 在同一 document 的全部 term 间必须一致；最终有限正 f32 score 降序、ResourceId 升序。

同一查询不得先调用 base search 再二次融合，因为那会提前扣候选预算、截断 top-k 并破坏遮蔽语义。组合扫描必须发生在截断之前，并由 resident base+delta oracle 逐 bit 对照。

## 内存、I/O 与降级

overlay 的 retained memory 使用共通 `MemoryEstimator` 风格 checked 公式覆盖 BTree 节点、键字符串、embedding entries 与 posting vectors；配置同时限制 changed documents、overlay entries/postings 和 resident bytes。query reservation 与 overlay retained owner 分离，均可挂到共享父池。

document lookup、term lookup 和posting extent共用一次请求的 caller/provider累计 I/O budget；deadline在每次目录下降、extent和 posting 批次边界检查。达到 overlay 任一硬上限时 apply 明确返回可识别容量错误并保持旧状态，调度层据此请求 shadow rebuild；不能清空 overlay、静默遗漏更新或返回 base-only 结果。

## Provider 接入门禁

provider adapter必须使用现有 provider-neutral learned-sparse query/document/delta 类型，绑定 descriptor/config/generation/manifest，声明 `DeltaAware`、delete 与实际可证明的 pre-filter 能力，并实现 build/open/apply/query/statistics/verify/scrub。完整生命周期接入前仍须补齐：

- buffered 与 External builder 共享相同 canonical projector；
- building→ready→active 发布、重启 reconcile、reader pin、backup/restore 与损坏隔离；
- apply error/panic/独立进程退出矩阵；
- x86-64/ARM64 互产互读和物理持久盘 cold/warm/mixed 证据。

截至 2026-09-24，`PagedSparseIndex`已实现连续 commit、首次触达的分页base witness、update/delete/insert/noop、base遮蔽、overlay posting重建、影子校验后Arc CAS发布、caller/provider双I/O预算、共享父池retained/staging内存所有权、容量降级、current snapshot查询，以及与resident oracle逐bit对照。内存或I/O准入失败发生在相应读取/发布前，旧watermark保持不变。provider-neutral强类型查询/文档/mutation合同、capability，以及 runtime sparse build/apply内存治理转发也已交付；resident oracle与分页实现复用这些合同，不再各自定义同名载荷。

当前buffered/range adapter已按[ADR-0284](0284-learned-sparse-provider-adapter.md)接入通用SPI，完整语义scrub已按[ADR-0285](0285-learned-sparse-full-semantic-scrub.md)交付；External build与Engine generation激活/恢复仍未完成，不得宣称完整生产生命周期。

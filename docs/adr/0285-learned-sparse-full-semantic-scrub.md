# ADR 0285：learned-sparse 全量语义 scrub

- 状态：Complete
- 日期：2026-09-24
- 关联：ADR-0282、ADR-0283、ADR-0284、`IndexIntegrityDepth::FullArtifact`

## 问题

分页 learned-sparse Provider 已能重算四个文件的 BLAKE3，但强摘要只能证明发布后的字节没有变化，不能单独证明 term directory、posting extent、posting page 与 document directory 在首次构建时就是同一个逻辑数据集。Engine generation 自动激活、恢复和备份认证前，必须提供受资源约束的完整交叉验证；否则 scrub 只能保持 `Structural`。

## 决策

新增独立 `semantic_scrub.rs`，格式 codec、查询和 Provider adapter 不复制 scrub 算法。term/document directory 提供按叶顺序访问的 callback API；每次只解码一个有界叶页，不公开内部 root 表，也不把整个目录复制成第二份集合。

scrub 分两遍：

1. 通用 artifact scrub 顺序读取四文件，验证 Manifest、文件长度和完整 BLAKE3。
2. 稀疏语义 scrub 重读两个目录叶和全部 posting extent。它验证目录全序与连续 extent、term 小于模型词表、posting 页 CRC/链/ordinal/identity/fence、posting 的 `(tenant, resource)` 必须存在于 document directory、source commit 必须相同、同一文档的 term 严格递增，以及 document 的 entry count 与 canonical `(term_id, f32 bits)` BLAKE3。

term directory 的规范顺序是 `(tenant, term_id)`，因此同一文档的 posting 会按 term ID 顺序到达。实现为每个文档保留一个增量 BLAKE3 状态、最后 term 和已见计数，不保留全部稀疏向量。最终逐文档核对摘要和计数，并核对 metadata 的 document/term/posting/page/entry 总数。

## 资源合同

语义 pass 在第一次读取目录叶之前，依据已验证 metadata 的实际 document count 和配置中的 tenant/resource 最大长度，计算保守内存上界并从共享 `PagedSparseQueryMemory` 一次预留。上界覆盖有序 map key、document witness、增量哈希状态、一个 term leaf、一个 document leaf和一个最大 posting extent。任何整数溢出、地址空间不适配或一字节不足必须在语义 payload 读取前失败。

语义读取使用 caller 的同一 deadline 和 I/O budget，并设置 provider 上限为 `terms + documents + postings` 的精确文件长度之和。报告的 `checked_bytes` 包括强摘要 pass 与语义 pass 的实际逻辑读取字节；`checked_pages` 是成功解码并交叉验证的 term leaf、document leaf和posting page总数。失败不返回部分认证。

## 完成条件

- 正常四文件 artifact 返回 `FullArtifact`；内存构建但未发布的 handle 仍只能返回 `Structural`。
- 目录叶、extent、page chain、term、resource、commit、weight、document count 或document digest任一不一致都 fail-closed。
- I/O、deadline和共享内存一字节不足均可复现，旧 index 水位和 overlay 不变化，reservation 在返回后归零。
- 空 artifact、零 entry 文档、多 tenant、多页 extent 和 base+delta handle 均有测试；scrub 只认证 immutable base，报告 entry 使用 base document count，不把尚未持久化 overlay 伪装成 artifact 证据。
- 文件继续保持 3000 行以内；全工作区测试、strict Clippy、production build、正式文档和本机架构门禁通过。

Engine learned-sparse generation 接入必须等待本 ADR 的 `FullArtifact` 门禁完成；模型质量、External build、物理 HDD 与双原生性能仍是独立门禁。

截至 2026-09-24，单叶目录遍历、全posting extent/page链验证、每文档增量摘要、metadata总量守恒、共享内存预准入和双遍I/O计量均已实现。自动化测试覆盖正常`FullArtifact`、所有文件摘要均合法但document/posting语义漂移、内存一字节不足和I/O一字节不足；未发布的内存handle继续只报告`Structural`。

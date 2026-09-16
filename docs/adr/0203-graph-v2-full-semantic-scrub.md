# ADR-0203：图分析 v2 全页语义 Scrub

- 状态：Accepted（已实现）
- 日期：2026-09-16
- 关联：ADR-0192～0197、0200、0202

## 问题

range-open 只读取并验证四个数据文件的 header、footer 和 resident root；通用 FullArtifact scrub 会重新计算 Manifest 与每个完整文件的
BLAKE3，但单独的强摘要不能证明每个数据页仍满足领域格式。攻击者、迁移错误或有缺陷的写入器可能同时生成自洽的 CRC/摘要和非法
ordinal、route、continuation、CSR/CSC 或结果行。把 root 交叉检查称为全语义 scrub 会留下错误的完整性承诺。

scrub 又是 HDD 顺序维护工作负载，不能按 vertex 或 result row 做随机点查。实现必须复用已有 extent 合并读取、codec registry、
encoded/decoded CRC 和领域 decoder，并在读第一字节前冻结最坏 I/O 上界。

## 决策

1. `FullArtifact` 保留通用 Manifest/file BLAKE3 全量验证，随后对 vertices、topology、scores、memberships 的全部 data route 做一次领域解码。
   两层验证职责不同，任一失败都返回失败，不降级为 root-only 成功。
2. 每个 range reader 提供内部 `verify_data_pages`，复用查询同一 decoder 与 route/header/fence 校验：vertices 验证连续 ordinal 与 identity；
   topology 分别顺序扫描 CSR、CSC，验证方向、continuation、integer codec、Claim 与边界；results 验证 job/tenant/kind、route ordinal、
   tenant fence、连续行和有限浮点值。空 route 是合法的零读取结果。
3. semantic reader 只保留单页解码对象和既有 root，不收集顶点、边或结果。Topology visitor 丢弃邻接回调；result visitor 的 `take=0`，
   因而不构造返回行集合。
4. scrub 在任何文件读取前，用与 `ExtentReader` 相同的 cache-window 状态机对 header/payload 读取序列做无 I/O 预演，预检
   `manifest total bytes + planned semantic backend bytes`。预演必须与实际 receipt 逐次守恒，所有加法使用 checked arithmetic。
   通用 hash 按实际文件字节逐块扣减预算；每个语义文件完成后立即按实际 backend bytes 扣减并检查共享 deadline。
5. semantic receipt 的页数和记录数必须分别等于四个 root/file layout 的声明；最终报告页数仍包括 data 与 root 页，checked bytes 只报告
   完整文件摘要覆盖的逻辑字节，避免把重复维护读取伪装成 artifact 大小。

## HDD、压缩与 SIMD

route 按物理 offset 全序读取并交给 `ExtentReader` 合并相邻页，不为 scrub 引入 per-row seek。Raw/LZ4/Zstandard 和 encoded/decoded CRC
完全复用生产 page runtime；CRC runtime 仍可在 x86-64 选择 PCLMUL、在 little-endian ARM64 选择 CRC 指令，缺少能力时走 portable 实现。
scrub 不单独增加 `io_uring`、Direct I/O 或新的 SIMD 路径，只有真实物理 HDD 双架构 A/B 证明收益且不改变故障语义后才能启用。

## 验证门禁

- 非空六文件持久 generation 重开后执行 FullArtifact scrub，四种数据页均被语义访问，报告 totals 与 control plane 一致。
- 空图 scrub 成功且不伪造 data page 读取。
- I/O 预算 exact-minus-one 在任何 scrub 读取前失败；执行中 deadline、CRC、codec、route 和领域损坏失败关闭。
- Raw/LZ4/Zstandard、x86-64/ARM64 producer-consumer golden 保持相同结果；性能证据只能来自持久非 tmpfs 路径，物理 HDD 结论必须另行认证。

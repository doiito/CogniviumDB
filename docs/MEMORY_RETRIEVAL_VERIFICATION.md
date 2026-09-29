# 版本化 Agent Memory 检索验证记录

- 日期：2026-09-12
- 设计：[ADR-0086](adr/0086-versioned-memory-retrieval-indexes.md)
- 本地平台：Linux x86-64；源码、构建、测试与 E2E 临时根均位于 `/dev-data`
- 状态：功能纵向切片完成；目标介质性能与本提交原生 ARM64 证据开放

## 已实现边界

Memory wire 兼容追加可选 `event_time`，并新增固定 snapshot/effective-time 的联合 search。历史 authority 来自 `memory_versions` 的半开 system interval；current 快路只能在 durable head 使用。删除、tenant、TTL、agent、kind、event-time 与 Unicode text predicate 都在候选后由同一 authority executor 复核，limit 只在完整匹配和确定性排序后应用。

索引层使用独立 `Domain::Memory` 与两个逻辑 ID：`memory-fulltext` 接受 FullText Provider，`memory-temporal` 接受 Scalar Provider。唯一 Memory delta 投影服务于启动、commit、catch-up、shadow build、activate/rollback、restart、backup、lease 与 reclaim。planner 对 text、agent/kind 和 event-time 候选执行稳定有界交集；任一路错误、stale watermark、错误 domain、预算或可能截断都会丢弃整个计划，从 authority 起点重新执行。历史 snapshot 始终明确扫描，不把 current index 冒充历史证明。

公共面已同步 `POST /v1/memories/search`、OpenAPI、Rust/Go/Java helper 和 C ABI operation 14。C ABI minor 为 1，原 operation 1～13 数值不变。trace 提供两个 generation/watermark、各候选数、交集、authority examined/matched、过期过滤和低基数 fallback reason；metrics 提供累计搜索、计划、回退、候选、权威复核和 deadline/budget rejection。

## 已执行证据

当前本地 revision 已通过：

- strict workspace Clippy（all targets，warnings denied）；
- workspace all-target tests：root 118 passed、5个显式性能用例ignored，其余workspace crate全部通过；
- production workspace all-target build；
- Memory 定向测试 21 项，包含历史/TTL/text/time、联合索引、持久 BM25/Scalar generation、activate/rollback/restart、wrong-domain 与截断回退；
- Rust/Go/Java SDK contract 与同一 production 服务 E2E；
- C11/C++17 header、ABI manifest、symbol allowlist、shared/static link、ASan/UBSan；本地 ptrace 环境未运行 LSan，因此不宣称本地泄漏扫描通过；
- 完整 HTTP E2E：current 联合索引、历史 authority scan、重启后持久 generation、离线 verify；`TMPDIR` 明确设在仓库 `/dev-data/.../target/e2e-tmp`，没有使用 `/tmp`/tmpfs；
- architecture 与 formal-doc 门禁；`engine/indexes.rs`、`engine/indexes/memory.rs`、`engine/memory.rs` 分别低于 3,000 行。

## 架构与介质结论

CI 使用独立 `ubuntu-24.04` x86-64 与 `ubuntu-24.04-arm` 原生 ARM64 quality job，在两个架构运行相同 fmt、架构、正式文档、strict Clippy、全量测试、production build、SDK/ABI、故障与 HTTP E2E。当前本地系统没有 ARM64 GNU/musl compiler 与 sysroot；已有 cross-check 在 C/汇编依赖构建阶段因缺少 ARM NEON header、x86 assembler 解析 ARM 汇编而停止。这个环境结果既不是 CogniviumDB 源码失败，也不能关闭原生 ARM64 硬门禁。

本轮 HTTP 与重启测试使用非 tmpfs 持久虚拟 ext4，证明真实文件发布、WAL 恢复和索引重开路径；current Memory 查询由 resident index 与 resident authority 执行，因此它不是 HDD query latency 证据。opt-in production 基准在同一持久根执行真实BM25 artifact build/publish/open，再对warm resident authority scan与索引路径执行30对交替样本；每批16次查询且每次均与scan结果及顺序对拍。

首份10k smoke暴露BM25每次查询重建完整live-document map的问题：indexed相对scan平均慢872.61%，该结果保留在`2026-09-12-memory-search-10k-smoke.json`，没有选择性删除不利证据。将tenant文档数/总长度改为build/open时派生并在verify校验后，第二份10k报告平均改善43.60%；继续让大规模持久BM25在候选≤1%（最多1,024）时直接进入完整authority复核，最终10k平均改善97.50%。

首份100k最终报告`2026-09-12-memory-search-100k-final.json`中，scan/indexed每16次查询的P95分别为374.573/7.994 ms，P95加速46.86倍；索引authority examined为100/100,000（0.1%）。它也暴露build admission过度保守：Provider实际used约470.94 MB，而声明peak约27.51 GB，因此必须显式配置32 GiB子池。该不利证据继续保留。

ADR-0087把BM25构建拆成caller input、累积builder、单文档Analyzer scratch和artifact四类同时存活对象，消费builder树形成Base，并收紧有证明的Unicode token上界；ADR-0088再让Scalar Builder直接持有未发布候选，按document/exact/ordered/interval逐结构计量，不再克隆完整delta输入。默认配额报告`2026-09-12-memory-search-100k-default-memory-final.json`在默认4 GiB父池/2 GiB Provider子池中顺序完成BM25 build/publish/open与Scalar build。Provider peak为1,666,429,632 bytes、used为470,941,184 bytes，较旧声明peak下降93.94%，零拒绝、零合同违反；BM25/Scalar实际驻留分别为138,959,936和331,967,856 bytes。

新报告scan/indexed P95分别为344.533/7.839 ms，P95加速43.95倍。artifact仍为19,603,107 bytes，build/publish/open约0.862/0.455/0.279秒；相对旧报告build无回退，查询结果BLAKE3摘要相同。构建阶段记录19,615,744 bytes physical write；query physical I/O为零，仍只证明warm resident CPU路径。报告新增Manifest摘要，便于未来跨架构逐字节消费门禁。1m、低选择率P99、受控cold cache、并发干扰与目标物理机械盘报告仍未完成。

CRC/压缩继续复用版本化共通注册表、portable/hardware runtime 选择、Raw/LZ4/Zstandard 与跨架构稳定格式。没有为 Memory 路径新增手写 SIMD、`io_uring` 或 Direct I/O：current search 不读盘，尚无目标介质 A/B 证明增加后端复杂度能带来收益。只有相同字节/错误/内存/发布语义和 x86-64、ARM64 目标 HDD 数据同时达到 ADR 阈值，才允许改变默认内核或 I/O 后端。

## 保持开放的生产项

- 1m选择性、低选择率、超预算、并发写入/rebuild/checkpoint/backup干扰与长期P99；1m external/分区全文构建；
- 物理 HDD cold/warm startup、artifact build/open、backup、恢复与故障注入；
- 当前 revision 的两种原生架构完整 CI 与双向持久制品消费；
- query-local scratch 接入全进程父内存 reservation；
- TTL reaper已由[ADR-0103](adr/0103-bounded-durable-memory-ttl-reaper.md)及其[验证记录](MEMORY_TTL_REAPER_VERIFICATION.md)续接完成；feedback/显式巩固核心由[ADR-0330](adr/0330-durable-memory-feedback-and-consolidation.md)及其[验证记录](MEMORY_FEEDBACK_CONSOLIDATION_VERIFICATION.md)续接。其规模、故障、物理盘和双原生发布门禁仍开放；法规擦除、legal hold的外部运营闭环与backup删除追踪也仍开放。

因此需求矩阵中的 durable Agent memory、性能、HDD、平台兼容和安全治理仍为 `Partial`，没有以功能完成掩盖未运行的非功能门禁。

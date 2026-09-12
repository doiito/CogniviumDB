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

100k最终报告`2026-09-12-memory-search-100k-final.json`中，scan/indexed每16次查询的P95分别为374.573/7.994 ms，P95加速46.86倍；配对平均降低97.81%，95% bootstrap区间约-97.85%～-97.78%。索引authority examined为100/100,000（0.1%），通过ADR的≥5倍和≤20%门槛。19.60 MB artifact的build/publish/open约0.914/0.410/0.279秒，构建阶段记录约19.62 MB physical write；query physical I/O为零，仍只证明resident CPU路径。

100k还暴露build admission过度保守：provider实际used约470.94 MB，而估算peak约27.51 GB，因此报告显式配置32 GiB provider子池，不能外推为默认2 GiB配置通过。1m、低选择率P99、受控cold cache、并发干扰与目标物理机械盘报告仍未完成。

CRC/压缩继续复用版本化共通注册表、portable/hardware runtime 选择、Raw/LZ4/Zstandard 与跨架构稳定格式。没有为 Memory 路径新增手写 SIMD、`io_uring` 或 Direct I/O：current search 不读盘，尚无目标介质 A/B 证明增加后端复杂度能带来收益。只有相同字节/错误/内存/发布语义和 x86-64、ARM64 目标 HDD 数据同时达到 ADR 阈值，才允许改变默认内核或 I/O 后端。

## 保持开放的生产项

- 1m选择性、低选择率、超预算、并发写入/rebuild/checkpoint/backup干扰与长期P99；100k默认2 GiB build admission估算收敛；
- 物理 HDD cold/warm startup、artifact build/open、backup、恢复与故障注入；
- 当前 revision 的两种原生架构完整 CI 与双向持久制品消费；
- query-local scratch 接入全进程父内存 reservation；
- TTL reaper、巩固/反馈状态机、法规擦除、legal hold 与 backup 删除追踪。

因此需求矩阵中的 durable Agent memory、性能、HDD、平台兼容和安全治理仍为 `Partial`，没有以功能完成掩盖未运行的非功能门禁。

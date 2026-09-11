# ADR 0073：父级治理的流式目录内存与派生统计

- 状态：Implemented；真实物理 HDD 与原生 ARM64 性能认证待外部环境
- 日期：2026-09-11
- 关联：ADR-0048、0059、0068～0072；HDD 分级目录、全进程预算、capacity/generation 扫描

## 背景与问题

ADR-0072 已把 `storage-local` 的 filesystem metadata 接入同设备 governor，并把 generation 从重复目录扫描收敛为一次扫描；但共通扫描仍返回包含全部 name、path 和 file type 的 `Vec`。默认允许 100,000 entries，这部分 heap 没有父级 reservation。capacity、maintenance metrics 和 generation 只需要折叠统计，却仍为全部条目建立集合；在短目录上也发生不必要的扩容，在大目录上会绕过全进程硬预算。

不能简单把所有生命周期扫描改为边读边 rename/unlink。启动恢复必须先完整验证 Manifest authority、目录总量、entry 类型和 quarantine 总量，才允许 orphan mutation；修改正在迭代的目录还会引入不稳定的 `readdir` 语义。也不采用逐条目一次 governor permit，它会把热目录的调度原子成本放大；不以持久 capacity ledger 跳过恢复重建，因为 ledger 本身需要新的 crash authority、reservation 和 publication 协议。

目标是让只需派生值的扫描保持单遍、`O(1 quantum)` 临时内存，让必须完成全目录 preflight 的生命周期集合显式计入进程父池，同时不增加 HDD 目录遍数、不改变文件格式或同步强度。

## 决策

### 两种扫描原语

`metadata_io` 提供同一个受 entry limit 与 64-entry I/O quantum 约束的内部 scanner，并在每个 permit 释放后把该 chunk 交给纯读取 visitor：

- `try_fold_directory_bounded`：visitor 只派生计数、字节、最大 generation 或正确性摘要；任一时刻只保留一个 chunk，空间为 `O(64)`；
- `collect_directory_bounded`：仅供必须“全量验证后再 mutation/排序”的启动协调与 quarantine purge，返回不可复制的 charged collection；其 reservation 与集合同时释放。

visitor 在 metadata permit 之外执行，避免 visitor 内部的 file metadata 再次准入时与 `max_inflight_operations=1` 自锁。它不得执行 namespace mutation；调用方如果在 callback 中返回错误，之前只允许改变局部 accumulator。entry limit 在向 visitor 交付第 `limit + 1` 项之前失败。

capacity 与 maintenance metrics 使用流式 fold，并逐项在 permit 外取得 no-follow length；generation 只读取 name/type 并流式求最大值。它们不再构造全目录集合。startup/reclaim 继续使用 charged collection，保留完整 preflight、确定排序及之后的 rename/unlink。

### 保留表示与文件名上限

扫描条目只保留 `OsString name + FileType`，不保存可由固定父目录与 name 重建的重复 `PathBuf`。storage namespace 的文件名硬上限为 255 bytes；超限、非 UTF-8、symlink、special entry 与未知 managed name 均 fail closed。路径 join 只在消费当前条目时产生短寿命对象，不随目录规模保留。

流式 chunk 在读取前按固定 slot、最大文件名和保守 allocator overhead 预留；collection 在 directory iterator 推进前按配置的最大 entries 预留最坏 retained estimate，并使用 checked arithmetic/`try_reserve_exact`。底层标准库或 libc 的单个目录记录属于固定量子内的短寿命执行开销；本账本描述应用持有的 allocation estimate，不冒充 RSS、内核 dentry cache 或 cgroup 总内存。

### 父级内存域与配置

`LocalStorageConfig` 增加 `metadata_scan_memory_hard_bytes`，默认 64 MiB。配置校验根据 `max_directory_entries` 和 255-byte name policy 计算完整 charged collection 的最坏 estimate；配置不足在创建数据库目录前返回 `INVALID_STORAGE_CONFIG`。不能通过配置一个无法容纳自身最大目录的局部 cap，把确定的恢复失败推迟到重启时。

`StorageResources` 增加显式 metadata memory domain；Engine 从同一 `ResourceGovernor` 父池派生该 child，isolated 模式把 memtable、columnar 和 metadata 上限全部纳入根上限。兼容构造器若复用同一个账户，必须校验组合最坏额度，不能让满 memtable 阻塞其自身必需的 flush/recovery metadata。

metadata pool 公开 used/peak/limit/rejections 到 storage maintenance snapshot、Engine metrics 与 HTTP metrics。拒绝统一映射为 retryable `STORAGE_METADATA_MEMORY`；任何 error/unwind 后 used 回到调用前，collection 被持有期间则保持计费。

### HDD 与故障语义

- generation/capacity 仍各为一次目录扫描，本 ADR 不通过增加第二遍扫描换内存；后续若合并两者，应使用 operation-scoped inventory，并独立证明并发/失效语义。
- lifecycle 的完整 preflight、排序、recovery-seal-before-GC、双目录 rename sync 和 purge directory sync 不变。
- memory admission 在推进对应目录 quantum 或分配 collection 前完成；拒绝不得创建、rename 或删除 namespace。
- 本 ADR 不引入 persistent capacity ledger，不缓存可用空间，不改变 `max_storage_directory_bytes` 的保守峰值公式。持久 ledger 只有在能从 Manifest/orphan/staging 重建并覆盖所有同时占盘任务时才可另行设计。

## 验证门禁

- 0、1、64、65、128、129 entries：stream fold 与 collect 的 name/type oracle、entry-limit 边界和精确 metadata quantum 一致；stream 峰值不随总 entry 数增长，collection 峰值由配置上限决定并在 drop 后归零。
- 最大 255-byte、256-byte、非 UTF-8、symlink 与 special entry；所有 size/count/memory estimate checked arithmetic，配置不可能值在目录创建前拒绝。
- 占满 metadata pool 时，stream/collect 在 iterator 推进或 namespace mutation 前返回 `STORAGE_METADATA_MEMORY`；释放竞争额度后同一数据库无需重启即可重试；错误与 panic 不泄漏 reservation。
- capacity/generation 的结果与原集合算法逐项对拍；130 个 future orphan 仍只扫描一次。startup old/new authority、总目录限制、orphan、quarantine、purge、lease、space backpressure 和 backup 文件集不变。
- 全 workspace、fault/process、旧格式、六组 HTTP E2E、正式文档、单文件 3,000 行门禁通过；原生 x86-64/ARM64 执行相同功能和计量测试。

## 性能裁决

在持久文件系统以 production profile 对相同 governed collect 与 stream fold 做 0/64/4,096 entries、至少 30 对交替 warm 样本。两臂使用相同 governor、entry limit、name/type 摘要和 metadata quantum，报告 latency、进程/physical I/O、collection/stream peak reservation。该对照裁决应用分配与折叠成本，不宣称 cold HDD 收益。

若 streaming 在 4,096 entries 出现稳定超过 5% 的 CPU/latency 回归，先检查 callback、chunk move 和摘要工作是否对称；不得退回未计费全目录 `Vec`。真实物理 HDD 仍需 cold/warm、并发前台与维护、长目录和长期 GC 债务认证；本 ADR 不启用 `io_uring`、Direct I/O、mmap、新压缩或新 SIMD。

## 非目标

本 ADR 不实现 HDD 页级分级逻辑目录、持久 capacity ledger、全进程 State/index/query 内存治理，也不改变 Manifest/Base/Run、CRC、codec、page/extent 或 WAL 格式。

## 实施证据

设计提交为 `bb825a0`，实现提交为 `af0d8e986945fcf5d07b024ffa77fc82865c974b`。持久 ext4 production A/B、逐样本数据、内存峰值、SHA-256、功能/故障门禁与严格限定见 [Storage 目录内存治理验证记录](../STORAGE_DIRECTORY_MEMORY_VERIFICATION.md)。100,000-entry 配置下 collect/stream 的峰值 reservation 为 31,920,464/20,416 B；4,096 个实际条目的 stream 平均延迟变化为 +0.93%，95% 区间约 -0.005%～+1.71%。

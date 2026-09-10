# ADR 0067：页 Codec Session/Scratch 全局内存准入

- 状态：Implemented；本机功能/质量门禁通过，目标物理 HDD 与原生 ARM64 性能门禁待外部环境
- 日期：2026-09-11
- 关联：ADR-0043、0048、0059、0066；HDD CPU/I/O 权衡、可扩展算法、x86-64/ARM64 硬门禁

## 问题与审计结论

页大小、编码长度和解压倍率只能限制文件格式与返回结果，不能限制 codec 内部上下文。当前每个 writer、eager reader、lazy reader 和 recovery-pack reader 都可创建自己的压缩 session；这些 session 的工作区会随输入上界增长，却没有持有 `ResourceGovernor` 父预算的 reservation。局部页上限因此不能证明多个并发数据库操作的 codec 内存总和受进程硬额度约束。

另一个问题是 codec 直接返回新 `Vec`。注册表能够检查返回长度，但不能在调用前证明实现没有额外扩容，也不能区分 codec 内部工作区与调用方后续持有的格式缓冲。扩展算法若只声明最大编码长度而不声明 session 内存，就不能作为生产 codec。

本 ADR 只收口 codec session 及其内部、随调用增长并由 session 保留的工作区。调用方拥有的输入、最终编码页、解码后的列/记录、extent 和 row-group cache 仍由各自内存接入项负责；不能用本 ADR 宣称 State、索引、cache 或全进程所有 heap 已完成治理。

## 决策

### 独立 Runtime 与组合根

`page-codec` 新增 `PageCodecRuntime`，组合不可变版本注册表与一个 `SharedMemoryBudget` 子池。Runtime 可克隆且所有克隆共享同一注册表、内存 used/peak 和拒绝计数。它只依赖 `common`，不依赖 Engine、Columnar、recovery pack 或 I/O governor。

Engine 在任何 WAL/recovery-pack/Columnar 打开前，从进程父预算创建唯一 codec 子池，并把同一个 Runtime 注入恢复与本地存储。`StorageResources` 同时携带 memtable 子池、codec Runtime 和设备 I/O governor；Columnar reader/writer 只能从注入的 `ColumnCodecRegistry` 取得该 Runtime。recovery pack 增加显式资源入口，生产 Engine 不调用自行创建预算的兼容入口。

embedded/test 兼容入口仍可创建独立 Runtime，但必须有固定非零硬上限，metrics/文档不得把多个独立入口称作一个全局预算。

### Codec 内存契约

每个 `PageCodec` 除最大编码长度外，还必须提供：

1. 给定最大 decoded bytes 时 encoder session 的保守内存上界；
2. 给定最大 decoded bytes 时 decoder session 的保守内存上界。

上界包括 session 对象、算法上下文、字典引用所有权及该上下文可能保留的工作区，不包括借用输入和调用方最终持有的输出。计算必须使用 checked arithmetic；零、溢出或超过 `isize::MAX` 稳定失败。扩展 codec 没有可信上界就不能注册为生产可用实现。

encoder/decoder session 增加当前实际 retained bytes 观测。内置实现每次调用后比较实际值与已预留上界；超界返回 `PAGE_CODEC_MEMORY_CONTRACT`、丢弃该 session，并计 contract failure。此检查用于发现算法库版本变化或错误声明，不能把事后检查冒充事前准入；内置上界还必须由边界测试和双架构门禁证明。

codec session 改为写入调用方提供的、已按格式上界预分配的缓冲。实现必须先清空再写入，不能留下前次调用尾部。pool 在返回前检查输出长度与 capacity 均未越过调用方上界。最终输出的所有权转移给格式层后，不继续占用 codec session 子池；格式层缓冲全局治理是独立追踪项。

### Reservation 生命周期与并发

pool 首次使用某个 `(id, version)` 前先计算 session 上界并取得 reservation，再创建 session。复用 session 遇到更大输入时，只为新旧上界的差额取得额外 reservation；差额失败时旧 session 保持可用且本次调用没有执行。多个 reservation 由 session 共同持有，pool drop 时释放一次。

所有 pool 使用同一个 Runtime 子池，因此 Columnar writer、eager/lazy reader 与 recovery pack 并发时满足：

`sum(active codec session reservations) <= codec_session_hard_bytes <= process_retained_memory_hard_bytes`

父子预算允许其他组件借用空闲父容量，但不能绕过进程总额。预算拒绝返回 retryable `PAGE_CODEC_MEMORY_LIMIT`；存储适配层保留 retryable 属性并映射为自己的稳定错误域。配置容量不足必须在创建/打开持久文件前尽早失败，不得写出半个页后回退 Raw。

### 内置算法边界

Raw session 只需要固定对象开销。低等级通用压缩 session 使用随最大 decoded bytes 单调增长的保守公式；encoder 为固定基数加输入的四倍，decoder 为固定基数加输入的两倍。公式必须覆盖算法上下文报告的实际 `sizeof`，并对 0、1、页边界、1 MiB 和允许的最大 recovery record 做 checked 计算。

默认 codec session 子池为 512 MiB，必须小于等于进程父额度。它是能够处理单个最大 recovery record 的保守起点，不是推荐并发度或 RSS 承诺。运维可降低额度以施加更强背压；低于所选 codec 单 session 要求时配置预检失败。

不因为引入内存准入而切换默认压缩策略。SIMD 仍由经过 portable oracle 的算法库/CRC runtime dispatch 决定；io_uring、Direct I/O 与 codec 内存正交。

## 可观测性与错误语义

Runtime snapshot 至少公开 `used/peak/limit`、成功 reservation 次数/字节、预算拒绝次数及内存契约失败数。Engine metrics 同时输出进程父预算与 codec 子池 snapshot，从而能检查父子不变量。计数使用饱和原子更新，不能逐页读取时钟。

稳定错误：

- `PAGE_CODEC_MEMORY_LIMIT`：checked 计算或共享预算不足；预算不足为 retryable；
- `PAGE_CODEC_MEMORY_CONTRACT`：实现实际 retained bytes 或输出 capacity 超过声明；不可重试，当前 session 不再复用；
- 原有 `PAGE_CODEC_LIMIT`：文件/页长度或解压倍率边界；
- 原有 `PAGE_CODEC_UNAVAILABLE`：持久 codec 身份未注册。

Columnar 对不兼容身份仍映射为 `INCOMPATIBLE_FORMAT`，格式损坏仍是 `COLUMNAR_CORRUPT`；资源不足不能伪装成介质损坏。Recovery pack 映射到 `RECOVERY_PACK_CODEC_MEMORY`，保留 retryable 属性。

## 实现顺序

1. 在 `page-codec` 实现 Runtime、内存契约、差额 reservation、缓冲写入接口和模型测试。
2. 给 `ColumnCodecRegistry` 注入 Runtime，贯通 Columnar eager/lazy/stream writer，并在本地存储组合根复用同一个实例。
3. 给 recovery pack 增加显式 codec Runtime 入口，贯通 startup 两遍校验、checkpoint 发布与验证。
4. Engine/CLI/config/metrics 暴露 512 MiB 默认子额度及 snapshot，启动时验证父子和最大 recovery-page 容量。
5. 更新需求追踪、架构、运维、测试与性能文档，再执行全量门禁。

每个源文件继续保持 3,000 行以内；Runtime、memory、pool 和内置算法分别成模块，不能把逻辑重新堆入 Engine。

## 实现与当前证据

独立 `PageCodecRuntime`、声明/实测 session 内存契约、差额 reservation、调用方输出缓冲接口和饱和指标已经实现。Columnar writer/eager/lazy reader、delta compaction、本地 checkpoint/迁移与 recovery pack startup/checkpoint/verify 都从组合根复用同一 Runtime；恢复包使用独立 `RecoveryPackResources` 聚合 I/O 类别与 codec 资源。Engine 在创建数据库目录前验证所选 adaptive writer 的最大 encoder/decoder session 能被子池容纳，`/metrics` 同时暴露父级与 codec 子池快照。

模型测试覆盖多 pool 并发恰好占满额度、竞争拒绝及释放后重试、增长差额、算法上界谎报、panic/unwind、最终 owner 释放；恢复包测试证明预算失败先于目录/临时文件，正常 adaptive write/read 后 used 归零；Engine checkpoint/reopen 证明子池 peak 被父级 peak 覆盖且静止后归零。

源码 `8d00cab` 已通过12项page-codec测试、11项recovery-pack测试、完整workspace fmt/clippy/test、locked production构建、架构/正式文档、故障注入/独立进程退出、真实旧writer兼容及六组HTTP E2E。新增测试还分别覆盖encoder/decoder factory失败和输出capacity越界，预留token均归零且越界session立即丢弃。本机是x86-64；CI中的原生ARM64仍是合并硬门禁，不能由本行替代。

[x86-64 CPU 最终报告](../performance-reports/2026-09-11-codec-session-memory-final.json)在`/dev-data`持久ext4路径运行15个配置，每项30个交替样本×128次。成功压缩的16/32/64 KiB页相对旧直接分派均值变化为+1.73%/+1.75%/+1.96%，95%区间上界均不超过+3.29%；Raw单CRC均值改善31.0%～36.8%。32 MiB测试Runtime内同时保留的encoder+decoder reservation峰值分别为12,681,216/12,779,520/12,976,128 bytes，均无拒绝或契约失败。这是热内存、虚拟持久工作盘上的CPU固定成本证据，不是物理HDD或ARM64认证。

## 测试与硬门禁

### 功能与负路径

- Raw/压缩/扩展 codec 在 0、1、边界页与增长 session 上复用并释放 reservation；
- 多线程共享 Runtime 的 used/peak 永不超过 limit，最后 pool drop 后 used 为零；
- 差额预留失败不执行 codec、不扩容输出、不损坏旧 session，释放竞争 reservation 后同请求可重试；
- encoder/decoder factory error、codec error、panic/unwind、输出越界和实际内存谎报均不泄漏 token；
- Columnar eager/lazy、recovery pack read/write 的极小全局额度在持久发布前稳定失败，正常额度完成后 metrics 归零；
- Raw 默认字节、压缩持久字节、CRC 次数和跨 kernel oracle 不改变。

### 非功能

最终提交执行 architecture/fmt/clippy/full test、fault injection、进程退出恢复和六组 E2E。x86-64 与 ARM64 都必须运行相同内存边界用例；单架构通过不能宣称双原生认证。

性能报告在 production profile 下使用至少 30 对交替样本，比较接入前后 16/32/64 KiB Raw 与成功压缩页，报告 P50/P95、均值变化和 95% 配对区间。真实 HDD 端到端报告还要覆盖冷/热混合读、checkpoint/backup 干扰、P95/P99、RSS/cgroup 与 codec peak；虚拟持久盘结果不能称为物理 HDD 认证。

启用门槛是持久字节完全一致、无 token 泄漏、无预算越界，且 CPU-only 核心路径回归处于既定阈值。未满足时保留正确实现但不改变 Raw 默认。目标物理 HDD、原生 ARM64 性能和长期并发证据完成前，本 ADR 的环境认证保持 Partial。

# ADR 0071：统一治理 Storage 发布与耐久边界

- 状态：Implemented；本地正确性、故障矩阵和持久文件性能验收已执行，外部双原生架构与物理 HDD 门禁待完成
- 日期：2026-09-11
- 关联：ADR-0053、0059、0060、0065、0070；HDD 设备调度、不可变文件发布和 Manifest 恢复屏障

## 背景与问题

Base/Run 的内容写入、摘要回读和重开读取已经使用共享设备 governor，但发布尾部仍有旁路：暂存文件创建、file sync、无覆盖安装、临时名删除和目录 sync，以及 Manifest 的创建、内容写入、file sync、rename、目录 sync 与启动恢复 seal 直接调用文件系统。数据量虽小，这些操作却决定耐久顺序和 HDD 队列停顿；绕过会使 operation 上限、workload 公平、deadline、错误计数和静止 in-flight 指标不完整。

历史增补和范围 checkpoint 也没有在入口安装 maintenance I/O context。它们调用相同 writer 时会落入默认 interactive 分类，破坏“业务查询优先、必要维护有界推进”的调度契约。

目标是在不改变文件格式、字节摘要、Manifest 状态机和同步强度的前提下，让全部生产发布系统调用显式归属同一设备和 workload。该层提供准入与观测，不把 software completion 宣称为介质断电证明，也不以 governor 为由减少任何 file/directory sync。

## 决策

### 模块边界

新增内部 `publisher/io.rs`，只封装 storage 发布需要的操作：

- 目标存在性检查与 exclusive temporary create；
- 有界 scalar/vectored 内容读写；
- file flush/sync、无覆盖 hard-link、rename、owned temporary remove；
- 打开既有文件并 sync、目录 sync。

所有生产 API 必须接收 caller-owned `DeviceIoGovernor` 和明确的 `IoContext`，内容调用共通 stream adapter，namespace/durability 调用共通 metadata adapter。模块只做稳定错误映射和 `AlreadyExists -> STORAGE_CONFLICT` 转换，不解析 segment/Manifest，也不拥有 publication fence。

`StagedImmutable` 始终持有 governor；测试便利构造器也创建隔离 governor 后进入同一实现，不保留 production raw 分支。`Read`/`Write` 使用调用时 context，`commit` 在一次同步调用中捕获 context，按以下顺序执行：

```text
flush -> file sync -> hard-link(no replace) -> remove temporary -> directory sync
```

只有目录同步成功后才标记 committed。失败或 unwind 由 Drop 尝试通过相同 governor 清理 owned temporary；若清理准入或系统调用失败，启动 orphan reconcile 仍是最终清理者。不得删除已经存在的 final authority。

### Manifest 状态机

Manifest 保持以下顺序：

```text
exclusive create temporary
-> governed complete write
-> file sync
-> begin publication attempt
-> rename temporary over active Manifest
-> mark directory-sync phase
-> directory sync
-> install in-memory view
-> complete attempt
```

publication attempt 之前的 admission/I/O 失败保持旧 Manifest 可重试；attempt 开始后任何错误或 unwind 保持 sticky recovery fence。只有 fence 仍健康时才 best-effort 清理临时名。内容分块遵守 `max_request_bytes`，metadata permit 以零 data bytes 记录完整 syscall 执行期。

启动恢复在校验完活动视图、任何 orphan GC 之前，以 commit-recovery context 治理活动 Manifest file sync 和 base 目录 sync。恢复 seal 失败不得开始 namespace 清理。

### Workload 分类

- 打开与恢复 seal：`commit-recovery`；
- freeze、compaction、全局/范围 checkpoint、历史增补和其 Manifest 发布：`maintenance`；
- backup view 继续为 `bulk`；
- 在线点查保持 `interactive`。

历史增补与范围 checkpoint 在取得 maintenance lock 后立即安装显式 maintenance scope。嵌套 freeze/checkpoint 沿用最内层相同分类；上下文在错误和 unwind 后由 RAII 恢复。

## 错误与可见性约束

- target preflight 或 temporary create 的准入拒绝发生在文件创建前，并保留稳定可重试 governor code；
- segment 最终 hard-link 出现后、Manifest 引用前的失败只产生不可达 orphan，不得安装内存 view；
- Manifest rename 前失败保持原 generation；rename 后失败必须 fence，禁止后续写入假定旧/新状态；
- data permit 只报告底层已接受字节，metadata permit 不伪造 data bytes；所有 permit 在 success、error、panic 和 Drop 后归零；
- `STORAGE_CONFLICT`、`STORAGE_RECOVERY_REQUIRED` 与既有故障点顺序保持兼容；不得把 admission 超时改写为非重试 `IO_ERROR`。

## 性能与硬件边界

本变更的收益是有界队列、公平和可观测性，不预设单操作更快。无竞争原子开销必须相对实际 fsync 单列，不用 tmpfs 微基准替代 HDD。内容字节、sync 次数和 publication syscall 次序保持相同，因此不为通过性能门槛而削弱耐久性。

io_uring、Direct I/O 或异步 fsync 不在本 ADR 中启用。只有在真实 HDD 上以相同 sync policy、相同字节和故障 oracle 完成 30 对测试，并证明 P95/P99、前台干扰或队列深度收益且无 ARM64 回归后，才可新增可选 backend。

## 验证门禁

- 小 `max_request_bytes` 下，Manifest 和 segment 内容被完整分块，最终字节与 raw oracle 完全一致；
- 暂存 create/write/readback/file sync/link/remove/directory sync 与 Manifest create/write/file sync/rename/directory sync 均增加正确 workload 的 data/metadata 计数，结束后 in-flight 为零；
- 占满 governor 后，目标 preflight/create 在 namespace mutation 前返回可重试错误；释放额度后相同操作可成功重试；
- existing final、短写、I/O error、所有 publication fault 与 unwind 不覆盖 authority，不泄漏 permit，重开只接受完整旧或新 generation；
- 启动 seal 的 file/directory sync 先于 orphan reconcile，任一失败保持目录字节不被 GC 改写；
- history/range checkpoint 被记录为 maintenance，而非默认 interactive；
- 全 workspace、fault-injection、真实 HTTP E2E、固定旧格式读取与 backup/reopen 继续通过；
- x86-64 与原生 ARM64 执行相同正确性、文件摘要、错误和指标门禁，单文件继续低于 3,000 行。

## 非目标

本 ADR 不治理普通目录枚举、空间统计和后台 orphan/reclaim 的全部 metadata；它们在后续独立设计中接入，避免扩大 publication fence 的故障面。本 ADR 也不消除 writer 为生成既有 footer 强摘要而执行的顺序回读；若改变摘要构造或格式，必须另行版本化设计与跨架构字节证明。

## 实现记录

- 设计提交 `ac1216b`；主要实现提交 `14671ad`；计数说明修订与持久盘报告绑定提交 `a269fb1`。
- `storage-local::publisher::io` 收口发布专用 namespace/durability 操作；`StagedImmutable` 不再有生产 raw 分支，Base/Run 的 create、内容读写、file sync、hard-link、temporary unlink 和 directory sync 共用 caller-owned governor。
- storage Manifest 的 temporary create、分块写、file sync、rename、directory sync 和健康 fence 下的失败清理使用相同 governor；恢复 seal 以 commit-recovery 分类，在 orphan reconcile 前同步活动 Manifest 和目录。
- history augmentation 与 range checkpoint 在 maintenance lock 后安装显式 maintenance context。小 request cap 测试逐项核对 data/metadata 数、失败可重试、namespace 未变、最终字节和静止零 in-flight。
- 30 对交替持久文件 A/B、完整命令、报告摘要、故障门禁和证据边界见[验证记录](../STORAGE_PUBLICATION_VERIFICATION.md)。结果未证明稳定延迟回归，也不构成物理机械盘或 ARM64 性能认证。

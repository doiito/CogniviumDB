# ADR-0062：受治理备份复制与源/目标设备角色

- 状态：Implemented；性能与硬件认证未完成
- 日期：2026-09-10
- 前置：ADR-0053、0059～0061

## 问题

backup publication 已固定源快照、对每个文件执行一次 64 KiB 有界复制摘要、目标 fsync、目标回读摘要、树目录同步和最终 Manifest 原子发布，但实际 source read、destination write/readback 和耐久屏障尚未接入 device governor。备份输出路径可与数据库同盘，也可位于另一块设备；只接受一个无角色的 governor 会隐藏容量归属，只按逻辑文件大小计一次则会漏掉目标写入与回读的真实数据面。

## 决策

### 显式设备角色

backup-local 的受治理 API 分别接受 source 与 destination `DeviceIoGovernor`，两者允许是同一个共享实例或两个独立实例：

- 同一实例表示源和目标共享一个设备/配额；一次文件备份依次计入 source read、destination write、destination readback，因此 completed bytes 约为文件字节的三倍，另加 Manifest。它不是重复记账，而是同盘的三次数据面操作；
- 不同实例表示跨设备复制，source 只记录源读取，destination 记录写入、回读与发布屏障；
- Engine 当前只有数据库根设备身份，默认对任意输出使用同一实例，形成保守的单设备总额度。自动解析 mount/block identity 与多设备 registry 未完成前，不根据路径字符串猜测设备，也不建立无界全局表。

显式 API 同时接受 `IoContext`；在线 backup 固定使用 bulk。独立 verify 默认 maintenance，兼容 publish 使用隔离默认 governor 的 bulk。调用方若已完成设备绑定可使用双 governor API。

### 数据与 publication 层次

每个源文件复制固定为：

- source：`DigestReader -> GovernedReader -> File`；
- destination：`GovernedWriter -> File`；
- 共通 `blake3_copy_exact` 继续使用固定 64 KiB buffer，并在 declared length 后检查 EOF。

reader/writer 每个实际调用按各自 governor 的 `max_request_bytes` 再切窗，不改变 64 KiB 上层缓冲和摘要范围。复制过程不同时持有 source 与 destination permit；同一设备实例不会因一块 buffer 申请两份并发 byte reservation。

目标回读使用 destination `GovernedReader`。Manifest JSON 的 `BufWriter` 底层使用 destination `GovernedWriter`；preflight 的 sink 不计 I/O。file sync、目录创建、目录 sync、Manifest rename 使用 destination metadata permit。source 的普通 open/stat 与目录安全检查暂不逐项 admission，但仍有文件数、长度、路径、深度和 entry 硬限额。

验证 closure 在最终 marker 前执行。Engine 必须把 destination governor 传给目标 pack+WAL 完整性扫描；当前保守模式下与 source 相同。fault hook 顺序、目标已存在冲突、失败取证目录、old/new publication 语义和文件格式均不得改变。

### 稳定错误与兼容性

governor admission stable error 穿过 `Read/Write` 后由 backup 边界恢复原 code/retryable；底层错误仍映射 `BACKUP_IO_ERROR`。`BACKUP_EXISTS` 在受治理目录创建失败中保持独立冲突语义。旧 `publish/verify` API 保留，内部创建隔离默认 governor；Engine 必须使用显式 API。

## 不变量与验证

1. request cap 小于 64 KiB 时，复制、回读与 Manifest 写入透明切片，文件和 Manifest 字节与兼容路径完全一致。
2. source/destination 使用不同 governor 时，source completed bytes 精确等于全部源文件 bytes；destination data completed bytes至少为两倍文件 bytes加 Manifest bytes。使用同一实例时两侧总计合并且无超限。
3. 短读写、`Interrupted`、EOF/WriteZero、admission timeout、底层错误、visitor error 和 unwind 后，静止 queued/inflight operation/bytes 必须为零。
4. 原 backup error/unwind 和独立进程 exit 矩阵保持通过；源目录任何字节不得被修改。
5. Engine 指标中 backup bulk data/metadata 必须增加，完成后无 in-flight；目标 pack+WAL validation 也归 bulk。
6. production 30 对必须分别报告 source/destination governor bytes、进程 read/write syscall、storage bytes、文件规模分布、P50/P95/P99 和配对区间，并在持久工作盘而非 `/tmp` 执行。

真实机械 HDD 的同盘/跨盘、冷/热、队列深度 1/2/4、并发 query/maintenance、原生 x86-64/ARM64 和长期运行仍是硬门禁。本设计不授权 io_uring、Direct I/O、reflink 或 sendfile；这些路径必须能维持相同摘要、限额、publication/fault 语义并以端到端证据独立评审。

## 实现结果

backup-local 已提供不可变 `BackupIo` 值对象和显式 publish API，source、destination 与 context 不再扩散为长参数列表。兼容 publish/verify 使用隔离默认 governor；Engine 构造 shared `BackupIo` 并固定 bulk，实际文件 copy、目标 readback、Manifest 写入及所有创建/sync/rename 屏障进入同一进程级 governor。底层 I/O 错误仍映射 `BACKUP_IO_ERROR`，admission stable error 保持原 code/retryable。

backup-local 10 tests、Engine 87 tests（1 个性能测试忽略）、2 个 backup integrity 和 2 个独立进程 backup fault/exit 测试通过。16-byte cap 双 governor oracle 中，16-byte 非空源使 source completed bytes 精确为 16，destination 精确为 `2*16 + manifest_bytes`，独立 verifier 精确为 `16 + manifest_bytes`；受治理输出和兼容输出逐文件相同，所有 governor 静止归零。

本批没有新的 production A/B 报告。后续 ADR-0065 已增加显式 `DatabaseRuntime`、有界设备 registry 与可注入 identity resolver；Engine 在同一 runtime 内按已存在输出父目录自动共享或分离 source/destination governor，目标 validation 也使用 destination 域。默认 Unix `st_dev` 只是文件系统调度域，不能证明 RAID/LVM 的物理 spindle 拓扑；真实跨盘并行度仍须目标硬件验证。

# ADR-0060：受治理的顺序 I/O 与耐久边界

- 状态：Partially implemented；adapter 及 storage Manifest、WAL、recovery pack、backup copy、index artifact 内容与耐久主路径已接入
- 日期：2026-09-10
- 前置：ADR-0048、0054～0059

## 问题

Base/Run 已通过 positioned source 接入按设备准入，但 Manifest、WAL、recovery pack、backup copy 和 index artifact 使用 `Read/Write` 顺序流或 fsync。若每个 crate 各自包装 `read_exact/write_all`，短读、短写、`Interrupted`、部分失败、请求分块、实际字节和 permit 释放很容易出现不同语义；只包一层文件 open 也无法保证 permit 覆盖真正的系统调用。

目标是提供一个与文件格式和业务无关的同步 I/O adapter 层，供所有本地持久组件复用。它不改变 WAL/Manifest/segment/backup 字节，不替代各组件的 publication fence，也不把 fsync 完成解释成真实断电证明。

## 模块边界

`resource-governor::stream_io` 只依赖 `std::io`、现有 `DeviceIoGovernor` 和显式 `IoContext`，不打开路径、不决定文件权限、不解析格式、不执行 rename/unlink。公开窄函数：

- bounded exact read：按 `max_request_bytes` 切分，每块在同一 permit 内处理短读与 `Interrupted`，EOF/错误以实际完成字节结束 failed permit；
- complete write：按上限切分，每块在同一 permit 内处理短写与 `Interrupted`，`WriteZero`/错误 fail closed；
- complete vectored write：不拼接 payload，按请求上限构造当前 iovec 窗口并推进原 slice，保留 WAL 一次或少量 writev 的能力；
- exact copy/digest 的 adapter 由调用方组合上述 read/write，不提供会隐藏两侧实际字节的整文件便捷旁路；
- metadata/durability operation：显式零数据字节、仍占一个 operation slot，用于 sync/目录同步/rename 前后的 namespace 屏障。adapter 接受 closure，permit 覆盖 closure 完整执行期。

`IoRequest` 增加 `Data` 与 `Metadata` kind。`Data` 要求 `1..=max_request_bytes`；`Metadata` 要求 `bytes=0`，避免真实数据伪装为零字节绕过 byte cap。snapshot 增加每 class 的 data/metadata admission 数，原 admitted/completed 总数保持兼容。空 buffer 的 read/write 是 no-op，不产生 metadata operation。

adapter 返回稳定错误：governor admission 错误原样保留；底层 I/O 使用 `IO_ERROR` 并保留错误文本，retryable 只由 governor deadline/queue policy决定。组件可以在边界映射为自己的稳定错误，但不能把已发生部分写误报成“未写入”。RAII 保证 error/unwind 释放；publication fence 仍决定 WAL/Manifest 在部分写、sync 不确定性后的 sticky health。

## 线性化、切片与公平

每个不超过上限的数据块是一个调度 operation。对大顺序流逐块 acquire→I/O→finish，任意时刻单个调用至多持有一个 permit，因此不会因 64 MiB WAL frame 或大 backup 文件要求 64 MiB 在途额度。块间允许更高权重/不同 workload 请求进入，避免 bulk 长流垄断主轴。

逻辑 WAL frame 可由多个 permit 完成；只有 frame marker、sync 和原 publication install 全部成功才是事务成功。permit completion 只是 I/O 计量，不是事务提交点。对 vectored frame，窗口尽量填满 `max_request_bytes`，不复制 payload；短 writev 在同一窗口 permit 中继续。实际完成字节不得超过 reservation。

metadata operation 与 data 共用 operation cap 和 class fairness但不占 byte cap。持续 metadata 不能以零 bytes 绕过 queue/operation 限制。默认权重仍为 commit-recovery 8、interactive 4、maintenance 2、bulk 1；adapter 不修改 class。

## 接入顺序

1. adapter、kind/metrics、短 I/O/错误/unwind/分块/vectored 单测；x64/ARM64 safe Rust，无 libc/unsafe。
2. storage Manifest 读取与 backup-view Manifest 摘要接入现有 shared governor，证明 commit-recovery/bulk 分类和错误零泄漏。
3. WAL open/scan/append/rotate/retention 接入；data permit 覆盖 frame window，metadata permit 覆盖 file/directory sync。Engine 必须注入同一 governor，兼容独立 WAL API内部创建隔离默认实例。
4. recovery pack、backup copy、index artifact 依次接入；每批保持原 publication 故障矩阵和旧格式 byte identity。
5. 多数据库同设备 registry、自动设备 identity 与跨线程 context 另行设计，不能由 adapter 隐式全局化。

未接入路径在需求矩阵继续标 Partial。目录枚举和 metadata/stat 是否逐项 admission 由实测决定，但所有会读写文件内容或执行耐久屏障的生产路径必须接入。

## 验证与性能

- 独立短 reader/writer oracle 覆盖每个 0..N 边界、`Interrupted`、EOF/WriteZero、错误前缀、超过请求上限的多块、实际字节、失败/取消和 unwind。
- vectored adapter 与既有完整 writev oracle 逐字节一致，证明无 payload concat；最大 frame/页边界必须通过。
- 每个接入组件运行原损坏、旧格式、publication error/panic/进程退出矩阵；新增 metrics 断言在静止后 in-flight/queued 为零。
- production 30 对保存 raw/adapter 的 32 KiB、1 MiB 和大流吞吐、syscall、source/governor byte、P50/P95/P99 与配对区间。CPU 热缓存分项不冒充 HDD。
- 持久工作盘仍标 Virtual Disk/ROTA=1；真实 HDD 冷缓存、队列深度 1/2/4、并发 query+maintenance、24h/7d/30d、原生 x64/ARM64 和双向备份是硬门禁。

io_uring/Direct I/O 不在 adapter 首批实现中。只有在相同 publication/CRC/压缩/错误语义和上述双架构真实设备门禁下证明端到端收益，才能增加独立 backend；同步 buffered positioned/stream I/O 保持默认 fallback。

## 首批实现

`IoRequestKind::Data/Metadata`、分项 admission 指标、bounded exact read、complete write、分块 vectored write 和 metadata operation 已落地。所有 helper 只借用 caller-owned reader/writer，处理短 I/O 与 `Interrupted`，错误/EOF/WriteZero 以实际完成字节结束 failed permit；空数据为 no-op。vectored 窗口只复制 iovec 元数据，不拼接 payload。

storage Manifest 的有界读取和 backup-view Manifest 摘要已使用同一 shared device governor；startup/open 归入 commit-recovery，backup view 归入 bulk。原有文件长度/结构校验保留，Manifest 格式字节不变。单测覆盖跨 request 切片、scalar/vectored byte identity、metadata、非法 kind、部分 EOF/WriteZero 与 unwind；Engine 测试覆盖 checkpoint→restart→authority read→backup 的 maintenance/commit-recovery/interactive/bulk 分类和静止归零。

WAL 的 Manifest/segment 顺序读取、无复制分窗 vectored append、轮转摘要读取、Manifest 写入与 replace、file/directory sync、tail truncate、retention 和 segment reclaim 已接入；Engine 打开、第二遍恢复、在线 verify、checkpoint pack 构造所需的 WAL 遍历和备份目标 WAL 验证均注入同一个进程级 governor。WAL 独立 API 为兼容调用方建立隔离的默认实例，并提供显式 governor API，避免 Engine 旁路。16-byte request 上限测试验证 140-byte frame 被拆分而格式字节不变，data/metadata 分项增加且静止后 in-flight 归零；原有错误/unwind/进程故障矩阵保持通过。

准入错误作为标准 `io::Error` source 穿过 `Read` trait，并在 WAL 边界恢复原稳定错误码和 retryable 标志，避免 `IO_ADMISSION_TIMEOUT` 被误报为介质错误。目录枚举和普通 open/stat 尚未逐项 admission；它们仍受目录/segment 数量硬限额，但不是完整 metadata IOPS 治理。

recovery pack 的顺序读写、发布耐久屏障与回收已按 ADR-0061 接入，并由 Engine 对启动、checkpoint/verify 和 backup validation 显式区分 commit-recovery、maintenance 与 bulk。实际 backup copy、目标回读、Manifest 与目录耐久屏障已按 ADR-0062 接入；index artifact 的 publish/open/export、同步、rename、quarantine 与 sweep 已按 ADR-0063 接入，并通过同步作用域区分启动恢复、维护和备份。ADR-0064/0065 又接入 Engine 根元数据、显式 runtime、自动文件系统 identity、同设备多库共享和备份目标设备分离。普通目录枚举/open/stat 尚未逐操作准入，因此本 ADR 和 HDD 资源项仍保持 Partial。

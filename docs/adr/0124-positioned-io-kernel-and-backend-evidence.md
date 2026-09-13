# ADR-0124：共通 Positioned I/O 内核、物理调用收据与后端裁决

- 状态：Implemented；物理 HDD 后端选择认证仍开放
- 日期：2026-09-13
- 关联：ADR-0042、0048、0059、0060、0065、0076、0122

## 问题

Storage 数据文件和 Index artifact 都使用不可变文件上的 positioned read，并在外层通过同一设备
governor 做容量、优先级、deadline 与公平准入；但两个实现各自复制 `FileExt::read_at` 的短读、
`Interrupted` 重试、offset checked-add 和 EOF 处理。现有 source 指标只报告调用方逻辑 request
数和完成字节，不能区分一次逻辑 extent 被 governor 分块后的 backend 调用、内核短进展或信号
重试。缺少这层证据时，无法可靠比较 `pread`、批量接口、Direct I/O 或 `io_uring`，也容易把
逻辑 extent 数误写成物理 I/O 数。

CRC 和压缩已分别由版本化共通 kernel/codec registry 管理：IEEE CRC 在 x86-64 可选择
PCLMULQDQ backend、在 little-endian ARM64 可选择 CRC extension，缺失能力有 portable fallback；
Raw/LZ4/Zstandard 页保存 codec identity、encoded/decoded length、双 CRC 与膨胀上限。因此 I/O
backend 不应再复制或绕过完整性、codec、内存和设备治理。

## 决策

### 无状态共通内核

在 `cognivium-common` 新增 `positioned_io` 安全模块。首个 kernel 接受已打开的普通 `File`、显式
offset 和调用方缓冲，使用平台 `read_at` 完整填充；它不打开路径、不分配 payload、不拥有缓存、
不做 governor 准入，也不解释文件格式。结果收据至少包含：

- 实际 backend syscall attempts；
- 已传输字节；
- `Interrupted` 重试数；
- 非零但未填满剩余缓冲的 short-progress 数。

失败同时携带原始 `io::Error` 和失败前收据。offset 溢出、零进展和文件截断 fail closed；空缓冲
返回零收据且不进入内核。调用方必须用收据的实际字节结束 device permit，不能用请求字节冒充。

Storage source 与 Index artifact source 复用该 kernel，但继续分别负责：固定打开长度和 symlink/
文件类型检查、各自 stable error 映射、workload context、governor 分块以及领域指标汇总。这样不把
路径安全或产品策略下沉到共通字节循环。

### 指标分层

兼容保留 `read_calls/read_bytes/read_errors` 为 source 逻辑调用、成功传输和失败；新增字段命名为
`backend_calls/backend_interrupts/backend_short_progress`。Device governor 的 request/completed
bytes/service time 仍是调度层，Linux block stat 仍是块设备层。三者不得相互替代：一个逻辑 call
可能被 max-request 分成多个 permit，每个 permit 又可能发生多个 backend call；page cache 命中时
backend call 也不等于盘面读取。

所有计数 checked/saturating 且低基数，不记录路径、tenant、offset 或业务 ID。后端名称继续明确为
positioned file；报告必须同时保存 source、governor、进程 I/O 和可用时的 leaf block delta。

### `io_uring`、Direct I/O 与 SIMD 的裁决

本次保持 buffered positioned `pread` 为唯一生产后端。原因不是否定高级后端，而是当前读取契约
主要提交一个已经合并的连续 extent；把同步单请求套进 `io_uring` 不产生队列并行价值，却增加
ring、固定缓冲、completion、取消和内存生命周期。单机械盘扩大队列还可能增加寻道并恶化前台
P99。真正候选必须先增加显式 batch/range capability，而不是隐藏在 `read_exact_at` 后改变时序。

后续 backend SPI 只有满足以下门禁才可注册并由配置选择：

1. 同一固定 generation/lease 内，批次按 `(device, file generation, offset)` 归组并先合并连续范围；
2. queue depth 1/2/4、取消、deadline、短完成、ring exhaustion、进程退出和 fallback 全部有确定语义；
3. buffer/ring/registered file 内存进入进程父预算，Direct I/O 另验证 alignment、尾部和 readahead；
4. 独占物理 HDD 的 cold/warm 点查、MultiGet、scan、query+maintenance 30 对中，吞吐收益不能以
   前台 P95/P99、设备 weighted time、读取放大或维护饥饿换取；x86-64/ARM64 原生均通过；
5. 任一不通过则保持 `pread`，不能按 CPU 架构或内核版本静默切换持久行为。

SIMD 只用于不改变结果字节的计算 kernel。CRC 继续在进程启动时做 portable oracle self-check；
压缩由 codec registry 和 A/B 门禁决定。不得在 I/O backend 中关闭 encoded/decoded CRC、强摘要
或膨胀限制来制造性能收益。

## 故障与兼容边界

- 文件格式、Manifest、页尺寸、codec ID、CRC 多项式与读取顺序不变；不需要数据迁移。
- kernel 只替换重复循环，外层 governor 仍按每个 chunk 获取并完成 permit；错误后已完成字节纳入
  receipt，失败计数恰好一次。
- source usage 新字段以默认零保持测试/自定义 source 的向后兼容；生产 file source 必须填充。
- Windows 不是当前发布目标；Linux x86-64 与 ARM64 使用同一 Rust API 和 checked `u64` offset。

## 验证门禁

1. 共通 kernel 覆盖空读、完整读、边界 offset、短进展、`Interrupted`、零进展、EOF 和 offset
   overflow；使用可控 backend seam，不依赖真实信号时序。
2. Storage 与 artifact source 对 max-request 分块分别证明 logical/backend/governor 三层守恒；失败
   只增加一次 source error，permit 和内存无残留。
3. full verify、deferred open、paged payload、index range open、backup/restart 与故障测试结果不变。
4. strict Clippy、all-features、架构/正式文档、3,000 行上限和原有跨架构 golden 通过。
5. 软件门禁只证明语义和计量；没有 leaf block/cold-cache 证据时不得声称 HDD 性能提升，也不得
   启用 `io_uring`、Direct I/O 或改变压缩默认。

## 不采用

- 不继续复制两个 `read_at` retry loop；
- 不把 source call、syscall、governor request 或 block I/O 合并成一个含糊计数；
- 不在共通内核打开路径、分配业务 payload、做 codec/CRC 或决定 workload priority；
- 不以 `/tmp`/tmpfs、Virtual Disk、warm page cache 或单样本决定 I/O backend；
- 不因某架构支持某条 SIMD 指令而跳过 portable self-check 或另一原生架构门禁。

## 实现与本机证据

实现提交 `6cd088f` 已由 Storage 与 Index artifact 生产文件 source 共享内核，Engine 指标公开
backend calls/interrupts/short-progress，旧 artifact usage JSON 缺失字段时兼容为零。完整结果见
[Positioned I/O 共通内核验证记录](../POSITIONED_IO_VERIFICATION.md)。

持久 ext4 warm A/B 的 32 KiB、1 MiB 两组各 30 对中，候选相对 wall 配对均值分别为 -0.940% 和
+0.055%，95% 区间上界为 +1.033% 和 +1.661%；结果字节和回执守恒。进程物理读取为零且设备为
Virtual Disk，因此只保留为共通软件内核回归证据，不关闭任何物理 HDD、`io_uring`、Direct I/O
或原生双架构门禁。

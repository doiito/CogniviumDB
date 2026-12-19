# ADR-0063：受治理索引 Artifact 与作用域 I/O 上下文

- 状态：Implemented；production 性能与硬件认证未完成
- 日期：2026-09-10
- 前置：ADR-0010、0035、0059～0062

## 问题

索引 artifact 使用 generation 化不可变目录、强摘要 Manifest、文件级摘要、原子 rename、校验打开、quarantine 与有界 sweep，但 publish/open/export/sync/rename/remove 仍直接访问文件系统。`ArtifactStore` 是 provider-neutral SPI，方法签名不能绑定某个本地 governor 或 Engine 类型；直接给 trait 每个方法增加本地设备参数会污染所有内存/远端实现并破坏可扩展性。

artifact 的工作分类也随调用点变化：启动恢复打开 generation 属于 commit-recovery，shadow build/publish/quarantine/sweep 属于 maintenance，backup export 属于 bulk。把 class 固定在 store 构造函数会使至少两个路径错误分类。

## 决策

### 所有权与 SPI 边界

`LocalArtifactStore` 构造时注入 caller-owned `DeviceIoGovernor`，兼容 `open` 创建隔离默认实例；Engine 必须调用显式构造函数并复用进程级设备 governor。governor 属于本地实现，不进入 `ArtifactStore` trait，provider registry 与第三方实现无需依赖本地存储 crate。

本地 store 的 fallback class 为 maintenance。为解决不可变 trait 方法的动态调用分类，扩展现有同步线程作用域：`current_io_context_or(fallback)` 仅在当前线程存在显式 guard 时返回顶部 context，否则返回 store fallback。它不保存 governor、不跨线程传播、不提供隐式全局设备表。

Engine 在以下边界安装 guard：

| 边界 | class |
|---|---|
| Database open 中的 store 初始化、reconcile、artifact open/verify | commit-recovery |
| backup 的 export view 固定与验证 | bulk |
| 在线 shadow build/publish、quarantine、sweep | maintenance fallback |

RAII guard 在正常返回与 unwind 后恢复；错误不得污染后续请求分类。

### 数据路径

- publish：每个内存 artifact buffer 和 Manifest 通过 `GovernedWriter<&mut File>` 按 request cap 写入，再以 metadata permit 执行 file sync；不增加 payload concat，现有输入 `Vec<u8>` 所有权与格式不变；
- open：先按 Manifest 长度和 per-file/generation limit admission 分配，再用 `GovernedReader` 有界读取；长度变化、EOF/trailing、摘要不一致 fail closed，不使用无界 `fs::read`；
- export：只读取并校验 Manifest 内容，payload 继续只输出路径+既有摘要证明，由 backup copy 的 source governor 负责真实 payload 读取，避免 export 与 copy 双读；
- create/rename/directory sync/quarantine/remove 使用 metadata permit。目录枚举与普通 stat 暂不逐 entry admission，但已有 4,096 entry、单文件和 generation bytes 上限。

数据 permit 的 class/workload 在每个 public operation 开始时捕获一次，保证同一 operation 中途嵌套 guard 变化不会混合分类。admission stable error保留 code/retryable；底层流或 metadata 错误保持 `ARTIFACT_IO`。publication failure/quarantine uncertain 语义和 failure hook 顺序不得改变。

## 模块拆分

当前 `lib.rs` 接近继续膨胀的风险线。本批新增独立 `io.rs`，只负责 governed bounded read/write、metadata operation 与 component error mapping；`export.rs` 保持 metadata export；store state machine 仍在 `lib.rs`。若 `lib.rs` 接近 1,000 行，后续必须继续拆分 publication/reclaim，而不是等待 3,000 行硬门禁。

## 验证与性能

1. 共通 context 测试覆盖显式/缺省、嵌套、跨线程与 unwind。
2. artifact 使用 16-byte cap 验证 publish/open/export 的 byte identity、maintenance/commit-recovery/bulk 路由、metadata 计数与静止零泄漏；同一 manifest/file corruption oracle 保持通过。
3. 原 publish failure、quarantine/sweep、symlink、限额和 backup/restart E2E 保持通过。
4. production A/B 分别报告小文件多 generation、大 postings/vector/graph 文件、startup open、shadow publish、backup export 的 P50/P95/P99、syscall、governor bytes 与配对区间。
5. 真实 HDD 冷/热、目录规模 1k generation、query+rebuild 干扰、原生 x86-64/ARM64 和长期 sweep 债务仍是硬门禁。

本设计不改变索引算法 SPI、artifact 格式或压缩/CRC 默认，也不授权 mmap、io_uring、Direct I/O。任何新 backend 必须复用相同有界读取、强校验、publication 和回退契约。

## 实现结果

设计提交为 `a63b817`，实现提交为 `f6fe8da`。`LocalArtifactStore` 已持有 caller-owned device governor；兼容构造函数使用隔离实例，Engine 则复用进程级实例。独立 `io.rs` 收口有界 read/write、file/directory sync、namespace mutation 和稳定错误映射，`ArtifactStore` SPI、Manifest 与 payload 字节格式均未改变。

同步线程作用域提供显式 context 覆盖和 maintenance fallback。Engine 启动初始化、generation reconcile/open/verify 归入 commit-recovery，backup metadata export 归入 bulk，在线 publish/quarantine/sweep 保持 maintenance；guard 在正常返回与 unwind 后恢复。export 只读取 Manifest，实际 payload 仍由 backup source governor 读取，不发生双读。

16-byte request cap oracle 验证 publish 完成字节精确等于 `payload 15 bytes + manifest bytes`，open 的 commit-recovery 完成字节精确等于同一数值，export 的 bulk 完成字节精确等于 Manifest；分块 admission 多于文件数且静止 in-flight operation/bytes 为零。resource-governor 14 tests、artifact 12 tests、Engine 87 tests（1 个性能项按门禁忽略）、backup/process/checkpoint 集成路径及完整 HTTP E2E 通过。回归临时目录位于 `${TEST_BLOCK_DEVICE}` ext4 的持久路径，不在 `/tmp`；该设备仍是 Virtual Disk/ROTA=1，结果只证明功能、分类和软件计量，不是物理 HDD 或 ARM64 性能认证。

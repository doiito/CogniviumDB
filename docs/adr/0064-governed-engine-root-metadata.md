# ADR-0064：受治理的数据库根元数据与可重试初始化

- 状态：Implemented；production 性能与硬件认证未完成
- 日期：2026-09-10
- 前置：ADR-0053、0054、0059～0063

## 问题

storage、WAL、recovery pack、backup 和 index artifact 的内容及耐久主路径已共享 device governor，但 Engine 打开数据库时仍有根路径旁路：创建数据目录、创建/刷新稳定 `LOCK`、读取 `FORMAT/CURRENT`、首次写入/同步/rename 根文件。这些操作发生在 WAL 打开之前或组件边界之外，在同盘集中重启时会形成未计量的 metadata/data burst，也使启动 admission 错误丢失稳定 backpressure 语义。

首次初始化还有一个恢复缺口：`CURRENT` 必须先于 `FORMAT` 发布，但进程在两者之间退出后，重试会因 `CURRENT` 已存在而失败。`FORMAT` 是“数据库格式已发布”的最终标记；在它不存在时，一个内容完全匹配的 `CURRENT` 应视为前次安全前缀而不是冲突。错误内容、非普通文件或符号链接仍必须 fail closed。

## 决策

### 顺序与治理边界

Engine 继续在任何文件系统变更前验证 WAL、storage 和 resource 配置。构造进程级 governor 后，以 commit-recovery context 执行：

1. 数据目录 `create_dir_all` 的 namespace mutation；
2. 稳定锁文件的 create/open、truncate、PID 完整写入和 file sync；
3. 既有根文件的定长读取与 EOF 检查；
4. 新根文件的 exclusive create、分块完整写入、file sync、rename 和根目录 sync；
5. 失败临时文件的有界清理。

`try_lock` 是内核互斥线性化点，不把“已被另一进程持有”误报成设备失败；锁文件的持久内容和 namespace 操作仍进入 governor。普通 `symlink_metadata` 继续作为安全预检，不逐次 admission，直至统一 path-metadata adapter 有独立成本证据。

所有内容读写使用共通 `GovernedReader/GovernedWriter`，大于 request cap 时透明分块。metadata helper 覆盖会改变 namespace 或要求耐久性的系统调用。admission stable error 必须恢复为 Engine retryable backpressure；真实文件系统错误保持 I/O/格式/冲突分类，不能被扁平化成配置错误。RAII 在 error/unwind 后释放许可。

### 初始化状态机

根状态只有以下可接受分支：

| `FORMAT` | `CURRENT` | 处理 |
|---|---|---|
| 不存在 | 不存在 | 先发布 `CURRENT`，再发布 `FORMAT` |
| 不存在 | 完整且字节匹配 | 复用已持久安全前缀，只发布 `FORMAT` |
| 存在且匹配 | 存在且匹配 | 只读验证并打开 |
| 其他 | 任意 | fail closed，不覆盖、不删除取证文件 |

临时文件名保持唯一。当前进程在 rename 前失败时只清理自己拥有的临时文件；rename 后目录同步失败时保留最终文件，下一次启动按上表验证并续接。未知根 entry 不由本批自动清理。`FORMAT` 仍最后发布，因此旧/新根边界没有“格式已存在但 CURRENT 尚未发布”的合法写入顺序。

### 模块拆分

`engine/initialization.rs` 保留锁与状态机；新增 `engine/initialization/io.rs`，只负责 Engine 错误语义下的 governed fixed-content read、exclusive synced write、metadata/directory sync 和 owned-temporary 清理。它不解析 WAL/storage 格式，不持有 Engine 状态，也不复制各组件 publication 逻辑。

## 验证与性能

1. 8-byte request cap 下新库初始化和既有库重开的根文件字节完全一致，commit-recovery data/metadata 计数增加且静止 in-flight 为零。
2. 构造“只有正确 CURRENT”的退出前缀，重试成功发布 FORMAT；错误字节、symlink、目录和缺失 CURRENT+已有 FORMAT 均拒绝且不改现场。
3. 锁竞争仍返回 `AlreadyOpen`，失败、admission 和 unwind 不删除稳定 LOCK；原根初始化、WAL 故障和进程退出矩阵保持通过。
4. 全工作区 fmt/clippy/architecture/formal、库测试、相关进程集成和 HTTP E2E 在 `${TEST_BLOCK_DEVICE}` 持久路径运行。
5. production 启动 A/B 必须报告空库、已有库、并发多库重启的 P50/P95/P99、syscall、software governor bytes、`/proc/self/io` 与块设备数据；Virtual Disk/ROTA=1 结果不替代真实 HDD 冷/热或 x86-64/ARM64 门禁。

本批不修改 CRC 多项式、压缩算法、文件格式和默认策略，也不授权 mmap、io_uring、Direct I/O。根文件很小，异步后端没有先验收益；只有统一 publication/错误语义和双架构目标 HDD 证据同时成立时才可另立 backend。

## 实现结果

设计提交为 `d928eec`，实现提交为 `a542f9d`。独立 `engine/initialization/io.rs` 已收口根目录 mutation、LOCK create/truncate/PID write/sync、固定内容读取、exclusive 临时文件写入、无覆盖 hard-link publication、清理与目录同步。内容使用共通 governed reader/writer 按 request cap 分块；路径预检后还会核对已打开文件的类型、长度和 Unix inode identity，并检查 EOF 与精确字节。

初始化状态机允许缺少 `FORMAT` 时复用字节完全匹配的 `CURRENT`，使两次根 publication 之间退出后可重试；错误内容、缺失 CURRENT 的已发布 FORMAT、symlink 和非普通文件仍 fail closed。metadata/data admission 超时保持 `IO_ADMISSION_TIMEOUT` 和 retryable Engine backpressure，且不会创建目标目录。稳定 LOCK 不被 unlink，32 线程竞争仍只有一个 winner。

8-byte request cap 下根初始化定向测试 7/7 通过；全工作区库测试在 `${TEST_BLOCK_DEVICE}` ext4 持久临时目录通过，其中 storage 80 passed/8 performance ignored、WAL 31 passed/1 performance ignored、Engine 90 passed/1 performance ignored。workspace clippy `-D warnings`、架构/3000 行和正式引用门禁、完整 HTTP E2E 均通过。开发盘仍为 Virtual Disk/ROTA=1，本批没有 production A/B，也不构成真实 HDD 或 ARM64 性能认证。

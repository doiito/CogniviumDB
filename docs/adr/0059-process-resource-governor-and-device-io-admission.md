# ADR-0059：全进程资源 Governor 与按设备 I/O 准入

- 状态：Partially implemented；foundation、memtable 父子预算、positioned source 与 Engine/CLI/metrics 已接入，其余路径继续受门禁约束
- 日期：2026-09-10
- 前置：ADR-0031/0032/0036/0042/0046/0047/0048/0057/0058

## 问题与目标

当前 memtable、row-group cache、filter、恢复证明和单次查询各自有局部上限，但这些上限可以同时耗尽；局部 `used <= limit` 不能证明整个进程受限。positioned 文件读取已有调用数和字节数统计，却没有跨文件共享的在途请求、字节、排队时间、优先级和维护保底。多个文件位于同一物理设备时，独立限速也无法约束同一主轴。

本 ADR 引入独立、可复用的 `resource-governor` foundation，由 Engine 组合根为一个数据库进程创建并注入 storage、恢复、备份、索引与查询组件。目标是：

1. 所有已接入的可保留分配同时计入一个父级硬额度；子组件仍有本地上限，但不能通过新建局部预算绕过父额度。
2. 同一设备的文件 I/O 共享在途 operation/byte 和等待队列硬限额；请求过大、队列满或 deadline 到期时确定性失败。
3. commit/recovery、交互查询、必要维护和 bulk 四类工作采用有界加权轮转；同类中的 workload 使用轮转，持续前台负载不能永久饿死维护。
4. 准入和实际完成分别计量，公开排队、在途峰值、等待/服务时间、完成字节、超限、超时、失败与取消；软件计数不得冒充块设备物理 I/O。
5. 设计同时适用于 Linux x86-64 与 ARM64，只使用 safe Rust、checked arithmetic 和 canonical 配置；不改变任何持久格式。

实现顺序固定为：foundation 与模型测试 → 父子内存账本 → positioned source I/O 接入 → Engine/CLI/metrics → 并发、失败、E2E 与持久介质性能。每一步均保持 3,000 行文件门禁。未接入的 State、索引构建、WAL、backup 和压缩 scratch 必须在追踪矩阵中继续标为 Partial，不能因 foundation 存在而宣称全进程内存已经完成。

## 模块与依赖边界

`resource-governor` 只依赖 `common` 和序列化基础库，不依赖 Engine、storage、WAL、索引或网络。它提供：

- `ResourceGovernorConfig`：进程 retained-memory 总额和单设备 I/O 配置。
- `ResourceGovernor`：父级 `SharedMemoryBudget`、一个或多个 `DeviceIoGovernor` 句柄及只读 snapshot。
- `DeviceIoGovernor`：同步 acquire、RAII permit、加权轮转 scheduler 和有界统计。
- `IoClass`、`WorkloadId`、`IoRequest`：算法无关的调度契约。

`common::SharedMemoryBudget` 只增加通用父子 reservation 能力，不了解组件名称或 I/O。`storage-local` 接受一个显式 `StorageResources` 注入对象；原 `open_with_config` 为 embedded/test 兼容入口，内部创建独占默认资源，生产 Engine 必须使用注入入口。`FileByteSource` 在每次完整 positioned read 前取得 permit，并在所有成功、错误与 unwind 路径释放。

一个 server 进程的组合根负责让相同物理设备上的数据库共享同一 governor。首个单数据库接入以显式 device label 公开，不把文件 offset 当作物理磁头位置；多数据库/多盘注册表随后使用实际设备身份组合，配置冲突 fail closed。OS page cache、filesystem journal 和设备内部缓存不计入 heap，必须通过 cgroup/RSS 与块设备指标单独观测。

## 配置与验证

初始 HDD profile 参数是可修改起点，不是性能承诺：

| 参数 | 初始值 | 不变量 |
|---|---:|---|
| process retained-memory hard bytes | 4 GiB | 正数，且不小于任一接入子池单次硬上限 |
| device in-flight operations | 4 | 1..1024 |
| device in-flight bytes | 4 MiB | 不小于 maximum request × operation slots，避免大请求被小请求永久挤占 |
| maximum request bytes | 1 MiB | 正数；更大的顺序操作必须显式分块 |
| queued requests | 4096 | 正数且计入观测 |
| default wait | 30 s | 正数且有上限；调用方更短 deadline 优先 |
| class weights | 8/4/2/1 | commit-recovery/interactive/maintenance/bulk，全部非零，总和有界 |

所有字段在创建目录、打开文件、分配缓存或启动服务前校验。配置摘要进入 metrics/启动日志，但不进入文件格式。零值、求和溢出、请求超过单次/设备上限、票号溢出以及无法表达的 duration 均 fail closed。默认仍为 buffered positioned I/O；Governor 是准入层，不是异步 I/O backend。

## 父子内存协议

父预算 `P` 和子预算 `C` 各有独立 `limit/used/peak`。子 reservation 先从父级取得同字节 permit，再以原子 checked update 取得子 permit；子失败立即释放父 permit。成功 token 同时拥有两层 charge，最后 owner drop 时两层各释放一次。多层嵌套沿链递归，任何失败都不得留下用量。

子上限之和可以大于父上限，以允许组件借用空闲额度；任何时刻所有活跃子 reservation 在父级的总和不得超过父上限。父预算不能以自身或后代为新父，公开 API 只允许从已有预算创建新子，因此不会构造环。零字节 reservation 允许且不改变计数；`usize` 溢出返回稳定错误。

计量是所有权保守估计，不等于 allocator RSS。只有 allocation 的 token 与最终共享 owner 绑定，才能称为 retained 已接入；仅在分配后增加一个 counter 不构成内存准入。临时 scratch、线程栈、FFI 和 OS cache 在各自接入前仍单列未完成。

## I/O 调度与故障语义

每个请求声明 class、workload、计划字节和绝对 deadline。scheduler 为请求分配单调 ticket，队列有硬上限。调度只在同时满足 operation 与 byte 容量时 admission，permit 覆盖从第一次系统调用到完整请求结束的时间。部分读取、`Interrupted` 重试和最终错误仍持有同一个 permit；不能把一次逻辑 read 拆成多个同时在途的虚假完成。

class 使用固定顺序的加权轮转槽；空 class 被跳过，不能消费其未来权利。同一 class 在有多个 workload 时轮转 workload，再选该 workload 最早 ticket。不能用后来更小的同 workload 请求越过其头部；跨 class 可以使用暂时可容纳的请求，避免一个大 bulk 请求阻塞可服务的 commit。只要请求不超过 maximum request，释放现有 permit 后最终可满足。

acquire 通过 condition variable 等待，不忙轮询。到期前未 admission 的请求从队列移除并计 timeout；队列满、请求非法或超限不进入在途。permit 显式 `finish(actual_bytes, outcome)` 记录成功/失败；未 finish 的 drop 计 cancellation。无论正常返回、错误还是 panic，Drop 都释放精确的 operation/byte reservation 并唤醒等待者。锁损坏返回稳定错误，不继续无约束 I/O。

`commit-recovery` 权重较高，但不是无限独占；`maintenance` 和 `bulk` 均有非零槽，因此在持续可释放容量下不会永久饥饿。权重不是带宽百分比承诺：请求大小、服务时间和设备行为仍决定实际占用。必要维护保底是否需要独立时间/token bucket，必须由长期债务测试决定。

## 接入语义

第一批生产接入包括：

1. Engine 创建全局 governor；storage 的 retained memtable 使用父预算子池。
2. 所有活动 Base/Run 的 `FileByteSource` 使用同一 device governor。打开时全文件强校验标记为 commit-recovery；普通 lazy/point/scan 读取标记为 interactive。
3. 全库/range checkpoint、freeze、compaction 与 storage backup 持有 scoped maintenance/bulk context，嵌套 scope 按栈恢复，unwind 不泄漏线程上下文。
4. `/metrics` 输出父级 memory 和每 class I/O snapshot；CLI/env 暴露硬限额。无 governor 的自定义 `ByteSource` 保持 SPI 兼容，但生产本地文件 provider 不允许绕过。

后续必须继续接入 WAL append/recovery、recovery pack、backup copy、index artifact、query candidate/sort/frontier、State/Schema/Catalog、索引热集与 builder scratch。调用链跨线程时必须显式传递 context；线程局部 scope 只用于同步、同线程的现有存储栈，不可跨 `await` 保存。

## 测试与性能门禁

foundation 必须覆盖配置边界、checked overflow、父子/多子并发、失败回滚、最后 owner 释放、队列满、deadline、超大请求、RAII/unwind、在途峰值以及 snapshot 单调性。scheduler 使用确定性模型测试证明 class 权重、空槽跳过、workload 轮转、同 workload FIFO 和 maintenance/bulk 最终获准；并发压力不得超过 operation/byte 上限。

storage contract 必须证明每次真实 file read 都经过 admission，成功/短读/损坏/截断均释放 permit；打开强校验和普通读取 class 分离；极小上限可重试失败而不返回旧数据或破坏 reader。Engine/HTTP E2E 检查配置到实际 governor、metrics、checkpoint/backup/restart 和持续查询下维护完成。

持久介质报告使用 production build、至少 30 对相同输入，记录 governor off/on 的点查、scan、checkpoint、恢复和备份 P50/P95/P99、配对区间、source 与 governor 字节、排队/服务时间、进程 I/O、RSS/cgroup 和设备信息。另跑队列深度 1/2/4、并发查询加维护及明显超缓存数据。虚拟持久盘不称为真实 HDD，warm cache 不称为冷读。

新调度默认启用前要求语义一致、无饥饿、核心 P95/P99 在既有门槛内且维护债务有界。io_uring、Direct I/O、自有 SIMD、自动设备探测和动态权重分别需要独立 ADR、capability fallback、双原生及真实设备证据；本 ADR 不据此启用它们。

## 首批实现边界

独立 `resource-governor` crate、父子 retained-memory reservation、四类加权轮转、同类 workload 轮转、有界队列/deadline、RAII permit、快照和配置摘要已实现。Engine 在创建数据库目录前验证根配置，把 storage memtable 子池及同一个 device governor 显式注入本地存储；Base/Run positioned source 对超过单次上限的逻辑读取顺序分块，每块 permit 覆盖短读、`Interrupted` 重试和最终错误。checkpoint/freeze/compaction、startup/open、普通读取和 backup view 分别进入 maintenance、commit-recovery、interactive、bulk 上下文。CLI/env 与 `/metrics` 已公开全部初始硬边界和分级计数。

父子并发、scheduler 模型、超限/超时/取消、线程上下文 unwind、文件截断和 Engine checkpoint/reopen/权威读取测试已通过。这里的 `completed_bytes_total` 是用户态 positioned source 完成字节，不是块设备物理读取；OS cache 命中仍会增加该值。

当前根内存实际覆盖 storage retained memtable，以及 ADR-0067 的 Columnar/recovery-pack codec session 上下文和保留工作区；row-group/filter cache、Engine State、各索引热集/builder、WAL/backup 调用方缓冲、查询 scratch 和目录对象尚未全部持有父级 token。storage Manifest、WAL、recovery pack、backup、index artifact 与 Engine root 的主要内容/耐久路径已依次接入 device permit，普通目录枚举/stat 仍未完全覆盖；ADR-0065 已提供多数据库同设备注册表与可注入身份解析。因此状态保持 Partial，真实 HDD、超缓存、混合维护、双原生性能及长稳门禁均未通过。

## 无竞争准入优化设计

首轮 production A/B 显示，现有 acquire 即使没有竞争也会分配 ticket、插入 `BTreeMap`、运行加权选择并再次删除 waiter；32 KiB 热缓存页读的固定成本显著。优化只缩短无排队路径，不降低任何硬边界：完成输入/deadline 校验并取得同一 state mutex 后，只有 `waiters.is_empty()` 且 operation/byte 均可容纳时才直接 admission。检查与 reservation 在同一临界区完成，因此新请求不能越过已经登记的 waiter，也不能和排队线程同时超额。

直接路径与 scheduler 路径必须调用同一个 `admit` 记账函数，统一更新全局/class in-flight、峰值、admitted count/bytes 和 wait time。无 waiter 时不消耗加权 schedule slot；一旦任何请求排队，所有后来请求继续进入原公平队列。release、finish、cancel、deadline、故障与 snapshot 语义不变。测试须证明无竞争不产生 queued/ticket、存在 waiter 时直接路径关闭、容量仍受限且两条路径计数一致；之后在相同提交、相同文件和样本顺序下生成第二份报告，保留首轮不利数据。

第二轮同锁直接路径虽降低固定成本，但 32 KiB 热缓存请求仍未达到回归门槛。下一优化把 capacity/metrics 与竞争队列分离：无竞争请求使用原子 operation slot、in-flight bytes 和 class counters；只有排队、公平选择、deadline 清理才持有 queue mutex。queue-count 原子屏障在取得 queue mutex 前发布；fast path 在 reservation 前后各检查屏障，若期间出现 waiter 则回滚容量并触发 queue scheduler。第二次检查是线性化点：在它之后发布的 waiter 排在该已 admission 请求之后，在它之前发布的 waiter 不得被越过。

配置已要求 `max_inflight_bytes >= max_request_bytes × max_inflight_operations`，因此先 CAS 取得一个 operation slot 后，对一个合法请求增加 bytes 不会越过 byte 上限；回滚和 release 均先归还 bytes、再归还 operation。全局及每 class 计数使用 `AtomicU64/AtomicUsize` 与 saturating peak/counter update，x86-64 与 ARM64 均有原生支持；snapshot 在并发中是逐字段近似视图，静止时必须精确归零并与总数一致。queue mutex 一旦 poisoned 必须设置 sticky fence；fast path 在 reservation 前后检查 fence，不能在调度状态损坏后继续旁路 I/O。排队路径、class/workload 公平、同 workload FIFO、deadline、错误码和持久格式均不变。

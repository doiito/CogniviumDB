# ADR-0111：WAL 恢复内存父级治理与有界兼容收集

- 状态：Implemented；物理 HDD 与当前提交原生 ARM64 认证开放
- 日期：2026-09-13
- 关联：ADR-0046、0054、0057、0059、0080、0081、0110；HDD 最终设计第 8、13.1、13.2、16.1、17 节

## 问题与审计结论

生产 Engine 打开和第二遍恢复已经通过 visitor 顺序处理 WAL frame，不再保留全部原始 payload；低层 decoder 仍在验证 header CRC 后直接执行按声明长度的 `Vec` 分配。单 frame 有 64 MiB 格式上限，但这块 scratch 未接入进程 retained-memory 父账本，64 KiB `BufReader` 也未计费。并发的恢复、索引打开、页 codec 和查询因此可以越过全局硬上限。

兼容 `SegmentedWal::open*`、`inspect*`、`verify` 与上层 `Wal::open*`/`verify*` 返回完整 `Vec`。这些 API 虽不用于 Engine 主恢复，却能随 retained WAL 总量线性增长；只有单 frame 上限，缺少聚合硬边界。简单给 visitor 栈上 payload 加计数不能约束调用方保留 frame，也不能覆盖 `Vec<RecoveredFrame>` 的容量增长。

本 ADR 只治理 WAL reader buffer、原始 frame payload 和低层 frame collection。JSON 解码后的完整 Engine `State`、恢复证明表、Manifest descriptor、上层返回的 `Vec<DurableRecord>` 与 allocator/cgroup 总量是独立 owner；没有实际接入前不得声称全进程恢复内存已经完成。

## 决策

### 独立恢复内存域

新增 WAL `recovery_memory` 模块，公开可克隆的 `WalRecoveryMemory` capability 和只读 `WalRecoveryMemorySnapshot`。capability 封装 `SharedMemoryBudget` 及共享计数器，提供：

- 每次 scan 的 64 KiB reader-buffer 保守 reservation；
- header 完整校验后、payload 分配与读取前的 frame reservation；
- frame admissions/rejections、当前/峰值/上限、最大请求和已交付 frame 数；
- 父级共享身份保持到最后一个 reservation 释放。

`WalConfig::recovery_memory_hard_bytes` 默认 128 MiB，必须非零、可由进程父池容纳且不超过 1 GiB。独立 WAL API 使用该值建立 standalone budget；Database 启动从 `ResourceGovernor::retained_memory()` 派生同上限 child，并把同一 capability 传给第一次 open visitor 和随后 WAL proof/replay visitor。子池之和可超过父池，实际并发占用仍由父池原子裁决。

### reservation 先于 allocation 和 I/O

decoder 的顺序固定为：

1. 读取并校验固定 header、物理 sequence 和长度上限；
2. checked 计算 `payload length + frame/allocator/collection envelope`；
3. 取得 recovery-memory reservation；
4. 对 payload `Vec` 执行 fallible exact reserve，再初始化和读取；
5. 校验 marker 与 payload CRC；
6. 把不可复制 reservation 连同 `RecoveredFrame` 交给 visitor。

allocation 失败映射为稳定内存背压，不 panic/abort；reservation 或 allocation 失败发生在 payload read 和 visitor 前。frame 在 streaming callback 返回后释放；调用方把 frame 移入 collection 时 reservation 随 frame 移动，直到该 frame 被消费或 collection drop 才释放。每 frame 的保守 envelope 覆盖 frame 对象、allocator 元数据以及 Rust `Vec<RecoveredFrame>` 几何增长的 spare slots，避免只计 payload 而漏掉集合本身。

reader buffer 在创建 `BufReader` 前准入，并在一个 segment 扫描结束后释放；各 segment 串行复用同一局部峰值。它是保守 allocation ownership 计量，不等同 allocator RSS；失败不得开始该 segment payload 读取。

### API 与错误语义

现有入口名称和调用语义保留并改为 standalone 有界实现；`WalConfig` 新字段使显式 struct literal 需要补值。新增显式 resources 入口，使 Engine 注入 `DeviceIoGovernor + WalRecoveryMemory`，禁止生产路径悄悄创建第二个内存账本。`SegmentedWal` 保存 capability，`WalSnapshot`、`WalInspection` 与 `WalStreamInspection` 暴露 snapshot；第二遍只读 traversal 使用同一 capability。`RecoveredFrame` 有意取消 `Clone`：reservation 必须随唯一所有权移动，不能通过复制 payload 制造未计费副本。

父/子预算拒绝保持 `MEMORY_BUDGET_EXCEEDED`、retryable，并由 Engine 映射为 Backpressure。fallible allocation 失败使用稳定可重试 `MEMORY_ALLOCATION_FAILED`。CRC、sequence、marker、digest chain 和格式错误仍为 corruption，不能被内存错误遮蔽：固定 header 必须先校验，但声明 payload 在取得内存前不得读取。

collecting API 达到上限时返回错误并释放已收集 frame 的全部 reservation；open visitor 失败仍早于既有 WAL sync 和尾修复。已经进入 publication 不确定边界的 writer health 语义不变。

## 正确性与故障门禁

1. 0、1、边界 payload、跨 segment 和 retained 多 frame 的 streaming/collecting 结果与独立字节 oracle 相同；CRC auto/portable 的持久字节不变。
2. 精确小预算在目标 frame payload 分配、解码和 visitor 交付前拒绝；visitor 调用数和文件 namespace 证明没有越界交付或变更。`BufReader` 可在前一 frame 的已准入读取中预取后续物理字节，因此 device completed bytes 不能被错误解释为目标 frame 零预读证明。释放竞争 reservation 后同一操作可重试。
3. streaming 峰值不随 frame 数增长；collecting used 随已返回 frame 单调增长且不超过 limit，消费/drop 后父/子 used 都归零。visitor error、panic、CRC/marker/digest corruption 与 fallible allocation error 都不泄漏。
4. Engine 首遍 proof、二遍 pack+WAL replay、verify、backup、checkpoint/restart、旧格式与独立进程 exit 矩阵使用同一父级恢复内存域；父池与 codec/index/memtable 竞争时失败关闭。
5. 配置、CLI、metrics、HTTP readiness/backpressure、SDK/ABI 行为保持稳定；workspace all-target/all-feature、strict Clippy、release、架构/正式文档及 3,000 行门禁通过。

## 性能与硬件门禁

在拒绝 `/tmp`、`/dev/shm`、tmpfs、脏实现源码和旧报告的 production-profile 基准中，实际写入并同步包含 128 B、4 KiB、64 KiB 和 1 MiB payload 的 WAL。每 case 至少 30 对交错 warm traversal，比对同一 decoder 的 test-only unaccounted 基线和父级 governed 路径；记录 wall、当前线程 schedstat、CRC backend、读取调用/字节、memory admissions/peak、device admission 和 process I/O。

结果与 recovered head 必须逐 frame 相同；governed streaming used 归零且 peak 覆盖 reader+最大 frame envelope；父级竞争拒绝与重试单独通过。128 B 固定成本的 wall/CPU P95 不超过基线 1.5 倍，4 KiB 不超过 1.2 倍，64 KiB/1 MiB 不超过 1.1 倍。门槛失败必须优化计数/原子热点或保留当前路径，不能放宽后宣称通过。

物理 HDD 还必须覆盖 cold/warm、1/64/上限 segment、连续读取、尾修复、CRC portable/auto、queue depth 1/2/4、query/ingest/index rebuild/backup 干扰和超内存 WAL，保存设备 read/write、await、队列、P95/P99、RTO 与 cgroup/RSS。虚拟盘 page-cache 数据不能关闭该门禁。

x86-64 与 ARM64 必须运行相同 frame 字节、CRC、预算边界、旧格式、故障、备份互换和 E2E。CRC 继续复用已自检的 runtime-dispatched 共通内核；本改动不自写 SIMD。WAL 是串行依赖的恢复流，没有物理介质证据前不引入 `io_uring`、Direct I/O 或 mmap。

## 不采用的方案

- 不只在 `WalConfig` 限制 frame 数或 WAL 总文件字节：它不能与进程内其他 owner 竞争，也不能表达 streaming 的常数峰值。
- 不在 visitor 返回时无条件释放计费：collecting visitor 可移动并长期保留 frame，必须由 frame 所有权携带 reservation。
- 不把所有 retained WAL 一次性预留给 streaming reader：会把 O(1) 路径错误退化为总 WAL 大小准入。
- 不用 infallible `vec![0; length]` 作为已检查长度后的“安全分配”：格式上限不是可用内存证明。
- 不把原始 JSON payload 字节等同解码后 Engine State：上层对象及索引的实际 capacity/allocator envelope 必须另行治理。

## 实现与证据

设计提交 `6dca83a`，实现提交 `d06961b035f22ab590e2b6600656cb6fd2b200f9`。实现增加 capability、配置、reservation-owned frame、payload 与 collection 的 fallible allocation、resources API、Engine 两遍恢复/verify/backup/checkpoint 接入、CLI、metrics 和资源竞争测试。

clean revision 在 `${TEST_BLOCK_DEVICE}` ext4 持久路径完成 128 B、4 KiB、64 KiB、1 MiB 四组各 30 对 release A/B，所有内存守恒和 wall/CPU P95 门槛通过；原始报告及限制见 [WAL 恢复内存验证](../WAL_RECOVERY_MEMORY_VERIFICATION.md)。物理 HDD、原生 ARM64、cold cache、上层 `State`/`DurableRecord` owner 与 cgroup/RSS 保持开放。

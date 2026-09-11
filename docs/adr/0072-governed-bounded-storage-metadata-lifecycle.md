# ADR 0072：受治理且有界的 Storage 元数据与生命周期平面

- 状态：Accepted；Implemented
- 日期：2026-09-11
- 关联：ADR-0029、0048、0059、0060、0065、0071；HDD 目录成本、容量准入、orphan/quarantine/reclaim

## 背景与问题

Storage 的数据读写与发布耐久边界已经进入按设备 governor，但路径打开、文件类型/长度检查、目录枚举、generation 冲突扫描、容量统计及 orphan/quarantine/reclaim 仍直接调用文件系统。这些操作会在大目录或 HDD metadata miss 时产生真实排队；未治理会漏掉 deadline、公平、失败和服务时间，maintenance snapshot 还可能把目录扫描归入默认 interactive。

`next_generation` 当前对每个被 orphan 占用的候选 generation 重新扫描整个目录，最坏复杂度为 `O(gap × entries)`。这是 HDD 上不必要的重复目录访问。生命周期扫描虽有总 entry 上限，但一个不透明的整目录 permit 会长期占据 operation slot，逐 entry 一个 permit 又会在热目录产生过量原子与调度开销。

目标是在不改变文件格式、Manifest authority、同步强度和 lease 语义的前提下，建立 storage-local 共用 metadata I/O 边界；目录工作按固定小 quantum 让出设备额度，generation 只扫描一次。该设计不把 metadata operation 计数解释为实际 `getdents/stat` syscall 数，也不承诺 governor 使单次扫描更快。

## 决策

### 共通模块与调用所有权

新增内部 `metadata_io.rs`。它只依赖标准文件系统 API、`DeviceIoGovernor`、显式 `IoContext` 和稳定错误类型，不解析 Manifest、segment、quarantine 名称或业务状态。提供以下窄能力：

- symlink-following 与 no-follow metadata、可选 no-follow metadata；
- read-only file open、create directory/tree、rename、remove 与 directory sync；
- 受总 entry limit 和固定 entry quantum 约束的 directory scan。

每个调用方传入 caller-owned governor 和明确 context；模块不创建隔离 production governor，不持有 publication fence。publisher 专用 `publisher/io.rs` 继续拥有发布顺序和 namespace conflict 映射；两层可以复用共通 metadata adapter，但不能把生命周期 mutation 混进 publication attempt。

### 目录量子与错误语义

directory open 单独取得一个 metadata permit。之后每个最多 64 entries 的量子取得一个 permit，在其中推进 iterator、取得名称、路径和 file type；EOF 在最后量子内确认。这样同一长扫描会在量子间重新参与加权调度，临时 chunk 有固定上限，又不会对热目录逐 entry 进行 governor 原子操作。

总 entry limit 在接纳第 `limit + 1` 个条目前失败；非 UTF-8、iterator/file-type 错误及 governor admission 错误立即返回。准入失败发生在该量子推进前，重试不会继承半个不透明 iterator 结果。metadata permit 的 operation 数是软件调度量子，不冒充内核 syscall 或物理 seek 数。

### 接入范围与 workload

- `LocalStorage::open` 的 base 目录 create/type check、Manifest path/type/size/open/recheck、Base/Run source path/open metadata、启动目录扫描与 orphan/quarantine/purge 使用 commit-recovery；recovery seal 仍先于任何 GC mutation。
- freeze、compaction、全局/范围 checkpoint、history 的 generation、容量 scan 和回收使用 maintenance；显式 `reclaim_storage` 同样进入 maintenance context。
- backup active-file Manifest metadata 使用 bulk；maintenance snapshot 的文件/目录统计使用 maintenance，不得落入 interactive。
- 生命周期 rename 后分别同步源目录和 quarantine 目录；purge 删除后同步 quarantine。admission 不允许减少 sync 次数。

已在其他 crate 内独立治理的数据根、WAL、recovery pack、backup 与 index artifact 不迁入本模块。

### Generation 单遍算法

`next_generation` 接受目录 entry 上限和 governor。它只执行一次有界目录扫描，解析可能占用 storage generation 的 Base/Run 名称，求 `max(active_generation, observed_generation) + 1`。未知但以合法 generation 前缀冲突的文件也保守抬高水位；非 UTF-8 和超 entry limit 继续 fail closed。

该算法从重复全目录扫描收敛为 `O(entries)` I/O 与 `O(1)` generation 状态；允许跳过空洞，不复用较小 generation。generation 只要求单调与不冲突，不要求连续。

## 故障、可见性与计量不变量

- 只读 preflight/scan 的 admission 失败不得创建、删除或重命名文件；错误保留 governor 的稳定 code 与 retryable 属性。
- startup 在完整 Manifest/view 验证及 recovery seal 成功前不得执行 orphan GC。之后每次 rename/unlink 的部分成功沿用 quarantine 恢复语义，不改变 active authority。
- source path 检查、opened-file 检查和读取后的 Manifest length recheck 都保留，不能以减少 metadata 为由删除防竞态校验。
- lifecycle 的 data admitted/bytes 保持不变；metadata completion/failure 归入实际 workload，静止后 queued/in-flight 必须为零。
- 目录总量、purge file/byte、storage byte和 Manifest 上限继续使用 checked arithmetic；任何性能优化不得弱化这些门禁。

## 性能裁决

必须在持久文件系统上对 raw 与 governed 目录/生命周期只读工作执行至少 30 对交替样本，覆盖空目录、小目录和多量子目录，保持相同条目、排序、metadata 字段与正确性摘要。报告进程调用、physical read/write bytes、原始分位数和配对区间，并区分热 OS cache、虚拟块设备与真实 HDD。

单遍 generation 另以多个连续 orphan generation 验证一次扫描即可跳过；不得用 tmpfs 结果证明 HDD 收益。若治理量子在热目录出现稳定显著回归，先比较 16/32/64/128 quantum 并在前台干扰门禁下选择，不能取消治理或把整个 100k 目录包在一个 permit 中。

## 验证门禁

- 0、1、64、65、128、129 entries 的扫描 byte/name/type oracle、entry limit 与精确 quantum 计数；任一 admission/error/unwind 后零 permit 泄漏；
- 饱和 operation slot 时，base root 创建、Manifest/source open、generation/capacity scan、quarantine create/rename/purge 在各自 mutation 前可重试失败；
- 连续 future-generation orphan 只触发一次有界扫描，返回大于所有观察 generation 的单调结果；非 UTF-8、symlink、special file 与超限目录继续拒绝；
- startup old/new authority、recovery-before-GC、reader/backup lease、grace/byte/file purge、空间 backpressure、错误后的 pending record 与重开全部保持；
- 全 workspace、fault-injection、固定旧格式、六组真实 HTTP E2E、正式文档和单文件 3,000 行门禁通过；
- 原生 x86-64/ARM64 运行同一格式、错误、计数和生命周期门禁。真实物理 HDD 的 cold/warm、并发维护和长期 GC 债务仍需外部认证。

## 非目标

本 ADR 不引入持久容量 ledger，不把每次 metrics 目录扫描改为缓存值；若要消除扫描，必须另行设计 crash-reconstructible reservation 与 orphan accounting。本 ADR也不治理调用方最终返回行、Engine/index 内存，不改变 CRC/压缩/page/extent，不启用 `io_uring`、Direct I/O 或新的 SIMD 实现。

## 实现与验证记录

- 设计提交：`695d964`；实现提交：`e1d6620a11273ee909c7ca369b4ab92e304da817`。
- 共通 `metadata_io`、64-entry 量子、单遍 generation、commit-recovery/maintenance/bulk 分类和 purge 部分成功计量均已落地。
- production 持久工作盘 0/64/4,096 entries 各 30 对 A/B、原始样本、故障/兼容/架构边界见 [Storage 元数据验证记录](../STORAGE_METADATA_VERIFICATION.md)。

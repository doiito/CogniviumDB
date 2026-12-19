# ADR-0110：WAL命名空间流式治理与安全回收

- 状态：Implemented；软件与持久虚拟 ext4 warm-directory 门禁通过，物理 HDD 与原生 ARM64 门禁开放
- 日期：2026-09-13
- 关联：ADR-0054、0059、0060、0064、0104、0109；HDD最终设计第12.4、13.1、14.5、15、16.1节

## 问题与审计结论

WAL frame内容读写、fsync和输出容量已经使用共享device governor，但namespace仍有旁路。每次open、rotation、retention和reconcile都通过`read_dir + BTreeSet<u64>`保留全部segment id，默认可达65,536项；实际只需要条目数、segment数和最大id。目录存在性、目录打开、逐项类型/长度、regular-file身份/open、Manifest长度检查及部分create/remove/sync也没有统一metadata admission。大目录恢复或频繁rotation会造成不受调度的metadata burst和与条目数线性增长的未计费heap。

现有reconcile先建立segment集合，再只删除不在Manifest中的规范segment；规范Manifest temporary永久遗留。普通未知文件只把bootstrap标成非空，在已有Manifest的verify/open中可能被忽略。回收也没有先完整证明整个命名空间，因此若未来扩展清理对象，容易重现“先删合法orphan、后发现未知项”的非原子preflight边界。

## 决策

### 独立namespace模块

新增`crates/wal/src/namespace.rs`，集中以下职责：

- 目录存在性、真实目录检查、受治理的创建和同步；
- `read_dir`打开及每64项一个metadata permit的流式扫描；
- 255 encoded-byte名称限制、regular-file类型和规范名称分类；
- segment/Manifest的no-follow身份open与长度快照；
- 两遍reconcile的只读验证和分量子删除。

`files.rs`只保留规范名称、bounded内容读取和兼容薄封装；rotation、retention、recovery与reclaim只编排协议。模块和调用文件继续低于3,000行。

### O(1) inventory与两种扫描语义

Inventory只保存：

```text
entries
segment_count
maximum_segment_id
initialization_only
```

final segment id无需集合去重，因为同一目录不能有两个同名文件。`next_id = max(maximum_segment_id, active_id) + 1`全部checked。Manifest与规范temporary计目录容量但不参与id；segment 1且长度为零才可属于可续接的空初始化前缀。

bootstrap扫描允许把未知普通文件分类为`initialization_only=false`，使缺Manifest初始化在任何mutation前失败；已有Manifest的open/verify/rotation/retention/reconcile采用strict扫描，未知、非规范保留名、非UTF-8、超长名、符号链接、目录和特殊文件一律失败关闭。

### 64-entry metadata量子与verified open

目录open单独取得metadata permit；之后每最多64个`ReadDir::next + file_type`操作取得一个permit。量子只做常数状态解析，不嵌套取得同device permit，使`max_inflight_operations=1`仍可完成。量子结束即释放，让commit-recovery、interactive、maintenance和bulk重新按既有权重竞争。

segment与Manifest open在一个metadata admission内执行before symlink metadata、open、after handle metadata、Unix dev/inode比对并返回长度。Manifest长度在首个内容read前比较；sealed/current segment不再额外执行未治理的handle metadata。目录create、exists、sync和remove也进入同一计数边界。

### reconcile先证后删

reconcile在Engine证明活动recovery root后执行：

1. strict validation pass完整扫描，证明全部entry类型、名称和数量，不做mutation；
2. mutation pass重新逐项验证，以最多64项一个metadata permit删除不在活动Manifest中的规范segment和全部规范Manifest temporary，保留活动Manifest及活动sealed/current segment。

活动segment membership直接对已经校验为严格id递增的`manifest.sealed`做binary search，并单独比较current id，不构造第二个集合。第二遍合法remove失败形成精确pending债务并继续；成功删除后同步目录。第一遍失败必须零删除，两遍之间出现未知或特殊项立即停止。调用者仍必须排除恶意本机并发namespace修改。

### 可观测性与错误语义

`WalNamespaceSnapshot`至少暴露inventory passes/entries/quanta、verified opens、reconcile validation/mutation passes/entries/quanta、deleted temporaries和admission failures；`WalSnapshot`与Engine metrics透传。device governor的class/metadata计数是实际调度真值，静止时inflight operation/bytes必须为零。

准入错误保持原稳定`IO_*` code和retryable属性；Engine继续映射为Backpressure。命名空间结构问题为`WAL_CORRUPT`，配置/容量上限为既有`WAL_BACKPRESSURE`。在任何WAL字节、Manifest、head或幂等状态改变前发生的准入拒绝不得污染writer health；进入不确定I/O边界后的错误仍遵守sticky recovery fence。

## 正确性与故障门禁

1. bootstrap/strict inventory在0/1/64/65/上限项、id gap、temporary、未知、最大id和overflow上与独立oracle对拍，显式状态不随条目数增长。
2. operation limit=1时open、verify、rotation、retention和reconcile无嵌套死锁；量子为实际scanner合同，所有timeout发生在对应filesystem调用前并可重试。
3. 已有Manifest时未知普通文件、非规范保留名、非UTF-8和特殊项全部失败关闭；缺Manifest时同类项阻止初始化且零mutation。
4. 排在未知项之前的unreferenced segment/temporary在validation失败时不被删除；成功回收同时覆盖segment与temporary并保持活动文件逐byte不变。
5. verified open拒绝symlink、非regular和身份替换；长度、frame CRC、digest chain、Manifest coverage和旧格式fixture结果不变。
6. append/rotation/retention/recovery/reclaim的全部Error/Panic/进程exit矩阵继续通过，WAL head、幂等语义、capacity和device permit无泄漏。
7. workspace all-target/all-feature、strict Clippy、release、SDK/ABI、HTTP E2E、架构/正式文档和3,000行门禁通过。

## 性能与硬件门禁

production-profile持久路径A/B拒绝`/tmp`、`/dev/shm`、tmpfs、脏实现源码及旧报告。实际构造64/4,096/65,536个规范segment，比较旧集合inventory与新O(1)/64-entry治理inventory；每case至少30对交错样本，记录wall、当前线程schedstat、P50/P95/P99、配对区间、算法状态公式、metadata admissions、process I/O、挂载和设备。

硬门槛：next id、entry/segment count和initialization分类完全相同；新算法常驻显式状态不超过4 KiB且不随条目数增长；4,096/65,536项相对旧集合状态至少降低95%；4,096/65,536项wall/CPU P95不超过旧实现2倍，64项固定调度成本不超过5倍。reconcile两遍与temporary删除另列，不得用inventory收益掩盖回收回归。

物理HDD必须执行cold/warm、64/4,096/65,536项、open/verify/rotation/retention/reconcile、queue depth 1/2/4及query/ingest/index rebuild/backup干扰，保存设备read/write、await、队列、fsync、P95/P99与债务收敛时间。Virtual Disk和page-cache resident结果不能关闭该门禁。

x86-64与ARM64必须执行相同名称解析、排序无关fold、旧/新WAL格式、CRC auto/portable、故障、备份互换和完整E2E。目录控制流不适用SIMD；没有目标介质消融证据前不引入`io_uring`、Direct I/O、mmap或批量目录系统调用。

## 不采用的方案

- 不保留`BTreeSet`作为65,536项上限内的默认实现：publisher只需要最大id，reclaim可用已验证Manifest二分 membership。
- 不在一个metadata permit内扫描完整目录：大目录会长时间占用一个device operation slot。
- 不按目录枚举顺序边扫边删：后遇到未知项时无法恢复已经删除的orphan。
- 不删除未知文件：它们不是本组件拥有的对象；strict模式失败并要求操作员取证处理。
- 不缓存inventory跨rotation/checkpoint：崩溃和orphan会使缓存失效，文件系统namespace仍是权威。
- 不把CRC SIMD或异步payload I/O结果外推到目录枚举；优化必须按实际瓶颈分别证明。

## 实施顺序

1. 先提交本ADR。
2. 拆出namespace scanner、O(1) Inventory、verified open与计数器。
3. 接入recovery/Manifest、rotation、retention和两遍reconcile，清理规范temporary。
4. 透传Wal/Engine metrics并补齐故障、背压、恢复和兼容测试。
5. 完整软件门禁后在clean revision和`${PERSISTENT_DIR}`生成报告并更新正式文档；物理HDD与原生ARM64保持开放。

## 实施记录

- 设计提交：`922bc7f`；实现提交：`8a986acf1e5eeaf4ec4d46e4a5d9e99df753921f`。
- 原始报告：`docs/performance-reports/2026-09-13-wal-namespace-streaming-ab.json`，SHA-256 `a04d675925de17e50b4f48142a7545904f0fceb69ab23012203133f587cd4967`。
- 64/4,096/65,536 项各 30 对 warm A/B 全部通过；大目录 governed/raw P95 wall 为 0.801/0.688，CPU 为 0.801/0.688，状态模型降低 98.438%/99.902%。
- 96 次受治理 inventory 共处理 2,230,272 项和 34,944 个量子；35,136 次 Maintenance metadata admission 全部完成，静止 inflight operation/bytes 为零。
- 报告期间 physical read/write bytes 为零，设备为 WSL2 Virtual Disk 上的 `${TEST_BLOCK_DEVICE}` ext4；这不是物理 HDD、cold-cache 或原生 ARM64 认证。

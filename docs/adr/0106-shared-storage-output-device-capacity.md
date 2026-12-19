# ADR-0106：Storage 输出共享设备容量准入

- 状态：Implemented；设计提交 `2734531`，实现提交 `cd3de04`
- 日期：2026-09-13
- 关联：ADR-0048、0051、0059、0071～0074、0083、0104、0105；HDD最终设计第14.5、16.2节

## 问题

Storage 已有操作级 `OutputInventory`：一次扫描 root 与 quarantine 后，用 `max_storage_directory_bytes`、entry hard limit、单文件最大值和 Manifest 上界约束 freeze、compaction、global/history/range checkpoint。它解决了目录扫描放大和数据库自身的逻辑上限，但没有读取文件系统真实可用空间，也没有与同 device identity 的 WAL、External build 和备份目标共享容量承诺。

因此近满盘时，维护任务可能通过逻辑上限后创建 staged Base/Run，直到写入或同步才收到 `ENOSPC`。批量导入没有独立绕过路径：它通过普通 prepare、WAL 和 Storage publish，达到阈值后触发相同 freeze/compaction；只治理显式 checkpoint 仍会遗漏导入产生的物理输出。

一次性预留 `max_base_segments × max_base_segment_bytes` 不可接受。默认配置允许许多分段，最坏配置上界可能远大于本次实际 checkpoint，使有足够空间的小任务被拒绝。根据编码中的逻辑字节提前缩小上界也不安全：列目录、页头、过滤器、压缩回退和文件系统 allocation unit 都会改变物理长度。

## 决策

### 双层合同

保留现有 `OutputInventory` 的逻辑目录 bytes/entries/generation 合同，并增加独立的物理设备合同。两者必须都成功，不能用较大的文件系统空间绕过数据库 hard limit，也不能用较大的数据库 hard limit绕过真实可用空间。

新建 `crates/storage-local/src/output_capacity.rs`，集中以下职责：

- checked allocation-unit rounding 与 namespace envelope 公式；
- Manifest guard 和单文件计划；
- capacity permit 所有权与 storage 专项低频指标；
- 通过 Maintenance metadata admission 执行共通 `filesystem_capacity` 观测。

`lifecycle.rs`继续负责 namespace inventory、retire/quarantine/reclaim，不吸收物理容量算法。新增源文件保持远低于3,000行。

### 操作期 Manifest guard

`OutputInventory::open`在一次只读目录清单完成后、任何 staged 输出创建前，观察 storage root 所在文件系统并预留：

```text
manifest_guard = round_up(max_manifest_bytes, allocation_unit)
               + 1 × 64 KiB namespace envelope
```

guard 与 `OutputInventory` 同寿命，覆盖本操作的全部 Base/Run 输出、精确 Manifest 编码、temporary Manifest、rename、目录同步和内存 view 安装。`max_manifest_bytes`已经是编码器硬上界；精确 Manifest 必须不大于 guard 中的 payload 上界。

guard 不写持久 ledger。成功、普通错误和 unwind 都由 RAII 释放；进程退出后共享账本随进程消失，实际文件仍由下一次 `f_bavail` 和 startup reconciliation反映。

### 每个输出文件的独立 permit

每次 `admit_file(maximum_bytes)` 在创建 staged name 前重新观察文件系统，并在同一 device governor 中预留：

```text
file_request = round_up(maximum_bytes, allocation_unit)
             + 2 × 64 KiB namespace envelope
```

两个 envelope 对应 temporary name 与 no-replace final hard-link 同时存在的窗口；hard-link不重复计算文件payload。Manifest guard在共享账本中仍被占用，因此每次file request自动同时保留最终Manifest和紧急余量。

`maximum_bytes`必须来自将要创建的文件角色，而不是取更宽的通用格式上限：Base使用`max_base_segment_bytes`，Run使用该Run生产路径的完整编码上界。角色上界仍覆盖页、列目录、过滤器、CRC和压缩回退；不得用当前少量输入的实测长度缩小。否则把默认16 GiB通用Columnar上限误用于默认1 GiB Base，会在仍可安全写入Base时产生确定性的假性`DEVICE_CAPACITY`。

`OutputAdmission`不可复制并拥有 file permit。`record_staged_file`只借用它完成“实际编码长度不超过maximum”和逻辑inventory推进；permit必须继续持有到 staged file flush/sync、hard-link、temporary unlink、目录sync、受限reopen、CRC/强摘要/shape验证和Manifest binding完成。之后释放完整file permit；已同步final文件的实际分配由下一次新鲜`f_bavail`接管。

该逐文件交接避免整次checkpoint按全部最大段预留，也避免不安全的`consume/shrink`。permit持有期间实际文件与reservation会保守重复计量，可能降低并发但不会超配。不得在file sync之前释放，也不得用逻辑写入字节替代新鲜文件系统观测。

### 配置、错误与导入语义

`LocalStorageConfig.storage_capacity_emergency_reserve_bytes`默认1 GiB且必须非零；CLI/env为：

- `--storage-capacity-emergency-reserve-bytes`；
- `COGNIVIUM_STORAGE_CAPACITY_EMERGENCY_RESERVE_BYTES`。

配置在数据库目录创建前验证。容量不足保留共通可重试`DEVICE_CAPACITY`，不得改写成损坏或publication fence；观测、rounding和算术错误失败关闭。显式checkpoint/range checkpoint直接返回Engine `Backpressure`。

普通提交的WAL已经耐久后，阈值触发的可选freeze失败仍遵循既有语义：提交保持成功，`last_error_code`记录`DEVICE_CAPACITY`，后续在memtable hard limit前的prepare维护会在新WAL append之前返回背压。批量导入必须走相同prepare/WAL/freeze路径，不新增无容量准入的文件导入旁路。

真实写入、sync、reopen、CRC或Manifest发布失败继续使用既有I/O、损坏和recovery-required语义。容量准入不把已经发生的写回故障伪装成确定的前置拒绝。

### 可观测性

全局`resource_governor.device_io.capacity`继续是同设备WAL、External、backup与Storage的共同真值。Storage维护快照另增加：

- `storage_output_capacity_manifest_admissions_total`；
- `storage_output_capacity_file_admissions_total`；
- `storage_output_capacity_rejections_total`；
- `storage_output_capacity_last_file_required_bytes`；
- `storage_output_capacity_max_file_required_bytes`。

专项计数只作归因，不维护第二份reserved总量。静止时共享`reserved_bytes`必须为0；专项admission增量应等于一次成功操作的一个Manifest guard加实际创建的文件数。

## 正确性与故障门禁

1. 纯计划器覆盖allocation unit 1/4,096/65,536、零/边界/最大文件、Manifest和全部round/add/multiply overflow；requested必须非零。
2. 共享逻辑满盘owner使freeze、compaction、global/history/range checkpoint在第一项namespace mutation前返回可重试`DEVICE_CAPACITY`；现有Manifest、Base/Run、delta、head和ready不变。释放owner后相同操作成功。
3. multi-Base与range多输出逐文件重新观测；每个file permit跨越sync/reopen/binding，Manifest guard跨越整个操作。所有正常、错误hook和unwind结束后共享`reserved_bytes=0`。
4. WAL/External/backup持有同一governor owner时Storage拒绝；Storage持有guard/file permit时其他域也看到相同reserved总量。不得创建Storage私有capacity governor。
5. 阈值后自动freeze容量失败不回滚已耐久业务commit；后续显式维护或hard-limit preflight可重试。没有独立import旁路。
6. 0值配置在数据根创建前拒绝；默认/显式CLI值、startup log、metrics JSON、ABI/SDK兼容和HTTP E2E有自动化断言。
7. 完整workspace all-target、all-feature strict Clippy、publication fault/process、production all-target、architecture/formal-doc和单文件3,000行门禁通过。

## 性能与硬件门禁

新增production-profile持久路径A/B，拒绝`/tmp`、`/dev/shm`、tmpfs和已存在报告。覆盖1、16、128个顺序输出准入，每个case至少30对交替样本；raw arm执行相同plan与新鲜`statvfs`，governed arm再执行Maintenance metadata admission、Manifest guard/file共享预留和RAII释放。报告wall、当前线程schedstat、P50/P95/P99、配对bootstrap区间、process I/O、allocation unit、设备/挂载、capacity最终快照和clean source revision。

软件准入门槛为每次governed P95不超过50 us且相对raw不超过4倍；128输出的observations/admissions必须精确，静止reserved为0。该消融只判定算法与账本开销，不能替代真实Base/Run编码、sync、reopen或Manifest发布成本。

物理HDD必须在global/range checkpoint、freeze cascade和compaction上分别执行cold/warm、队列深度1/2/4、near-emergency、前台query+ingest以及与WAL/External/backup竞争，保存块设备实际读写、await/队列、fsync、P95/P99、放大和retired债务。Virtual Disk即使`ROTA=1`也不能关闭该门禁。

x86-64和ARM64必须执行相同公式、故障、E2E、格式互换与原生性能门禁。该设计不改变CRC、压缩或磁盘格式；现有IEEE CRC runtime继续按capability/self-test选择portable、x86或ARM backend。未有目标介质消融前不新增自有SIMD、压缩默认、Direct I/O、`io_uring`或mmap。

## 不采用的方案

- 不一次预留全部最大Base/Run：会按配置极值拒绝实际很小的多段checkpoint。
- 不持久化space ledger：文件系统namespace才是崩溃后的物理权威，已有startup reconciliation可处理orphan。
- 不根据writer逻辑字节缩小permit：它不能证明压缩回退、目录、journal、extent和allocation-unit分配。
- 不在每个写chunk做`statvfs`：每文件一次在安全性和metadata成本间边界清晰，数据I/O仍由既有governor分块。
- 不把`max_storage_directory_bytes`替换成物理余量：前者是数据库逻辑hard limit，两者用途不同。

## 实施顺序

1. 先提交本ADR。
2. 拆出`output_capacity.rs`，实现纯公式、Manifest guard、file permit和专项计数，保持lifecycle职责单一。
3. 依次接入freeze/compaction、global/history/range checkpoint，补齐普通错误与unwind生命周期。
4. 接入Config、CLI/env、Engine metrics、自动freeze/import语义及同设备竞争E2E。
5. 全功能门禁通过后，在clean revision和`${PERSISTENT_DIR}`持久路径生成A/B原始报告，再更新正式文档；物理HDD与原生ARM64未实测项继续保持开放。

## 实施记录

实现按上述顺序完成，独立容量模块没有扩大 `lifecycle.rs` 的算法职责；所有 Base/Run 生产调用点均持有线性 file admission到binding完成。后续全workspace near-full复核发现Base checkpoint曾错误复用通用Columnar文件上界，现已拆出Base角色计划并用精确边界测试及真实query/checkpoint fixture证明不会把16 GiB通用上限误报为1 GiB Base需求。clean实现提交上的持久虚拟ext4 A/B覆盖1/16/128输出、30对×128次，568,320次共享容量准入全部释放；governed P95 wall/CPU为1.039～1.202/1.040～1.210 µs，相对raw最高1.323/1.324倍，通过50 µs与4倍门槛。原始数据与限制见[Storage输出设备容量验证记录](../STORAGE_OUTPUT_DEVICE_CAPACITY_VERIFICATION.md)。

该实施不改变本ADR的物理HDD、native ARM64、真实ENOSPC/断电和完整输出I/O硬门禁，也没有据此启用新的SIMD、压缩默认、Direct I/O或`io_uring`。

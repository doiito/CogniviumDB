# ADR-0105：备份目标设备共享容量准入

- 状态：Implemented；实现与证据见 `docs/BACKUP_DEVICE_CAPACITY_VERIFICATION.md`
- 日期：2026-09-13
- 关联：ADR-0048、0059、0062、0065、0093、0104；HDD最终设计第14.5、16.2节

## 问题

本地备份已经固定主状态、WAL、恢复包与索引制品的不可变来源，并把源读取、目标写入、目标回读和发布屏障路由到按device identity注册的I/O governor。它仍缺少目标容量准入：复制任务可以在目标设备接近满盘时创建目录并写出部分文件，也看不到同设备External构建或WAL提交已经承诺的空间。

仅比较源文件逻辑字节与一次`statvfs`不够。大量小文件分别占用文件系统allocation unit，目标还会新增目录、inode、目录项、临时Manifest和journal/extent metadata。只使用固定剩余百分比也无法覆盖大快照、并行shadow build和两个generation共存。

备份失败会保留不含完成Manifest的部分目标用于诊断。容量permit不能假定失败会删除这些字节；后续任务必须重新观察真实`f_bavail`。当前没有可靠的逐文件物理分配归属，因此不能通过猜测“已写百分比”提前缩小permit。

## 决策

### 共通文件系统观测

`resource-governor`提供一次共通、只读的文件系统容量观测：

```text
FilesystemCapacity {
    available_bytes      = f_bavail × f_frsize
    allocation_unit_bytes = f_frsize
}
```

两项均使用checked arithmetic，allocation unit必须非零；路径不存在、系统调用失败或溢出返回非重试`DEVICE_CAPACITY_OBSERVATION`。既有`filesystem_available_bytes`保留为兼容包装。该值表示普通服务身份可分配的空间，不使用`f_bfree`侵占保留块。

容量观测本身通过目标设备Bulk metadata admission执行。设备identity仍由`DatabaseRuntime`解析；路径字符串相等、同一父目录或Unix `st_dev`都不被表述成物理主轴证明。复杂RAID/LVM/网络卷需部署期resolver和实盘验证。

### 备份容量计划

`backup-local::capacity`成为独立私有模块，接收冻结后的sources、去重目录集合、精确Manifest编码长度和allocation unit，输出checked `BackupCapacityPlan`。公式为：

```text
payload_allocated_upper = Σ round_up(source.bytes, allocation_unit)
manifest_allocated_upper = round_up(exact_manifest_bytes, allocation_unit)
namespace_objects = source_files + created_directories + root + manifest
namespace_envelope = namespace_objects × 64 KiB

requested_bytes = payload_allocated_upper
                + manifest_allocated_upper
                + namespace_envelope
```

零字节源文件的payload项为0，但仍计一个namespace envelope。Manifest预编码继续使用64字符占位digest；真实BLAKE3文本同为固定64字符，因此漂亮打印后的长度精确相同。目录集合沿用现有有界、去重、前缀安全检查，不额外扫描目标树。所有加法、乘法和向上取整溢出返回非重试`BACKUP_CAPACITY_LIMIT`。

64 KiB是每个新namespace object的保守metadata envelope，不是文件系统allocation unit，也不声称精确预测journal。文件内容的block padding由实际`f_frsize`另算。该常量是格式无关的资源策略；只有目标文件系统故障与near-full证据证明不足时才提高，不能用平均文件大小降低。

### 准入、生命周期与失败语义

顺序固定为：

1. 验证配置、来源/目标路径、目录集合、文件数和所有source声明长度；目标已存在仍优先返回`BACKUP_EXISTS`。
2. 用占位digest预编码Manifest，得到精确长度并生成容量计划。
3. 在目标device governor上做一次受治理文件系统观测，再预留`requested_bytes`和非零emergency reserve。
4. 只有成功取得permit后才能创建目标根目录；permit覆盖所有复制、每文件`sync_all`、回读验证、嵌入方完整恢复验证、Manifest rename及目标根/父目录最终sync。
5. 成功、普通错误或unwind均由RAII释放完整permit。失败后已经物化的部分目标继续由下一次真实`f_bavail`反映；调用方必须换新目标或按现有诊断/清理流程处理。

任务进行中，真实已写字节与未缩小的完整permit会保守重复计量。这会降低并发准入但不会超配。首实现不增加`consume/shrink`：文件系统压缩、稀疏、reflink、extent metadata、并发外部写入和延迟分配使逻辑写入量不能安全替代实际空间变化。后续只有建立跨文件系统可验证的物化归属合同后才能优化。

容量不足返回可重试`DEVICE_CAPACITY`，不得创建目标根，也不修改源文件、WAL、Storage、索引generation或数据库ready状态。Engine的backup错误映射必须保留所有`retryable` StableError为`Error::Backpressure`；`BACKUP_EXISTS`仍为Conflict，其他完整性错误保持Corruption。真实写入、sync、readback或发布失败继续使用原故障语义，不能改写成确定的容量拒绝。

### 配置与可观测性

新增：

- `DatabaseConfig.backup_capacity_emergency_reserve_bytes`，默认1 GiB，建库/打开任何目录前验证非零；
- `--backup-capacity-emergency-reserve-bytes`；
- `COGNIVIUM_BACKUP_CAPACITY_EMERGENCY_RESERVE_BYTES`；
- 启动日志输出最终值。

备份目标使用registry中目标device identity对应的既有`capacity`快照。`admissions/rejections/observations/last_required_bytes/last_available_bytes/peak_reserved_bytes/reserved_bytes`因此与同设备WAL和External任务合并；跨设备备份只增加目标域容量计数。静止后`reserved_bytes`必须为0。首实现不创建第二套孤立容量账本，也不把源设备读取字节计作目标空间。

## 模块边界

```text
crates/resource-governor/src/filesystem.rs  共通available/allocation-unit观测
crates/backup-local/src/capacity.rs          纯容量公式、checked rounding与测试
crates/backup-local/src/model.rs             BackupIo的emergency policy
crates/backup-local/src/publisher.rs         preflight、准入和permit生命周期
src/engine/backup.rs                         目标identity与错误分类
src/engine.rs                                DatabaseConfig；不扩大engine.rs业务逻辑
src/bin/cogniviumd.rs                        CLI/env与启动日志
```

任何新增源文件保持远低于3,000行；不把容量公式、文件复制、Engine快照协调重新合并到单个大文件。

## 正确性和集成门禁

1. allocation unit为1/4,096/65,536，空文件、多小文件、嵌套目录、Manifest exact boundary和全部溢出分支有独立oracle。
2. backup-local测试用同一个目标governor持有确定性的逻辑满盘owner；publish返回可重试`DEVICE_CAPACITY`，目标根不存在、source逐字节不变、permit未泄漏；释放owner后相同plan成功并可verify。
3. source与destination governor分离时，只竞争destination capacity；共享实例时与现有I/O计数共同可见。结束、每个错误hook与每个panic hook后`reserved_bytes=0`。
4. Engine同设备容量拒绝保持commit/storage/WAL/index水位、ready和目标namespace不变；跨设备resolver的目标域拒绝不污染source域容量计数，释放后重试成功。
5. CLI默认值、显式值、0值在目录创建前拒绝；metrics JSON与启动日志可见。
6. 完整workspace、all-feature strict Clippy、publication fault、backup process、ABI/SDK、E2E、architecture/formal-doc和production all-target门禁通过。

## 性能与硬件门禁

新增production-profile持久路径A/B，至少30个交替样本，覆盖1×1 MiB、16×4 KiB和不少于1,024个小文件的容量计划。报告原始样本、P50/P95/P99、当前线程schedstat、进程I/O、source/Manifest/目录shape、文件系统allocation unit、共享capacity快照和source revision；harness拒绝`/tmp`、`/dev/shm`、tmpfs及已存在报告。

软件准入消融门槛为governed P95不超过50 µs且相对无共享reservation的同shape preflight不超过4×。完整备份另保留既有copy+sync+readback报告，不能用metadata消融替代RTO、写入吞吐或near-full行为。

生产HDD必须分别测同盘/跨盘、cold/warm、队列深度1/2/4、near-emergency、前台query+ingest、External build和checkpoint干扰，并保存块设备实际读写、队列、fsync、P95/P99与债务。当前Virtual Disk即使`ROTA=1`也不能关闭物理HDD门禁。

x86-64和ARM64必须执行相同格式、公式、故障、E2E及原生性能门禁；跨架构备份bytes和恢复结果完全相同。容量准入不改变CRC、BLAKE3、压缩或磁盘格式。现有CRC runtime继续在capability/self-test通过时选择x86或ARM硬件backend并保持portable oracle；本ADR不授权新压缩、自有SIMD、Direct I/O、`io_uring`、reflink或sendfile。

## 实施顺序

1. 先提交本ADR。
2. 实现共通文件系统shape和纯备份容量计划，完成单元/溢出测试。
3. 将permit接入publisher第一项namespace mutation之前，补齐错误分类、fault/unwind与跨设备测试。
4. 接入DatabaseConfig、CLI、metrics断言及真实服务E2E。
5. 全门禁通过后在clean revision上生成`${PERSISTENT_DIR}`持久报告，记录不能关闭的物理HDD/ARM64项目，再更新正式文档。

## 实施记录

设计先以提交`291f21a`冻结，实现提交`67afee3cb188fbf94a0f065fc85b074624e66ece`完成共通文件系统观测、独立容量计划模块、目标device共享permit、Engine/CLI配置与错误映射、故障/跨设备/E2E测试。workspace all-target、strict Clippy、publication fault、E2E、production all-target、SDK、ABI、架构和正式文档门禁均通过。

clean x86-64持久ext4报告覆盖三个shape各30对、每arm每样本256次。governed P95 wall/CPU分别为1,100/1,112 ns、1,132/1,141 ns和3,231/3,240 ns，相对raw最高1.224/1.226倍，均通过50 us与4倍门槛；23,040次permit结束后`reserved_bytes=0`。原始报告SHA-256为`ca7bf119390c8392f7e23703e374402256838cf79cd349c07082d0241e8f994c`。

该设备为Virtual Disk，physical read/write bytes为0，且本轮没有原生ARM64结果。因此物理HDD的copy/fsync/readback、near-full与干扰矩阵、双原生架构和跨架构恢复仍是硬门禁，不能由本实施状态关闭。

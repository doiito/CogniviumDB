# ADR-0107：索引制品 generation 与 pin 增长容量准入

- 状态：Accepted；按本设计顺序实施
- 日期：2026-09-13
- 关联：ADR-0048、0063、0065、0080、0081、0083、0093、0095～0102、0104～0106；HDD最终设计第12.2、14.5、16.3节

## 问题与审计结论

索引制品本地Store有三条生产发布路径：内存文件集合、流式producer和External workspace。External已经在创建staging及消费source前取得共享device capacity permit，但只按逻辑workspace与固定Manifest上界相加，没有按目标allocation unit或namespace对象计费；内存集合与流式producer只有逻辑文件/generation hard limit，没有读取真实可用空间。Engine也把External的`DEVICE_CAPACITY`改写成Conflict而不是可重试背压。

这正是容量公式中“pinned generation增长”的剩余缺口。旧generation被查询、回滚窗口或备份pin时，其已物化文件已经计入文件系统`f_bavail`，不能再为同一旧字节建立永久reservation，否则会双重计费并把每次查询变成容量热路径。真正新增的物理增长发生在新shadow generation发布；所有发布路径都在同一device ledger预留新generation的最大同时占盘量，便能在旧generation仍被pin时安全拒绝或发布。后续每次新构建的新鲜`f_bavail`自然包含此前保留的全部generation。

本ADR因此不在reader lease获取时做`statvfs`，也不为已有文件长期占用RAII permit；它补齐所有新索引generation输出的前置准入，并保留现有lease/reclaim正确性。

## 决策

### 独立容量模块

新增`crates/index-artifact-local/src/capacity.rs`，集中：

- checked allocation-unit rounding及分散多文件的最坏allocation slack；
- exact buffered、bounded streaming与External workspace三种计划；
- 共享filesystem观测和permit获取；
- publication-kind专项低频计数。

Store的发布、I/O、Manifest与回收状态机保持在原模块；Engine不复制容量公式。新模块和既有文件均保持在3,000行以内。

### 统一物理上界

每个计划都包含payload、Manifest及namespace三部分。每个namespace object使用64 KiB保守包络；generation目录从temporary原子rename为final，不同时复制inode，因此只计一个目录对象。quarantine rename同理，失败遗留的实际文件由后续`f_bavail`反映。

内存文件集合已经知道每个实际长度和精确Manifest：

```text
buffered_payload = Σ round_up(actual_file_bytes, allocation_unit)
buffered_manifest = round_up(exact_manifest_bytes, allocation_unit)
buffered_objects = file_count + Manifest + generation_directory
```

流式producer只声明file count和generation最大逻辑bytes。为覆盖最大字节分散到多个extent的allocation slack：

```text
distributed_upper(total, n)
    = round_up(total, allocation_unit)
    + (n - 1) × (allocation_unit - 1)

streaming_payload = distributed_upper(maximum_total_bytes, file_count)
streaming_manifest = round_up(MAX_MANIFEST_BYTES, allocation_unit)
streaming_objects = file_count + Manifest + generation_directory
```

External plan的`maximum_workspace_bytes`已经是scratch与final同时占盘的生命周期上界；最大同时存在的文件数为`maximum_scratch_entries + final_file_count`：

```text
external_payload = distributed_upper(maximum_workspace_bytes, live_file_count)
external_manifest = round_up(MAX_MANIFEST_BYTES, allocation_unit)
external_objects = live_file_count + Manifest + generation_directory
```

全部count、乘法、加法与转换checked；零allocation unit、零文件、超过Store hard limit或overflow失败关闭。空间判定统一为共享governor的：

```text
available >= device_reserved + requested + capacity_emergency_reserve
```

默认紧急余量继续使用现有1 GiB配置，不新增相互矛盾的pin配置。

### 生命周期与错误语义

三条路径都按以下顺序：验证seed/config/shape与generation不存在，受治理地读取目标root文件系统容量，取得permit，然后才创建temporary generation目录或消费producer/source。permit持有到全部内容/Manifest同步、generation rename、父目录同步、成功返回或失败清理结束；普通错误和unwind由RAII释放。

容量不足保留可重试`DEVICE_CAPACITY`。Engine的`index_error`必须把它映射为Backpressure，保持数据库ready、Catalog/active generation、WAL和幂等key不变；释放共享owner后原请求可用相同key重试。真实write/sync/rename不确定性继续使用既有artifact错误、quarantine和Catalog不发布语义，不能伪装成前置容量拒绝。

### Pin与回收不变量

1. 获取current reader handle不增加磁盘字节，不观察文件系统，也不创建capacity permit。
2. 新generation准入时的真实`f_bavail`已经扣除了active、retired、leased、quarantine及其他实际文件；共享账本再扣除尚未完全物化的并发任务。
3. 新generation发布期间旧generation即使有reader lease也不影响容量正确性；若余量不足，新增长在staging前拒绝。
4. generation发布成功后释放permit；其真实字节由下一次`f_bavail`接管。reclaim只移动/删除已有inode，不产生负reservation或提前归还估算空间。
5. retained generation数量仍由Catalog/运维策略控制；容量准入防止ENOSPC，不替代保留、legal hold、回滚窗口或长期债务策略。

### 可观测性

新增Store/Engine只读快照：

- `index_artifact_buffered_capacity_admissions_total`；
- `index_artifact_streaming_capacity_admissions_total`；
- `index_artifact_external_capacity_admissions_total`；
- `index_artifact_capacity_rejections_total`；
- `index_artifact_capacity_last_required_bytes`；
- `index_artifact_capacity_max_required_bytes`。

专项计数只做归因；`resource_governor.device_io.capacity`仍是唯一reserved真值。静止时`reserved_bytes=0`。

## 正确性与故障门禁

1. 纯计划覆盖allocation unit 1/4,096/65,536、零/单/4,096文件、空文件、分散slack、Manifest边界和全部overflow。
2. buffered、streaming、External各自用共享满盘owner证明拒绝先于temporary目录和producer/source消费；释放后重试得到相同制品与Manifest。
3. 三条路径的success、每个既有注入Error及unwind后permit归零；capacity指标按kind精确增加，拒绝不伪造admission。
4. Engine持有旧index reader lease并构建新generation：共享容量不足时Catalog、active/retired状态、WAL/head/ready和旧查询不变；释放竞争owner后同key成功，旧lease继续读旧generation，随后按策略回收。
5. 同设备WAL、Storage、External/普通artifact和backup竞争同一ledger；不同device identity不互相污染。
6. 完整workspace、all-feature strict Clippy、production、SDK/ABI、publication fault/process、旧格式和八组HTTP E2E继续通过。

## 性能与硬件门禁

新增production-profile持久路径A/B，拒绝`/tmp`、`/dev/shm`、tmpfs、脏实现源码和已存在报告。覆盖buffered/streaming/External及1/16/128/4,096文件shape，每case至少30对；raw arm做相同计划与新鲜文件系统观测，governed arm增加对应workload metadata admission、共享reservation与RAII释放。报告wall、当前线程schedstat、P50/P95/P99、配对bootstrap区间、allocation unit、设备/挂载、process I/O及capacity守恒。

软件门槛为governed P95每次不超过50 µs且相对raw不超过4倍。该消融只认证计划/观测/账本，不替代真实artifact写入、fsync、reopen、old-reader干扰或回收。

物理HDD必须执行old-generation pinned与unpinned两臂、eager/streaming/External、cold/warm、queue depth 1/2/4、near-emergency、query+ingest+rebuild+backup干扰，保存块设备实际读写、await/队列、fsync、P95/P99、写放大和quarantine/retained债务。Virtual Disk不能关闭该门禁。

x86-64与ARM64必须执行相同公式、故障、格式互换、E2E和原生性能矩阵。本改变不涉及磁盘格式、CRC或codec；未有目标介质消融前不新增自有SIMD、压缩默认、Direct I/O、mmap或`io_uring`。

## 不采用的方案

- 不在每次query pin时预留一个最大generation：同generation多reader会重复计费，并给热读增加`statvfs`和全局锁。
- 不把已有leased文件重新加入reserved：`f_bavail`已经扣除这些实际extent。
- 不只治理External：eager与流式shadow generation同样会在旧代际被pin时增长磁盘。
- 不按聚合逻辑bytes直接等同物理bytes：多小文件的allocation slack和namespace开销在HDD近满盘不可忽略。
- 不因capacity permit成功而弱化write/sync后不确定性：准入只能证明前置空间上界，不能证明介质未来不会失败。

## 实施顺序

1. 先提交本ADR。
2. 实现独立计划器、专项计数及Store共通reserve helper。
3. 依次接入buffered、streaming和External路径，保持各自原子发布状态机不变。
4. 接入Engine错误映射与metrics，补齐pin竞争、普通错误、unwind和重试测试。
5. 完整功能门禁通过后，在clean revision和`${PERSISTENT_DIR}`生成A/B原始报告并更新正式文档；物理HDD和原生ARM64证据继续开放。

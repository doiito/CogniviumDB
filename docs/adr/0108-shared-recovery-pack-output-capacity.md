# ADR-0108：恢复包顺序输出共享设备容量准入

- 状态：Implemented；设计提交`82f8076`，实现提交`4da4e97`
- 日期：2026-09-13
- 关联：ADR-0048、0057、0058、0064、0079、0104～0107；HDD最终设计第12.2、14.5、16.2节

## 问题与审计结论

checkpoint recovery pack 是当前唯一仍会在没有真实文件系统容量准入的情况下持续增长的大型生产输出。writer 已受同设备 I/O governor 治理，具有记录、页、文件和目录逻辑上限，并按 temporary file → flush → file sync → no-replace hard-link → temporary unlink → directory sync 原子发布；这些合同不能阻止近满盘时在中途写入才收到 `ENOSPC`。Engine 又把全部 provider 错误映射为 `RecoveryRequired`，使本可重试的前置空间不足错误错误地进入恢复故障语义。

不能直接预留 `RecoveryPackConfig.max_file_bytes`。其生产默认值是 1 TiB，而本次 checkpoint 的实际编码长度在顺序消费历史前未知；按配置极值预留会在有足够空间完成普通 checkpoint 的设备上虚假拒绝。也不能先扫描一遍求精确长度：这会重复读取权威 WAL/旧 pack、重复序列化及可能的压缩工作，破坏一次顺扫和 HDD 成本边界。

本 ADR 增加两级物理容量合同：在任何 namespace mutation 和 producer 消费前取得固定 namespace guard；在真正提交每个顺序数据 write 前按逻辑文件增长所跨越的 allocation unit 取得短生命周期 permit。既有逻辑上限、格式、故障点和 orphan/reconcile 语义保持不变。

## 决策

### 独立容量模块与依赖方向

新增 `crates/recovery-pack-local/src/capacity.rs`，集中：

- allocation-unit checked rounding和顺序增长公式；
- namespace guard、capacity-aware `Write` adapter与专项计数；
- 通过 Maintenance metadata admission 执行的新鲜 `filesystem_capacity` 观测；
- production-profile 持久路径 A/B harness。

`writer.rs`只编排恢复包格式和原子发布，不复制容量算法；`files.rs`继续负责受信目录与命名；共通 device ledger仍只存在于`resource-governor`。所有新增及既有正式源文件保持在3,000行以内。

### 发布期 namespace guard

在`files::prepare`之前，必须验证 recovery directory 的已存在父目录，并在该父目录所绑定的设备上观察容量。固定计划为：

```text
namespace_request = 3 × 64 KiB
```

三个保守对象包络覆盖首次创建 recovery directory、temporary entry以及 hard-link 后 temporary/final 两个名字同时存在的窗口；目录已存在时仍使用相同上界，避免路径状态分支形成较弱合同。guard在共享 device ledger 中加入默认 1 GiB emergency reserve，并持有到 final link、temporary unlink、目录同步及成功返回，或任意普通错误/unwind退出。

容量拒绝发生在`files::prepare`、temporary create和producer调用之前。拒绝不得新建 recovery目录、不得消费历史、不得改变storage checkpoint、WAL retention anchor或现有pack。

### 顺序文件增长准入

文件总长在消费producer前未知，因此不建立整文件长期permit。capacity-aware writer放置于`GovernedWriter<File>`之外、64 KiB `BufWriter`之下：

```text
File <- GovernedWriter <- CapacityWriter <- BufWriter <- DigestingWriter
```

每次`CapacityWriter::write(offered)`在调用内层writer前，用当前已成功写入的逻辑长度`L`计算：

```text
growth(L, N, unit) = round_up(L + N, unit) - round_up(L, unit)
```

全部转换、加法与rounding checked。`N=0`或growth为0时不观察、不预留；growth非零时对 recovery directory 执行一次受治理的新鲜容量观测，以相同emergency reserve从共享ledger取得growth permit，然后才调用内层受治理写入。成功短写只把`L`增加实际返回字节；错误不推进`L`。permit跨越实际系统写调用，并在调用返回后释放：已分配块此时由下一次新鲜`f_bavail`接管，避免把同一字节同时作为实际extent和长期reservation重复计费。

adapter不实现seek，不允许洞文件；恢复包现有writer只做从offset 0开始的顺序写。`BufWriter`保持64 KiB边界，内层I/O governor仍可按其`max_request_bytes`产生短写并由`write_all`继续推进。capacity error作为包含原`StableError`的`std::io::Error`向上传递，现有`format::io_error`恢复`DEVICE_CAPACITY`，不得扁平化为介质I/O错误。

Linux延迟分配必须满足：writer-visible `f_bavail`在顺序write返回后反映已分配或已保留的块。真实目标文件系统需要near-full与并发写验证；若某目标文件系统不能满足该合同，部署必须失败关闭，不得以本软件A/B门禁替代。namespace/journal等非payload增长继续由64 KiB对象包络与1 GiB emergency reserve覆盖。

### 配置与资源注入

`RecoveryPackConfig.capacity_emergency_reserve_bytes`默认1 GiB、必须非零，并使用serde default保持旧配置可读。CLI/env分别为：

- `--recovery-pack-capacity-emergency-reserve-bytes`；
- `COGNIVIUM_RECOVERY_PACK_CAPACITY_EMERGENCY_RESERVE_BYTES`。

配置必须在数据根mutation前验证。`RecoveryPackResources`增加可选共享容量计数器引用；`new`保持库调用兼容并使用无专项观测的安全容量合同，Engine显式注入自身拥有的进程期计数器。reader/reconcile不产生输出增长，不执行该准入。

### 错误、checkpoint和orphan语义

前置或增长准入不足保留可重试`DEVICE_CAPACITY`。Engine的recovery-pack provider映射仅将该code转为`Backpressure`；格式损坏、真实write/sync/link不确定性和其他provider错误仍为`RecoveryRequired`。

storage checkpoint可能已在恢复包发布前完成；容量背压不撤销该安全快照，但不得发布WAL retention anchor，也不得删除旧WAL根。释放竞争owner后，同一checkpoint可以重试并重新顺扫权威历史。

既有ADR-0058规定Error/unwind/exit允许留下未引用temporary文件并由启动reconcile回收。本设计不在capacity error上引入特殊即时删除；写入中途被拒绝时允许留下受目录/文件上限约束的temporary，下一次`f_bavail`会计入其实际占盘。namespace guard和growth permit仍必须RAII归零。该保留避免失败清理覆盖原错误或改变故障注入语义。

### 可观测性

新增库/Engine快照：

- `recovery_pack_namespace_capacity_admissions_total`；
- `recovery_pack_growth_capacity_admissions_total`；
- `recovery_pack_capacity_rejections_total`；
- `recovery_pack_capacity_last_growth_required_bytes`；
- `recovery_pack_capacity_max_growth_required_bytes`。

专项计数只作归因；`resource_governor.device_io.capacity`仍是唯一reserved真值。静止时`reserved_bytes=0`。namespace rejection不伪造admission；同一次失败若先有若干成功growth admission，已完成的计数保留，随后reconcile处理实际temporary。

## 正确性与故障门禁

1. 纯公式覆盖allocation unit 1/4,096/65,536，0/1/边界/最大write、跨unit、短写推进、`u64`/`usize`转换及全部overflow。
2. 共享满盘owner证明namespace拒绝早于目录创建、temporary创建和producer消费；释放后相同输入重试成功。
3. 增长阶段注入满盘，证明错误保持`DEVICE_CAPACITY`和retryable，未发布final/descriptor/WAL anchor；temporary允许存在，reconcile后删除；普通错误与unwind后共享reservation归零。
4. 短写、Interrupted、WriteZero、I/O admission timeout和capacity error逐项对拍，逻辑offset只按成功字节推进，既有pack bytes/digest保持逐byte稳定。
5. Engine完成storage checkpoint后受共享WAL/Storage/index/backup owner竞争而拒绝恢复包时，head/ready/旧WAL根不变；释放owner后checkpoint成功并可从新pack恢复。
6. 默认/旧serde/显式CLI/env、零值拒绝、startup log、metrics JSON、SDK/ABI兼容与HTTP E2E均有自动化断言。
7. 所有既有recovery pack fault points、进程exit、reopen、reconcile、backup/restore、workspace all-target/all-feature strict Clippy、production与正式文档门禁继续通过。

## 性能与硬件门禁

新增production-profile持久路径A/B，拒绝`/tmp`、`/dev/shm`、tmpfs、脏实现源码和已存在报告。覆盖4/64/1,024 MiB逻辑顺序增长，以及4/64/1,024 KiB写入shape，每case至少30对交替样本；raw arm执行同一growth公式和新鲜`statvfs`，governed arm增加Maintenance metadata admission、共享reservation与RAII释放。报告wall、当前线程schedstat、P50/P95/P99、配对bootstrap区间、allocation unit、设备/挂载、process I/O、observations/admissions和最终ledger守恒。

软件准入门槛为每次非零growth governed P95不超过50 us且相对raw不超过4倍。该消融只认证公式、观测与账本；恢复包真实端到端性能仍用已有checkpoint/recovery基准报告编码、压缩、CRC、写入、fsync、reopen和恢复时间。

物理HDD必须覆盖raw/Zstandard/LZ4、cold/warm、queue depth 1/2/4、near-emergency、不同pack规模、checkpoint与query/ingest/index rebuild/backup干扰，保存块设备实际读写、await/队列、fsync、P95/P99、写放大、temporary债务和恢复耗时；必须包含真实或受控故障设备上的`ENOSPC`及延迟分配可见性验证。Virtual Disk即使报告`ROTA=1`也不能关闭该门禁。

x86-64与ARM64必须执行相同公式、故障、格式互换、E2E和原生性能矩阵。公式使用固定宽度checked整数，不依赖native endian或SIMD；本变更不改变磁盘格式、CRC或codec。IEEE CRC继续由既有runtime按capability/self-test选择portable、x86或ARM backend；没有目标介质证据前不新增自有SIMD、改变压缩默认、启用Direct I/O、mmap或`io_uring`。

## 不采用的方案

- 不预留`max_file_bytes`：默认1 TiB会把合法小checkpoint变成虚假满盘。
- 不做两遍历史扫描：会加倍HDD读、序列化、CRC与压缩成本，并扩大两遍之间的状态证明。
- 不长期累积每个growth permit：实际extent与reservation会双重计费，完整pack接近两倍空间需求。
- 不完全依赖最终`ENOSPC`：这会把可重试背压推迟到已消费历史和已写temporary之后。
- 不跳过`statvfs`或缓存长期available：并发任务和外部写入会使旧观测失效。
- 不在capacity failure上改变orphan清理：reconcile才是既有崩溃后namespace权威。

## 实施顺序

1. 先提交本ADR。
2. 实现独立计划器、capacity-aware writer、专项计数和单元/故障测试。
3. 接入publisher，确保namespace准入先于mutation/producer，保持格式与故障点不变。
4. 接入Config、CLI/env、Engine错误映射与metrics，补齐checkpoint竞争和重试测试。
5. 完整功能门禁通过后，在clean revision和`${PERSISTENT_DIR}`持久路径生成A/B原始报告并更新正式文档；物理HDD与native ARM64证据继续开放。

## 实施记录

实现保持格式writer、namespace和容量算法三层分离；默认1 GiB紧急余量、CLI/env、Engine Backpressure映射及五项专项指标已接通。全publication Error/Panic故障点、namespace/growth确定性拒绝、orphan reconcile、Engine WAL anchor保持和释放后重试均通过，既有pack digest与格式未改变。

clean实现提交上的x86-64持久虚拟ext4 A/B覆盖4 MiB/4 KiB、64 MiB/64 KiB和1 GiB/1 MiB三种逻辑增长形态，每种30对×128次×1,024 growth；11,808,000次共享admission全部释放。governed P95 wall/CPU最高1.029/1.029 µs，相对raw最高1.225/1.225倍，通过50 µs与4倍门槛。原始数据、SHA-256及限制见[恢复包输出设备容量验证记录](../RECOVERY_PACK_OUTPUT_CAPACITY_VERIFICATION.md)。

该实施不改变本ADR的物理HDD、延迟分配可见性、真实ENOSPC/断电、完整payload I/O和native ARM64硬门禁，也没有据此启用新的SIMD、压缩默认、Direct I/O、mmap或`io_uring`。

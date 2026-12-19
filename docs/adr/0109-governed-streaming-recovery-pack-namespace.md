# ADR-0109：恢复包namespace流式扫描与元数据治理

- 状态：Implemented；软件与持久虚拟盘门禁通过，物理HDD和原生ARM64门禁开放
- 日期：2026-09-13
- 关联：ADR-0058、0059、0064、0072、0073、0108；HDD最终设计第12.2、14.5、16.2节

## 问题与审计结论

恢复包内容读写已经共享device I/O governor，ADR-0108也治理了新增物理空间，但namespace仍有旁路：publisher用`read_dir`加`BTreeSet<u64>`求最大pack id，最多为65,536个条目建立未接入父预算的节点；publisher/reconcile的目录打开、枚举、`file_type`、`metadata`以及reader的symlink/open/identity/length检查没有统一metadata admission。大目录checkpoint或集中重启会形成不公平metadata burst，集合还会把只需最大值的流式问题变成`O(entries)`常驻内存。

reconcile当前边枚举边删除。若合法旧pack先于未知/特殊条目返回，可能已经删除部分文件才报告namespace损坏；现有单未知文件测试没有覆盖该顺序。ADR-0058要求未知项不被当作可回收对象，恢复根切换后的旧pack删除虽然允许部分成功债务，但namespace合法性必须先完整证明。

## 决策

### 独立namespace模块

新增`crates/recovery-pack-local/src/namespace.rs`，集中受治理的：

- 目录存在性、真实目录检查、`read_dir`打开与流式量子扫描；
- 单条文件名长度/type/规范名称分类；
- regular-file no-follow identity open与长度快照；
- 两遍reconcile所需的只读验证和删除量子。

`files.rs`只保留规范命名/解析，`writer.rs`只消费inventory，`reader.rs`只消费verified open，`reclaim.rs`只编排报告与目录同步。单文件继续低于3,000行。

### O(1) publisher inventory

publisher不再构造ID集合。一次流式扫描只维护`entries`与`maximum_pack_id`：

```text
entries += 1
maximum_pack_id = max(maximum_pack_id, parsed_final_id)
next_id = maximum_pack_id + 1
```

temporary名字仍计目录entry但不参与id推进；final id无需去重集合，因为同名文件在一个目录不可能重复。entry count、`entries + 2`及next id全部checked。超过配置、非UTF-8、超过255 encoded bytes、特殊文件或未知名称失败关闭。

### 64-entry metadata量子

目录open先取得一个metadata permit；之后每最多64个`ReadDir::next + file_type`操作取得一个permit，量子内只做常数内存解析/折叠，不调用会再次取得相同governor的函数。即使device只允许一个operation，也不会发生嵌套准入死锁。每个量子结束后permit释放，让commit-recovery、interactive和其他maintenance workload按既有加权调度重新竞争。

`try_exists`、`symlink_metadata`、directory sync和create/remove继续各自作为明确metadata operation。错误保留底层稳定admission code；`IO_ADMISSION_TIMEOUT`在Engine按既有资源背压语义处理，不伪装为恢复包损坏。

### reconcile先证后删

reconcile执行两遍：

1. validation pass完整扫描，证明entry总数、类型、名称和active descriptor均合法，不做任何mutation；
2. mutation pass重新逐项验证，并按最多64项一个metadata量子取得length、删除非active的规范final/temporary，同时累计成功和pending债务。

调用者持有Engine提交锁，恶意本机namespace竞争仍不在支持范围；第二遍仍复核每项，若两遍之间出现未知/特殊项立即停止。合法remove失败继续记录pending并处理后续项；发生过成功删除后最终sync目录。第一遍失败必须零删除。该两遍顺序扫描以额外一次warm/cold目录读取换取preflight原子边界，不建立全目录集合或未计费heap。

### reader verified open

reader通过一个metadata admission执行before no-follow metadata、open、after handle metadata、Unix dev/inode比对和length读取，返回`VerifiedRegularFile { file, bytes }`。内容仍由现有`GovernedReader`分块计量；descriptor length在首个payload read前比较。路径只来自严格规范descriptor，符号链接、替换和特殊文件继续失败关闭。

### 可观测性

恢复包namespace计数器增加：

- inventory scan passes/entries/quanta；
- reconcile validation/mutation passes、entries/quanta；
- verified opens；
- namespace admission failures。

计数是进程期归因，不改变pack格式、WAL anchor或namespace权威。device governor的class/metadata计数仍是实际调度真值；静止时inflight operation/bytes必须为零。

## 正确性与故障门禁

1. publisher在0/1/64/65/上限entry、id gap、temporary、最大id和overflow上与集合oracle对拍，常驻状态不随entry数增长。
2. metadata operation limit=1时publisher、reader和reconcile完成且不死锁；量子计数为`ceil(entries/64)`并另含终止量子时按实际scanner合同断言。
3. 合法旧pack排在未知/特殊项之前时validation失败且零删除；第二遍remove部分失败保留精确成功/pending和sync语义。
4. 每个metadata admission timeout发生在对应filesystem调用前，稳定code不丢失；普通错误/unwind后device inflight归零。
5. verified open拒绝symlink、非regular、identity替换、长度不符，并保持现有pack逐byte/digest/codec结果。
6. checkpoint、启动恢复、verify、backup、reconcile与全部Error/Panic/进程exit矩阵继续通过。
7. workspace all-target/all-feature、strict Clippy、production、SDK/ABI、八组HTTP E2E、架构/正式文档和3,000行门禁通过。

## 性能与硬件门禁

production-profile持久路径A/B拒绝`/tmp`、`/dev/shm`、tmpfs、脏实现源码及旧报告。构造64/4,096/65,536个规范空文件，分别比较原集合inventory与新流式量子inventory；每case至少30对，报告wall、当前线程schedstat、P50/P95/P99、配对区间、峰值算法内存、metadata admissions、process I/O、挂载和设备。

硬门槛：结果next id/entry count完全相同；新算法常驻显式状态≤4 KiB且不随条目增长；4,096/65,536项峰值算法内存至少降低95%；4,096项wall/CPU P95不得超过原算法2倍。64项允许记录固定调度成本但不能超过5倍。reconcile两遍成本单列，不用publisher改进掩盖删除路径回归。

物理HDD必须执行cold/warm、64/4,096/65,536项、checkpoint/restart/reconcile、queue depth 1/2/4和前台query/ingest干扰，保存实际read/write、await、队列、P95/P99及两遍扫描成本。Virtual Disk与page-cache resident结果不能关闭该门禁。

x86-64与ARM64必须执行相同名称解析、排序无关fold、故障、格式互换、E2E和原生性能矩阵。该路径不适用SIMD；没有目标介质证据前不引入`io_uring`批量目录操作、mmap或Direct I/O。

## 不采用的方案

- 不保留`BTreeSet`只因上限有限：它保存了publisher不需要的全部id并绕过进程预算。
- 不在一个metadata permit内扫描完整目录：65,536项会长期占用maintenance slot。
- 不在reconcile第一遍边扫边删：后遇到未知项时无法恢复已删除namespace。
- 不为避免两遍扫描而收集全部路径：会重新引入与目录线性增长的常驻heap和父预算问题。
- 不缓存inventory跨checkpoint：崩溃和orphan会使缓存失效，filesystem namespace仍是权威。

## 实施顺序

1. 先提交本ADR。
2. 拆出namespace scanner与计数器，以纯fold替换publisher集合。
3. 将reader verified open及reconcile两遍状态机接入同一scanner。
4. 补齐Engine metrics、资源错误映射、全部故障/并发/恢复测试。
5. 完整门禁后在clean revision和`${PERSISTENT_DIR}`生成报告并更新正式文档；物理HDD与native ARM64保持开放。

## 实施记录

实现提交`63392534b266450741dd77588b185595f0515a73`按本设计新增独立namespace模块、O(1) inventory、64-entry metadata量子、verified open、两遍reconcile、Engine指标与Backpressure映射。workspace全特性测试、strict Clippy、架构和正式文档门禁通过；详细故障证据、持久ext4的64/4,096/65,536项30对A/B、报告摘要和开放硬件门禁见[恢复包命名空间验证记录](../RECOVERY_PACK_NAMESPACE_VERIFICATION.md)。

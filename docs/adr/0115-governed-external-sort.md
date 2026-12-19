# ADR-0115：共通受治理外部排序

- 状态：Approved for implementation
- 日期：2026-09-13
- 关联：ADR-0045、0047、0053、0104～0114；HDD 最终设计第 6、9、11、13、16、18 节

## 问题与范围

Knowledge epoch-2 迁移必须把已经验证的 DurableRecord 流映射为按 `(ResourceId, CommitSeq)` 排序的历史 mutation，但不得把全历史放入 `State` 或无界 `Vec`。索引 external build 已证明外排方向可行，不过其记录格式和 workspace 合同属于具体索引制品，不能让 authority migration 反向依赖索引域。

本 ADR 定义独立、字节级、Provider-neutral 的共通 external sort。它只负责有界排序、完整性、I/O/容量治理和 scratch 生命周期，不理解 Knowledge、Resource、索引、JSON 或 MVCC 语义。调用方负责生成稳定 key/value、冻结 plan、解释相同 key，并消费最终有序流。

## API 与所有权

基础记录是拥有所有权的 `SortRecord`。调用方必须通过 `SortRecord::new(key, value)` 构造，构造器把两个 `Vec` 收缩为精确 capacity，字段保持私有并只暴露只读 slice/所有权拆分接口，避免调用方保留的多余 capacity 绕过计划账本。key/value 都有 plan 上限；key 使用调用方定义的 architecture-stable big-endian/长度定界编码。排序器按 key 字节全序，既不反序列化 value，也不依据 host endian、指针宽度或 locale。

```rust
SortPlan::validate()
ExternalSorter::create(plan, workspace, memory, device_io)
sorter.push(SortRecord)
SortedOutput::visit(batch_rows, deadline, sink)
```

v1 在创建 namespace 和接触 source 前，按 spill、merge、验证和输出批次的最大同时存活集合计算 `maximum_operation_memory_bytes`，并从调用方共享预算一次取得整个操作的保守 reservation；各阶段复用该 reservation，不把阶段切换期间的临时重叠漏算，也避免处理中途才因共享预算竞争失败。记录的精确 capacity 之外，每条记录固定计入 256-byte owner/allocator/`Vec` spare envelope；每个归并 source 另计 256 bytes，每个 live run metadata/path 另计 512 bytes，操作固定状态另计 4 KiB。I/O buffer、fan-in heads、验证解码、输出 batch 和最大 live-run metadata 集合取 checked 峰值而非平均值。这些常量是同时覆盖 Linux x86-64/ARM64 的持久计划合同，后续只能以两种架构的 allocator peak 证据提高格式 minor 或保守增加，不能静默降低。后续只有在逐 allocation charge 的故障/峰值证明完成后，才可把整个操作 reservation 优化成更细粒度 child reservation。达到 run memory/record 边界时排序并顺序 spill。最终输出只允许借用最多 `batch_rows` 条记录给对象安全 sink，sink 不得保留借用。取消、错误和 unwind 由唯一 workspace owner 清理 scratch；调用方未成功发布自己的 Manifest/coverage 前，排序结果没有权威可见性。

## 冻结计划

`SortPlan` 至少绑定以下 checked 字段：

- `max_key_bytes`、`max_value_bytes`、`run_memory_bytes`、`max_records_per_run`；
- `fan_in`（2～64）、`max_initial_runs`、`max_merge_passes`；
- `max_scratch_files`、`max_scratch_bytes`、`max_final_bytes`；
- `io_buffer_bytes`、`output_batch_rows`、`namespace_objects`；
- 格式 major/minor、重复策略和 plan digest。

计划构造必须以调用方已验证 source shape 计算最坏 initial runs、`ceil(log_fan_in(runs))` passes、每轮同时存活输入/输出、allocation-unit 上取整和 namespace metadata。任何乘加、地址空间转换或页数溢出均在创建目录、读取 source 或分配 buffer 前失败。实际 bytes/files/records/pass 不得超过冻结计划，低估是合同错误且不发布结果。

## Run 格式与完整性

scratch run 为顺序只追加格式，整数固定 little-endian：

```text
header: magic | major | minor | flags | plan_digest | record_count
record: key_len:u32 | value_len:u32 | key | value | record_crc32:u32
footer: body_bytes:u64 | first_key_digest | last_key_digest | body_digest | footer_crc32
```

reader 在 payload allocation 前校验 magic/version/flags、长度上限、剩余文件长度和 plan binding；record CRC 使用进程版本化 IEEE CRC adapter，可由 x86-64/ARM64 硬件 kernel 加速但必须与 portable oracle 一致。BLAKE3 body digest 防止记录重排、删除或 CRC 可组合伪造。打开先读取固定 header/footer，验证文件大小和 footer，再顺序流式验证 body；未知 required flag、尾随字节、截断、错误 count/fence/digest/CRC 一律失败关闭。

## 排序、归并与重复

内存 run 使用不稳定排序加原始输入 ordinal 作为同 key 的确定性次序。spill 前由调用方选择的重复策略处理相同 key：

- `Reject`：任意重复均错误；
- `Identical`：value 字节完全相同可折叠，否则错误；
- `KeepFirst`/`KeepLast`：只允许由显式版本化用途选择，并以输入 ordinal 定义。

Knowledge migration 固定使用 `Identical`。多 run 归并采用最小堆和固定 fan-in；比较 `(key, run ordinal)`，每次只保留每个输入的一条记录和一个输出 buffer。每组输出 durable 写完、校验重开后才删除输入；错误时保留旧组直到 workspace owner 统一回收。轮间 fan-in 和 grouping 不改变最终字节。

## HDD 与 I/O

所有 metadata/data/sync/remove 操作都经过 `DeviceIoGovernor` maintenance context。run 仅顺序写和顺序读，固定 fan-in 限制并发文件与 HDD seek；归并组按连续 run ordinal 形成，避免随机重排。buffer 大小必须通过指定物理 HDD 的 cold/warm、队列深度、P99 与混合干扰数据选择，默认不因内存盘或 page-cache resident 结果扩大。

每个 scratch/final extent 和 namespace object 在创建前依据同设备 `filesystem_capacity` 取得共享 capacity permit，permit 持有到文件删除或交给下一个唯一 owner。ENOSPC、短读写、fsync、rename、目录 sync、取消和进程退出均不得让调用方发布 coverage。`io_uring` 只能作为 governor 后的可替换顺序 I/O adapter；同步路径保持语义 oracle，未通过物理 HDD 30 对端到端收益与故障等价门禁时不启用。

## Scratch capability 与崩溃协调

调用方不直接传裸目录，而是复用一个 `ScratchRoot` capability。它绑定规范 root、共享 device governor、namespace limits 和进程内 `ExclusiveGate`；sort 和 reconcile 必须先取得同一不可复制 permit，并持有到整个操作结束。数据库调用方还必须先持有既有跨进程 writer lock；同一路径构造多个独立 `ScratchRoot` 属于调用方合同错误，不能用进程内 gate 冒充跨进程锁。

每个 workspace 目录严格命名为 `.cognivium-sort-<lowercase UUID>`，该前缀为保留命名空间。目录创建后先同步 root，再用 `owner.cgm.tmp -> owner.cgm` 写入并发布固定长度 marker；marker 绑定格式版本、workspace UUID、plan digest 和 CRC。run 只允许 `run-<20 位十进制非零序号>.cgs`。root 中不使用保留前缀的其他数据库文件不属于 sorter，扫描时忽略；保留前缀但名称非法、workspace symlink/special file、目录内未知名称、重复 marker、嵌套目录或超过 workspace/entry 上限一律失败关闭。

进程退出不恢复中间 merge，也不把 scratch 解释为 authority。持有 caller 的跨进程 writer lock 和 `ScratchRoot` 独占 permit 后，startup reconcile 执行两遍：第一遍只读遍历并验证全部受管 workspace、marker/temporary 状态、entry 类型和配置上限，不做删除；第二遍再次验证每个目标后删除精确受管目录，最后同步 root。遍历使用固定 64-entry metadata quantum 和 O(1) 显式状态；reconcile 固定内存 reservation 必须在首次目录读取前取得。第一遍遇到任何未知/特殊项不得删除此前已验证目录；第二遍失败允许形成可观测、可重试的已删除前缀，但不能影响任何非保留名称或调用方 authority。

## 模块与依赖

新增 workspace crate `cognivium-external-sort`：

```text
crates/external-sort/src/
├── lib.rs          public contracts and orchestration
├── plan.rs         checked source/space/memory plan
├── format.rs       architecture-stable run codec
├── workspace.rs    governed staging and capacity ownership
├── merge.rs        fixed-fan-in heap merge
└── tests/          golden, property, fault and resource matrices
```

依赖方向只允许 `external-sort -> common + resource-governor`。Engine/Knowledge 依赖 external-sort；storage/index 不反向依赖 Engine。各文件目标低于 1,000 行并受全仓 3,000 行硬门禁。

## 验证硬门禁

- plan：边界、少 1 byte、每个 checked overflow、run/pass/file/space 低估均在 source/namespace 前拒绝；
- format：固定 golden bytes；portable/auto CRC；x86-64/ARM64 互写互读；截断、尾随、长度、count、fence、CRC、digest 和未知 flag 损坏矩阵；
- algorithm：空/单/多 run，多轮 fan-in 2/3/16/64，偏斜/重复/最大 key/value，与内存稳定 oracle 逐字节对拍；不同 run size/fan-in 最终输出相同；
- resources：父子 memory/capacity 竞争、每项 allocation 前准入、drop/unwind/panic 归零；打开文件数和 heap peak 不随总记录数增长；
- publication：每个 write/sync/open/remove/rename/exit 点均不产生调用方可见 marker，重启清理并可幂等重做；
- 非功能：`${PERSISTENT_DIR}` 持久虚拟盘 30 对只作 warm 回归；指定物理 HDD 执行 cold/warm、不同 fan-in/buffer、摄取/查询/compaction/backup 干扰、P50/P95/P99、physical bytes、queue wait/service、CPU 与 RSS/cgroup peak；
- 同一提交在原生 Linux x86-64/ARM64 执行完整 correctness、CRC、Raw/Zstandard/LZ4 上层集成、故障和 E2E。缺任一原生架构或物理 HDD 证据均不得认证完成。

## 不采用的方案

- 不用 `BTreeMap<all history>`、全量 `sort()` 或给 `State` 增加历史版本集合。
- 不复用某个索引私有 run 格式，也不让共通 sorter 理解业务对象。
- 不以序列化 length 代替 capacity/owner/envelope 的内存准入。
- 不只校验每条 CRC 而缺少 run digest、count 和 fence。
- 不在写完后才检查磁盘容量，也不在 publish 前删除唯一可重试输入。
- 不以 tmpfs、单样本、warm page cache 或 CPU microbenchmark 决定 SIMD、buffer、fan-in 或 `io_uring` 默认值。

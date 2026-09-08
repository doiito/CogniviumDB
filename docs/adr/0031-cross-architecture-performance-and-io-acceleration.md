# ADR 0031：跨架构性能内核与可选异步 I/O

- 状态：Accepted，按测量分阶段实现
- 日期：2026-09-08
- 适用平台：Linux x86-64、Linux ARM64
- 关联决策：[ADR-0015](0015-engine-module-boundaries-and-source-size-gate.md)、[ADR-0027](0027-columnar-base-and-delta-store.md)、[ADR-0030](0030-streaming-multi-base-checkpoint.md)

## 背景

存储、全文、图、向量和标量索引已经有 deterministic scalar 实现与结果 oracle。下一阶段可利用 SIMD、异步 I/O、批量预取和更适合高 fan-in/偏斜数据的算法降低 CPU 与 I/O 成本，但这些技术不是独立目标：错误的向量宽度、过高 queue depth、HDD 上的并行随机读取、不可审计的 `target-cpu=native`，或把异步提交误当作 durability，都会让端到端性能、可移植性或恢复证明变差。

因此采用“portable authority + 能力探测 adapter + 可复现实验 + 明确启用门槛”。生产 binary 必须同时支持 x86-64 和 ARM64 的最低目标 CPU，不允许为了单机分数把整个 binary 编译成仅当前 CPU 可运行。

## 平台硬门禁

首批 Tier 1 target 为：

- `x86_64-unknown-linux-gnu`；
- `aarch64-unknown-linux-gnu`。

两者必须满足相同功能、磁盘格式、恢复、安全和 E2E 契约。Columnar、run、WAL、Manifest、索引 artifact 和 backup 均继续使用显式 little-endian canonical encoding；禁止写入 `usize`、native struct layout、native endian、未初始化 padding 或平台相关浮点序列。相同输入与配置在两个架构上必须得到相同 canonical bytes 和 digest，近似向量候选的内部访问顺序可不同，但 exact rerank 后的公开稳定结果必须相同。

发布构建使用最低通用 CPU target；不得设置全局 `-C target-cpu=native`。架构增强只允许函数级/runtime dispatch。进程启动必须输出不含敏感数据的 `architecture`、选择的 CPU kernel、I/O backend、required/available capability 和 fallback reason。

CI 是阻断式门禁：

1. x86-64 与 ARM64 都执行 locked production build、全 workspace test、architecture gate 和 HTTP E2E；
2. 两个平台都读取同一组 checked-in golden WAL/segment/run/Manifest/index fixture，并验证固定 digest；
3. target-specific module 必须由另一架构的编译 job 证明不会泄漏符号或 feature；
4. ARM64 必须在原生 ARM64 runner 上执行。cross compile 或 QEMU 可作提前诊断，不能替代 Tier 1 原生测试；
5. 任一 Tier 1 job 失败即禁止发布。预览 runner 不稳定时迁移到受控原生 runner，不能静默降为非阻断；
6. sanitizer/Miri 能运行的 portable 核心继续单独验证；外部优化依赖纳入 license、advisory、最小版本和来源锁定。

## CPU kernel 架构

### 1. 稳定接口与 authority fallback

新增独立 `compute-kernels` adapter，公开安全、算法无关的窄接口：

```text
KernelRegistry
  checksum(bytes)
  bitmap_select(bitmap, values, visitor)
  decode_varints(bytes, output)
  intersect_sorted(left, right, budget)
  distance_f32(query, vector)
  select_typed_batch(columns, predicates, visitor)
```

业务 crate 只依赖接口，不出现 x86/ARM intrinsic。每个 kernel 都有 canonical scalar authority；`auto` 仅在启动能力探测与自检通过后选择优化实现。测试配置支持强制 `scalar`、强制具体 backend（能力缺失必须报错）和 `auto`，便于差分验证，不能在查询中每行重复探测 CPU。

当前 workspace 继续禁止产品 crate 内的 `unsafe`。首选已经封装安全 API、维护活跃且可审计的依赖；如果 profile 证明必须直接使用 intrinsic，则只能新建隔离 adapter crate，以单独 ADR 明确 unsafe 行数预算、每个 block 的 safety invariant、架构 reviewer、Miri/sanitizer/fuzz 门禁。不得在 storage、query、index 或 Engine 中放宽 `unsafe_code = forbid`。stable Rust 的 portable SIMD 未稳定前不引入 nightly toolchain。

### 2. runtime dispatch

x86-64 分级基线为 scalar/SSE2、AVX2；ARM64 分级基线为 scalar/NEON，可选 CRC、dot-product 等独立 capability。只通过标准 runtime feature detection 或安全 adapter 选择，不能根据 CPU 型号字符串猜测。ARM64 的 feature detection 在不支持的平台返回 false 时必须走 scalar/架构基线。

dispatch 表由 `OnceLock` 初始化并记录选择。配置可禁用增强；容器、虚拟机 live migration 或 capability 不明确时优先 portable。生产 artifact 至少保留一个无需可选 feature 的有效路径。

### 3. 首批候选 kernel

按 profile 而不是实现便利排序：

1. CRC/hash 大块吞吐与多 segment 校验；先确认现有 checksum 依赖是否已 runtime dispatch，避免重复优化；
2. bitmap operation、ordinal compare 和 typed predicate batch selection；以 4,096-row group 为单位，尾部由 scalar 处理；
3. delta-varint decode；必须保留越界、非 canonical、溢出和单调性检查，向量化不能先写出未经验证的行；
4. ANN 距离与 exact rerank；禁止 fast-math 改变 NaN、溢出或稳定排序。FMA/归约顺序差异必须通过稳定 tie-break 和跨架构 oracle 消除；
5. sorted posting intersection：小集合用二分/galloping，大致等长集合用 merge/SIMD，算法选择只依赖公开长度/统计和预算。

每个优化 kernel 的差分测试覆盖空/短/非对齐/tail、最大长度、随机、全匹配/不匹配、损坏输入、budget cancel 和跨页边界。fuzz corpus 在 scalar 与每个可用 backend 间逐 byte/结果/错误码对拍。

## 高级算法选择

- k-way merge：source 少时保留 binary heap；source 达可配置阈值后比较 loser tree/tournament tree。启用要求降低 comparison/branch miss 且不增加 duplicate/order proof 面；
- posting intersection：根据长度比与命中密度在 merge、galloping 和 SIMD block probe 间选择，所有候选仍由 authority filter 复核；
- point/range：multi-Base 用范围二分；row-group 再用 min/max、type summary 和未来 zone map/Bloom 剪枝。Bloom 只能排除，不得产生权威命中；
- checkpoint：单线程流式切段是基线。并行版最多使用有界双缓冲，让一个 sealed accumulator 编码时继续填充下一个；Manifest ordinal 仍按输入范围提交。HDD 默认单 writer，只有 CPU encode 明显主导且内存 headroom 足够才并行；
- scan：异步预取只读取预算内的下一 row group。高选择性 point 不做大范围 read-ahead；取消后不得继续无界填充 cache。

算法阈值由版本化 tuning profile 提供，纳入配置 digest 和指标；不得在运行中根据租户内容做不可解释的永久自修改。未来 auto-tuning 只能在预设安全范围内选择，且保留 reset/override。

## I/O backend 架构

### 1. 接口与适用范围

本地存储通过独立 `IoBackend`/`DurablePublisher` 接口提供 bounded positional read/write、sync file、atomic publish 和 sync directory。首个 backend 是现有 portable blocking I/O，始终可用；Linux `io_uring` 是可选 adapter，仅在 kernel、权限、opcode probe 和启动 self-test 均通过时参与选择。系统策略可能禁用 ring，`EPERM`/`ENOSYS`/`EOPNOTSUPP` 等初始化失败必须记录原因并安全回退，不影响开库。

`io_uring` 首批只用于可证明获益的多 segment/range read 和不可变大文件写入，不用于小 Manifest parser、锁文件或未知收益的元数据操作。buffered I/O 为基线；`O_DIRECT` 需要独立对齐 buffer、尾部、文件系统和 cache 语义设计，未通过目标介质数据前保持关闭。

### 2. durability 顺序

异步不改变 ADR-0029/0030 的状态机：

```text
WRITE ALL BYTES
 -> OBSERVE EVERY COMPLETION AND EXACT LENGTH
 -> FSYNC FILE
 -> PUBLISH IMMUTABLE NAME
 -> SYNC DIRECTORY
 -> DEEP REOPEN/VERIFY
 -> PUBLISH + FSYNC + RENAME + DIRECTORY SYNC MANIFEST
```

同一文件的 linked write/fsync 可以减少提交 syscall，但只有逐个 completion 成功才算完成；short write、negative CQE、cancellation 或 timeout 均 fail-closed。写入中途 backend 失败后不能在不确认 completion 的情况下把同一 buffer 交给 blocking backend 重放。读取可在所有 in-flight request 已取消/收割后重试；任何 checksum/range 错误仍按数据损坏处理，不能归因于 backend 后忽略。

Manifest 依赖的所有 Base/run fsync 必须先完成。directory fsync 不能省略，也不能用 data-only sync 代替需要持久化的元数据顺序。backup 使用相同精确文件集合和 digest，不读取尚未进入 Manifest 的输出。

### 3. queue、buffer 与反压

queue depth、request bytes、registered files/buffers 和 in-flight bytes 都有 hard limit并计入 storage budget。初始实验矩阵：

- queue depth：1、2、4、8、16、32；
- request：4 KiB、16 KiB、64 KiB、256 KiB、1 MiB；
- access：顺序 scan、分散 point、multi-Base reopen、checkpoint write+sync、backup copy；
- medium：旋转盘、SATA/NVMe SSD；buffered warm 与受控 cold 分开。

旋转盘随机路径预期使用低 queue depth，不能把 NVMe 参数照搬；sequential readahead 与并发 segment 数分别测量。每 tenant/query 的请求受全局和局部 semaphore 限制；deadline 到达停止提交新 SQE，收割既有 CQE 后释放 buffer。指标包含 submitted/completed/cancelled/short/error、queue wait、in-flight high watermark、fallback 和每类 syscall/completion latency。

## 精细性能验证

### 1. workload 维度

每个候选优化至少覆盖：

- 规模：100k、1m，以及大于可用内存的数据集；
- payload：0/128 B/4 KiB/64 KiB，压缩友好与不可压缩；
- history：单版本、10% update/delete、单 ID 高版本偏斜；
- access：uniform、Zipf 热点、连续 range、随机 point、稀疏/稠密 predicate；
- source：1/4/16/64 Base+run，fan-in 与 row-group 边界；
- concurrency：1/2/4/8/16/32 reader，持续 publish、checkpoint、compaction、backup 干扰；
- architecture：x86-64 scalar/available SIMD，ARM64 scalar/available SIMD；
- backend：blocking 与可用的异步 backend，各自最优参数和相同固定参数都报告。

### 2. 测量协议

production profile、locked dependency、固定 seed/snapshot/config/dataset digest。预热轮不计入；至少 30 个独立测量样本，报告 median/P95/P99、吞吐、95% bootstrap confidence interval、峰值 RSS、分配量、活动/受管 bytes、CPU time、context switch 和 `/proc/self/io`。权限允许时记录 cycles、instructions、IPC、branch/cache miss；权限不足必须写明缺项。

数据目录必须位于被记录的持久介质。报告 filesystem、mount、kernel、CPU、内存、逻辑/物理设备、`ROTA`、虚拟化、I/O scheduler、governor 和 cache 状态。`/tmp`/tmpfs 只可用于算法微对照，不能进入 HDD/NVMe 结论。普通 reopen 属于 warm/OS-cache-unknown；只有独占测试机上可审计地 drop cache，或工作集明确超过内存并验证实际读量，才能标为 cold。虚拟块设备即使报告 rotational 也只能称“ROTA=1 持久工作盘”，不能宣称裸物理 HDD。

微基准测 kernel 上界，component benchmark 测 codec/index/I/O，E2E 测实际用户收益。三层必须使用相同正确性 oracle；只改善微基准而无端到端收益不能成为默认 backend。

### 3. 启用与回归阈值

优化进入 `auto` 默认需同时满足：

1. 所有差分、故障、恢复、跨架构和 sanitizer 门禁通过；
2. 目标 workload 的端到端吞吐或关键 P95 至少改善 10%，且 95% 区间不跨零；
3. 其他 Tier 1 核心 workload 的吞吐/P95 回退不超过 3%，P99 回退不超过 5%；
4. 峰值 RSS、in-flight bytes 和物理写放大不增加超过 10%，除非有单独容量决策；
5. 小数据/queue depth 1 不因 dispatch/async 固定成本显著变慢；
6. x86-64 与 ARM64 分别决策，不因一侧获益强制另一侧启用。

CI correctness 是每次提交的硬门禁。共享 runner 的性能数字只做趋势；受控 x86-64/ARM64 持久介质 runner 每夜运行，连续三次超过阈值阻断 release candidate。原始 JSON、环境清单和 flamegraph/perf 数据作为 versioned report artifact 保存，不只把精选数字写入文档。

## 分阶段实施

1. 先完成 multi-Base scalar/blocking 基线、细分阶段计时和 persistent-disk profile；
2. 加入双架构 CI、canonical fixture 与启动 capability 报告；
3. 从 profile 选择一个 CPU kernel，实现 registry、scalar/backend 差分和两架构 benchmark；
4. 实现 blocking `IoBackend` 边界，再以 feature-gated Linux adapter 做 `io_uring` 实验；
5. 只有达到启用阈值的 backend 才进入 `auto`，否则保留 experimental/disabled 或删除；
6. 再评估 loser tree、galloping intersection、有界 checkpoint pipeline、row-group prefetch。

## 后果

该决策把硬件加速变成可替换且可证伪的实现选择，维持单一 portable authority 和跨架构磁盘兼容。代价是需要双架构 CI、更多 benchmark 维度和 adapter 生命周期。它明确允许“不采用某项高级技术”作为正确结论：如果真实工作盘、并发和 E2E 数据不能证明收益，blocking/scalar 实现继续作为生产默认，而不是为了技术标签扩大复杂度。

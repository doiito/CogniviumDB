# ADR-0121：外排序 Codec Runtime 准入与复用

- 状态：Runtime admission and shared capability implemented；receipts/pipeline pending
- 日期：2026-09-13
- 关联：ADR-0066、0079、0115、0119、0120

## 问题

ADR-0120 已把 format minor 1 的 block-framed Raw run 接入生产 external-sort。下一步不能只在
writer 中增加压缩分支：压缩 encoder 的候选输出上界可能大于 Raw block，codec session 会从
进程共享池取得内存，而 merge 同时持有多个 run reader。若每个 reader 独占 decoder session，
session 峰值会随 fan-in 放大；若第一次 flush/decode 才准入，失败将发生在 workspace 已创建、
source 已消费之后。二阶段 transform 还会在读取 source plan 时开始写 target plan，不能用一次
全局可变 codec 配置表达。

## 决策

### 冻结策略与两级计划

`SortPolicy` 增加 `run_compression: RunCompression`，默认 `Raw`。codec key、probe key 和最小
节省 basis points 进入既有 `SortPlan` digest；磁盘容量、live files、scratch 和 final bytes
始终按所有 block 为 Raw 计算，不因候选压缩率缩小。

需要 runtime 的候选在创建 sorter 前生成 `ExternalSortAdmissionPlan`：

- 验证 codec/probe 已在不可变 `PageCodecRuntime` 注册；
- 读取最大 decoded block 对应的 codec encoded bound、encoder/decoder session bound；
- `maximum_encoded_candidate_bytes` 必须可由 `usize/u64` 表示；
- `main_memory_bytes` 为 Raw `maximum_operation_memory_bytes` 加
  `max(codec_bound - raw_block_bound, 0)`，覆盖 decoded、候选和最终 frame 同时存活；
- `codec_session_bytes` 为一个 encoder 加一个 decoder session 的 checked 上界；
- 记录 plan digest、codec/probe key 和上述数值，供指标与测试复核。

兼容 `ExternalSorter::create` 只接受 Raw plan。Adaptive 必须调用显式 runtime 入口，不能创建
隔离的 512 MiB 隐式池。main reservation 来自调用方 external-sort 父预算；codec session
来自组合根共享的 page-codec child budget，两者不重复计数。两项准入和 codec session 构造
必须先成功，随后才允许 acquire scratch、创建 namespace 或消费 source。

### 单操作 Codec Capability

排序操作是单线程状态机，任一时刻只执行一次 block encode 或 decode；fan-in reader 同时保留
各自已 decoded frame，但 heap 每次只驱动一个 reader 加载下一 frame。因此每个操作预创建并
持有：

- 一个 `RunBlockEncoder`；
- 一个由所有 reader 共享的串行 `RunBlockDecoder`；
- 独立的 checked stats accumulator。

两者分别置于 `Arc<Mutex<_>>` capability，避免 decoder session 按 fan-in 放大并保持 sorter
可跨线程移动。锁中只做 CPU codec/CRC，不覆盖文件 Read/Write、governor 等待、sync 或用户
callback；锁 poisoning 失败关闭。reader 先读取并校验有界 frame header/encoded payload，
再短暂取得 decoder capability；writer 只在 decoded block 已封闭后取得 encoder capability。
Raw capability 不创建 page-codec session，但走相同抽象。

二阶段 transform 的 source reader 克隆旧 decoder capability；workspace 切换到 target plan 时
安装新的 encoder/decoder capability。旧 capability 直到 source reader drop 才释放，因此组合
层必须同时持有两份 admission reservation，现有两阶段内存相加合同保持不变。

### 磁盘格式与边界

Adaptive encoder 只有候选实际达到最小节省阈值才持久化 compressed frame，否则写 Raw。
因此持久 `encoded_bytes <= decoded_bytes`；reader 的 allocation 上限仍为 Raw block bound，
未知 codec/version 或计划未允许的 codec 在解压前拒绝。候选编码失败不回退，操作失败并清理
workspace；收益不足是唯一合法 fallback。

记录不跨 block，decoded 大于 target 的记录仍为单记录 dedicated block。Raw 使用一次 encoded
CRC 遍历并要求 encoded/decoded CRC 声明相同；compressed 先验 encoded CRC、解压后再验
decoded CRC；record CRC 与 run BLAKE3 均保留。

### 收据

`ExternalSortIoStats` 嵌入 `ExternalSortCodecStats`。共享 capability 在每次完整 block 操作后把
局部 checked delta 合并到操作 telemetry；不在逐 record 路径触碰共享锁。收据包括 policy、
raw/compressed/dedicated blocks、logical decoded/encoded bytes、probe/codec/fallback、双 CRC
次数与字节及最大 block。成功操作检查：

```text
blocks = raw_blocks + compressed_blocks
compressed_blocks = compression_accepted
encoded_bytes <= decoded_bytes
actual_peak_scratch <= raw_capacity_plan
codec observed session <= ExternalSortAdmissionPlan session bounds
```

open 的全 run 预验证和随后消费是两次真实 decode，工作量与 logical read 收据都必须如实计入，
不能只报唯一 block 数。最终 snapshot 仍须在 output/iterator 和 workspace 全部 drop 后读取。

## 失败关闭与测试

- 缺 runtime、未知 codec/probe、错误版本、少 1 byte main/session memory 均在 namespace/source
  前失败，workspace 和两级预算归零；
- 固定 Raw/LZ4/Zstandard golden，三者最终 record stream 与 duplicate 四策略 oracle 相同；
- probe reject、收益不足 fallback、codec error/unwind、unknown codec、encoded/decoded CRC、
  expansion、record CRC 和重算外层攻击全部覆盖；
- 13 个排序持久化边界、orphan reconcile 和上层迁移退出矩阵对三种显式模式保持可重做；
- x86-64/ARM64 原生 producer/consumer、portable/auto/hardware CRC 字节完全一致是发布硬门禁。

## 性能裁决

实现完成只授权显式实验配置，不改变 Raw 默认。`/dev-data` 的持久虚拟 ext4 可用于功能和
回归，不得称为物理 HDD；`/tmp` 或其他 tmpfs 不得用于磁盘性能结论。候选须在指定物理 HDD
按 ADR-0120 完成 30 对交替的可压缩、部分相关、高熵、真实 Knowledge 分布和混合前台负载，
同时报告 wall/CPU/RSS、logical/physical bytes、queue/service、sync、scratch peak 及置信区间。
在这些证据前不启用自动 Adaptive、`io_uring`、Direct I/O 或额外手写 SIMD。

## 不采用

- 不为每个 fan-in reader 创建独立 decoder session；
- 不在首个 block 或创建 workspace 后延迟 codec 准入；
- 不用压缩后实际大小降低 capacity permit；
- 不把候选 buffer、session 内存同时计入两个父账户；
- 不把依赖声明的 SIMD backend 名称当作本次 workload 获益证据。

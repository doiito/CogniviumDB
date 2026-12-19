# ADR 0032：有界 row-group 解码缓存

- 状态：Implemented；per-reader ownership 已由 ADR-0036 的数据库级 pool 取代，局部 hard-limit/eviction 原则保留
- 日期：2026-09-08
- 关联决策：[ADR-0030](0030-streaming-multi-base-checkpoint.md)、[ADR-0031](0031-cross-architecture-performance-and-io-acceleration.md)

## 背景与测量证据

multi-Base scalar/blocking 的首轮 1m 持久工作盘 profile 已把 checkpoint 输出分为 4×250k 行，最大 accumulator 250,000 行/67,750,256 estimated bytes，checkpoint 从旧单 Base 基线约 3.21 秒降到 2.73 秒。然而进程 `VmHWM` 仍为 1,803,624 KiB。

检查内存所有权可知，`SegmentReader` 当前把每个首次解码的 row group 放入共享 `BTreeMap` 且从不淘汰。顺序 run scan 和 checkpoint cursor 会把所有输入 group 留在每个 reader；pinned snapshot 又按正确的 lease 语义延长这些 reader 的寿命。因此实际峰值仍随全库解码行增长，违背 ADR-0030 的 bounded reader-cache 前提。

## 决策

### 双维度 hard limit

`ColumnarLimits` 新增：

- `max_cached_row_groups`：单 reader 最多缓存的 group 数；
- `max_cached_row_group_bytes`：单 reader 缓存的 decoded logical byte estimate 总量。

两者必须非零，group 上限不大于 `max_row_groups`，byte 上限不大于 `max_total_payload_bytes + metadata headroom` 的 checked 上界。默认值以少量相邻 4,096-row group 为目标，而不是尝试缓存整个 segment。全库最坏缓存再由 `max_base_segments + max_active_runs + pinned generation` 的运维容量模型约束；后续共享全局 cache 只有在多数据库/大量 segment profile 证明需要时另行设计。

每个 decoded row 的保守 estimate 包含 ResourceID、type URL、payload、commit/schema/operation 和容器 headroom。该数字用于 admission/指标，不宣称等于 allocator resident bytes。任一 group 自身超过 byte hard limit时仍可被当前 cursor 使用，但不进入 cache；不能为了缓存而拒绝一个格式合法的查询。open 阶段记录全 reader decoded logical byte estimate。只有整个 reader 同时满足 group/byte hard limit 时，普通 point/scan 才自动填充 cache；更大的 reader 以单 group 临时 buffer 流式读取，避免循环 scan 的 LRU thrash。uncached cursor 必须把 group 的 owned rows 逐行移交给 merge，而不是从临时 `Arc<[PhysicalRow]>` 再深 clone ResourceID/type/payload；cache hit 才执行必要的 clone。显式 `all_rows` 仍可按有界 LRU materialize，用于诊断与调用方明确要求的复用。

### Cache 算法与并发

每个 `SegmentReader` 的 clone 共享一个 `Mutex<RowGroupCache>`：

```text
CacheEntry { Arc<[PhysicalRow]>, estimated_bytes, last_access }
RowGroupCache { entries, estimated_bytes, logical_clock, evictions }
```

命中时只在短锁内递增 checked logical clock 并更新访问序；decode 在锁外执行。插入时二次检查，避免并发重复 decode 覆盖计数；超限前按 `(last_access, first_row)` 淘汰，直到新 entry 同时满足 group/byte 限制。logical clock 溢出时 fail closed，不返回未验证结果。

缓存是纯性能状态：lock poison 返回稳定错误且不返回未验证行；eviction、重复 decode 或不缓存不能改变 snapshot 结果、错误码、canonical bytes 或 lease。不能持有 cache lock 执行 decode、文件 I/O 或 visitor。

### 指标

reader 提供只读 `cache_usage()`：cached groups、estimated bytes、evictions。`StorageMaintenanceSnapshot` 和 HTTP metrics 对活动 Base/run 汇总当前 occupancy 和累计 eviction，不暴露 ID/type/payload。checkpoint profile 同时报告最大 encoder row-group buffer 与 cache occupancy，以区分 writer buffer、encoded bytes、reader cache 和 OS page cache。

### 验收门禁

- unit：hit、deterministic LRU、group count、byte count、oversized bypass、重复插入、scan 后只保留上限内 group；
- concurrency：多 reader clone 同组/不同组并发读取，结果等于无 cache oracle且 occupancy 永不越界；
- corruption：损坏 group 永不进入 cache；失败 decode 不能驱逐已验证 entry；
- snapshot：pinned old Base/run 保持逻辑可读，但其每 reader cache 仍受限；
- cross-architecture：x86-64/ARM64 运行相同测试，cache 不进入任何持久 digest；
- performance：在同一 `${PERSISTENT_DIR}` persistent workload 重跑 production 100k/1m。1m `VmHWM` 必须相对 1,803,624 KiB 基线显著下降，checkpoint/scan P95 不得超过 ADR-0031 的回归阈值；若小 cache 引发 scan thrash，调整默认值必须同时报告 RSS/latency 曲线，不能只优化一侧。

## 补充决策

1m profile 证明点查不能依赖整组 cache 命中，选择性点查由 [ADR-0033](0033-selective-columnar-point-read.md) 负责。当前默认单 reader hard limit 为 64 groups/64 MiB；只有全 reader estimate 可容纳时才自动 cache。大 reader scan 使用 owned group cursor，已移除临时行的二次深 clone。进一步恢复热 scan 吞吐应缓存轻量 decoded columns，而不是重新缓存全量 `PhysicalRow`。

## 后果

顺序 scan 不再把整库 decoded rows 留在 reader 中，checkpoint 的内存上界由当前 source/output group、有限 cache、encoded segment 和 pinned 文件 bytes 共同决定。代价是大于 cache 的重复 scan 需要重新解码 column；后续 decoded-column cache、预取或 SIMD 只能在相同 hard limit内降低该成本，不能重新放开无界 row object cache。

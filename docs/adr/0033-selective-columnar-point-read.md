# ADR 0033：Columnar 选择性点查解码

- 状态：Implemented
- 日期：2026-09-08
- 关联决策：[ADR-0027](0027-columnar-base-and-delta-store.md)、[ADR-0031](0031-cross-architecture-performance-and-io-acceleration.md)、[ADR-0032](0032-bounded-row-group-cache.md)

## 背景与证据

有界 row-group cache 消除了无界驻留，但 1m 持久工作盘 profile 暴露了点查与缓存容量的错误耦合。每个 miss 当前会完整解码 4,096 行，构造所有 ResourceID、type URL、payload 和 `PhysicalRow`；64 group/64 MiB 的单 reader cache 在 4 个 Base 上共占约 266,559,936 estimated bytes，仍发生 2,879 次淘汰。Base 点查为 P50/P95/P99 `5/525/611 µs`，Run 点查为 `440/522/601 µs`，没有通过 ADR-0031 的无回归门禁。

继续放大 cache 只会用内存掩盖读放大，并使最大驻留量乘以活动 Base、run 和 pinned generation。点查必须有不依赖全组 materialization 的 authority-equivalent 路径。

## 决策

### 只选择目标行

保持 v2 segment canonical bytes 不变，在 `storage-columnar` codec 内增加只对已经由 `SegmentReader::open` 完整校验过的不可变 block 执行的 `decode_visible`：

1. 校验 block header/column ranges，并在 ResourceID dictionary 中无分配查找目标 ordinal；
2. 在固定宽度且按 ID 单调的 ordinal column 上二分得到该 ID 的行区间；
3. 顺序校验 commit varint 至目标区间末尾，选择 `commit_seq <= snapshot` 的最后版本；
4. 仅为选中行读取 type ordinal、schema RLE、operation bit、payload 两个 offset；
5. 只构造并校验一个 `PhysicalRow`，没有可见版本时返回 `None`。

ResourceID history 允许跨 row-group 边界，因此 reader 仍检查所有 min/max 覆盖目标的 group，并以最大可见 commit 合并。已有 decoded group 命中时复用缓存结果。open 阶段计算全 reader 的 decoded logical byte estimate；仅当 group 数和总 estimate 都能完整放入 hard limit 时，point miss 才允许 materialize 并复用整个 group。不能完整驻留的 reader 一律走选择性路径，避免顺序循环工作集造成 LRU thrash。点查不能改变磁盘格式、排序、snapshot 或错误码。

### 校验边界

`SegmentReader::open` 继续对 immutable bytes 执行 header/footer/digest、每组 CRC、所有 column canonical form、行字段与全局顺序的 deep validation。选择性解码不是面向任意未验证 byte slice 的 public API；即便如此，所有 offset、varint、ordinal、RLE、bitmap 和 payload range 读取仍使用 checked arithmetic并 fail closed。

未来若将 open 改为 lazy validation，必须先另立 ADR，为每个选择性读取补齐等价的完整局部校验证明，不能直接复用本决策的 trusted-block 前提。

### 算法与架构边界

首版为 portable scalar authority，只使用显式 little-endian 读取，在 x86-64 与 ARM64 上结果逐字段一致。ResourceID dictionary 扫描最多 `row_group_rows` 个 entry，ordinal 二分为 `O(log group_rows)`，commit 列最多扫描一个 group且不分配；这是比全组 object materialization 更低风险的当前格式优化。

若 profile 显示 dictionary 或 varint 成为主要 CPU 热点，再通过 ADR-0031 的 `compute-kernels` adapter 比较 SIMD ordinal probe/varint decode；没有至少 10% 的端到端收益与双架构差分证据，不进入默认路径。不能为了 SIMD 改用 native endian、未对齐 native struct 读取或全局 `target-cpu=native`。

### Cache 定位

row-group cache 只用于能完整驻留的 reader 或显式 materialization，不再是大 reader 点查延迟的必要条件。普通 cursor/scan 对不能完整驻留的 reader 采用单 group 临时 buffer，避免一次顺序 scan 挤出 cache 后又留下没有下一轮复用价值的尾部。默认容量按 scan RSS/复用曲线调优；occupancy 与 eviction 继续可观测。缓存为零命中、任意合法淘汰顺序或 oversized bypass 都必须产生相同点查结果。

## 验收门禁

- oracle：针对多版本、delete、snapshot 边界、跨 group history，将选择性结果与完整 `decode_group` 逐项对拍；
- randomized：随机 rows/IDs/snapshots、空命中和 group 边界差分；
- corruption：open 仍拒绝 header、dictionary、ordinal、varint、RLE、bitmap、offset、payload、CRC/digest 损坏；
- cache：不能完整驻留的 reader 执行 point/scan 后不增加 occupancy；可完整驻留 reader 的 warm point/scan 与 cold 选择性结果相同；clone 并发结果确定且 cache hard limit 不变；
- architecture：x86-64 与原生 ARM64 跑相同差分和 checked-in canonical digest；
- performance：在同一 `${PERSISTENT_DIR}` persistent workload 重跑 production 100k/1m。相对无界基线，关键 P95 不得回退超过 3%，相对有界全组解码必须至少改善 10%；同时报告 P50/P95/P99、RSS、cache bytes/eviction 和 `/proc/self/io`。

## 后果

点查成本不再随 decoded row object 数和 cache 是否容纳整个工作集而剧烈变化，缓存可以按 scan 内存预算独立调优。当前格式的 commit varint 缺少 restart point，因此 miss 仍最多线性扫描 4,096 个 varint；只有测量证明该成本占主导时，才设计带 restart table 的新格式版本及兼容迁移。

## 实现记录

portable scalar 选择性 decoder、ID ordinal 二分、commit/type/schema/operation/payload 单行提取、跨 group history 合并、cache hit/miss oracle 和未缓存并发路径已实现。1m persistent profile 中，Run P50/P95/P99 从有界全组解码的 `440/522/601 µs` 降至 `78/94/104 µs`，Base 从 `5/525/611 µs` 降至 `84/97/112 µs`；关键 P95 均改善超过 80%。

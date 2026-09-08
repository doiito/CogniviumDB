# ADR 0022：精确 valid-time 有序聚合统计

- 状态：Implemented
- 日期：2026-09-08

## 背景

增量统计目录已经避免规划期扫描权威对象，但 `temporal_frequency` 仍枚举并解析目标 tenant/domain 的全部 distinct `valid_from` 与 `valid_to` JSON 值。高基数时间端点会使一次只返回一行的 current-snapshot 查询在规划阶段执行 `O(endpoint NDV)` 工作。目录也只把 valid-time 估算应用于 Resource，导致 Claim 行数和关系 join 成本没有反映请求的外部世界时间。

成本统计不能成为事实来源，优化也不能改变 `[valid_from, valid_to)`、tenant、system snapshot、status 或 tombstone 语义。派生结构必须与现有 before/after delta 一起原子更新、可从 durable record 确定性重建，并在结构不一致时保守降级。

## 决策

### 1. 可复用带权有序聚合基础

新增无数据库依赖的 safe foundation crate `cognivium-ordered-statistics`，提供泛型 `WeightedIndex<K>`：

- key 按全序存放，叶节点保存非零权重，节点缓存 subtree weight、height；
- AVL 旋转保证 lookup、batch update、inclusive/exclusive prefix 和 range aggregate 为 `O(log NDV)`；
- batch 先合并重复 delta，再 preflight 每个 key、总权重、下溢和上溢；全部检查成功后才按先减后增提交；
- `verify` 检查 BST 顺序、非零权重、height、balance factor 和 subtree aggregate；
- logical entries 使用稳定 key 顺序，摘要和测试不依赖树形、地址或插入顺序；
- crate 使用 `#![forbid(unsafe_code)]`，不依赖 Engine、WAL、HTTP 或具体 provider。

该结构是统计算法组件，不是查询结果或索引候选的真相。未来 numeric histogram、degree percentile 或其他有序聚合可以复用它，而无需修改 parser 或 Index SPI。

### 2. typed 时间区间与双端点累计分布

`StatisticsDocument` 增加独立 typed `ValidTimeInterval { start, end }`，不再从 display/canonical JSON 反解析统计语义。Claim 和非删除 current Resource 必须提供区间；Evidence 不提供。`end` 必须严格大于 `start`，缺失、反向或 domain 不匹配在 delta preflight 中拒绝，且不得部分修改其他计数。

每个 tenant/domain 维护两棵 `WeightedIndex<i64>`：start endpoint 和 finite end endpoint。插入区间分别给 start/end 加一，替换或删除减一；无限 end 不进入 end tree。目标时间 `t` 的精确 current 可见上界为：

```text
active(t) = prefix_inclusive(starts, t) - prefix_inclusive(ends, t)
```

这与半开区间一致：`start == t` 可见，`end == t` 不可见。`i64::MIN`、`i64::MAX` 不做平移、乘法或浮点转换。根总权重必须与 domain rows 一致，end 总权重不得超过 start；若读取时不满足，则使用现有 canonical frequency 明细做精确兼容回退，仍不得把损坏聚合用于低估行数。

### 3. 原子 delta、schema 与恢复

统计 schema 提升到 v2。`StatisticsDelta` 同时收集 row、field frequency、identity degree 与 temporal endpoint changes；`PreparedStatisticsDelta` 对所有部分完成 checked preflight 后才原地提交。`WeightedIndex` 的 batch 本身也提供失败不变性，Engine 不需要复制整个 tenant catalog。

目录继续不写入平行 WAL。在线提交、WAL replay 和 checkpoint record replay都调用同一 `claim_statistics_document`、`resource_statistics_document` 与 `replace` 路径，因此新树可从 durable truth 重建。逻辑 digest 纳入有序 endpoint entries；在线状态与重放状态必须对拍一致。

### 4. Planner 语义

current system snapshot 且 statistics watermark 等于 durable head 时：

- Claim 和 Resource 的 authority scan 输入行数继续使用 system-current domain rows，因为扫描器仍需检查最终被 valid-time 排除的行；
- Claim 和 Resource 的 alias 输出基数使用请求 valid-time 的累计分布，谓词估算与 temporal estimate 取保守最小值；
- Temporal access candidate 复用同一估算；
- Evidence 继续使用提交可见行数，不伪造 valid-time；
- trace 继续只公开量化后的行数与 `incremental_catalog` 来源。

历史 system snapshot、watermark 不一致或目录不可用继续走 authority statistics scan。无论计划如何选择，Executor 仍对每个候选执行 tenant、system-time、valid-time、状态、删除和全部谓词权威复核；统计错误最多造成次优计划或既有整组回退。

### 5. 实施顺序与模块边界

1. 先交付 `crates/ordered-statistics` 及 BTree oracle、排列、边界、序列化、溢出和结构损坏测试。
2. 再把 typed interval 和 endpoint delta 接入独立 `statistics` 模块，保留 legacy exact frequency 回退。
3. 然后修正 Planner 的 Claim/Resource valid-time 输出 cardinality，同时保留 authority scan 输入成本，并补 recovery/digest/oracle 测试。
4. 最后增加 100k unique interval production 基准与 HTTP E2E，更新设计、测试、性能和需求矩阵后执行完整发布门禁。

所有新增 Rust 文件受 3,000 行门禁；有序树、统计目录、Planner 编排和 temporal provider 不合并进同一文件。

## 被拒绝方案

- 每次从 canonical frequency 扫描并解析：结果精确但规划复杂度继续与 NDV 线性相关。
- 固定日/小时桶：单位和跨度不同时会产生不可控误差，长区间展开也会放大写入。
- 随机 reservoir 或浮点直方图：删除/替换需要补样，边界估算不可复现，且会丢失 `i64` 精确性。
- 每次 endpoint 更新后重算 cumulative array：读取快，但一次写入可能改写其后的全部桶。
- 把 valid-time 可见性直接交给估算结果：派生统计不具备授权或事实证明能力。

未来允许在 `WeightedIndex` 之上增加显式带误差界、固定 seed 和版本摘要的压缩/采样 provider，但必须保留 exact oracle、能力协商和保守回退，不能静默替换本决策的语义。

## 验收门禁

- `WeightedIndex` 与 `BTreeMap` oracle 覆盖增删改、重复 delta、全边界、不同插入顺序、旋转、序列化、失败不变和 verify；
- temporal 统计覆盖半开边界、无限 end、负数、`i64::MIN/MAX`、tenant/domain 隔离、替换/删除和损坏聚合回退；
- 在线目录与 durable replay digest 一致，旧明细回退结果与新聚合一致；
- catalog 与 authority scan 对 Claim/Resource 不同 valid-time 的基数和计划选择进行差分；
- 100k unique interval production 基准记录写入吞吐、规划 P50/P95/P99、实际候选/权威复核和数据库体积；
- HTTP E2E 验证重启前后 valid-time 结果、统计来源与实际 temporal access operator；
- `fmt`、Clippy、workspace tests、locked production build、架构、3,000 行和禁词门禁全部通过。

## 后果

valid-time 输出估算从 `O(endpoint NDV)` 解码降为 `O(log endpoint NDV)` 精确累计查询，Claim 与 Resource 使用一致的请求时间基数，同时 authority scan 成本仍反映其输入工作量。代价是每个 current 区间最多增加两个平衡树节点及旋转维护；它们是可重建派生状态，不扩展 durable record 格式。精确端点分布比固定采样占用更多内存，但复用已存在的 distinct 时间域且没有估算误差；超内存压缩必须作为可验证的新统计 provider 单独设计和认证。

实现验收的 100k interval/200k distinct endpoint production 基准中，100 次只规划查询的 P50/P95/P99 为 2/2/32 µs，计划稳定选择 `TemporalIndexLookup`；单次执行产生 1 个候选并只权威复核 1 行。当前 temporal provider 的实际枚举仍耗时 43.552 ms，该瓶颈明确留给独立区间树里程碑，不能归因或隐藏在统计优化结果中。

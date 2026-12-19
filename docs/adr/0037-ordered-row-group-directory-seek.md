# ADR-0037：有序 row-group 目录 seek

状态：Implemented
日期：2026-09-08

## 背景

Columnar segment 按 `(resource_id, commit_seq)` 严格排序并切分为连续 row group，footer 目录保存每组的 `min_id`、`max_id`、commit 范围和 block offset。当前 point lookup 仍逐组检查整个目录，再对命中的 block 做 selective decode；在 1m profile 中，一个查询会检查 Run 合计约 247 个 group。数据库级 cache 已消除超预算 materialization，却不应承担目录定位成本。

共享 cache 的第二轮 1m 持久盘 profile 得到 Run point P95 98 µs，而变更前基线为 94 µs，超过 ADR-0036 的 3% 非回归门限。继续依赖调度波动或扩大 cache 都不能形成可证明的优化。

## 决策

### 1. 顺序不变量

encoder 只接受按 `(resource_id, commit_seq)` 严格递增的输入，group 是该序列的连续分片，因此对相邻组必有：

`left.min_id <= left.max_id <= right.min_id <= right.max_id`

相同 `resource_id` 的多版本允许跨 group，此时 `left.max_id == right.min_id`。parser 必须继续验证目录范围与实际解码行一致；seek 不信任未经 footer digest、长度、checksum 和目录不变量验证的数据。

### 2. 定位算法

point lookup 在 `groups.max_id` 单调序列上使用 lower-bound，找到第一个 `max_id >= target_id` 的 group。随后只顺序访问 `min_id <= target_id` 的连续 group，并继续应用 `min_commit <= snapshot` pruning；当 `min_id > target_id` 立即停止。

复杂度由 `O(G)` 降为 `O(log G + K)`，其中 `K` 是同一 ID 实际跨越的 group 数。算法不增加磁盘格式、常驻索引或 unsafe/SIMD 代码；它复用稳定 footer 目录，因此 Base、Delta Run 和未来文件后端行为一致。不存在候选组时不得触发 block decode或 cache metric。

### 3. 模块边界与扩展

定位封装在 `SegmentReader` 的只读目录层，codec 只负责校验/解码，cache 只负责已定位 block 的 materialization 策略。未来 zone map、Bloom filter、learned fence 或多列 min/max 必须通过独立目录-pruner 接口组合，不得把策略塞进 codec 或存储编排层。任何近似结构只能排除不可能命中的组，最终结果仍由 selective decode 和 MVCC 比较确认。

## 验收

1. 首组、末组、不存在 ID、组间空隙以及单 ID 跨 2 个以上 group 的所有 snapshot 与全量 materialization oracle 一致。
2. 随机有序数据的 point 结果与线性目录 oracle 对拍；删除版本、未来版本和 snapshot 0 均覆盖。
3. 1m `${PERSISTENT_DIR}` 持久盘 profile 的 Run/Base point P95 相对 ADR-0036 前基线回退均不超过 3%，同时保持其 checkpoint 和 RSS 门限。
4. x86-64 与原生 ARM64 执行严格 Clippy、全量测试、production build 与 E2E；目录 seek 的 golden 结果一致。

## 影响

lower-bound 会显著减少字符串范围比较，但不会减少命中 block 内的列解码。若 point profile 后续由 block codec 主导，应先设计列级 offset/fence，再评估 SIMD；在当前目录瓶颈未消除前引入 SIMD 或异步 I/O 没有证据基础。

1m `${PERSISTENT_DIR}` 单样本中，整体 cache admission 修正但仍线性扫目录的 Run/Base point P95 为 98/100 µs；目录 lower-bound 后为 95/98 µs，且相对变更前 94/97 µs 基线只回退 1.1%/1.0%。跨 group 同 ID、首尾、空隙、不存在 ID、删除和 snapshot 边界由差分测试覆盖。该结果通过本 ADR 的组件门禁，但发布 SLA 仍等待原生双架构与多样本目标介质矩阵。

# ADR 0023：增广 temporal 区间索引

- 状态：Implemented
- 日期：2026-09-08

## 背景

ADR-0022 已把 100k interval/200k endpoint 的 valid-time 规划统计降到 2 µs P50，但同一基准的实际 `TemporalIndexLookup` 仍耗时 43.552 ms。原因是 built-in scalar provider 声明 `Temporal` capability 后仍遍历 tenant 之外的完整 document map，再逐文档解析 `valid_from/valid_to`。该路径复杂度为 `O(all documents)`，与能力名称、候选数 1 和生产扩展目标不一致。

优化必须保持 `[valid_from, valid_to)`、无限 end、tenant、watermark、current snapshot、candidate budget 和权威复核语义。它不能把某个树实现泄漏进公共 `IndexQuery`，也不能让 temporal 派生索引决定最终可见性。

## 决策

### 1. 独立可复用区间基础 crate

新增 `cognivium-interval` safe foundation crate，提供泛型 `IntervalIndex<V>`。它不依赖 Engine、WAL、HTTP、Index API 或具体 provider：

- 节点 key 为 `(start: i64, value: V)`，同一起点可保存多个稳定 value；
- 节点保存 exclusive `end: Option<i64>`、AVL height 和整棵 subtree 的 `max_end`；`None` 表示正无穷；
- 插入、替换同 key、删除为 `O(log N)`，点刺访问用 `max_end <= point` 剪枝，并在 `node.start > point` 时跳过有序右子树；
- 点刺访问为 `O(log N + K)`，通过 visitor 支持调用方提前终止；
- `verify` 检查 BST 顺序、区间单调性、height、balance 和 `max_end`；logical entries 始终按 `(start, value)` 排序；
- `i64::MIN/MAX` 不做加减、bucket 映射或浮点转换。

该 crate 只实现通用区间容器。built-in scalar provider 是第一个适配器；未来磁盘区间树、LSM interval、bitmap bucket 或远程 temporal provider 仍通过同一个 `IndexProvider`/`Temporal` envelope 注册，无需修改 parser、Planner 或 Executor。

### 2. Provider typed interval 与原子维护

scalar `Document` 保存预解析的 `valid_from` 和 `valid_to`，`Data` 为每个 tenant 维护独立 `IntervalIndex<String>`。Engine 产生的 Resource delta 必须带可解析的 signed 64-bit `valid_from`；`valid_to` 可缺失表示无穷，否则必须可解析且严格大于 start。

`MutableIndex::apply` 分两阶段：

1. 对完整 batch 预检 watermark 单调性、所有 upsert 区间和值；任一非法 delta 在修改第一个 document/posting/tree 前失败；
2. 对每个 upsert/delete 先移除旧 exact/ordered/interval secondary，再加入新 secondary，最后推进 watermark。Noop 只推进其序列，不读取虚构 interval。

现有 Engine write path 已在 WAL append 前验证用户 Resource 时间属性；provider 仍独立验证 delta，以覆盖第三方 builder、恢复和测试边界。

### 3. 查询、预算和确定性

`IndexQuery::Temporal` 先按 tenant 选择单棵树。interval visitor 只访问可能覆盖 `valid_at` 的节点；scalar adapter 把 ID 放入有序集合：

- 返回集合仍按 Resource ID 全序截断，与其他 scalar query 的稳定 tie-break 一致；
- 若 query limit 在候选预算内，遍历全部匹配但只保留最小的 limit 个 ID，内存为 `O(limit)`；
- 若 limit 大于剩余 candidate budget，一旦发现 `budget + 1` 个唯一 ID 即提前终止并返回既有 `BUDGET_EXCEEDED`，不分配完整宽结果；
- 遍历定期检查 deadline；任何 budget/deadline 错误仍触发 Engine 的整组 authority fallback，不返回部分结果。

为此 `ResourceBudget` 增加只读 remaining-candidate 和 deadline-check 方法，不暴露内部计数修改能力。

### 4. 校验与恢复

scalar `verify` 双向检查：每个 document 的 typed interval 必须存在于相同 tenant tree，每个 tree entry 必须指向同 tenant、同 ID、同 start/end 的 document；空 tenant tree 必须被移除。exact/ordered 校验保持不变。

built-in scalar index 是同步、可重建 generation，不新增持久 artifact 格式。启动、backup restore 和 generation rebuild 继续从 durable `IndexDelta` 构建区间树。descriptor 缺 `Temporal`、watermark 落后或 historical snapshot 时，Planner/Executor 继续使用既有 authority-safe 回退。

### 5. 实施顺序

1. 实现 `crates/interval`，以 brute-force interval oracle 覆盖插入、替换、删除、旋转、极值、无限 end、visitor 中止和结构验证。
2. 为 `ResourceBudget` 增加窄只读能力并测试不消耗预算。
3. 在 `index-scalar/src/temporal.rs` 封装 delta parse、tenant tree 维护、budget-aware stable candidate 收集与双向校验；`lib.rs` 只负责 SPI 编排。
4. 扩展 provider contract、Engine oracle、HTTP restart E2E 和 100k production 基准；更新正式设计、测试、性能与需求矩阵。

所有文件继续受 3,000 行门禁。

## 被拒绝方案

- 按 start 的普通 B-tree 扫描 `start <= t`：晚时间点仍可能扫描全部历史起点。
- start/end 两个 posting 做全集差：需要物化两个大集合和补集，单行结果也可能 `O(N)`。
- 固定时间桶展开区间：长区间或无限区间产生无界写放大，bucket 宽度也改变不同工作负载的误差。
- 把区间树直接写入 query crate：使通用规划协议依赖具体算法，阻塞其他 provider。
- 在找到 limit 个节点后直接返回：树遍历顺序是 `(start, id)`，并非全局 ID 顺序，会改变稳定分页结果。
- 跳过权威 valid-time 复核：任何派生结构错误都会变成漏权或错行。

## 验收门禁

- interval crate 与 brute-force oracle 对拍随机增删改和所有边界，失败/visitor 中止不损坏树；
- scalar contract 覆盖 tenant、同起点、重叠/相邻/无限区间、update/delete/noop、batch 后项非法的失败不变、budget/deadline 与 verify；
- Engine 当前 temporal 查询与 authority oracle 等价，覆盖 COUNT、排序/limit、跨租户、候选预算、故障回退、historical snapshot 和 restart；
- HTTP E2E 重启前后实际选择 `TemporalIndexLookup`、统计来源 fresh、候选数正确；
- 相同 100k/200k-endpoint production 数据重跑，报告规划与实际查询 P50/P95/P99、候选/复核、写入和恢复，并和 43.552 ms 线性基线对照；
- `fmt`、Clippy、workspace tests、locked production build、架构、3,000 行和禁词门禁全部通过。

## 后果

built-in temporal candidate 枚举的复杂度与可能命中的区间相关，而不再与全 document 数量绑定。代价是每个 Resource 增加一个 AVL 节点和 `max_end` 维护；document table 仍保留用于权威 secondary 校验与其他 scalar 能力。公共 SPI 不变，算法选择仍由 provider registry 和 descriptor capability 管理。

## 实施结果

`cognivium-interval` 已作为独立 safe foundation crate 接入；随机 5,000 次增删改和固定边界均与 brute-force oracle 一致。scalar provider 对完整 batch 预检 typed interval，按 tenant 同步维护区间树，并实现稳定 ID limit、candidate budget 早停、deadline 检查和双向 verify。Engine 测试覆盖 COUNT、排序/limit、跨租户、historical authority 与 restart；HTTP E2E 在重启前后验证实际 temporal operator、候选和统计来源。

同一 production profile、100k 非重叠区间/200k endpoint 基准中，100 次真实查询 P50/P95/P99 为 3/4/14 µs，均产生 1 个候选并只权威复核 1 行；旧线性执行单次为 43,552 µs。100 次规划为 2/3/39 µs，写入为 25,750.16 writes/s，重启重放和首次规划为 4,987,236 µs。查询收益以同步写入和恢复期间维护额外 AVL 节点为代价；这些数字是单租户、热缓存、单线程、tmpfs 回归基线，不是介质 SLA。

# ADR 0024：typed scalar 有序聚合统计

- 状态：Implemented
- 日期：2026-09-08

## 背景

valid-time 统计已通过独立带权有序树把 endpoint 累计降为 `O(log NDV)`，但 string prefix/range 与 numeric range 仍从 canonical exact frequency 表枚举目标字段的全部 distinct value。numeric 路径还要逐值解析 JSON number 并规范为精确十进制；10k distinct integer 的 bounded numeric query 即使只产生 1 个候选，端到端 P50 仍为 1,923 µs。string prefix 在 10k 行上也为 435 µs。

统计只能影响计划成本，不能成为查询结果或权限依据。优化必须保持 string/number 类型隔离、精确十进制全序、开闭边界、tenant/domain/field 隔离、checked delta 原子性、旧 checkpoint 兼容回退和权威复核；不能把浮点直方图误差引入正确性相关的候选选择。

## 决策

### 1. 独立 scalar statistics 子模块

新增 `statistics/scalar.rs`，组合既有 `cognivium-scalar::OrderedScalar` 与 `cognivium-ordered-statistics::WeightedIndex`。每个 tenant 的统计状态按 `(domain, field)` 维护：

- `WeightedIndex<OrderedNumber>`：numeric range 的精确权重；
- `WeightedIndex<String>`：string range 与 prefix 的精确权重；
- `covered_fields`：区分“已完整建立但没有 typed value”和“旧 schema 尚未建立”。

该模块不接触 Parser、Planner、Engine State 或 WAL。Planner 仍只调用 `StatisticsCatalog` 的稳定统计方法；未来 histogram、sketch 或远程 statistics provider 可以在相同 `StatisticsProvider` 边界替换，不改变查询 AST 和 Index SPI。

### 2. 复杂度与边界

numeric/string range 直接把开闭下界映射为 `std::ops::Bound`，调用 weighted range aggregate，复杂度为 `O(log NDV)`。string prefix 使用 `[prefix, lexical_successor(prefix))`：按有效 Unicode scalar 从尾部寻找可递增字符，跳过 surrogate gap；空 prefix 和不存在有限 successor 时使用 unbounded upper。Rust string 全序与有效 UTF-8 code point 顺序一致，因而无需扫描匹配 value。

所有计数继续是 `u64` checked 权重；number 使用已有规范化 decimal key，不转为 `f64`，`i64` 边界和超过浮点安全整数的相邻值保持可区分。

### 3. 与 exact frequency 的原子双写

`StatisticsDelta::between` 在 mutation 前把 before/after canonical JSON value 各解析一次；string/number 生成 typed signed change，bool/null/array/object 不进入有序树，非法 canonical JSON 直接拒绝。完整 prepare 顺序为 row、canonical frequency、identity、temporal、scalar；所有部分成功后才依次执行不再失败的 commit。

同一次 replace 的 remove/add 先在 delta 中规范化，同值替换为零变化。树更新使用 `WeightedIndex::prepare/commit_prepared`，因此 underflow、overflow 或 stale prepared state 都不能留下部分统计更新。

### 4. schema 兼容与惰性补建

统计 schema 提升到 v3；新增字段带 serde default。读取 v1/v2 serialized catalog state 时，未覆盖字段继续使用现有 canonical frequency 精确扫描，不把缺失树误判为零；当前 record-based checkpoint 在重放时会自然重建最新统计。

旧状态第一次修改某个 `(domain, field)` 时，prepare 从修改前 canonical frequency 的有界复合键范围重建该字段的 string/number trees，再应用本次 typed delta，并在同一 commit 标记 covered。之后每次写入只做 `O(log NDV)` 增量，不在写路径复制或重建完整树。未被修改的旧字段仍保持安全兼容回退。

### 5. 校验与恢复

测试校验每个 covered field 的两棵树都与 canonical frequency 解码后的 typed oracle 完全一致，并检查树的 BST/height/balance/subtree weight。digest 纳入 scalar statistics，因此正常重放、checkpoint/restart 和更新顺序差异必须得到相同逻辑状态。

新结构仍是 durable record 的可重建派生统计，不改变 transaction record 或 index artifact 格式。任何读取时缺失覆盖标记都精确回退；Planner 产生的任何计划仍由 provider candidate budget 和 Engine authority evaluator 保证结果正确。

## 被拒绝方案

- 浮点 histogram：相邻大整数和边界桶会失真，且选择率误差难以稳定复现。
- 每次查询缓存 JSON parse：首次和冷缓存查询仍为 `O(NDV)`，缓存失效与 tenant 上限也成为新的状态协议。
- 只存 B-tree distinct key、不缓存 subtree weight：range 仍要遍历命中 value，宽范围退化为线性。
- 新 schema 缺树时返回零：会低估旧 checkpoint 并可能选择不合适的候选路径。
- 打开旧 checkpoint 时一次性重建全部字段：恢复时间和内存峰值与所有历史 field NDV 绑定。
- 把统计树放入 scalar IndexProvider：统计生命周期、水位和 provider generation 生命周期不同，会形成错误所有权。

## 验收门禁

- scalar statistics 覆盖 string/numeric 类型隔离、开闭/单侧/空/矛盾边界、空 prefix、Unicode successor、极值、相邻大整数和重复权重；
- replace/delete/相同值 noop、tenant/domain/field 隔离、underflow/overflow/非法 JSON 的失败不变；
- v2 缺树读取使用 canonical oracle，首次写入只补建受影响字段，补建后查询和 digest/restart 一致；
- Engine 既有 range/prefix/current/historical/candidate/fallback 测试保持通过；
- 10k high-NDV production access benchmark 重跑 string prefix、single/bounded numeric range 的 P50/P95/P99，并逐轮校验 planned/actual operator、候选与权威复核；
- `fmt`、Clippy、workspace tests、locked production build、架构、3,000 行、禁词和 HTTP E2E 门禁全部通过。

## 后果

高基数 typed range/prefix 的规划成本从字段 NDV 相关变为对数级。代价是 canonical exact frequency 之外再保存 typed key 和每节点权重，并在每次 string/number 字段变化时维护 AVL；exact frequency 暂时保留作为 equality 统计、兼容 oracle 和惰性补建来源。超内存压缩或近似统计必须作为新的可验证 provider 独立设计，不能静默改变本决策的精确接口。

## 实施结果

statistics schema v3、typed scalar 子模块和 covered-field 惰性补建均已接入完整 row/frequency/identity/temporal preflight。`WeightedIndex::from_entries` 支持不经 signed delta 窄化的完整 `u64` logical weight；scalar logical serde 拒绝重复 coverage、空树和未覆盖树。测试覆盖 `1`/`1.0` 聚合、Unicode successor、空 prefix、旧状态回退后首次更新、canonical 双向 oracle 和失败不变；Engine workspace/restart 测试保持通过。

同一 10k production access 基准中，single numeric range P50/P95/P99 从 1,848/2,194/4,966 µs 降至 4/5/13 µs，bounded numeric 从 1,923/2,197/2,899 µs 降至 5/7/15 µs；两者始终为一次 lookup、1 个候选、1 行权威复核。同步 typed tree 维护使写入从 30,671.49 降至 22,273.90 writes/s。prefix 仍为 459/564/1,597 µs，表明当前主要成本已转移到 scalar provider 的跨 exact-table 枚举，需由后续 provider prefix range-seek ADR 单独处理。

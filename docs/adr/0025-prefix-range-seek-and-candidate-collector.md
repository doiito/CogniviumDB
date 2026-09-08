# ADR 0025：prefix range seek 与稳定候选收集器

- 状态：Implemented
- 日期：2026-09-08

## 背景

typed scalar statistics 已把 string prefix 的规划估算改为对数累计，但 built-in scalar provider 执行 `IndexQuery::Prefix` 时仍遍历整个 global exact map，再过滤 tenant、field 和 `starts_with`。10k 单行 prefix 的 production P50/P95/P99 为 459/564/1,597 µs，而同一 provider 的有界 string range 为 4/11/21 µs。瓶颈已经从统计转移到 provider 的跨 tenant/field/value 扫描。

现有 temporal adapter 还单独实现一套稳定 ID limit、candidate budget 和 deadline 逻辑。prefix range seek 也需要相同协议：底层值顺序不是全局 Resource ID 顺序，不能找到 limit 个 posting 后直接返回；宽结果也不能为发现超预算而无界分配。复制逻辑会使两类访问的错误语义逐渐分叉。

## 决策

### 1. 共享 Unicode lexical prefix 上界

`cognivium-scalar` foundation crate 提供 `lexical_prefix_upper_bound(&str) -> Option<String>`。它从尾部寻找可递增 Unicode scalar，显式跳过 surrogate gap；空 prefix 或全由最大 scalar 构成时返回 unbounded upper。对 Rust UTF-8 string 全序，所有以 `p` 开头的字符串精确落在：

```text
[p, lexical_prefix_upper_bound(p))
```

statistics scalar prefix aggregate 与 built-in provider 共用此函数，禁止各自维护边界算法。

### 2. provider 使用 typed ordered posting range seek

scalar `Data.ordered[(tenant, field)]` 已按 `OrderedScalar` 分区排序。Prefix adapter 构造 `OrderedScalar::String(prefix)` lower 和可选 exclusive upper，只遍历同 tenant/field 的 string value range，再访问命中 value 的 ID posting：

- seek 成本为 `O(log field-NDV + matching values + matching IDs)`；
- `OrderedScalar::Number` 位于独立类型域，不成为 string prefix 候选；
- exact table 仍服务 equality，不新增重复 posting 或写放大；
- query envelope、descriptor capability、watermark 和 recovery 格式不变。

prefix 编排位于新的 `index-scalar/src/prefix.rs`，`lib.rs` 只分派 capability。

### 3. 可复用稳定候选收集器

新增 provider 内部 `candidate_collector.rs`，封装 temporal 与 prefix 共用的不变量：

- 若 `limit <= remaining candidate budget`，遍历全部匹配但只保留全局最小的 limit 个稳定 ID，内存 `O(limit)`；
- 若 `limit > remaining budget`，发现 `remaining + 1` 个唯一 ID 时立即返回 `BUDGET_EXCEEDED`；
- 定期和结束时检查共享 absolute deadline，返回 `DEADLINE_EXCEEDED`；
- 收集器只读取预算，最终成功候选仍由统一 `ScalarIndex::candidates` 一次性消费，避免重复扣减；
- ID 去重在收集器完成，适配未来一个 ID 对应多个 logical posting 的实现。

temporal interval visitor 改为调用收集器，不改变其区间树算法。任一错误继续由 Engine 丢弃整组候选并执行 authority-safe fallback。

## 被拒绝方案

- 在 global exact map 上构造复合 tuple range：raw exact 值不保留 string/number 类型，数字文本会形成无效 prefix 候选。
- 找到 limit 个 `(value, id)` 即停止：value-major 顺序不等于全局 Resource ID 顺序，稳定分页结果会改变。
- 收集所有 ID 后统一排序：宽 prefix 会产生与命中规模相同的临时内存，无法在 candidate budget 附近早停。
- 为 prefix 新增独立 trie：当前 typed ordered posting 已满足 logarithmic seek；重复结构增加写放大、恢复成本和一致性证明面。
- 把 stable collector 放入 `common`：其策略绑定候选 ID 与 provider limit 语义，不是跨产品域的稳定原语。

## 验收门禁

- scalar foundation 覆盖 ASCII、空 prefix、Unicode 多字节、surrogate gap 前后、最大 scalar 和前缀全序 oracle；
- collector 覆盖全局 ID 稳定 limit、重复 ID、零 limit、剩余预算为零/不足/恰好、deadline 和不提前扣减；
- prefix provider 覆盖同字段多值、跨 field/tenant、numeric type isolation、Unicode、update/delete/noop、current/restart、宽结果预算与 authority fallback；
- temporal provider 的候选、预算、deadline 与 100k 性能不回退；
- 10k production access benchmark 的 prefix P50/P95/P99、候选和权威复核与 459/564/1,597 µs 基线对照；
- `fmt`、Clippy、workspace tests、locked production build、架构、3,000 行、禁词和 HTTP E2E 门禁全部通过。

## 后果

prefix 执行不再与全局 exact entry 数量相关，共享 collector 也统一两类非 ID-major 索引的稳定性和资源失败语义。宽 prefix 仍必须遍历全部匹配才能在预算内返回全局最小 ID；若未来需要高 offset/limit 的低延迟分页，应设计以 ID 为次级访问维度的持久 provider 和 continuation token，不能改变当前稳定结果契约。

## 实现与验证结果

实现新增独立 `prefix` 与 `candidate_collector` 模块；statistics 和 provider 已统一使用 foundation lexical bound。单元测试覆盖 Unicode 极值、类型/租户隔离、稳定 limit、budget/deadline、更新删除和不重复扣减；Engine 集成测试覆盖当前读、重启恢复、实际算子、候选数与权威复核。共享 collector 替换 temporal adapter 的重复协议后，100k temporal 基准仍为 2/3/7 µs P50/P95/P99，没有算法回退。

同一 10k production access workload 上，prefix P50/P95/P99 从 459/564/1,597 µs 降至 4/6/12 µs；每次仍只返回 1 个候选并权威复核 1 行。写入为 22,902.09 writes/s，未新增重复 posting。完整 workspace test、严格 Clippy、architecture、production build 和 HTTP E2E 门禁通过。

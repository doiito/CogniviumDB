# ADR 0020：类型化数值范围 Codec

- 状态：Implemented
- 日期：2026-09-08

## 背景

查询语言已对 JSON number 执行权威有序比较，但 scalar provider 的 range key 和 bound 都是字符串。把 `2`、`10`、负数或小数的十进制文本按字典序排列会漏掉合法候选，因此当前规划器只允许 string range 使用索引，number range 必须 authority scan。生产实现需要让数值比较、统计估算和 provider key 使用同一全序，同时保持 provider 可替换和旧 generation 安全回退。

## 决策

### 1. 独立 typed scalar 模块

新增无 Engine 依赖的 `cognivium-scalar` foundation crate，定义：

- `OrderedNumber`：把 JSON number 规范为 sign、无前导/尾随零的十进制有效数字和十进制 exponent；
- `OrderedScalar::{Number, String}`：为 range key 提供显式类型域，不在 number/string 间隐式转换；
- checked parser 和确定性 `Eq/Ord/Serialize/Deserialize` 契约。

数值比较使用十进制表示的精确全序，不经 `f64` 转换，因此大整数、负数、小数和 exponent 不发生精度折叠。数值相等的表示（如 `1`、`1.0`、`1e0`）产生同一规范 key，`-0` 规范为 `0`。

### 2. SPI 与 generation 能力

`IndexDelta` 保留现有 string `fields` 用于 exact/prefix/全文兼容，并增加 `ordered_fields: BTreeMap<String, OrderedScalar>`。`IndexQuery::Range` 的 lower/upper 改为 typed bound。

新增 `NumericRange` query capability。string range 只要求 `Range`；number range 同时要求 `Range + NumericRange`。旧 descriptor 没有 `NumericRange` 时规划器必须使用 authority path，不能假定旧 generation 已含数值 key。current Resource provider 从 authority state 重建，因此本轮不改变持久 artifact 格式。

### 3. Provider 数据结构

scalar provider 为每个 `(tenant, field)` 维护 `BTreeMap<OrderedScalar, ordered set<ResourceID>>`。Range 先验证上下界属于同一类型且区间不矛盾，再对单字段 map 做有界 range；只复制命中 ID。Upsert/Delete 同时维护 exact 与 ordered 两套 posting，verify 做双向一致性检查。

delta batch 在任何 mutation 前完成 watermark 单调性 preflight；`Noop` 只推进 watermark，不删除同 ID document。

### 4. 统一语义与统计

Engine 构造 Resource delta 时从原始 typed payload/attributes 生成 ordered field，不能从已丢失类型的显示字符串反推。binder 继续拒绝非 number/string 的有序比较。权威 evaluator、query bound 和统计 frequency 都使用 `OrderedNumber`；索引候选返回后仍按原始 JSON 值完成全部 tenant、snapshot、valid-time、tombstone 和 predicate 复核。

统计目录在现有 `(domain, field, encoded JSON value)` 有序范围内只枚举目标字段，将 number 解码为 `OrderedNumber` 后计数。统计只影响成本；解析失败的历史/损坏值不生成候选估算，绝不改变权威结果。

## 模块边界与源码规模

- codec/全序只存在于 `crates/scalar`，查询、统计与 provider 复用，不复制比较算法。
- `index-api` 只暴露 typed SPI；`index-scalar` 拥有具体 B-tree posting。
- Engine 的编码适配留在索引模块，查询执行只负责 bound 与权威复核。
- 若任一既有查询文件接近 3,000 行，先按统计构造、access 编码或 planner 职责拆分，再增加功能；不得以无语义切片规避门禁。

## 验证

- codec：负数、零、等价表示、小数、exponent、`i64/u64` 边界、极端精度和非法输入的全序/传递性/serde round-trip。
- provider：string/number 类型隔离、开闭边界、空/矛盾区间、覆盖写、Delete、tenant、watermark batch 原子性与双向 verify。
- Engine：number range 与 authority oracle 对拍，覆盖负数、大整数、小数、上下界、COUNT/排序/分页、候选预算、跨租户、restart 和旧 capability 回退。
- HTTP E2E 与 10k 偏斜 number range 基准记录 planned/actual operator、candidate、权威复核和 P50/P95/P99。
- `fmt`、Clippy、workspace、架构和正式文档禁词门禁全部通过。

## 后果

数值范围从字符串近似升级为可证明的 typed access path，未来 bitmap、learned range 或持久 B-tree provider 可复用同一 key/bound 契约。代价是 delta 同时携带 exact 显示值与 ordered typed 值，并增加一套 posting 内存；它们分别服务相等/前缀与有序范围，不能互相冒充。

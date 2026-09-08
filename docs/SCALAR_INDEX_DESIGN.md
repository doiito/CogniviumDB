# Scalar/Temporal IndexProvider 与 Generation 生命周期设计

状态：Implemented v4（typed range + prefix range seek + augmented temporal interval）；持久 artifact 与并发压力门禁仍按需求矩阵推进

## 目标

在不改变事务真相和权限边界的前提下，为精确、范围、前缀和时态候选召回提供可替换 provider。该 provider 与全文、向量、图 provider 共用 Index SPI、CandidateSet、ResourceBudget 和 watermark。

## 查询 envelope

- `Exact(field, value)`：完全相等。
- `Range(field, lower, upper, include_lower, include_upper, limit)`：bound 是 `OrderedScalar::{String, Number}`；string 使用稳定字典序，number 使用精确十进制全序，不经 `f64`。
- `Prefix(field, prefix, limit)`：字段值前缀，不代替全文 phrase 检索。
- `Temporal(valid_at, limit)`：使用 delta 的 `valid_from` 与可选 `valid_to`，语义为左闭右开。

所有 envelope 必须携带 tenant、snapshot 和 limit。provider 在 snapshot 高于 delta watermark 时返回 `INDEX_STALE`；历史 snapshot 能力未声明时，planner 必须精确回退。

同 alias/field/type 的多个范围谓词在 Engine `scalar_access` 模块中规范为最严格 lower/upper，并编码为一次 bounded Range envelope；number/string 不跨类型合并。不同字段仍由 Planner 按成本选择单路或候选交集。constraint 只引用 bound predicate ordinal，Planner 与 Executor 均重新验证方向、字段、类型和能力。

## 物理结构

v3 scalar provider 是可重建内存实现：

- provider document table：`(tenant, resource_id) -> { fields, ordered_fields, typed_valid_interval }`；它只用于派生结构一致性，不取代 Engine 权威状态；
- exact table：`(tenant, field, value) -> ordered ResourceId set`;
- typed range table：`(tenant, field) -> ordered map<OrderedScalar, ordered ResourceId set>`；string/number 类型域显式隔离；
- temporal table：`tenant -> IntervalIndex<ResourceId>`；节点按 `(valid_from, ResourceId)` 排序，保存 exclusive `valid_to`、AVL height 和 subtree maximum end。点刺查询以 `maximum_end <= valid_at` 和 `start > valid_at` 双向剪枝，复杂度为 `O(log N + K)`。

Prefix adapter 以共用的 Unicode lexical exclusive upper bound 在 typed range table 内做 `[prefix, successor)` seek，只访问同 tenant/field 的 string values，复杂度为 `O(log field-NDV + matching values + matching IDs)`，不扫描 global exact table。通用区间容器位于独立 `interval` foundation crate，不依赖 Engine、Index SPI 或 scalar provider；公共 `Temporal` envelope 因而不绑定具体算法，其他 provider 可以注册磁盘或远程实现。

prefix 和 temporal adapter 共用内部稳定候选收集器：底层访问顺序不是 ID-major 时，只保留全局最小的 `limit` 个 Resource ID，临时内存为 `O(limit)`；当 limit 超过剩余 candidate budget 时最多收集 `budget + 1` 个唯一 ID 后失败，遍历期间定期检查统一绝对 deadline。收集器不消费预算，成功候选统一在 IndexProvider 出口只扣减一次。

upsert 先从 exact/ordered/temporal 二级结构移除旧值，再发布新值；delete 移除所有二级项；noop 只推进 watermark。同一 delta 重放幂等。批次在任何 mutation 前预检完整 commit sequence 单调性以及全部 upsert 的 signed 64-bit 时间边界，后段倒退或非法区间不会留下前段部分写入。verify 检查 AVL/BST/height/balance/maximum-end，并在 document 与 exact/ordered/temporal posting 间做双向校验。

数值范围只有 descriptor 同时声明 `Range` 和 `NumericRange` 才参与规划；旧 generation 缺少新能力时精确回退。索引返回的 ID 只是候选，Engine 仍以原始 JSON typed value 完成全部谓词和权限复核。

## Generation Catalog

Catalog 对每个逻辑 index ID 保存不可变 descriptor 与状态：`building -> ready -> active -> retired|failed`。

Generation 元数据同时保存 provider 的规范化配置字节与摘要。恢复或重建必须先重新执行 provider 校验并比对摘要，再把配置传给 builder；摘要不一致时 fail-closed，不能用默认配置静默打开。

1. create 创建更高 generation 的 shadow builder，从固定 snapshot 摄取。
2. catch-up 应用 snapshot 之后的 delta，直到 watermark 不低于 activation target。
3. activate 是 durable catalog transaction，一次性记录 new active 和 previous generation；不改变主数据。
4. 读路径通过共享 handle 的读锁固定 generation，切换只原子替换后续查询使用的 handle；旧查询自然持有旧 handle 至结束。
5. rollback 仅能激活 retained generation。复用进程内 handle 前必须检查其实际 watermark 与 verify；落后、损坏或重启后 artifact 不存在时，从权威 snapshot 重建到当前 head 后再提交切换。

Index artifact 不进 WAL。WAL 只保存 descriptor、状态、水位声明与激活事实；如果 artifact 缺失或校验失败，打开后使用精确回退并重建，不自动信任 catalog 中的 active 标记。

## 权限与正确性

CandidateSet 中的 tenant 过滤只是候选削减，`authoritative_acl_checked=false`。Engine 返回前必须重新检查 tenant、tombstone、TTL、Claim status、valid/system time 和 Evidence。索引错误、超时、损坏或水位落后都不得导致 false negative；strict 读要等待、delta 补扫或精确回退。

## 测试门禁

- exact/string-range/numeric-range/prefix/temporal 与精确 oracle 差分。
- number 覆盖负数、零、小数、指数、超过浮点安全整数边界的相邻大整数、开闭边界及 string/number 隔离。
- update/delete/noop、tenant 隔离、limit、budget、deadline、stale watermark；区间随机增删改与 brute-force oracle 对拍。
- generation create/catch-up/activate/rollback 的恢复和故障点。
- 旧 generation reader lease 与回收竞态。
- 损坏 provider 的权威 fallback 不泄露删除、过期或跨租户对象。

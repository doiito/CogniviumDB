# ADR-0015：Engine 模块边界与源码规模门禁

状态：Accepted

## 背景

`src/engine.rs` 同时承载数据库生命周期、知识写入、Semantic Schema、Resource/Memory、索引 generation、查询规划执行、durable replay、备份和测试，已超过一万行。虽然外部接口仍可用，但这种聚合使依赖方向、状态修改入口和测试归属难以审查，也让新增功能持续扩大单文件变更冲突面。

本决策把“生产源码文件尽量保持在 3,000 行以内”设为持续架构约束。行数不是模块质量的替代品；拆分必须沿一致性边界和职责边界进行，禁止仅按固定行数切片。

## 决策

### 1. 模块结构

`engine` 保持对外 facade，内部拆为以下模块：

```text
src/engine.rs                 Database/State/Config/Metrics 与模块装配
src/engine/knowledge.rs       Observation、Claim、Evidence 生命周期与检索入口
src/engine/semantic.rs        Context、Shape、Ontology、Projection 和语义文档
src/engine/resources.rs       Resource、Memory、Provenance、Receipt、CDC
src/engine/indexes.rs         Index registry/generation/artifact/maintenance/sync
src/engine/query.rs           Statistics adapter、planner access path、executor
src/engine/persistence.rs     WAL/storage publish、replay、checkpoint/backup/verify
src/engine/operations.rs      metrics、audit/outbox、公共运维读接口
src/engine/tests.rs           engine 黑盒与恢复集成测试
```

允许某个职责增长后继续形成二级模块，例如 `query/access.rs`、`query/relationships.rs`。不得用无语义的 `part1.rs`、`helpers2.rs`，也不得用 `include!` 绕过真正的 Rust 模块边界。

### 2. 依赖和可见性

- `engine.rs` 是唯一装配根；子模块通过 `pub(super)` 暴露最小的 sibling 协作面，不新增 crate 级 public API。
- Database 的 public inherent methods 可按职责定义在子模块中；字段保持 private，状态修改仍必须持有既有 commit lock 并走 durable record。
- `persistence` 负责重放和序列连续性，不依赖 HTTP API；`query` 只读 authority State 和派生索引；`indexes` 不拥有业务真相。
- 共通的 ID、时钟、错误转换和预算函数放在拥有其不变量的模块；只有被至少两个职责使用且无法归属时才留在 facade。
- 禁止循环式“万能 utils”模块。跨模块函数必须有单一不变量、窄参数和稳定错误语义。

### 3. 规模门禁

`scripts/check-architecture.sh` 检查受版本控制的 Rust 生产源码：

- `src/**/*.rs` 与 `crates/*/src/**/*.rs` 每个文件不超过 3,000 行；
- 测试源同样受限，接近阈值时按能力域继续拆分；
- generated/vendor/target 不进入统计；
- CI 与本地 `scripts/verify.sh` 均执行该门禁。

3,000 行是硬上限，不是目标值。新模块应优先控制在约 500–2,000 行，为演进保留空间。临时豁免只能通过新的 ADR 明确范围、原因、截止条件，不能在脚本中静默加入例外。

### 4. 迁移顺序与等价性

迁移是纯结构重构，顺序固定为：

1. 冻结现有 public API 和 durable record 编码；
2. 先迁移 tests，再按 query、indexes、semantic、resources、knowledge、persistence/operations 拆分；
3. 每次迁移只改变模块路径和必要可见性，不改变业务算法；
4. 每一批通过 format、check、unit/integration tests；
5. 完成后启用 3,000 行 CI 门禁，再恢复功能扩展与性能工作。

重构完成的判据是 workspace tests、HTTP E2E、恢复/损坏测试、production build 与重构前一致，且 `git diff --check`、架构门禁和禁止词扫描通过。

## 被拒绝方案

- 继续扩展单体 `engine.rs`：变更冲突、审查范围和隐式耦合继续增长。
- 仅移动 tests：能短期降行数，但生产职责仍然混杂。
- 按每 3,000 行机械切片或使用 `include!`：满足数字但没有模块所有权和隐私边界。
- 立即拆为更多 crates：当前状态提交需要共享事务锁和 replay，不清楚的 crate 边界会扩大 public API；先完成内部模块化，再依据稳定依赖方向决定是否升格为 crate。

## 后果

新增功能需要先选择所属能力模块；跨模块访问会在编译期显式暴露，源码规模会由 CI 自动阻止回退。代价是本次迁移需要调整内部可见性与 import，并可能暴露过去的隐藏耦合，但不改变磁盘格式、HTTP 契约或查询语义。

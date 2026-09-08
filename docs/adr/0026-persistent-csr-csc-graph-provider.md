# ADR 0026：持久 CSR/CSC 图 provider 与 delta-aware 展开

- 状态：Implemented
- 日期：2026-09-08

## 背景

当前 `GraphExpand` 已存在于算法无关 Index SPI，但没有 provider 声明或实现该能力。GraphRAG 在每次请求中扫描全部可见 Claim，临时构造 `entity -> claims` 哈希表，再执行有界遍历；该路径的时间与内存均随 tenant 当前可见 Claim 总量增长，无法形成持久出边/入边真相、generation 生命周期、watermark、制品校验或可观测降级。

Claim 已具有稳定 ID、subject、可选 Resource object、predicate、双时态和状态。它可作为第一种生产图关系：Claim ID 是稳定 edge ID，subject 是 source，Resource object 是可选 destination，文字值 Claim 仍作为只具有 source incidence 的关系参与同 subject 扩展。权威 Claim ledger 保留事务与可见性真相，图 provider 只产生候选。

## 决策

### 1. typed graph delta 契约

Index SPI 新增 `GraphEdgeDelta`，由 `IndexDelta.graph` 可选承载：

- stable edge ID 继续使用 `IndexDelta.resource_id`；
- `source`、可选 `destination` 和 `relationship_type` 显式类型化，不从无类型字符串数组猜测方向；
- `valid_from` 与可选 exclusive `valid_to` 固化双时态中的有效时间语义；
- tenant、commit sequence、upsert/delete/noop 继续复用统一 delta envelope。

旧 `links` 字段暂时保留为兼容数据，不作为新 provider 的真相。Claim adapter 必须以同一规范化函数同时生成全文、向量、exact 和 graph delta，避免不同索引对同一提交解释不一致。

`GraphExpand` 增加 `valid_at`。当前快照查询必须由 provider 在 limit 之前过滤有效时间；否则不可见边可能占满候选上限并隐藏可见结果。历史 snapshot 在 provider 未声明历史能力时继续走权威遍历。

### 2. 可复用 CSR/CSC foundation

新增无 Engine 与 Index SPI 依赖的 `graph-topology` crate。`CsrCscTopology<Vertex, Edge>` 使用稠密 ordinal 和 checked offset：

```text
vertices[]
edges[] = { edge_id, source_vertex, destination_vertex? }
csr_offsets[vertices + 1] + csr_edge_ordinals[]
csc_offsets[vertices + 1] + csc_edge_ordinals[]
```

它提供确定性 build、按 edge ID 定位、outgoing/incoming slice、结构 verify 和受校验 parts 重开。所有数组长度、offset 单调性、ordinal 范围、source/destination 对齐及重复 edge ID 都必须验证。构建输入顺序不得影响逻辑数组。具体 provider、tenant、有效时间、artifact codec 和查询预算不进入 foundation crate。

该边界允许后续 bitmap、分段高出度或磁盘映射实现通过新的 provider/算法注册扩展，而不改变公共 AST 和 Claim 语义。

### 3. graph provider 的 base 与 delta

新增模块化 `index-graph` crate：

```text
src/
├── lib.rs          IndexProvider/Index/MutableIndex 编排
├── config.rs       版本化配置、规范化和资源上限
├── model.rs        EdgeKey、EdgeDocument、BaseData、OverlayData
├── codec.rs        metadata、edge row 与 topology 二进制格式
├── traversal.rs    base+delta 确定性分层展开
└── verify.rs       CSR/CSC/row/overlay 双向证明
```

immutable base 保存 tenant-qualified vertex/edge dictionary、CSR/CSC arrays 和与 edge ordinal 对齐的 relationship type、有效区间、source commit。mutable overlay 保存：

- `edge -> Some(document)|None` 的 base override/tombstone；
- `source -> ordered edge IDs` 的出向 delta；
- `destination -> ordered edge IDs` 的入向 delta；
- delta watermark 和 live edge count。

upsert/delete 在加写锁前完成整批 sequence、类型、区间、endpoint、relationship type、edge/vertex/overlay 上限和 live count preflight。通过后只执行不会返回业务错误的有序容器修改，避免失败批次留下部分更新。不得每次写克隆完整 overlay。超过 overlay admission 返回 `INDEX_DELTA_LIMIT`，Engine 隔离该 generation、切换权威 fallback 并排队 shadow rebuild。

查询在 base adjacency 与 delta adjacency 上 merge：被 overlay 覆盖的 base edge 不可见，delta tombstone 永不返回；source/destination 两侧都按 tenant 隔离。`verify` 必须证明每个 live edge 在 CSR source 恰好一次、具有 destination 时在 CSC destination 恰好一次，反向 posting 不悬空，overlay 三张表一致，watermark 不倒退。

### 4. 确定性 GraphRAG 展开语义

`claim-graph` descriptor 的 domain 是 Claim。`GraphExpand.seeds` 是 Claim edge ID，结果是与 seed 在至多 `max_hops` 次 endpoint incidence 跳转内相连的其他 Claim ID：

1. 从当前 frontier edge 取得 source 与可选 destination；
2. 对每个 endpoint 合并 CSR outgoing 与 CSC incoming edge；
3. 过滤 tenant、relationship type（当前空集合表示全部）、`valid_from <= valid_at < valid_to` 和已访问 edge；
4. 每层先按 edge ID 稳定排序，再进入下一层；seed 不重复返回；
5. 输出顺序固定为 `(hop, edge ID)`，score 为单调 hop score，最终仍由 Engine 权威复核。

`max_hops=0` 返回空扩展。query seed、hop、limit、访问 ordinal、候选、I/O 字节和 absolute deadline 都受配置及 `ResourceBudget` 约束。若无法在预算内证明完整的稳定层结果，返回结构化错误而不是 partial result；Engine 丢弃整个 graph 候选并从头执行确定性权威 fallback。

### 5. artifact 与 lifecycle

provider 产出三个不可变文件：规范化 metadata、edge rows、CSR/CSC topology。二进制 decoder 在任何分配前验证 magic/version、声明数量、最小剩余字节和配置上限，使用 checked arithmetic，拒绝尾随字节。ArtifactStore 继续负责文件集合、长度、digest、原子 publish 与 quarantine；provider open 再校验 descriptor/config/watermark 绑定并执行 row/topology 交叉证明。

Engine 注册 `builtin.graph.csr-csc` 与逻辑索引 `claim-graph`，维护独立 runtime handle、generation、水位、health 和 rebuild queue。build/open/catch-up/activate/rollback/lease-aware reclaim/backup 使用现有通用生命周期，不为图索引建立旁路。默认 generation 由权威 current Claim 重建；已激活持久 generation 优先重开。

GraphRAG 仅在 current snapshot、水位覆盖且 capability 匹配时使用 graph provider。trace 增加 graph generation、候选数、actual backend 与 degradation reason；历史、损坏、stale、deadline 或 budget 错误使用原有权威 Claim 图 oracle。

## 被拒绝方案

- 每次查询临时构造邻接：时间与内存为 `O(all visible claims)`，没有持久校验和恢复边界。
- 只保存 source map：无法高效处理 incoming 或共享 object endpoint，且不能证明双向集合一致。
- 物化 Claim 两两邻接：高度 endpoint 会产生平方边放大；CSR/CSC 保存原始 edge incidence 即可在线求邻居。
- 把 CSR/CSC 直接放进 Engine State/WAL：拓扑是可重建物理结构，会扩大事务真相和恢复协议；WAL 只保存 Claim 与 generation 元数据。
- 查询失败后继续使用已产生的部分图候选：会因访问顺序和故障点产生 false negative，违反候选加速器的完整回退契约。
- 复用向量近邻图：其边表达搜索启发式且可丢失，不等于知识关系真相。

## 验收门禁

- foundation：空图、自环、多重边、source-only edge、tenant-qualified vertex、输入排列确定性、CSR/CSC oracle、非法 offset/ordinal/duplicate 的拒绝和随机图对拍；
- provider：base-only、delta-only、base+delta、upsert/delete/noop、同批原子性、tenant/type/有效时间、双向 incidence、多跳/环/稳定 limit、budget/deadline、overlay limit；
- artifact：确定性 bytes、build/open 等价、descriptor/config/watermark 绑定、截断/数量/offset/row-topology 交叉损坏拒绝；
- Engine：current provider 与 authority oracle 等价，历史回退，build/activate/catch-up/restart/backup/quarantine/self-healing；
- HTTP E2E：持久 graph generation 激活、后续 delta、GraphRAG graph channel、trace 与重启等价；
- production benchmark：至少 100k Claim 的选择性 1-hop/2-hop P50/P95/P99、访问 adjacency、候选、authority 结果和恢复时间，并记录旧全量邻接构造基线；
- `fmt`、严格 Clippy、workspace tests、locked production build、architecture、单文件 3,000 行、禁词与 E2E 全部通过。

## 后果

该决策首先闭环 Claim 关系的生产图纵向切片，并建立可复用物理拓扑、持久双向校验和 delta-aware provider。它不把派生拓扑提升为事务真相，也不宣称已完成任意 property graph schema、bitmap/matrix 后端或超内存分段；这些能力可沿同一 SPI、edge delta 和 lifecycle 增量扩展。

## 实现记录

`graph-topology`、`index-graph`、typed graph delta、Engine generation 生命周期、GraphRAG current-snapshot 接入、权威回退、trace、HTTP 重启 E2E 和 100k 正确性性能基线已于 2026-09-08 实现。实现保持六个 provider 职责模块和独立拓扑 foundation，全部 Rust 源文件低于 3,000 行。

当前完成的是 Claim incidence 图纵向切片。任意属性图 schema、跨 domain 边、bitmap/matrix 后端、超内存分段、高并发与冷缓存容量认证仍是后续门禁，因此需求矩阵继续标记联合检索为 `Partial`。

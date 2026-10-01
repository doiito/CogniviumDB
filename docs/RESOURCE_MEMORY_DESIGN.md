# 资源账本、持久记忆与外部来源设计

状态：Approved for implementation

## 边界

本模块保存需要事务、快照、权限、检索与审计的知识对象。它不调度 Agent、不执行步骤、不抓取外部 URI，也不把外部执行成功当作知识可信性。

## 模块

- `resource-ledger`：Resource、Entity、Artifact、Chunk 的类型化 envelope、不可变 version 和 tenant/scope 不变量。
- `memory`：Working、Episodic、Procedural、Reflective 记忆；Semantic 记忆始终引用 Claim，不复制真相。
- `memory_ttl`：current Working到期目录、有界游标选择，以及每tenant请求一个原子幂等批次的全量预验证、tombstone与typed replay；不承担调度线程或物理擦除。
- `provenance`：不透明 ExternalProvenanceRef 和 ExecutionReceipt，只验证 ID、digest、时间和租户关系。
- `cdc`：按 `(tenant, consumer, commit_seq, event_id)` 管理 cursor。ack 为单调幂等的 durable management transaction。
- `engine`：仍是唯一提交协调者，所有对象与 outbox/audit 共享 commit sequence。

## 对象不变量

1. 对象 ID 与 tenant 创建后不变；请求中不接受 tenant 作为权威值。
2. Artifact 必须有 URI、带算法的 content digest 和 MIME type；Chunk 必须引用同租户 Artifact，定位范围不能逆序。
3. Entity 的 canonical ID 在租户内唯一，alias 不能为空。
4. Working memory 必须有有限 TTL；过期对象在权威读路径立即不可见。到期目录只索引未删除current Working对象，并与current authority双向等价。
5. Episode/Procedure/Reflection 必须有来源 digest 或已登记 provenance reference；不允许隐式晋升为 verified Claim。
6. ExecutionReceipt 的 `finished_at >= started_at`，input/output digest 必须带算法，引用的 provenance 对象必须属于同租户。
7. 更新使用 expected version 做乐观并发控制；删除是 durable tombstone，不在索引中泄露。

## 提交协议

1. 鉴权层生成 tenant context，引擎校验 envelope、引用和 idempotency key。
2. 构建 `ResourceTransaction`，内含对象 mutation、AuditEvent 和 OutboxEvent。
3. append 并 sync WAL；然后 publish StorageEngine、权威状态与派生索引。
4. Storage/Index 在 durable receipt 后失败时设为 not-ready，重启通过 WAL 重建；已确认事务不回滚。
5. 响应包含 resource ID、version、commit sequence 和 trace ID；幂等重放返回原始结果。

## API

- `POST /v1/resources/{resources|entities|artifacts|chunks}`
- `GET /v1/resources/{kind}/{id}`
- `DELETE /v1/resources/{kind}/{id}`
- `POST /v1/memories` / `GET /v1/memories` / `DELETE /v1/memories/{id}`
- `POST /v1/memories/search`
- `POST /v1/memories/maintenance/reap-expired`（要求`memory.manage`和`Idempotency-Key`）
- `POST /v1/provenance/refs`
- `POST /v1/execution-receipts` / `GET /v1/execution-receipts/{id}`
- `GET /v1/events/outbox?consumer=...&after_seq=...`
- `POST /v1/events/outbox/ack`

列表和读取默认只返回未删除、未过期、同租户对象。历史快照通过显式 `snapshot_seq` 读取；超过 durable head 拒绝。

## 测试门禁

- 每类对象的校验、幂等、expected-version、tombstone 和恢复测试。
- Chunk/Receipt/provenance 跨租户引用测试。
- Working memory TTL边界、目录投影、稳定分页、空/多候选单提交、后部坏候选零修改、并发同key、请求漂移冲突、WAL不确定性、checkpoint/backup/restart typed replay与单批审计/Outbox测试。
- CDC cursor 单调性、重放、ack 幂等、多消费者隔离和恢复测试。
- 权威读路径在派生索引过期时仍不泄露 tombstone/TTL 对象。

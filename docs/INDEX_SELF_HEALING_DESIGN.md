# 索引自愈、重建调度与写入反压设计

状态：Approved for implementation

补充决策：[ADR-0209](adr/0209-catalog-bound-index-artifact-recovery.md)规定启动恢复必须区分不可变制品静态校验与
可变增量追平。追平的容量或资源失败只进入精确降级和重建队列，不得移动仍被耐久目录绑定的原始制品。

## 问题与目标

持久全文和向量 generation 使用有界 delta overlay。当前写事务在 WAL 和权威存储提交后，如果某个派生索引因 overlay 上限、维度变化或结构错误无法应用 delta，只能把全库 readiness 置失败。该行为把可重建派生状态误当作事实损坏，且没有自动恢复路径。

本设计把“权威提交成功”和“派生索引同步失败”分离：提交永不因提交后的派生失败伪装为回滚；失败 channel 立即进入精确降级、产生结构化健康状态并排队 shadow rebuild。只有 WAL、权威存储或精确降级本身失败才使数据库 not-ready。

## 不变量

1. 已返回成功的 durable commit 永远不会因索引失败丢失或回退 commit sequence。
2. 任何落后或失败索引都不能继续声称覆盖当前 snapshot；查询必须切到精确 oracle 或显式返回 degradation。
3. 一个 provider 失败不能阻止其他索引应用同一 delta；同步收集每个 generation 的独立结果。
4. rebuild 使用失败后固定的新权威 snapshot，生成新的 immutable generation，执行 reopen/verify/Recall gate 后才 CAS activate。
5. 自动维护使用确定性 idempotency key；进程在 build 与 activate 之间崩溃时可继续而不会重复 generation。
6. 同一 logical index 最多存在一个 pending rebuild；更晚的失败只提高 trigger watermark。
7. background maintenance 不绕过公开状态机、资源上限或 system 管理权限。
8. backpressure 只在精确 fallback 也无法维持预算、rebuild debt 超限或磁盘安全水位不足时拒绝新写，并返回稳定原因与 retry-after。
9. Active/Ready/Retired generation 的健康制品不会因启动 catch-up 失败被隔离；备份看到的目录绑定与文件集合保持一致。

## 模块边界

```text
IndexSyncCoordinator
├── fan-out delta apply
├── per-generation failure classification
├── runtime exact fallback swap
└── RebuildQueue enqueue/coalesce

IndexMaintenanceRunner
├── bounded dequeue
├── durable build with deterministic key
├── durable CAS activation
├── success health transition
└── retry/backoff accounting

Engine/API
├── authoritative transaction
├── low-cardinality health/metrics
└── manual maintenance endpoint

Server supervisor
└── periodic bounded maintenance tick
```

Provider 不依赖 scheduler。它只返回稳定错误码，例如 `INDEX_DELTA_LIMIT`、`INVALID_VECTOR`、`INDEX_CORRUPT`。Coordinator 根据错误类别决定 rebuild、配置迁移或 fail-closed。

## 健康状态

每个 logical index 维护运行时状态：

- `healthy`：active handle 水位等于 durable head；
- `degraded_exact`：active persistent handle 已移出读路径，精确 oracle 服务当前读；
- `rebuild_pending`：队列中包含 trigger sequence/reason/attempt；
- `rebuilding`：一次 maintenance tick 正在构建；
- `blocked`：配置与当前数据不兼容，例如 embedding dimension 改变；必须人工提供新配置。

状态只含 logical index、稳定 reason code、trigger sequence、attempt 和 next retry，不含 tenant、term、向量或 ResourceID。队列本身可由 durable catalog 与水位重新推导：启动打开 active generation 失败且精确 fallback 成功时重新 enqueue，因此不需要第二套日志。

## 提交后同步

`sync_indexes` 对所有 retained handle 执行 delta，不在首个错误停止。成功 handle 推进水位；失败项返回 `(index_id, generation, code)`。Engine 随后：

1. 对持久 claim channel 构建当前 snapshot 的 bounded 精确 hybrid handle；
2. 原子替换对应 text/vector runtime handle；
3. 从 retained map 移除失败 handle，避免每个后续 commit 重复失败；
4. coalesce rebuild queue，并增加 degradation/rebuild 指标；
5. 保持数据库 ready。

若精确 fallback 构建失败，或失败来自权威同步索引，则设置 not-ready 并拒绝后续写。查询 trace 必须显示实际 generation 和 `degradation_reason`，不能只显示 catalog active generation。

## 自动重建协议

maintenance tick 每次最多处理一个 logical index，防止抢占前台：

1. 读取 queue item 和当前 catalog active record；
2. 从 active record 的 canonical provider config 构造 build 请求；
3. idempotency key 为 `auto-index/{id}/{active-generation}/{trigger-seq}/build`；
4. 调用正常 build API 得到新 generation；
5. 用对应 `/activate` key 和 expected active generation 执行 CAS；
6. 验证 runtime handle 达到新 durable head，清除 queue，状态转为 healthy；
7. 失败时记录稳定 code、attempt，并使用有上限指数 backoff。

CAS 冲突表示人工操作已改变 active generation。runner 重新评估：新 handle 健康则清队列，否则以新 generation 重新排队。配置不兼容进入 blocked，不做无限快速重试。

服务 supervisor 默认每秒执行一次 tick；同时提供 system-only maintenance endpoint，便于测试、无异步 runtime 的嵌入模式和受控运维窗口。Database drop 不拥有后台线程，避免生命周期和 fork 安全问题。

## Backpressure

第一层不是拒绝写，而是移除失败派生 handle并使用精确 oracle。满足任一条件才在新事务 WAL append 前返回 `INDEX_BACKPRESSURE`：

- pending/blocked 索引数量超过配置上限；
- 最老 trigger lag 超过最大 commit lag，且数据规模超过精确 fallback 上限；
- 可用磁盘低于固定安全水位；
- maintenance 连续失败次数超过上限且精确路径已超过预算。

初始实现先交付 overlay 超限自愈、队列合并、有限重试和显式手动 tick。磁盘水位和数据规模 admission 只有在跨平台探测与容量测试完成后启用，未实现前不得伪造 backpressure 数值。

## 可观测性与 API

- `GET /v1/indexes/health`：system-only，返回 logical index 状态、runtime/catalog generation、水位、reason、trigger、attempt；
- `POST /v1/indexes/maintenance/run`：system-only，执行一个 bounded tick；
- metrics：sync failures、exact fallbacks、rebuild queued/attempt/success/failure、blocked、oldest lag；
- RetrievalTrace：增加可选 degradation reason；Explain 使用实际 runtime generation/watermark。

## 验收门禁

- overlay 上限在 apply 前事务性拒绝，其他索引仍推进；
- durable write 成功、runtime 立即 exact fallback、当前读无 false negative；
- 多次失败合并为一个 queue item且 trigger 只前进；
- maintenance build/activate 后恢复持久 generation，重启仍健康；
- build 后/activate 前崩溃通过确定性 idempotency key 继续；
- 配置不兼容进入 blocked，不 busy-loop；
- 并发 reader/write/maintenance 只观察完整 handle；
- HTTP E2E 覆盖低 overlay 配置→超限→degraded→manual tick→healthy；
- 重建后继续写到再次超过 overlay、重启、精确降级、最终备份、restore 和只读副本 seed 全链路成功；
- 维护任务在固定数据规模下记录 build time、前台 P99 和峰值内存。

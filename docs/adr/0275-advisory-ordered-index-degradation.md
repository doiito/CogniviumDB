# ADR-0275：可选逻辑顺序索引降级与维护故障隔离

- 状态：Implemented；物理HDD与原生ARM64认证开放
- 日期：2026-09-24
- 关联：ADR-0272、0273、0274

## 1. 问题

ADR-0274 的逻辑身份目录只负责为流式分页提供稳定候选顺序，不是 Resource、Claim、WAL 或 Storage 的权威。
当前实现却把目录增量同步放在通用索引同步的第一步：目录子预算耗尽会提前跳过其他索引同步，并使整个数据库
readiness 下降；启动重建目录时发生可重试内存拒绝还会阻止权威数据库打开。这把可选加速层错误地提升成了
数据库可用性的必要条件。

目录一次增量失败后水位会落后。后续连续提交不能越过缺口，否则新 root 无法证明包含完整身份全集。此状态
必须明确表现为 streaming 不可用，而不是继续输出可能漏行的流式页，也不能把 materialized 查询、写入、
checkpoint、恢复或其他索引一起隔离。

## 2. 决策

逻辑顺序目录被定义为 advisory index：

1. 启动时仍先从已经验证的 authority state 重建。身份无效、锁损坏或算法合同错误继续使打开失败；只有标记为
   retryable 的资源拒绝才安装水位0的空目录并完成数据库打开。
2. 在线提交先独立尝试目录同步，再继续所有正式索引同步。目录返回 retryable 错误时只记录降级，不改变数据库
   readiness，不阻断其他索引；非 retryable 错误仍按内部一致性故障失败关闭。
3. commit 水位缺口统一返回 retryable 的 `ORDERED_IDENTITY_STALE`。目录不跨缺口推进，也不猜测遗漏身份。
   新的显式 streaming 请求稳定拒绝，`auto` 在任何候选读取前回退 materialized。
4. 已签发会话持有故障前的不可变 root 和固定 authority snapshot。后续目录降级、checkpoint、compaction、
   reclaim 或发布错误不得改变该会话的行、顺序、完成边界和累计收据。
5. 重启是目录的确定性恢复边界：预算足够时从 authority state 完整重建到 durable head；预算仍不足时数据库
   保持可用但 streaming 保持降级。V1 不在前台提交路径执行双倍内存的在线全量重建。

## 3. SPI 与错误分类

算法无关的 `OrderedIdentityDirectory` SPI 保持不变。provider 必须保证：

- commit 在私有 root 全部成功后才切换；失败不推进水位；
- 同水位重放出现未知身份、无效强类型身份、算术溢出和锁 poison 是 non-retryable；
- 容量不足和水位落后是 retryable，调用方可以安全选择 materialized；
- `capture(expected)` 只有精确水位相等时成功。

Engine 启动返回目录和 `startup_degraded` 事实。低预算回退使用同一受治理子池创建空 provider，不引入无上限
旁路。在线同步失败计数使用饱和原子累计，不能带 tenant、ID、query 或 token 标签。

## 4. 可观测合同

`MetricsSnapshot` 增加：

- `ordered_identity_available`：目录水位是否精确等于当前 authority commit；
- `ordered_identity_sync_failures_total`：在线 retryable 同步失败次数；
- `ordered_identity_startup_degradations_total`：本进程启动因 retryable 重建失败而降级，取值为0或1。

既有 watermark、entries 和独立 memory used/peak/limit 保留。available 由同一 metrics 快照中的 authority head 与
目录水位计算，不把“目录非空”误当作健康。

## 5. 验证门禁

1. 极小目录预算下首个 Resource commit 仍成功、数据库保持 ready、其他索引追到 authority head；显式
   streaming 返回稳定可重试错误，`auto` 与 materialized 返回精确相同结果。
2. 同一低预算目录在后续 commit 继续保持旧水位，不跨缺口；失败计数单调且无内存泄漏。
3. checkpoint 后以同一低预算重开不阻止数据库；startup degradation 可观测，普通查询精确。提高预算重开后
   目录重建到 head，streaming 恢复且与原子查询逐值相等。
4. 已签发 streaming 会话在后续目录容量失败、成功 checkpoint/reclaim，以及 Storage 发布 Error/panic 边界后
   仍完成固定快照；失败维护不得发布不同页面或新身份。
5. workspace 全目标/全特性测试、strict Clippy、production build、E2E、正式文档和3,000行门禁通过；物理HDD
   与原生ARM64仍需独立证据，本决策不授权新的SIMD、Direct I/O或`io_uring`。

## 6. 非目标

本决策不持久化目录制品，不在运行时扩大配置预算，不让不完整目录参与结果语义，也不宣称关闭物理HDD、
cold-cache、混合维护负载或原生ARM64认证。显式排序、聚合与关系查询继续使用既有有界materialized路径。

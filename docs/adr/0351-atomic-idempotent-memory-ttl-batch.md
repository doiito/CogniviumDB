# ADR 0351：Memory TTL 原子幂等批处理

- 状态：Implemented；软件合同门禁完成，物理HDD/原生ARM64/长期性能门禁开放
- 日期：2026-10-01
- 关联：ADR-0103、ADR-0350

## 背景

现有 Memory TTL reaper 先在读锁下选择候选，再为每条 Memory 分别取得提交锁并写入一个
`DeleteMemory` 事务。这个模型适合普通后台清理，但不能作为 Production Complete 工作负载的提交账本：

- 一个逻辑批次会产生零到 `max_items` 个不可预知提交，无法预先冻结最终 head；
- 选择与提交之间允许版本变化，响应中的 `concurrent_skips` 和最后提交序位依赖竞争顺序；
- 空候选不产生耐久事实，失败重试不能证明该 cadence 已经执行；
- 调用方没有幂等 key，同一请求在 WAL 收据丢失后可能重新选择另一批候选；
- 单条 audit/outbox 不能表达一个已冻结批次的身份、候选摘要和恢复结果。

因此新增独立的原子批处理合同。旧实现不得作为长稳 profile 的完成证据。

## 决策

### 1. 一个请求、一个租户、一个提交

`reap_expired_memories` 必须接收显式 idempotency key。HTTP 和通用 client 将该端点标为必须携带
`idempotency-key`；FFI 复用既有调用 envelope 的 idempotency key。tenant、key 和请求 shape 在取得提交锁前
校验，候选选择、序位分配、WAL prepare/append/publish 和内存 authority 应用都在同一 commit guard 内完成。

每次首次成功调用恰好增加一个 commit，包括零候选批次。一个批次最多包含1,000个候选，只修改请求 tenant，
所有 tombstone 共享批次 commit sequence。批次不会因 deadline 返回部分成功：deadline 在写 WAL 前超时则整个请求失败且
不产生提交；一旦开始耐久提交，结果只能由恢复判定。

### 2. 冻结请求与候选身份

首次调用计算两个 domain-separated BLAKE3 摘要：

- `request_digest` 绑定 tenant、请求中 cutoff 的 `Some/None` 语义、cursor、`max_items` 和 `deadline_ms`；
- `candidate_digest` 绑定实际 cutoff，以及按 `(expires_at, memory_id)` 严格排序的 ID、version 和 expiry。

`cutoff=None` 只在首次调用时解析为当前时间，解析结果写入耐久批次；重试不重新读取墙钟。候选及是否存在下一页均在
提交锁内从 expiry directory 冻结。批次 ID 绑定 tenant、idempotency key、两个摘要、实际 cutoff 和下一页 cursor。

同 tenant、同 key、同 request digest 的重试返回原 commit sequence、批次 ID、候选摘要、计数和 cursor，仅将
`idempotent_replay` 置为 `true`。同 key 不同请求返回 conflict；它既不能静默返回旧结果，也不能选择新候选。

### 3. 最小耐久操作与全有或全无应用

新增 `IntegrationOperation::ExpireMemoryBatch`，耐久 payload 只保存批次 envelope 和每个候选的
`memory_id/expected_version/expected_expires_at`，不复制 Memory 正文。这样 WAL 大小与候选身份大小成正比，不随正文大小增长。

恢复和在线 apply 使用相同验证器，先完成以下全部检查并预留历史版本容量，再执行任何状态修改：

- envelope、摘要、排序、数量、cursor、audit 和 outbox 逐字段一致；
- 每个当前对象属于请求 tenant、是未删除 Working Memory、版本及 expiry 精确匹配且已经到期；
- expiry directory 和唯一 open history version 与当前对象一致；
- 所有版本可递增且提交序位连续。

全部检查通过后，统一关闭旧 history interval、删除 expiry directory 项，并写入共享 commit sequence 的 tombstone。
任一检查失败均不允许留下部分 tombstone。批次响应作为 typed replay receipt 从 WAL 重建，不依赖进程内缓存。

### 4. audit、outbox、指标与查询语义

每批仅产生一个 audit 和一个 outbox：audit 的 object IDs 是规范候选 ID 列表，outbox aggregate ID 是 batch ID；空批次的
object IDs 为空但仍合法。事件只表示该批次已原子提交，`reaped` 精确等于耐久 transitions 数量。

原指标保持兼容，但语义收紧为：runs 统计 API 调用，candidates/reaped 只在首次提交时增加；幂等 replay 不重复增加候选和
清理计数；`last_commit_seq` 可以指向空批次提交。分页 cursor 只在首次选择时冻结，调用方使用新 key 消费下一页。

### 5. Production Complete 接入

`WindowProgram` 在 TTL cadence 到期时为每个业务 tenant 生成一个 `MemoryExpiryBatch` mutation，而不是为每条预期 Memory
生成提交。稳定 key 来自 profile/run/event/tenant/domain；cutoff 使用耐久 worker request 的 `issued_unix_ms`。worker 对首次响应和
同 key 重放执行 typed oracle，验证计划序位、批次 ID、请求/候选摘要、零竞争跳过和精确 replay。

profile 的 `max_items`、Memory 输入速率和 cadence 必须证明每租户 backlog 有界；出现 `next_after` 时计入债务并在超过冻结上限时
失败关闭，不能通过增加随机提交数追赶。

## 验证门禁

- 资源 API shape、HTTP pre-body 授权和幂等 header、Rust client 与 FFI 合同；
- 空批次也提交一次；多候选只提交一次且所有 tombstone 共享序位；
- 同 key 精确重放、同 key 不同请求冲突、不同 tenant 隔离、并发同 key 只提交一次；
- checkpoint、重开、backup/restore 后 typed replay receipt 不变；
- WAL 不确定性恢复后同 key 收敛，不产生第二批候选；
- 候选/摘要/envelope/expiry directory/history 损坏必须在任何状态修改前失败；
- Production Complete 首窗口及整窗重放精确 head、Core profile 无回归；
- workspace test、strict Clippy、production build、正式文档/架构和 x86-64/ARM64 编译门禁。

上述软件实现和自动化证据已经完成，详见
[Memory TTL原子批处理验证](../MEMORY_TTL_ATOMIC_BATCH_VERIFICATION.md)。本ADR的事务合同标记为Implemented；
指定物理HDD、原生ARM64执行和长期性能仍是上层非功能门禁，Production Complete profile也因其他开放业务域继续保持`Partial`。

## 不采用

- 不继续循环调用单条 `DeleteMemory`；
- 不把空候选直接返回当作已执行 cadence；
- 不用当前时间、随机 key 或当前候选重新解释一次已有 key；
- 不在 WAL 中复制完整 Memory 正文；
- 不把多次独立 WAL 提交称为原子批次；
- 不以交叉编译或 tmpfs 冒充原生架构和物理介质证据。

# ADR-0274：逻辑顺序流式查询分页

- 状态：Implemented；物理HDD与原生ARM64认证开放
- 日期：2026-09-24
- 关联：ADR-0046、0176、0179、0272、0273

## 1. 问题

ADR-0272 的分页会话保留已经完成全部查询语义的最终结果，因此顺序、聚合、关系、`SKIP/LIMIT` 与普通
查询严格一致，但会话内存仍与总结果行数相关。存储 Typed continuation 按内部物理键前进；默认查询结果按
业务逻辑 ID 排序，两者没有顺序等价性，不能把物理 continuation 暴露成逻辑结果游标。

以下方案均不采用：

- 每个网络页重新执行全量查询或重新扫描物理候选前缀；
- 在单个物理候选页内局部排序后直接输出；
- 长时间持有 Engine 全局读锁或可变索引读锁；
- 把后续写入产生的新对象混入已经固定的查询快照；
- 为得到 `total_rows` 先完整计数、再从头执行第二遍。

## 2. 决策

分页请求增加显式执行策略：`materialized` 保持既有合同；`streaming` 只接受可证明等价的查询；`auto` 在满足
资格并且逻辑目录健康时选择 streaming，否则在任何源工作发生前选择 materialized。缺省仍为
`materialized`，避免改变现有调用方的响应形状和资源预期。

Streaming V1 的资格是：

- 单一 `Claim` 或 `Resource`，无 relationship；
- 非聚合、无显式 `ORDER BY`，不是仅解释模式；
- 默认逻辑 ID 升序，全部 predicate、双时间、状态、删除与投影仍由 authority 对象复核；
- `SKIP`、`LIMIT`、`max_scan_rows` 和 deadline 在整个会话累计一次，而不是逐 HTTP 页重置。

不满足资格的显式 `streaming` 请求稳定拒绝；`auto` 安全回到 materialized。排序、聚合、关系和 Explain 不
改变既有路径。

## 3. 可扩展逻辑身份目录

新增独立 foundation crate `index-ordered`。它不依赖 Engine、查询语法或具体存储实现，只维护：

```text
(domain, tenant, logical_id) -> presence
watermark -> commit sequence
```

目录是追加式身份全集：删除、撤销和替换不移除 ID；authority 固定快照决定该 ID 当时是否存在和可见。新提交
产生的 ID 即使出现在旧会话的 live 目录中也会被旧 authority 快照拒绝，但会话仍固定一棵不可变根，直接排除
后续提交并使完成边界确定。

实现复用受治理的不可变 AVL map：根 clone 为 O(1)，lower-bound 为 O(log N)，更新只复制 O(log N) 路径；
节点、键和值由共享 retained-memory budget 逐分配计费。一个 commit 的全部新身份先在私有根应用，全部成功后
才原子切换 root 和 watermark；内存不足、序列跳跃或锁失败均保持旧根。目录 API 使用封闭的 domain enum、
强类型 tenant/ID、exclusive lower bound 与固定 page limit，未来可替换为持久 B-tree/LSM provider而不改变
Engine 分页状态机。

启动从已验证的 durable replay state 重建完整身份目录并封印到同一 head。在线提交在 authority/state 成功后推进
目录；水位落后时禁止签发新的 streaming 会话，`auto` 回退。既有会话持有旧根及 authority snapshot，不受目录
水位后续变化影响。

## 4. 会话状态机

Streaming session 持有：编译后的 BoundQuery、逻辑/物理计划摘要、固定 snapshot/valid-time、authority snapshot、
逻辑目录根、绝对 deadline、page size，以及累计 scanned/skipped/emitted 计数。它不持有完整结果集合。

每页从 exclusive logical-ID cursor 开始，以固定量子读取目录 ID，逐个执行 authority point read、物理/逻辑身份
复核、closure、可见性、predicate 和 projection。匹配行先受结果父池准入，达到 `page_rows`、查询 `LIMIT` 或
目录 EOF 即停止。后继 capability 只在完整页及响应内存准入后发布；同 token 重放使用不可变 cursor state，
不得重复读取并产生不同后继。

`SKIP` 只对匹配且可见的行累计；`max_scan_rows` 对实际 authority 候选累计；deadline 从首请求开始绝对计时。
到达 LIMIT 时结果完整，即使目录尚未 EOF。错误不返回部分业务行；ADR-0273 的失败收据记录累计页、扫描和本页
已构造后丢弃行，并保留可得的 authority read 收据。

## 5. Wire、内存与可观测性

`QueryPageReceipt` 增加 execution strategy、source completion 与目录/authority累计量。materialized 继续返回确定
`total_rows`；streaming 在完成前令该字段为 `null`，完成页返回最终总行数。旧调用方未请求 streaming 时仍收到
原数字形状。

BoundQuery、计划摘要、cursor 字符串与会话所有权受 query-result 父池计费；每页 JSON 行和响应按现有两阶段
准入，wire buffer继续使用独立父池。目录根及其路径复制由 ordered-index 子预算计费；authority snapshot 的
Base/Run/memtable pin 继续由 Storage 所有。会话 TTL、数量、token 长度、tenant fence、两代token和wire失败
回滚均复用 ADR-0272 registry。

指标只增加低基数的 materialized/streaming 会话、页、回退、资格拒绝、目录水位和目录内存，不使用 tenant、
query、ID 或 token 标签。

## 6. 验证门禁

1. 目录 tenant/domain 隔离、严格升序、exclusive continuation、commit原子性、水位和旧根固定；
2. 新增/更新/删除、重启、checkpoint/compaction及会话期间后续写入不改变固定快照结果；
3. Claim/Resource、predicate、valid/system time、`SKIP/LIMIT`、page size 1和空页串联严格等于原子查询；
4. 流式会话结果内存与总匹配数无关，只随 page size、BoundQuery和目录根路径变化；所有租约在成功、错误、TTL、
   wire回滚和Drop后归零；
5. scan budget/deadline跨页累计；错误不发布后继且部分收据有界、脱敏、单调；
6. 显式不合格请求拒绝，auto在源I/O前回退；materialized全部既有oracle保持不变；
7. workspace全目标/全特性测试、strict Clippy、production构建、E2E、正式文档、3,000行与双原生架构CI硬门禁。

本 ADR 不宣称显式排序、聚合、关系查询也能常量内存流式输出；这些模式仍使用精确的有界物化路径，直到各自
具备稳定排序键或可合并的增量状态。物理 HDD 与当前提交原生 ARM64 性能证据仍必须独立取得。

## 7. 实现与本机证据

实现按职责拆为独立`index-ordered` SPI/provider、Engine目录同步、共享planning、page registry、materialized
执行和streaming执行模块；所有文件低于3,000行。authority新增最多256项、保持caller order的Claim/Resource
批量点查端口，本地provider同时批量处理历史closure。会话元数据、两代cursor包络、候选ID批次、投影行和响应
分别在读取或分配前从共享父池准入；目录节点使用独立受治理子池。

10,000行、page size 256、每臂30样本的持久ext4 production A/B已完成首页及完整40页遍历，语义逐值相等，
流式结果池峰值约0.85 MiB，物化约27.35 MiB；完整遍历P95为41.23/86.39 ms。原始样本、SHA-256、方法和
限制见[流式查询分页验证记录](../STREAMING_QUERY_PAGE_VERIFICATION.md)。Linux physical read bytes为0，且本轮
只有x86-64，所以该结果不关闭物理HDD、cold-cache或原生ARM64硬门禁，也不授权启用io_uring/Direct I/O或
新增SIMD策略。

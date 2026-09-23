# ADR-0272：有界查询结果分页 Capability

- 状态：Implemented；本地生产门禁通过
- 日期：2026-09-24
- 关联：ADR-0171、0176、0178、0181、0182、0183

## 1. 问题与已否决方案

存储层能够在固定 Typed Snapshot 上用进程内 continuation 跳过已处理的候选前缀，Engine 也会在一次
`/v1/query` 调用内部串联候选页，但 HTTP 调用方仍只能一次接收完整结果。

不能把存储 continuation 直接当业务结果游标。存储候选按内部 authority `ResourceId` 单调，而无显式
`ORDER BY` 的查询最终按 Claim/Resource 的业务逻辑 ID 排序；两种键没有顺序等价关系。候选还未经过全部
MVCC、时态、谓词、关系、聚合、SKIP、LIMIT 与排序语义。设计验证中的 oracle 已证明逐候选页直接输出会改变
全局顺序。因此否决以下做法：

- 序列化进程内存储 token；
- 对每个候选页局部排序后直接返回；
- 每个 HTTP 页重新执行全量查询并用 offset 切片；
- 遇到排序/关系查询时静默换成不同顺序。

## 2. 决策

新增独立 `/v1/query/pages` 协议。首版执行一次完整、原子的既有查询，将已经完成全部语义、全局排序、
SKIP 与 LIMIT 的最终结果及其既有 `QueryResultLease` 放入有界会话；后续 capability 只在该不可变结果上移动
offset。这样所有查询模式——默认顺序、显式排序、聚合、关系和 Explain——都与同一固定快照
`/v1/query` 完全一致。

这是有界 materialized-result pagination，不命名为流式执行。单次查询内部仍使用 ADR-0176 的 Typed
continuation 避免每个候选窗口从头扫描；HTTP 后续页不再访问 storage。真正按业务逻辑键边执行边分页需要
新增持久、可续传的逻辑键访问路径及排序 continuation，继续作为独立优化，不能由本协议虚报完成。

## 3. Wire 协议

请求严格二选一：

- 首请求携带完整 `query` 和可选 `page_rows`；
- 后续请求只携带 `continuation`；可选 `page_rows` 若出现必须与首请求一致。

响应保留查询 `mode`、固定 `snapshot_seq`、`valid_time`、本页 `rows`、可选 continuation、`complete` 和
分页收据。收据记录 page ordinal、`row_offset`、`next_row_offset`、总结果行数、源逻辑/物理计划摘要、源
scan 行数、Typed Scan trace（若源执行使用它）及本页结果内存准入。只有 `complete=true` 表示结束。

Cypher `SKIP`、`LIMIT`、排序和聚合在初始原子执行中只应用一次；`page_rows` 只是响应切片上限。协议不要求
客户端重传 query，避免参数或策略漂移。

## 4. Capability 与可重放状态

continuation 是数据库进程签发的 122-bit 随机 UUIDv4 capability，最大输入长度固定为64 bytes；不编码内部
结构，不写日志、Debug或指标。每次请求仍须通过 `query.execute` 授权，registry 再核对 tenant；跨 tenant、
未知、畸形、超长、过期、已回收及进程重启后的 token 统一返回 `QUERY_PAGE_EXPIRED`，不泄露存在性。

每个 token state 不可变并持有同一个 `Arc<MaterializedResult>`、offset、固定 page size 和 ordinal。同 token
重放返回相同行和同一个后继 token。首次使用后继时才回收前驱；每个会话最多保留当前与后继两个 token state。
同 token 并发由局部互斥串行化，不能分叉不同后继。

会话持有源结果的既有父池租约，因此 checkpoint、freeze、compaction 和后续写入都不能改变结果；进程重启后
明确失效，不伪装成持久游标。

## 5. 内存、失败原子性与容量

初始查询继续受既有 `max_rows`、scan/join/path/sort/deadline 和 `query_result_memory` 硬预算约束。会话保留源
结果租约，每个响应页在 clone 之前按 Value slots 与递归 JSON heap 上界从同一父池额外准入，clone 后缩减为
实际 retained，再按完整响应编码上界对账。HTTP JSON 继续走两遍精确长度与独立 wire-memory 租约。

任何初始查询、页 clone 或结果对账失败都不发布新 capability；原 token 仍可重试。后继 token 只在本页响应
对象完成结果内存准入后发布；若后续 wire 编码失败，HTTP 边界会在错误返回前原子回滚本次暂态创建的
capability/session，调用方不可观察到该 token。源结果、页结果、wire buffer、session 与 token drop 后租约必须归零。

`QueryPageConfig` 验证：

- `maximum_sessions`：1..=65,536；
- `maximum_page_rows`：1..=4,096；
- `session_ttl_millis`：1,000..=300,000；
- `maximum_token_bytes`：36..=64。

首请求先占用 session slot，再执行查询；容量耗尽在建立查询快照与执行 I/O 前返回可重试
`QUERY_PAGE_CAPACITY`。TTL 是绝对期限，不因访问续租。registry 在首请求、续页与 metrics snapshot 前惰性清除
过期会话。指标只暴露 active session/token、签发、重放、过期与容量拒绝等低基数计数。

## 6. 模块边界

- `engine/query/page/registry.rs`：容量、TTL、tenant fence、随机 token、可重放后继与回收；
- `engine/query/page/execute.rs`：原子查询接入、不可变结果切片与响应内存准入；
- `engine/query/result_memory.rs`：可复用的递归 JSON page clone 准入；
- `model.rs`：稳定 wire 请求、响应与收据；
- `api.rs`：授权、路由、精确 JSON wire-memory 编码；
- SDK endpoint/operation helper：只理解公开协议，不解释 capability。

任何文件继续不超过3,000行。协议层不依赖 Columnar 私有类型。

## 7. 验证门禁

1. 默认顺序、显式正/倒序、过滤、关系、聚合、Explain、SKIP/LIMIT 的全部分页串联严格等于一次原子查询；
2. page size 1/边界、零结果、单页、多页，同 token 顺序/并发重放均无重复、遗漏或分叉；
3. 后续写入及 checkpoint/compaction 后仍返回原 snapshot；跨 tenant、畸形、超长、过期、已回收和重启
   token 在 storage I/O 前失败关闭；
4. session容量、TTL、源查询预算、源结果内存、page clone内存和wire memory精确边界，失败不发布后继；
5. loopback HTTP E2E和Rust/Go/Java endpoint contract；全workspace all-targets/all-features、strict Clippy、
   production build、正式文档、3,000行、Rust 1.98.1与x86-64/ARM64硬门禁。

本实现解决精确、有界、可重试的wire分页，不宣称大结果常量内存流式执行、跨进程持久游标、物理HDD性能
认证或原生ARM64执行证据；这些边界继续在追踪表中开放。

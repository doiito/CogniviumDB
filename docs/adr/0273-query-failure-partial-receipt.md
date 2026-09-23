# ADR-0273：查询失败部分工作收据

- 状态：Implemented
- 日期：2026-09-24
- 关联：ADR-0176、0182、0272

## 1. 问题

查询成功时已有逻辑/物理计划、Typed Snapshot Scan 和底层读取收据；查询在候选列读取、authority
解析、业务行解码、预算或 deadline 中途失败时，只返回稳定错误，已经发生的页、行、字节和物理读取工作被
丢弃。运维侧因此无法区分“执行前拒绝”“读取零字节失败”和“读取大量数据后失败”，也无法判断重试成本。

失败收据不能通过重新扫描补算。补算会改变固定快照之外的物理状态、增加 HDD I/O，并可能再次失败；把未知
backend 工作写成零同样会制造错误证据。也不能返回部分业务行或 continuation：查询的排序、聚合、SKIP、LIMIT
和关系语义只有完整执行后才成立。

## 2. 决策与语义

新增版本化 `QueryFailureReceipt`。只有完成编译、规划并进入执行的失败才携带该收据；请求校验、语法、授权和
规划失败不伪造执行工作。收据固定包含：

- schema version、失败 stage、`work_complete=false`；
- 固定 snapshot、valid time、逻辑和物理计划摘要；
- 已完成候选页数、当前失败页序号、已扫描行和已构造后丢弃的结果行；
- 截止失败点的 `StorageTypedScanTrace`（适用时）和 elapsed micros。

所有计数均为单调、饱和计数。`ReadSourceTrace.backend=None` 继续表示证据未知，不得转换为测量零。失败响应不含
查询文本、参数、tenant、资源/业务 ID、capability 或 token。失败时所有暂态候选、结果及 continuation 租约按
RAII 回收；不返回业务行，不发布分页 capability。

既有 `Database::query` 保持源码兼容并丢弃诊断包装，只返回原始 `Error`。新增
`Database::query_with_receipt` 返回 `QueryFailure { error, receipt }`。HTTP `/v1/query` 和分页首请求使用诊断
入口；原 HTTP status、错误 code、retryable 规则和 message 不变，仅在既有字符串 details map 中加入规范化紧凑
JSON `query_receipt_v1`。编码后的详情硬限制为 32 KiB，超限时失败关闭且不泄漏未约束内容。

## 3. 分层设计

### 3.1 读取观察

`cognivium-common` 提供 `ReadOperationObserver::record_receipt` 和 `child_scope`。child 持有独立本地 observer，
Drop 时恰好一次把本地收据合并至父 observer，因此成功和任意 `?`/错误展开都能上送部分工作。父 observer
只用于跨层聚合；原局部 observer 仍生成该层成功收据，禁止再手工重复合并。

Columnar Typed statistics/value/range 读取增加 observed 内部变体。公开兼容入口传入空父级；Local Typed Scan
从 request observer 派生 child。底层 positioned read 已记录短读、interrupt 和失败前完成字节，因此不重构或
估算物理 I/O。

### 3.2 Storage 与 Engine

Storage 增加 `scan_page_diagnostic`，错误包含稳定错误、失败 phase 和截止该点的
`TypedSnapshotScanReceipt`；既有 `scan_page` 委托它并剥离诊断。候选、authority、continuation 各 phase 在调用前
设置，失败页不计入 completed pages，但其部分计数/I/O 被保留。

Engine Typed 执行聚合所有成功页和失败页收据，记录当前页序号、已扫描行及 collector 中即将丢弃的行数。只有
首个 Typed 页在任何来源工作、扫描行和结果构造之前发生 metadata admission 失败时才允许走既有 resident
fallback；一旦发生可观测工作就返回失败，避免静默二次扫描和证据丢失。route 用内部失败类型向查询边界传递
诊断，不扩展全局 `Error` 枚举。

### 3.3 Wire 与分页

API 在认证完成以后才解析和执行查询；认证失败永不包含查询收据。分页 registry 仍先做容量准入。首请求源查询
失败时不创建 session/token，并使用同一失败收据；续页不执行源查询，因而 registry/page-clone/wire 错误不伪造
源执行收据。

## 4. 安全与资源边界

- receipt schema 为封闭字段集合，不接受运行时自由键；stage/phase 为枚举；
- JSON 使用确定性结构序列化并检查 32 KiB 上限；序列化失败退化为原始错误，不替换业务错误；
- observer 为每请求实例，clone 只在同一请求共享；并发请求不得串账；
- 所有整数转换检查或饱和，诊断路径本身不得 panic；
- 不记录 query/parameter/tenant/ID/token，日志也不得打印 capability；
- 收据是观测信息，不是可重放证明，不改变错误是否可重试。

## 5. 验证门禁

1. observer child 在成功、错误和 Drop 路径恰好一次合并，unknown backend 具传染性，并发隔离；
2. 注入短进度后 I/O 失败，Columnar、Storage、Engine 收据均保留非零完成字节和 backend 证据；
3. 第二页及以后失败同时保留已完成页与失败页工作，丢弃结果行计数正确，所有内存租约归零；
4. deadline、budget、corruption、backpressure 保持原 HTTP status/code，details 有界且无敏感输入；
5. 校验/编译失败无虚假执行收据；分页首请求失败不发布 token；成功查询 trace 保持 oracle 等价；
6. workspace all-target/all-feature tests、strict Clippy、生产构建、正式文档、文件 3,000 行、x86-64 与
   ARM64 编译硬门禁全部通过。

本 ADR 不宣称返回可消费的部分结果、失败后 continuation、跨进程诊断恢复或尚未取得的原生 ARM64/HDD 实测证据。

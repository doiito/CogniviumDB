# Retention HTTP构建

开发分支已提供显式HTTP register→build→Ready，使用原生固定源协调器，
并通过[专项验收](RETENTION_HTTP_BUILD_VERIFICATION.md)。不是自动激活，也
不是全产品生产就绪；Rust SDK/MCP三项管理写已专项交付，见
[客户端指南](RETENTION_MANAGEMENT_CLIENT.md)；Python sync/async与TypeScript也已
专项交付，见[验证](RETENTION_LANGUAGE_MANAGEMENT_VERIFICATION.md)。Go/Java管理
helper及其他生命周期仍待交付。

## 调用

先按[登记说明](RETENTION_REGISTRATION_FAILURE.md)取得Building generation；
数据库需要已有非零业务head。登记和构建使用两个不同幂等key，是两次操作。
构建不接受provider、源head、tenant、路径或验证proof，只接受有限资源上限。

```http
POST /v1/retention/generations/1/build
Authorization: Bearer <管理凭据>
Idempotency-Key: document-retention-build
Content-Type: application/json

{"deadline_ms":30000}
```

要求`retention.manage`及真正`system`数据库scope，先鉴权再解析输入；该能力
不自动授予`retention.read`。不接受query参数；单个规范key为1..512字节，
body受66048B及服务端较小限制共同约束。字段严格拒绝未知/重复/负数/小数/
u64溢出；资源缺省和服务器上限见[原生说明](RETENTION_BUILD_READY.md)，
完整合同见[OpenAPI](openapi.yaml)。默认`{}`的期限为1小时，不是30秒。

成功返回200、JSON、精确Content-Length、no-store。例子中的commit/trace由
实际服务生成，不应硬编码：

```json
{"generation":1,"state":"ready","commit_seq":3,"trace_id":"<原提交trace>","idempotent_replay":false}
```

这是原构建操作的不可变收据，不是当前状态。使用[目录读取](RETENTION_PUBLIC_READ.md)
另查状态；Ready的base/delta仍为登记时target，不因构建中业务推进而偷换最新head。

## 期限、并发和重试

一个绝对期限包含读体、解析、blocking队列、构建及成功编码。耗时构建不占
异步执行器；共享control父池先付解析与8192B任务/诊断费用，排队/运行任务
直到结束都持费。客户端断连不能提前释放费用来无限排队。原每DB昂贵permit
与Active重开共享，不扩大重构建并发；内存或permit竞争返回503，不自动重试。
API框架/系统调用不承诺硬实时，也不因HTTP超时中止已进入WAL的finish/fence。

超时、断连或任何不确定结果，都保存同一key、generation、所有请求字段及
同管理身份，显式重试取回原Ready收据。即使当前代际已Failed或进程已重启，
精确重放仍保留原generation/Ready/commit/trace，仅idempotent_replay变true。
已提交key的语义或身份漂移409；未提交的拒绝不占key。不要用新key来猜测
是否已经完成，也不要把错误当作自动回滚、自动Failed或制品不存在。

## 错误进展

未派发的格式/鉴权错误沿用公共错误格式。进入原生协调器的失败响应仍用
code/retryable/message/trace_id/details，message脱敏；`details`仍为string-map。
将`details.retention_build_progress_v1`按精确整数JSON解码为：

```json
{"version":1,"recovered_publication_bytes":0,"io":null,"remaining_candidates":null,"remaining_logical_io_bytes":null}
```

io非null时含实际admitted/completed/read/write/unclassified字节、data/metadata/
bootstrap/failed/cancelled操作计数。recovered_publication_bytes是独立隔离动作，
不属于逻辑Ready收据。所有计数为u64，JavaScript调用者不能用浮点Number
解析大整数。Rust纯DTO可使用`RetentionBuildProgressResponse`，拒绝未知版本。

null/缺失表示未开始或观测不可用，不是新零账本或零物理工作证明。异常unwind
可能返回非retryable RETENTION_BUILD_WORKER_FAILED，需恢复/同key确认结果；
极端worker-join或诊断合同失败可能没有进展。任何错误都不自动删除制品。

错误总body不超过4096B，使用原预付owner，不因池已满再申请预算；费用保持到
最后Bytes销毁。期限后仅允许此有限纯CPU诊断，不延长业务/I/O期限。成功若已
Ready但编码过期/内存不足，也返回实际进展而不撤销提交，仍用原key解决不确定性。

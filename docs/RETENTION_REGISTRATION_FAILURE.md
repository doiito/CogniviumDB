# Retention登记与显式失败

当前公开嵌入式Rust与HTTP的register/fail操作。它们是完整生命周期的基础，
不隐式build/Ready、激活、回滚、追平、回收或scrub；[独立HTTP build](RETENTION_HTTP_BUILD.md)
已专项交付，其余操作仍在开发。
实现和验证边界见[专项记录](RETENTION_REGISTRATION_FAILURE_VERIFICATION.md)。

## 权限与请求

两项POST必须同时具备`retention.manage`与真实`system`数据库scope。
推荐给管理程序单独配置最小权限身份，例如通过受保护配置注入：

```text
<secret>=system|subject=retention-manager|allow=retention.manage|resources=retention|policy_generation=1
```

该配置不授予`retention.read`。旧简写凭据、reader、writer、index_admin、
operator和replica不会自动获得管理能力；显式owner仍必须在system scope。
鉴权先于path/header/body解析，body不能覆盖tenant、主体或策略身份。
五种网络SDK与MCP的新管理写helper尚未交付，MCP管理写默认不开放。

登记：`POST /v1/retention/generations`，设置唯一`Idempotency-Key`及
`Content-Type: application/json`：

```json
{"provider":"retention.paged","options":{"version":1},"deadline_ms":1000}
```

服务端分配generation并冻结当前非零durable head。登记只产生Building和
审计/Outbox，不扫描四张业务表、不构建制品、不激活runtime。空数据库尚无
权威head时返回`409 RETENTION_SOURCE_NOT_READY`，先提交合法业务数据。
generation/head、路径、摘要和proof均不能由客户端指定。

失败：`POST /v1/retention/generations/{generation}/fail`，同样要求唯一key：

```json
{"failure_code":"BUILD_FAILED","deadline_ms":1000}
```

只允许Building或Ready转Failed；缺失404，其他状态409。该操作不删除制品，
不是物理擦除或释放磁盘空间的证明。failure_code仅接受最多64字节的
`[A-Z][A-Z0-9_]*`符号，不接受路径、异常堆栈或任意失败文本。

## 边界及幂等

- provider为1..128字节ASCII ID；options必须是对象，JSON最多64KiB。
  注册工厂负责严格typed校验、默认展开和规范编码；字段重排和同义默认
  展开使用同一请求摘要，Engine不按算法分支解释options。
- 顶层未知/重复字段拒绝；provider内嵌字段由其严格解析器验证。HTTP body
  上限66048B，并取原server body limit的更小值；不接受query参数。
- key为1..512字节规范值，不接受首尾空白、控制字符或内部保留命名空间。
  deadline_ms默认1000，范围1..30000；接收body和解析时间计入原期限，
  嵌入式caller Deadline也只能被收紧，不能重新计时。
- 响应含generation、state、commit_seq、trace_id、idempotent_replay；使用
  no-store、精确Content-Length和原协议头。整数是u64，客户端不得舍入。
- state是**原操作结果**。登记后该代即使已Failed/Reclaimed，重放登记key
  仍返回原Building、原commit/trace，不会伪造当前状态或创建新代。
- 同key改变操作、选项、generation/code、deadline、subject、policy或context
  返回409；拒绝未持久化时不占用key。不能通过换key盲目重试不确定提交。
- commit gate忙立即503 `RETENTION_WRITE_BUSY`，不排队或自旋。原父预算、
  输出owner和[四项目录配额](RETENTION_CATALOG_LIMITS.md)在WAL前准入。
  同一有界control池同时治理读取、body/RawValue解析及写响应，不新增孤立池。

非法输入400、权限401/403、缺失404、期限408、冲突409；锁忙/内存/目录配额
不足503，按统一错误envelope处理。只读实例拒写为409 READ_ONLY_REPLICA。
响应超时或连接断开不代表未提交：用同key和同语义请求恢复原收据。WAL不确定
故障会fence数据库，按恢复流程reopen后再重放，不继续在旧句柄上写入。

## 嵌入式Rust与运维边界

`Database::register_retention_generation`与`fail_retention_generation`接收可信
`RetentionManageScope`及caller Deadline。Scope不是认证凭据；宿主负责其信任
边界，HTTP仅在实际principal鉴权后创建。返回`RetentionWriteReceipt`拥有原父
费用，`view()`借用响应；receipt或wire最后owner销毁后才退款。

操作复用既有Integration/WAL/Storage、审计和幂等账本，不新增持久格式版本或
第二份任务真相。Storage prepare后、WAL开始前再检查期限；WAL开始后完成
提交或fence，不因期限结束丢弃已耐久apply。登记与build是两个阶段，
不是一个原子事务；应保留收据并通过[目录读取](RETENTION_PUBLIC_READ.md)观察。
原生Ready发布/恢复故障矩阵见[专项记录](RETENTION_BUILD_READY_VERIFICATION.md)；
全部生命周期客户端及组合L3/N仍是开放门禁。

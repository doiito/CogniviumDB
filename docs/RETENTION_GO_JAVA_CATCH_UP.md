# Go与Java追平会话

两客户端共享[HTTP七入口](RETENTION_HTTP_CATCH_UP.md)，要求system scope及
`retention.manage`。普通目录/health观察另需`retention.read`，管理权限不隐含
读取权限。会话由服务端持有真实候选，客户端退出不销毁它；服务端Router/
进程重建、消费、取消或原有限期限到期后不可复用，不是持久恢复游标。

| 动作 | Go Client | Java CogniviumClient |
| --- | --- | --- |
| 准备 | CatchUpRetentionGeneration | catchUpRetentionGeneration |
| 观察 | RetentionCatchUpStatus | retentionCatchUpStatus |
| 增量推进 | AdvanceRetentionCatchUpSession | advanceRetentionCatchUpSession |
| 消费激活 | ActivateRetentionCatchUpSession | activateRetentionCatchUpSession |
| 消费回滚 | RollbackRetentionCatchUpSession | rollbackRetentionCatchUpSession |
| Active刷新 | RefreshRetentionCatchUpSession | refreshRetentionCatchUpSession |
| 取消释放 | CancelRetentionCatchUpSession | cancelRetentionCatchUpSession |

Go每项提供`WithOptions`；Java非切换有request与request/options重载，两个
切换只接受request/key或request/options，key必需。不自动重试、续租、补额、
prepare、cancel或读取CAS；网络超时收紧不改写原服务端工作deadline。

## Go

```go
original := cogniviumdb.NewRetentionCatchUpRequest(generation)
wire, err := json.Marshal(original) // 检查err，发送前保存完整原参数/身份/操作/key/CAS。
prepared, err := client.CatchUpRetentionGeneration(ctx, &original)
// 检查err，再读取session；不要并发修改请求。
session := cogniviumdb.RetentionCatchUpSessionRequest{Session: prepared.Session}
advanced, err := client.AdvanceRetentionCatchUpSession(ctx, &session)
// 决定显式CAS；nil仅适用于首次激活，回滚必须非零。
switchRequest := cogniviumdb.NewRetentionCatchUpSessionSwitchRequest(session.Session, expectedActive)
receipt, err := client.ActivateRetentionCatchUpSession(ctx, originalKey, &switchRequest)
```

u64保持`uint64`。prepare构造器填齐六个有限limits；显式零值请求无效。
session switch构造器复制CAS，`ExpectedActive()`返回副本，零值不能隐式代表
null。请求在网络前复制标量；调用方不得与快照读取并发写。prepare的完整
`json.Marshal`/`json.Unmarshal`拒绝未知/缺失/重复/转义重复/非整数/溢出，
失败不覆盖原接收值；标准库可能先拒绝无效JSON语法。普通`%v/%+v/%#v`
隐藏会话，显式JSON为传输携带session，仍需私密保存，不写日志。

## Java

```java
RetentionCatchUpRequest original = RetentionCatchUpRequest.forGeneration("42");
String wire = original.toJson(); // 发送前保存完整原命令和操作身份。
RetentionCatchUpSessionResponse prepared = client.catchUpRetentionGeneration(original);
RetentionCatchUpSessionRequest session = new RetentionCatchUpSessionRequest(prepared.session());
RetentionCatchUpSessionResponse advanced = client.advanceRetentionCatchUpSession(session);
RetentionWriteResponse receipt = client.activateRetentionCatchUpSession(
    new RetentionCatchUpSessionSwitchRequest(session.session(), expectedActive), originalKey);
```

generation/CAS/观察计数使用精确`BigInteger`，不要经signed long/double转换。
请求/limits/响应均final且不可变，`withLimits`返回新值。完整prepare可用
`toJson`/`fromJson`保存恢复；session的`toString`脱敏。沿用原Java8 API/
传输SPI/绝对deadline/关闭取消，不将class major52当原生Java8执行认证。

## 观察与不确定结果

观察只接受Ready/Active/Retired完整artifact与有界suffix计数，核对水位、
checked加法和零device write；prepare额外验证目标及四原资源帽，status/
advance核对session不漂移。无初始上下文的stateless请求不能复核原目标/帽。
最终tail帽不是累计examined_commits上限；refresh必须Active，cancel必须
released:true。成功和错误transport先受min(client,4096)帽，写收据2048。
取消成功表示释放实际所有权，不能撤销已派发/提交的切换；超时也不证明
服务器未提交。保留原API status/code/trace/details/raw body，普通诊断不含
原会话/错误body。

会话消费不确定或服务端重启返回404时，显式用普通activate/rollback入口，
原generation、完整初始limits、CAS、key及身份/scope确认；可能完成尚未提交
的原操作，不是只读查询。重建lease或改预算不能代替原命令确认。
专项范围、失败及原全部开放生产门禁见[验证记录](RETENTION_GO_JAVA_CATCH_UP_VERIFICATION.md)。

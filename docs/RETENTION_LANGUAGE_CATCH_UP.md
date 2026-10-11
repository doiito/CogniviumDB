# Python与TypeScript追平会话

两语言共享[HTTP七入口](RETENTION_HTTP_CATCH_UP.md)，要求system scope和
`retention.manage`；Python同步/异步及Node实际进程专项已通过，Go/Java
helper也已[接线验证](RETENTION_GO_JAVA_CATCH_UP.md)，全产品生产认证未完成。

## Python同步与异步

`Client`和`AsyncClient`均提供`catch_up_retention_generation`、
`retention_catch_up_status`、`advance_retention_catch_up_session`、
`activate_retention_catch_up_session`、`rollback_retention_catch_up_session`、
`refresh_retention_catch_up_session`、`cancel_retention_catch_up_session`。
参数为frozen typed模型，观察u64为精确int，session在模型repr中隐藏。
只有激活/回滚必填`idempotency_key`；全部支持仅收紧网络的`timeout`。

假设generation 1已Ready且当前没有Active：

```python
from cogniviumdb import (
    Client, RetentionCatchUpRequest, RetentionCatchUpSessionRequest,
    RetentionCatchUpSessionSwitchRequest,
)

with Client(config) as client:
    original = RetentionCatchUpRequest(1)
    prepared = client.catch_up_retention_generation(original)
    locator = RetentionCatchUpSessionRequest(prepared.session)
    advanced = client.advance_retention_catch_up_session(locator)
    # 派发前保存original、CAS、稳定key和scope语义，不把session当持久证明。
    receipt = client.activate_retention_catch_up_session(
        RetentionCatchUpSessionSwitchRequest(advanced.session, None),
        idempotency_key="caller-stable-key",
    )
```

异步程序使用`async with AsyncClient(config)`并逐调用`await`，不在事件循环
中调用同步Client。`expected_active=None`明确要求没有Active，不是省略CAS；
rollback必须传准确非零代号。续请求不接受generation/limits或补充能力。

## TypeScript

对应方法为`catchUpRetentionGeneration`、`retentionCatchUpStatus`、
`advanceRetentionCatchUpSession`、`activateRetentionCatchUpSession`、
`rollbackRetentionCatchUpSession`、`refreshRetentionCatchUpSession`、
`cancelRetentionCatchUpSession`。请求为readonly闭合数据，getter、非普通
prototype和symbol拒绝；在首个await前快照完整body/options/原资源帽。
返回观察与封套冻结，u64直接解析为bigint，不经过JSON.parse的Number。

```typescript
const original = { generation: 1n, limits: { maximumTailCommits: 16 } };
const prepared = await client.catchUpRetentionGeneration(original);
const locator = { session: prepared.session };
const advanced = await client.advanceRetentionCatchUpSession(locator);
const receipt = await client.activateRetentionCatchUpSession(
  { session: advanced.session, expectedActive: null },
  { idempotencyKey: "caller-stable-key" },
);
```

四项大资源上限必须bigint；deadlineMs和maximumTailCommits为有界number。
generation/CAS允许精确bigint、规范十进制字符串或safe integer，拒绝unsafe
Number。不要直接JSON.stringify含bigint的模型；不要记录返回session。

## 期限、观察和不确定结果

默认30秒服务端绝对会话期限贯穿初始准备、客户端空闲和后续所有工作。
helper不续租、不补额、不自动retry/prepare/CAS刷新或关闭时取消；HTTP网络
timeout不是服务器事务回滚。客户端进程可在同一个服务端会话期限内交接
locator；它不能跨服务端Router/进程重启，也不是持久租约或恢复能力。

prepare复核目标及原四资源帽；status/advance仅验证固有观察关系与同session，
无原上下文不能证明初始目标/资源帽。FullArtifact不等于此刻全库/磁盘健康。
累计examined_commits不受只约束最终suffix的maximum_tail_commits限制。
成功及错误transport最多min(client cap,4096)，耐久收据仍2048；更小配置
仍生效，非法成功/算术/未知/缺失/重复/有损数字一律失败关闭。

refresh只消费Active候选，不写WAL/audit/Catalog、不清fence；cancel成功只
确认本会话真实所有权释放，不能撤销已派发耐久提交或其他读者lease。
未知/消费/到期/错误身份/服务端重启session统一404，不自动重新准备。

耐久结果不确定时显式调用普通`activate_retention_generation`/
`rollback_retention_generation`或`activateRetentionGeneration`/
`rollbackRetentionGeneration`，携原generation、CAS、完整初始limits、key及
同scope确认原commit/trace。该调用可能完成未提交操作，不是只读查询。
保存的limits不是旧已花费预算快照，不能恢复旧候选。不要换key或反向补偿。
实际范围和原失败记录见[专项验证](RETENTION_LANGUAGE_CATCH_UP_VERIFICATION.md)。

# Rust SDK与MCP追平会话

七个入口共享[HTTP会话合同](RETENTION_HTTP_CATCH_UP.md)，要求真正system scope
及`retention.manage`。Rust SDK/MCP已专项交付，Python/TypeScript也已
[接线](RETENTION_LANGUAGE_CATCH_UP.md)，Go/Java也已[专项交付](RETENTION_GO_JAVA_CATCH_UP.md)；不是
全部管理面或全产品生产认证完成。

## Rust

`cognivium-client`公开以下异步helper及各自`*_with_options`：

| 动作 | Client方法 |
| --- | --- |
| 准备 | `catch_up_retention_generation` |
| 观察 | `retention_catch_up_status` |
| 推进 | `advance_retention_catch_up_session` |
| 激活 | `activate_retention_catch_up_session` |
| 回滚 | `rollback_retention_catch_up_session` |
| Active刷新 | `refresh_retention_catch_up_session` |
| 取消 | `cancel_retention_catch_up_session` |

下例假设`client`已配置，generation 1已经Ready，当前没有Active；在返回
`Result<_, cognivium_client::ClientError>`的异步函数中执行：

```rust
use cognivium_client::{
    RetentionCatchUpRequest, RetentionCatchUpSessionRequest,
    RetentionCatchUpSessionSwitchRequest,
};

let original = RetentionCatchUpRequest { generation: 1, limits: Default::default() };
let prepared = client.catch_up_retention_generation(&original).await?;
let locator = RetentionCatchUpSessionRequest { session: prepared.session };
let advanced = client.advance_retention_catch_up_session(&locator).await?;
let switch = RetentionCatchUpSessionSwitchRequest {
    session: advanced.session,
    expected_active: None, // 显式CAS：要求没有Active，不是忽略检查
};
// 派发前保存original、CAS、稳定key及同一scope语义，用于不确定结果确认。
let receipt = client.activate_retention_catch_up_session("caller-stable-key", &switch).await?;
```

资源量精确u64，DTO拒绝未知/重复字段、有损数字及非规范session。
prepare复核目标和原资源帽；status/advance验证返回session相同及观察固有
关系，但无原请求上下文，不能证明原generation/资源帽未漂移。真正候选、
lease、累计额度与绝对期限仅由服务端持有；SDK响应不是原生线性句柄。

没有隐式重试、自动续租、补额、Drop取消或自动读取CAS。默认会话30秒，
客户端网络timeout与原body deadline不同；后续请求不得重传generation/
limits。成功wire最多4096字节，耐久收据沿用更小2048帽；client更小配置
仍生效。`maximum_tail_commits`是最终suffix帽，不是累计examined_commits帽。

## MCP

七工具均默认关闭；部署者用`--tools`显式启用精确名称：
`cognivium_retention_catch_up`以及其`_status/_advance/_activate/_rollback/
_refresh/_cancel`。从`tools/list`获取闭合schema，不猜测参数。外层必填
`request`，只有两个耐久switch另外必填`idempotency_key`。

prepare arguments：

```json
{"request":{"generation":"1","limits":{"maximum_tail_commits":16}}}
```

status/advance/refresh/cancel使用
`{"request":{"session":"准备响应中的实际32位小写hex"}}`；占位符不是有效
token。首次activate：

```json
{"request":{"session":"实际token","expected_active":null},"idempotency_key":"caller-stable-key"}
```

rollback的`expected_active`必须是当前Active非零代号的规范十进制字符串。
generation、CAS、四项资源上限和全部观察/收据u64使用字符串；deadline_ms
及maximum_tail_commits为有界integer。不要先经宿主浮点数转换。
仅status标readonly/idempotent；runtime动作保守标非幂等，两个switch标
destructive，原普通key确认才是幂等恢复。默认五个普通工具保持不变。

## 失败、退出与确认

session只放请求body，不写URL、日志或跨进程持久证明；它不是凭据。
单个MCP进程正常退出不销毁远端会话；原daemon/Router期限仍继续运行。
未知/被消费/到期/错误身份/重启session统一404，不自动重新prepare。
refresh消费Active候选但不写WAL/audit/Catalog或清fence；cancel成功才表示
该会话所有权已释放，不能撤销已派发的耐久消费或其他读者的lease。

耐久switch结果不确定时，显式调用普通activate/rollback helper，携原
generation、完整初始limits、CAS、key和同scope确认原收据。它可能完成
尚未提交的操作，不是只读查询；不要换key、反向补偿或重用已消费session。
[专项验证](RETENTION_CATCH_UP_CLIENT_VERIFICATION.md)记录实际普通进程链。

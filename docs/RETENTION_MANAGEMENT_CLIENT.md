# Retention客户端与MCP管理写

开发分支提供显式register/build/fail，复用原HTTP与原生协调器。
[专项验证](RETENTION_MANAGEMENT_CLIENT_VERIFICATION.md)已覆盖真实客户端、MCP
进程、daemon与重启。Python sync/async与TypeScript也已实现三项typed helper，
并通过[实际三客户端专项](RETENTION_LANGUAGE_MANAGEMENT_VERIFICATION.md)。
Go/Java三项helper也通过[专项L1/L2及实际进程](RETENTION_NATIVE_MANAGEMENT_VERIFICATION.md)；
不代表全部生命周期或全产品生产认证完成。

## Rust：三个操作，三个稳定键

使用`cognivium-client`的`Client`；credential需要真正system数据库scope和
`retention.manage`，不自动获得`retention.read`。数据库必须已有非零业务head。
下面为已有`client`的异步调用片段，错误应交给调用方处理：

```rust
use cognivium_client::{RetentionRegisterRequest, RetentionBuildRequest, RetentionFailRequest};

let register: RetentionRegisterRequest = serde_json::from_str(
    r#"{"provider":"retention.paged","options":{"version":1}}"#,
)?;
let building = client.register_retention_generation("document-register", &register).await?;
let build = RetentionBuildRequest::default();
let ready = client.build_retention_generation(building.generation, "document-build", &build).await?;

// 只有业务明确要求终止该代时才调用，不是build错误的自动处理。
let fail: RetentionFailRequest = serde_json::from_str(r#"{"failure_code":"BUILD_FAILED"}"#)?;
let failed = client.fail_retention_generation(building.generation, "document-fail", &fail).await?;
```

返回`RetentionWriteResponse`；generation/commit_seq为精确u64，state是该操作
原始结果：Building/Ready/Failed，不是当前目录状态。显式同键重放保留原commit
和trace，仅idempotent_replay变true；当前已Failed仍能重放原Ready收据。
登记的options为`Box<RawValue>`，保留原JSON整数/重复字段供服务端严格验证，
而不是先转浮点或重新编码；语法合法不等于provider接受该选项。

三个方法都有`*_with_options`，接收原`RequestOptions`：幂等键只从
`options.idempotency_key`提供一次，timeout只能收紧配置，不能重复提供两个键。
generation零、非法key/DTO/options在发网前拒绝；没有隐式重试或自动生成key。
固定HTTP响应上限4096B（更小的Client配置优先），成功另检查2048B和闭合收据。

默认register/fail业务deadline为1000ms、合法1..30000ms；build默认1小时，
合法1ms..7天。它们不改变Client默认30秒网络期限。若需较长网络调用，应显式
配置Client；不能在不确定结果后修改同键的业务参数。build资源默认及服务端
硬限制见[原生构建](RETENTION_BUILD_READY.md)，客户端不会放宽服务端限额。

## Python与TypeScript

两者均提供register/build/fail及独立进展解析；Python两个Client共享frozen模型，
TypeScript使用readonly模型与精确bigint。完整示例见
[Python包README](../sdk/python/README.md#explicit-retention-management)及
[TypeScript包README](../sdk/typescript/README.md#explicit-retention-management)。

Python登记参数为`RetentionRegisterRequest(provider, options_json)`，build可省
请求使用`RetentionBuildRequest`默认值；fail为`RetentionFailRequest`。
三个方法的`idempotency_key`都是必填keyword，异步客户端仅增加await。
`ServerError.retention_build_progress()`缺失返回None，非法返回ProtocolError。

TypeScript对应`registerRetentionGeneration`、`buildRetentionGeneration`、
`failRetentionGeneration`，幂等键只放MutationOptions，不重复传两份键。
build request可传{}；资源限额必须bigint，deadlineMs为安全number。
`ServerError.retentionBuildProgress()`缺失返回null，非法返回ProtocolError。
响应u64均为bigint，不可直接JSON.stringify整份收据；单独转十进制字符串。

共同要求system scope与retention.manage；原options对象JSON字符串最多
65536 UTF-8字节，不先转通用浮点。三操作响应/成功帽4096/2048字节，较小
配置仍有效；配置网络timeout不随build工作deadline变大。进展是观测而非
提交证明；没有隐藏重试/轮询或自动fail，保存原请求/键/身份再显式重放。

## Go与Java

Go的request是值字段struct，build请求nil使用有限默认，非nil请求必须完整；
register/fail nil拒绝。调用开始复制请求时，调用方不得并发修改同一struct。
以下片段假定已有`client`和`ctx`，每一步先处理err再使用收据：

```go
register := cogniviumdb.DefaultRetentionRegisterRequest("retention.paged", `{"version":1}`)
building, err := client.RegisterRetentionGeneration(ctx, "document-register", &register)
if err != nil { return err }
ready, err := client.BuildRetentionGeneration(ctx, building.Generation, "document-build", nil)
if err != nil { return err }
_ = ready
```

上例位于返回error的调用函数内；Go收据使用uint64。
WithOptions只从RequestOptions提供key；APIError.RetentionBuildProgress()
缺失返回nil,nil，非法返回FailureProtocol，不修改原error；模型每次独立。

Java使用不可变请求与BigInteger精确值，示例同样假定已有client并由调用方
处理ClientException/ApiException，不把错误自动转换为fail：

```java
RetentionWriteResponse building = client.registerRetentionGeneration(
    new RetentionRegisterRequest("retention.paged", "{\"version\":1}"), "document-register");
RetentionBuildRequest request = RetentionBuildRequest.defaults()
    .withMaximumExternalScratchBytes(java.math.BigInteger.ZERO);
RetentionWriteResponse ready = client.buildRetentionGeneration(
    building.generation(), request, "document-build");
```

build可传null使用默认，其余null拒绝。ApiException.retentionBuildProgress()
缺失返回null、非法ClientException(PROTOCOL)，保留原status/rawBody等。
两语言仍使用原4096/2048响应/成功帽和原网络期限，原options不重新编码；
各操作用不同稳定key。Java可注入单次传输SPI，详情见[SDK](../sdk/README.md#java-8)。

## MCP：默认关闭，精确字符串

部署者只开放需要的工具；token仍由环境变量传入，不放在参数或版本控制中：

```bash
cognivium-mcp --base-url https://database.example.com \
  --tools cognivium_retention_register,cognivium_retention_build,cognivium_retention_fail
```

先从`tools/list`取得schema。以下是三个工具的arguments，必须按成功结果顺序
调用，不能并发假定generation已经建立；其中代号为示例，应使用实际登记结果。

```json
{"idempotency_key":"document-register","request":{"provider":"retention.paged","options_json":"{\"version\":1}"}}
```

```json
{"generation":"1","idempotency_key":"document-build","request":{"maximum_external_scratch_bytes":"0"}}
```

```json
{"generation":"1","idempotency_key":"document-fail","request":{"failure_code":"BUILD_FAILED"}}
```

register的`options_json`是原JSON对象**字符串**，最多65536 UTF-8字节；不要先
用JavaScript Number解析provider大整数。它与较小的配置帧帽同时生效，JSON
转义和外层envelope也占帧空间；超限可能先由传输层拒绝，而不是字段错误。
build的request可省略或为{}；八项资源上限均为规范u64十进制字符串，只有
external scratch可为"0"，其余须非零。deadline_ms为安全范围内的JSON整数。
顶层/请求不允许未知字段，不接受tenant、subject、token、URL、路径或proof。

输出generation、commit_seq及失败进展所有u64为十进制字符串，不用浮点转换。
fail标记destructive以要求宿主谨慎授权，但只改变逻辑状态，不物理删除制品。
启用工具不等于获得权限；daemon仍校验绑定credential的scope/action。

## 超时不是回滚；进展不是原收据

保存原key、完整请求、generation及管理身份。超时/断连结果未知，显式以完全
相同请求重试取回原收据，不换key、不自动fail、不自动删除或激活。HTTP服务端
已派发的构建可能继续运行；MCP原30秒timeout、最多300秒配置及默认2秒EOF
drain没有变大。长构建应保持连接并使用合适配置，仍不能把网络timeout当回滚。

Rust的原`ClientError/ServerError`保留code/retryable/trace/details/raw_body。
`ServerError::retention_build_progress()`仅解析已知version1的有限详情：
`Ok(Some(...))`为观测、`Ok(None)`为不可用、`Err(Protocol(...))`为非法详情；
解析失败不覆盖原server错误。null不代表零I/O，部分物理工作不等于Ready。

MCP收到build调用的上游错误时保留原安全code/retryable/trace，message脱敏，
只公开`progress_status=observed/unavailable/invalid`及typed
`retention_build_progress`，不透传任意details/raw。MCP自己的timeout/取消/
busy等标准诊断不保证有进展字段。正常完整成功/错误`CallToolResult`均受结果帽，
包括content与structuredContent副本；超帽返回固定`RESULT_TOO_LARGE`，不返回
大对象。该紧急诊断本身固定有界，极小配置（如1B）不能容纳它，不能承诺所有
JSON-RPC字节都小于任意配置值。

## Rust与MCP：显式激活与回滚

HTTP两项切换已接通；Rust SDK新增`activate_retention_generation`与
`rollback_retention_generation`及各自`*_with_options`，复用原单次有限传输。
generation仍仅由方法参数提供，body为`RetentionSwitchBody`；构造时必须显式
选择CAS，不能省略后让客户端自动推断。以下片段假定该代已经Ready：

```rust
use cognivium_client::{RetentionSwitchBody, RetentionSwitchLimits};
let first = RetentionSwitchBody {
    expected_active: None, // 仅首次激活；替换必须为Some(current_generation)。
    limits: RetentionSwitchLimits::default(),
};
let active = client.activate_retention_generation(ready.generation, "document-activate", &first).await?;
```

回滚目标必须Retired，body.expected_active必须是不同的当前Active代；不是
任意“撤销上一步”。两操作返回原Active收据，不是当前健康状态，原键可在
目标再次Retired或服务重启后重放。limits缺省30秒、tail64；原默认资源限额及
服务端硬上限不扩大。网络期限不随业务deadline延长；保存原键、完整CAS/limits
和身份，在不确定结果后显式重放，不能自动更新CAS或换键。

MCP新增默认关闭的两项工具，均标记destructive：

```bash
cognivium-mcp --base-url https://database.example.com \
  --tools cognivium_retention_activate,cognivium_retention_rollback
```

首次activate的arguments：

```json
{"generation":"1","idempotency_key":"document-activate","request":{"expected_active":null}}
```

当2为当前Active且1为Retired时，rollback的arguments：

```json
{"generation":"1","idempotency_key":"document-rollback","request":{"expected_active":"2","limits":{"maximum_candidates":"10000000","maximum_tail_commits":64,"deadline_ms":30000}}}
```

request必填；expected_active显式null仅限首次activate，其余为规范非零u64
十进制字符串；target=expected及rollback null拒绝。四项大资源上限均为非零
十进制字符串；deadline_ms/tail为有界整数。scope/subject/token不能通过参数
注入。switch错误不附build progress；设计见[ADR-0449](adr/0449-retention-switch-clients-and-strict-mcp-input.md)。

Python两Client现有`activate_retention_generation`和`rollback_retention_generation`，
显式`RetentionSwitchRequest(expected_active=...)`及可选冻结`RetentionSwitchLimits`。
TypeScript对应`activateRetentionGeneration`/`rollbackRetentionGeneration`，
`RetentionSwitchRequest.expectedActive`必填，limits可省略；资源bigint、deadline/
tail安全number。两者复用原管理credential、幂等key及单次有限传输；null仅首次
activate，rollback非null，禁止自动刷新CAS。完整形态见两个包README，
设计/284不同用例/真实进程及TERM证据见[语言专项](RETENTION_LANGUAGE_SWITCH_VERIFICATION.md)。
Go使用`NewRetentionSwitchRequest(expectedActive)`显式构造请求：nil参数仅首次
activate，零值/nil request拒绝；`ActivateRetentionGeneration`与
`RollbackRetentionGeneration`及WithOptions版本共享原管理合同。请求支持
严格JSON持久化，必须保存完整CAS/limits与原key，不能仅保存目标。
Java使用不可变`RetentionSwitchRequest(BigInteger expectedActive)`及
`RetentionSwitchLimits`，nullable参数显式首次激活；两操作分别提供BigInteger/
canonical String目标与key/RequestOptions重载。完整形态见Go/Java包README。
五SDK/MCP均已专项接线，Go/Java的580不同用例及实际TERM证据见
[专项](RETENTION_GO_JAVA_SWITCH_VERIFICATION.md)。0452常规组合门禁已接入verify/CI，
正常服务特性14项dev流程通过，见[组合验证](RETENTION_CONTROL_CLIENT_GATE_VERIFICATION.md)；
新production组合与完整批次L3仍待验收。

显式scrub与上述管理写不同：Rust SDK及默认关闭的MCP工具已专项交付，不
接受幂等key，每次重新读取并检查不可变base；见[scrub指南](RETENTION_GENERATION_SCRUB.md)。
Python sync/async与TS新scrub已专项通过，见[验证](RETENTION_LANGUAGE_SCRUB_VERIFICATION.md)；
Go/Java新scrub也已[专项交付](RETENTION_GO_JAVA_SCRUB_VERIFICATION.md)。
Rust SDK/MCP规划、回收及Failed废弃见[新指南](RETENTION_RECLAMATION_CLIENT.md)；
其他四语言新helper及独立公开catch-up继续推进；
完整集成、production、双原生/物理HDD、性能/安全/长稳认证仍按需求矩阵执行。

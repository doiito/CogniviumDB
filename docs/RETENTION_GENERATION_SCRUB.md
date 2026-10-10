# Retention代际显式完整校验

嵌入式Rust提供`Database::scrub_retention_generation`，每次重新读取指定代际的
不可变制品并执行`FullArtifact`校验，不复用运行时的verified-prefix或先前
scrub结果。原生专项通过；相关L2仍有两项失败，见[原生验证](RETENTION_GENERATION_SCRUB_VERIFICATION.md)。
HTTP已专项接线通过，见[HTTP验证](RETENTION_HTTP_SCRUB_VERIFICATION.md)；
Rust SDK/MCP也已专项接线，见[客户端验证](RETENTION_SCRUB_CLIENT_VERIFICATION.md)；
Python sync/async及TypeScript也已专项接线，见[验证](RETENTION_LANGUAGE_SCRUB_VERIFICATION.md)；
Go/Java也已专项接线，见[验证](RETENTION_GO_JAVA_SCRUB_VERIFICATION.md)；不表示全产品生产就绪。

## 调用

宿主须提供可信system管理身份及`RetentionManageScope`；该Rust类型不是网络
认证凭据。目标必须为有完整发布绑定的Ready、Active或Retired代际。Building、
Failed、Reclaimed、零或不存在的代际不能作为校验目标。

以下为已有`db`、可信`scope`与代号时的调用形态，不是独立可执行示例：

```rust
use cogniviumdb::{Deadline, RetentionScrubRequest, RetentionScrubScope};

let receipt = db.scrub_retention_generation(
    "system", generation, &RetentionScrubRequest::default(), &scope, Deadline::unbounded(),
)?;
assert_eq!(receipt.view().scope, RetentionScrubScope::BaseArtifact);
assert!(receipt.view().full_artifact);
// 保留receipt owner至使用结束：固定响应费用仍属于原共享父账户。
```

请求不需要幂等key：这是一次新的物理读取，不能从耐久结果账本重放“成功”。
可在只读副本上调用；校验不会写WAL/audit/outbox、推进Catalog、安装候选、
切换/回滚、回收或修复文件，也不会清除已经存在的runtime fence。

## 证明范围

响应`scope=base_artifact`限定为所绑定的不可变base：Manifest身份、全部声明
文件强摘要、page/codec/CRC、结构及关系完整性。`base_seq`是该base水位，
`catalog_revision`是本次开始时观察值，不是返回时全局revision。

这不是当前Active overlay、全部业务authority历史、backup或全库健康证明。
`health`仍只是状态观察；其成功不能代替本接口的实际磁盘读取。本接口也不
另行宣称重新证明业务来源真实性。其他generation或无关业务提交允许继续；
目标完整记录发生漂移则失败，不返回部分成功或自动重试。

## 预算、并发与所有权

`RetentionInspectionLimits`提供五项非零有限上限：默认30秒、1000万candidate、
128 GiB逻辑字节、256 GiB设备字节、100万metadata操作。deadline最多7天，
并且所有请求限制只能收紧服务端原open硬配置；较小服务端需显式收紧请求。
caller绝对期限与请求期限取min，阶段不重置。连声明`total_bytes`下界也无法
覆盖的逻辑/设备字节预算在Artifact I/O前拒绝。

沿用每DB单昂贵操作permit，竞争返回`RETENTION_OPERATION_BUSY`；state忙时
返回`RETENTION_INSPECTION_BUSY`，不在锁上排队等待。真实代际读pin保持至
最终目标复核，期间独占物理回收claim不能取得。I/O与hash不持Engine state/
commit锁，临时provider从不安装到运行时。

输入/配置重叠、observer、工厂准备与provider均由原父账户计费。收据拥有
2 KiB响应预留，其存活时读子账户和全局retained父账户都保留费用；drop后
归还。错误、到期或unwind释放临时provider/pin/permit及准备费用。

成功报告checked artifacts/dependencies/pages/bytes、candidate/逻辑字节与
governor实际完成的device read/write bytes及metadata次数。设备写字节为零。
这些计数不是物理HDD吞吐、RSS或OS全部syscall的认证。

## 失败处理

保留原错误类别；`RETENTION_SCRUB_LIFECYCLE`表示目标生命周期/身份不满足或
观察期间漂移。预算不足、忙或期限失败均不能解释为完整校验成功。实际制品
损坏应停止信任该制品，按现有恢复/重建流程处置；scrub不会替调用者修复、
激活或清除fence。不要将一次成功永久缓存为介质健康证明。

## HTTP调用

`POST /v1/retention/generations/{generation}/scrub`需要真正system范围的
`retention.manage`凭据，Content-Type为application/json，body可以是`{}`。
路径代号为非零精确u64；不接受任何query或Idempotency-Key。不要给请求加入
幂等写key、缓存成功或隐式重试，每次都是新的实际磁盘检查。

请求示意（省略标准协议header及实际认证值）：

```http
POST /v1/retention/generations/1/scrub
Authorization: Bearer <system-management-token>
Content-Type: application/json

{"limits":{"deadline_ms":30000}}
```

完整schema与限额见[OpenAPI](openapi.yaml)。成功返回200、no-store、精确
Content-Length，最多2048B的既有base_artifact报告。原生失败为有限脱敏诊断，
不含文件路径/config或部分成功证明。408表示原绝对期限已耗尽，503表示
准入/预算/恢复等阻塞；按原错误code处理，不能将拒绝视为检查完成。

body接收、解析、真实blocking排队、物理校验和成功编码共用同一原期限；
断开连接不代表后台工作已停止，排队/执行项继续持有费用及实际native准入，
直到真正完成或到期。可通过原health观察状态，但不能用health响应替代scrub。

## Rust SDK与MCP

网络Rust Client与嵌入式Database是不同接口。已有`client`及可信system管理
凭据时，网络调用不需要scope参数或幂等键：

```rust
use cognivium_client::{RetentionScrubRequest, RetentionScrubScope};
let checked = client.scrub_retention_generation(1, &RetentionScrubRequest::default()).await?;
assert_eq!(checked.scope, RetentionScrubScope::BaseArtifact);
assert!(checked.full_artifact);
```

`*_with_options`使用原RequestOptions；只可收紧配置网络timeout，不接受
idempotency_key或approval_bearer_token。Client默认30秒网络期限不随业务
deadline变大，调用方应显式配置合适期限，不能把超时当后台检查已停止。
成功收据按目标/状态/完整性/零写与原请求预算校验，不隐式缓存或重试。

MCP默认关闭，部署者精确启用并从`tools/list`取得schema：

```bash
cognivium-mcp --base-url https://database.example.com --tools cognivium_retention_scrub
```

最简arguments为`{"generation":"1"}`，省略request使用原有限默认；显式限额
示意如下，不能提供tenant/token/path/key：

```json
{"generation":"1","request":{"limits":{"deadline_ms":30000,"maximum_metadata_operations":"1000000"}}}
```

generation及四项资源上限须规范非零u64十进制字符串，deadline_ms为有界整数；
request/limits不能null或含未知/重复字段。输出12个u64字段同样是精确字符串，
包括零写`"0"`，避免Agent宿主浮点数舍入。工具只读注解并不降低retention.manage
权限要求，也不允许缓存证明或自动重试；仍只证明不可变base，不证明当前
overlay或全库健康。

## Python与TypeScript

同样使用可信system retention.manage凭据，不提供幂等key。Python的同步与
异步接口返回同一冻结DTO，所有u64字段为精确整数：

```python
from cogniviumdb import RetentionInspectionLimits, RetentionScrubRequest

proof = client.scrub_retention_generation(
    1, RetentionScrubRequest(RetentionInspectionLimits(deadline_ms=30000)), timeout=5
)
assert proof.full_artifact and proof.scope == "base_artifact"
# AsyncClient: proof = await async_client.scrub_retention_generation(1)
```

TypeScript资源上限与报告u64均为bigint，deadlineMs为有界整数number；target
沿既有规范十进制string/bigint/安全number入口：

```typescript
const proof = await client.scrubRetentionGeneration(
  "1", { limits: { maximumMetadataOperations: 1000000n } }, { timeoutMs: 5000 },
);
if (proof.scope !== "base_artifact" || !proof.fullArtifact) throw new Error("not a base proof");
```

省略请求采用原五项有限默认，不接受null limits或额外身份/key/approval。
TS request/limits/options在首个await前closed快照；非法字段/访问器/symbol/
非普通原型拒绝而非静默忽略。两语言检查成功目标、完整性、零写及原请求
预算；每次真实传输、不缓存或重试。网络期限仅收紧配置、不改body deadline，
超时/取消不表示后台检查已停。详细合同与参数见各[Python](../sdk/python/README.md#fresh-retention-base-inspection)/
[TypeScript](../sdk/typescript/README.md#fresh-retention-base-inspection) SDK指南。

## Go与Java

Go允许nil请求使用有限默认；自定义请求必须从完整默认构造，零值拒绝：

```go
request := cogniviumdb.DefaultRetentionScrubRequest()
request.Limits.MaximumMetadataOperations = 10000
proof, err := client.ScrubRetentionGeneration(ctx, generation, &request)
```

Go调用前复制全部标量限额，禁止调用方并发修改请求。持久化完整请求JSON
精确往返，未知/重复/越界失败不修改receiver。报告12个u64保持uint64。

Java接受BigInteger或规范十进制String target，支持generation-only、request、
request/options六入口，null请求有限默认；请求/限额/响应不可变：

```java
RetentionScrubRequest bounded = RetentionScrubRequest.defaults().withLimits(
    RetentionInspectionLimits.defaults().withMaximumMetadataOperations(BigInteger.valueOf(10000)));
RetentionScrubResponse proof = client.scrubRetentionGeneration("1", bounded);
```

两语言同样需要system retention.manage、拒绝key/approval、每次fresh一尝试；
响应仅是完整不可变base证明，不证明overlay/全库健康。网络timeout只收紧
原配置，不改body deadline，不表示后台已停。详细合同见[Go](../sdk/go/README.md#fresh-immutable-base-verification)/
[Java](../sdk/java/README.md#fresh-immutable-base-verification)指南。

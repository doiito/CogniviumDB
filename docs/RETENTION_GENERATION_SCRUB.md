# Retention代际显式完整校验

嵌入式Rust提供`Database::scrub_retention_generation`，每次重新读取指定代际的
不可变制品并执行`FullArtifact`校验，不复用运行时的verified-prefix或先前
scrub结果。原生专项通过；相关L2仍有两项失败，见[原生验证](RETENTION_GENERATION_SCRUB_VERIFICATION.md)。
HTTP已专项接线通过，见[HTTP验证](RETENTION_HTTP_SCRUB_VERIFICATION.md)；
五SDK/MCP新scrub尚未接线，不表示全产品生产就绪。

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

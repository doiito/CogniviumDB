# Python与TypeScript：保留代际规划及显式终态

Python同步/异步与TypeScript均已提供三个typed helper。要求独立可信的system
`retention.manage`身份；不隐含读取权限。HTTP合同见[接口指南](RETENTION_HTTP_RECLAMATION.md)，
Rust/MCP见[指南](RETENTION_RECLAMATION_CLIENT.md)，本单元[验证](RETENTION_LANGUAGE_RECLAMATION_VERIFICATION.md)。
Go/Java这三个新helper仍待实现；完整产品未生产验收。

## 共同约束

规划必须显式选择`reclaim_retired`或`discard_failed`，是有界瞬时建议，不是
租约、payload健康证明或删除批准。页默认64、扫描256、输出32768字节；
上限分别256、4096、131072。完整opaque continuation原样返回下一页，保持
原operation/grace；服务端认证MAC/身份/目录/冻结head，客户端只校验结构。
空页可能还有continuation；不自动循环、刷新CAS或从头重启规划。

调用方明确选定1..256个非零、严格递增的generation和非零目录revision；
不自动从Eligible推导删除集合，不排序、去重、拆批或猜测CAS。Retired的
minimum_retired_commits默认1且必须正数；discard plan的该字段只能1，
discard命令不接受它。资源限额复用InspectionLimits，默认业务deadline
30000ms，最高604800000ms；传输timeout只能收紧配置，不改业务deadline。

每次写前独立持久化完整规范请求、原key和可信身份。encode/decode助手
保存默认grace/limits及完整CAS，不保存身份或凭据，也不执行原子文件写入。
decode只接受8192字节以内的完整closed wire，拒绝未知/遗漏/重复字段及
非精确整数，不支持自动兼容升级。调用方负责可靠持久化与凭据安全。

终态响应的receipt是原耐久逻辑收据；fresh必须有本次physical progress，
原键重放严格无progress（None/null）。pending不等于purge完成；bytes是
观测到的制品总量，不等于本次I/O传输量。并发写可能返回retryable
`RETENTION_WRITE_BUSY`；无自动重试、轮询、补偿或自动fail。超时/取消/
丢响应不是未提交证明，需显式使用完整原参数和原键确认，不能换键或刷新CAS。

规划响应在JSON解析前受min(client cap,maximum_output_bytes)约束；终态
min(client cap,8192)，错误同样受帽。成功DTO还验证原operation/集合/commit/
trace、生命周期/grace、分页head/revision/epoch和进展算术。畸形响应为
ProtocolError，原ServerError分类保留。没有隐藏purge或健康认证。

## Python同步与异步

所有u64是非bool精确int；请求和返回模型均frozen，集合及rows为tuple。
下面的目标必须由应用事先明确决定，不能从规划结果自动收集：

```python
from cogniviumdb import (
    RetentionReclamationPlanRequest, RetentionReclaimRequest,
    encode_retention_reclaim_request, decode_retention_reclaim_request,
)

page = client.plan_retention_reclamation(
    RetentionReclamationPlanRequest("reclaim_retired"), timeout=5,
)
command = RetentionReclaimRequest((1, 3), page.revision)
saved_request = encode_retention_reclaim_request(command)
key = "application-reclaim-001"
# 应用在发送前可靠保存 saved_request、key、可信身份；不要记录凭据。
outcome = client.reclaim_retention_generations(
    decode_retention_reclaim_request(saved_request), idempotency_key=key,
)
```

AsyncClient使用相同请求/返回类型及方法名，加`await`。废弃失败代使用
RetentionDiscardFailedRequest及discard_failed_retention_generations；对应
encode_retention_discard_failed_request/decode_retention_discard_failed_request。
规划不接受idempotency_key、approval、tenant或path参数。

## TypeScript

全部u64包括generations/CAS/grace/资源计数使用bigint；页/扫描/输出帽与
deadlineMs为安全number。所有closed own-data字段、嵌套limits、数组和options
在首次await前快照，拒绝getter/符号/自定义继承字段/稀疏或扩展数组；结果
及嵌套数组实际Object.freeze，不只依赖readonly声明。

```typescript
import { encodeRetentionReclaimRequest, decodeRetentionReclaimRequest } from "cogniviumdb";

const page = await client.planRetentionReclamation({ operation: "reclaim_retired" });
const savedRequest = encodeRetentionReclaimRequest({
  generations: [1n, 3n], expectedCatalogRevision: page.revision,
});
const key = "application-reclaim-001";
// 应用在发送前可靠保存 savedRequest、key及可信身份。
const outcome = await client.reclaimRetentionGenerations(
  decodeRetentionReclaimRequest(savedRequest), { idempotencyKey: key, timeoutMs: 5000 },
);
```

discardFailedRetentionGenerations及对应encodeRetentionDiscardFailedRequest/
decodeRetentionDiscardFailedRequest处理Failed。CallOptions与MutationOptions
保留AbortSignal；取消不证明服务端工作终止。不要用JSON.stringify直接序列化
含bigint的DTO；请求持久化使用以上精确助手，其他计数可显式转十进制字符串。

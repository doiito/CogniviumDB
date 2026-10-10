# Retention只读规划与显式回收HTTP

三个入口均POST、application/json，仅真正system作用域的retention.manage可用。
不接受query、tenant/provider/path/digest/head等附加字段；未知/重复字段拒绝。
成功200、no-store、精确Content-Length及协议版本1。五SDK/显式MCP新helper
仍待接线，当前可使用原始HTTP；未合主线/未发布，完整生产认证仍开放。
[设计](adr/0463-http-retention-plan-and-terminal-control.md)与
[验证](RETENTION_HTTP_RECLAMATION_VERIFICATION.md)提供实现/验收边界。

## 先规划，后显式执行

POST `/v1/retention/reclamation-plan`不接收Idempotency-Key，包括空键。
请求示例（凭据为占位符）：

```http
POST /v1/retention/reclamation-plan
Authorization: Bearer <system-management-token>
Content-Type: application/json
X-Cognivium-Protocol-Version: 1

{"operation":"reclaim_retired","minimum_retired_commits":1,"limit":64}
```

body复用RetentionReclamationPlanRequest；operation必须显式选择
reclaim_retired或discard_failed。Failed策略的minimum_retired_commits保持1，
不对Failed应用退休宽限。页默认64、扫描默认256、输出默认32KiB；上限分别
256/4096/128KiB，输出下限4KiB。limits只能收紧服务端原工作/期限/资源帽。

response包含operation/revision/observed_head/minimum_retired_commits/examined/
rows/continuation。每行仅generation/state/retired_at/artifact_bytes/disposition；
Eligible、Busy、GracePending、IncompatibleLifecycle对应JSON的snake_case。
扫描会解释非目标状态，不自动跳过所有非Eligible代际再全量扫描。

计划是只读副本也可执行的瞬时观察，不写WAL/审计、不预约制品、不验证全部
payload健康。读者可能稍后进入；实际回收仍重新检查CAS、状态/grace和整批
真实exclusive claim。自行明确选择集合，不能把计划当授权或可删除证明。

续页将返回continuation完整序列化成JSON字符串放入下一body的continuation，
不要拼接或解析签名。token最多512字节，绑定可信身份/操作/策略、首次head
及目录epoch/revision。业务提交不推进该head；目录变化或服务重启返回409，
应重新观察，不将不同快照拼成一个已批准集合。

## 两个独立写入口

POST `/v1/retention/reclaim`回收Retired，例如：

```http
POST /v1/retention/reclaim
Authorization: Bearer <system-management-token>
Idempotency-Key: retention-reclaim-001
Content-Type: application/json
X-Cognivium-Protocol-Version: 1

{"generations":[1],"expected_catalog_revision":7,"minimum_retired_commits":1}
```

revision为已观察值，示例7不是通用常量。generation集合必须1..256项、严格
递增、非零唯一；不自动排序/去重/只回收可用子集。grace至少1，单位是durable
commit数而非秒。任何CAS/状态/grace/读pin不满足，WAL前整批拒绝。

POST `/v1/retention/discard-failed`只废弃Failed，body为
`{"generations":[3,4],"expected_catalog_revision":9}`；没有minimum_retired_commits
字段，有绑定/无绑定Failed可以同批。它不是失败重试、自动过期或purge。

两个写入口都要求恰好一个规范Idempotency-Key（非空、无控制字符/首尾空白、
最多512字节）。保存原body、key、身份语义与结果；同key请求语义漂移409。
u64必须精确编码，不能先经过JavaScript Number舍入或以字符串绕过类型。

## 逻辑收据与物理进展

200的严格嵌套body为RetentionTerminalHttpResponse，最多8KiB。示意：

```json
{
  "receipt": {
    "operation": "reclaim_retired",
    "generations": [1],
    "state": "reclaimed",
    "commit_seq": 10,
    "trace_id": "<original-trace>",
    "idempotent_replay": false
  },
  "physical_progress": {
    "quarantined": 1,
    "quarantined_bytes": 4096,
    "physical_pending": 0
  }
}
```

receipt是原耐久逻辑结果，不表示当前健康或文件已删除。physical_progress
只描述本次实际隔离/补偿；已知耐久提交后到期可返回physical_pending，后续
启动/后台恢复物理隔离。重放返回原逻辑commit/trace/集合、replay=true，而
physical_progress明确为null，不伪造“本次隔离0”或把当前物理状态拼入原收据。
quarantine不是purge，历史binding及failure仍保留，原Active/runtime不因回收改变。

读体、解析、blocking排队、原生工作和成功编码消耗同一原期限。断连只丢响应，
不撤销已派发WAL。408/503或编码失败不证明未提交；按原key/body恢复，禁止
自动换key/重试/补偿。worker panic会返回RETENTION_TERMINAL_WORKER_FAILED，
retryable=false并要求恢复；物理provider错误在有限4096字节诊断中脱敏，
保留status/code/retryable、details={}，不泄漏路径、摘要或配置。

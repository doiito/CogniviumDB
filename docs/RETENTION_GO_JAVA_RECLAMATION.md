# Go/Java保留代际规划、回收与Failed废弃

这三个typed helper使用原Client和单次有界transport，仅接受专用`system`
身份的`retention.manage`。管理权限不隐含读取权限；health/catalog另用
`retention.read`身份。本单元[验证记录](RETENTION_GO_JAVA_RECLAMATION_VERIFICATION.md)
不等于完整产品生产认证。

## Go

```go
policy := cogniviumdb.DefaultRetentionReclamationPlanRequest(cogniviumdb.RetentionReclaimRetired)
page, err := client.PlanRetentionReclamation(ctx, &policy)
// 先处理 err；由调用方选择明确的代际集合，不自动收集整页或猜测CAS。
request := cogniviumdb.NewRetentionReclaimRequest([]uint64{chosenGeneration}, page.Revision)
wire, err := json.Marshal(request)
// 先检查 err，将完整 wire、operation、稳定 key 和身份引用耐久保存，再发送。
outcome, err := client.ReclaimRetentionGenerations(ctx, stableKey, &request)

failed := cogniviumdb.NewRetentionDiscardFailedRequest(chosenFailedGenerations, observedRevision)
outcome, err = client.DiscardFailedRetentionGenerations(ctx, failedKey, &failed)
```

三方法都有`WithOptions`，写方法的key放入原`RequestOptions.IdempotencyKey`，
不可另换键。plan必须显式非nil策略，零值非法；continuation为`*string`或nil，
仅原样放回同策略请求，空字符串非法。所有u64保持`uint64`；终态集合1..256、
非零严格递增，SDK不排序或去重。构造器设置有限默认grace/limits。

请求struct/slice仍由调用方拥有，不能在准备快照时并发编辑。命令发送前
复制集合、标量及continuation，传输后解析只使用私有快照。两个终态请求
通过`json.Marshal`/`json.Unmarshal`保存完整CAS/grace/limits；闭合有界解码
拒绝未知/重复/浮点/越界，失败不改变receiver。标准库可能先报告非法JSON
语法，不能假定所有`json.Unmarshal`错误都是SDK错误类型。

## Java 8

```java
RetentionReclamationPlanRequest policy =
    new RetentionReclamationPlanRequest(RetentionTerminalKind.RECLAIM_RETIRED);
RetentionReclamationPlanResponse page = client.planRetentionReclamation(policy);
RetentionReclaimRequest request = new RetentionReclaimRequest(chosenGenerations, page.revision());
String wire = request.toJson();
// 耐久保存完整wire、operation、原key和身份引用，然后调用。
RetentionTerminalHttpResponse outcome = client.reclaimRetentionGenerations(request, stableKey);

RetentionDiscardFailedRequest failed = new RetentionDiscardFailedRequest(chosenFailed, revision);
outcome = client.discardFailedRetentionGenerations(failed, failedKey);
```

所有u64用`BigInteger`，不经过long/double。显式operation的plan构造器及两个
终态构造器要求有效输入；终态集合防御性复制且不可变，`withLimits`及
`withMinimumRetiredCommits`返回新请求。续页`withContinuation(page.continuation())`
保持String或null。写方法可改用`RequestOptions.idempotent(stableKey)`重载，
plan可用默认options重载；不要给plan附key/approval。
`RetentionReclaimRequest.fromJson(wire)`/`RetentionDiscardFailedRequest.fromJson(wire)`
恢复完整规范参数，不推导CAS。缺失/未知/重复/超限均拒绝，不接受旧的简略请求。

## 共同运维边界

规划是advisory，不是租约或健康证明。行的Eligible/Busy/GracePending/
IncompatibleLifecycle只描述冻结head下的观察。默认页64、扫描256、输出32768
字节，可在服务帽内显式设置；只原样传回opaque continuation，SDK不认证MAC、
自动翻页或刷新CAS。重启后的旧token需从新规划重新开始，不能混合旧页作决策。

终态响应完整保留原operation/集合/state/commit/trace。fresh必须有
`physical_progress`，同key同完整参数replay必须为null进展且返回原commit/trace；
Pending不是物理删除完成。Failed可能没有绑定制品，计数不强制等于集合。
较小client响应帽仍生效，终态成功/错误均先8192字节帽再解析。

网络timeout只能收紧配置，不能延长server work deadline；取消/未知结果不证明
未提交或后台停止。SDK不重试、拆批、purge、补偿或自动生成key。调用方若决定
确认，必须原身份、原操作、原完整请求、原key；不要换CAS或key。参数漂移409、
权限403及原API错误分类/details/raw保持，安全错误字符串不回显私有正文。

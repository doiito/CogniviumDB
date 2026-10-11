# Rust SDK与MCP：规划、回收及失败废弃

三个入口均需要真正system作用域的`retention.manage`，不自动获得
`retention.read`。HTTP合同见[接口指南](RETENTION_HTTP_RECLAMATION.md)，
专项证据见[验证记录](RETENTION_RECLAMATION_CLIENT_VERIFICATION.md)。
Rust SDK和显式MCP已接通；Python同步/异步及TypeScript后续也已专项交付，
见[语言客户端指南](RETENTION_LANGUAGE_RECLAMATION.md)。Go/Java三个新helper仍待接线。

## Rust SDK

下面是已有`client: cognivium_client::Client`的异步调用片段。规划是只读建议，
不是租约、payload健康证明或回收授权。调用方必须自行决定完整目标集合，
不能将所有Eligible结果自动删除。

```rust
use cognivium_client::{
    RetentionReclamationPlanRequest, RetentionReclaimRequest,
    encode_retention_reclamation_continuation,
};

let request = RetentionReclamationPlanRequest::default(); // reclaim_retired，grace=1
let page = client.plan_retention_reclamation(&request).await?;
if let Some(token) = page.continuation {
    let next = RetentionReclamationPlanRequest {
        continuation: Some(encode_retention_reclamation_continuation(&token)?),
        ..request.clone()
    };
    let next_page = client.plan_retention_reclamation(&next).await?;
    // 由调用方处理这一页；SDK不会自动循环或重启规划。
}

// 示例仅在业务已经明确选定代1时适用，不从page自动推断目标。
let command = RetentionReclaimRequest {
    generations: vec![1],
    expected_catalog_revision: page.revision,
    minimum_retired_commits: request.minimum_retired_commits,
    limits: request.limits,
};
// 发出前保存完整command、原key及可信身份，供不确定结果后显式确认。
let outcome = client.reclaim_retention_generations("document-reclaim-001", &command).await?;
```

废弃Failed使用`RetentionDiscardFailedRequest { generations,
expected_catalog_revision, limits }`及
`client.discard_failed_retention_generations(key, &request)`；规划时显式设置
`operation: RetentionTerminalKind::DiscardFailed`，grace必须保持1。
终态集合为1..256项非零、严格递增的u64，CAS非零；不排序、不去重、不拆批。

三个方法均有`*_with_options`，复用`RequestOptions`。规划不得提供任何key；
写操作的options版本只从`idempotency_key`提供原键。timeout只能收紧Client
配置，不修改body业务deadline，不代表服务器工作已取消。无自动重试或轮询。

返回`RetentionTerminalHttpResponse`：`receipt`是原耐久逻辑结果；首次
`physical_progress`是本次实际隔离/待处理数量，原键重放严格为`None`。
`physical_pending`不等于删除完成。提交后可能丢响应或编码/网络失败；保存
原请求后使用原键显式确认，不能刷新CAS或换键重复写。并发管理写可以返回
`RETENTION_WRITE_BUSY`背压，即使该请求本来可以重放，也不保证绕过提交锁。

规划返回完整typed token，编码helper只验证有限结构，不验证服务端MAC；
操作/grace/身份/目录/重启改变会由服务器拒绝旧token。无隐式“从头再查”。
响应在解析前受min(client cap,request.maximum_output_bytes)约束；终态为
min(client cap,8192)。规划页默认64、扫描256、32KiB输出，原最大256/
4096/128KiB不变；错误也受相同transport帽，MCP另检查整个结果包装的帽。

## 显式MCP

三个工具默认关闭；token仍从环境变量读取，不能传为tool参数。

```bash
cognivium-mcp --base-url https://database.example.com \
  --tools cognivium_retention_reclamation_plan,cognivium_retention_reclaim,cognivium_retention_discard_failed
```

规划arguments，operation必填：

```json
{"request":{"operation":"reclaim_retired","minimum_retired_commits":"1","limit":64}}
```

业务明确选定目标且已取得最新规划revision后的回收arguments，例如revision=42：

```json
{"idempotency_key":"document-reclaim-001","request":{"generations":["1","3"],"expected_catalog_revision":"42","minimum_retired_commits":"1"}}
```

失败废弃使用`cognivium_retention_discard_failed`，request不含
minimum_retired_commits。所有对象均closed schema；不能注入tenant/path/
provider/身份。generation、revision、head、grace、资源量和进展计数均是
规范u64十进制字符串，拒绝number、前导零、符号、空白和溢出。页/扫描/
输出帽及deadline_ms是有界integer；nullable字段保持null。

continuation返回完整opaque字符串或null；下一页放入request.continuation
原样传回，保持原operation和grace。不要将其嵌套整数先转换为JavaScript
number。终态工具标记destructive；不隐式purge、激活、重试或补偿，原key
恢复要求与SDK相同。完整结果超过MCP输出帽时显式缩小规划页，不隐藏分页。

# Retention公共目录读取

当前提供Engine、HTTP、Rust/Go/Java/Python sync/async/TypeScript网络SDK与显式MCP只读控制接口，使用
[OpenAPI](openapi.yaml)中的严格请求/响应合同。全部语言的
完整管理面仍在开发；Rust/HTTP新增[登记/失败转换](RETENTION_REGISTRATION_FAILURE.md)，
其他生命周期写及客户端管理写仍未交付；读取可用
不代表构建、激活、回滚、回收、scrub或完整生产认证已经交付。

## 权限与数据库scope

三项GET都必须同时具备`retention.read`和凭据绑定的`system`数据库scope。
建议使用专用、受purpose/workspace约束的最小权限凭据，避免给Agent普通
业务凭据全局管理权限。静态配置示意（实际secret通过受保护配置注入）：

```text
<secret>=system|subject=retention-observer|allow=retention.read|resources=retention|policy_generation=1
```

旧简写owner、reader、writer、index_admin、operator和replica不自动获得
此能力；显式owner仍需system scope。tenant owner也不能读取全局目录。
凭据不是query/body参数，主体和scope不能由请求中的tenant覆盖。

| HTTP | 用途 |
|---|---|
| GET `/v1/retention/generations` | 有界目录分页及可选state筛选 |
| GET `/v1/retention/generations/{generation}` | 单代紧凑metadata；不存在404 |
| GET `/v1/retention/health` | 目录统计与当前安装runtime的固定观察 |

get/health接受`deadline_ms`（默认1000，1..30000）；不接受未知或重复参数。
metadata不包含配置、路径、摘要或失败文本。health不进行文件I/O、恢复、
追平或hash扫描，不是scrub证书；Catalog和runtime是分别采样，不能视为
跨锁原子快照。`runtime_generation`仅标识已安装句柄，打开中的候选不是
已安装代际；opening/fenced状态需显式诊断，不自动修复。

## 分页及错误处理

- `limit`默认64，1..256；`maximum_examined`默认256，1..4096，筛选掉
  的代际也计检查量，不能只按返回行数计算工作。
- `maximum_output_bytes`默认32768，2048..131072，限制完整紧凑JSON
  envelope。页面可能因字节上限提前结束，不能假设每页必返回limit行。
- 续页将前页`continuation`对象保持整数精度地编码为紧凑JSON，然后URL
  编码放在同名query参数中，JSON最多512 UTF-8 bytes；raw query最多4096B。
  state筛选保持原值，空rows但有continuation时仍继续；null才代表末页。
- 续页绑定当前进程/Catalog、revision、filter、subject、policy generation
  及授权context，每页重新鉴权。目录变化、重启或身份/context改变返回
  `409 RETENTION_CATALOG_CURSOR`；调用者显式重新开始，服务端不吞错续扫。
- 限额/JSON非法400，凭据缺失401、权限/scope拒绝403、期限408；锁忙
  或共享父内存不足503，按原错误envelope的retryable处理，不无限重试。
  游标失效不是自动重试同请求可以修复的临时错误。
- HTTP JSON整数可达u64最大值；JavaScript不得静默舍入generation、revision
  或commit。Rust SDK使用原生u64；MCP输出十进制字符串并封装不透明token。
  Python使用精确int、TypeScript直接从字节解码为bigint；不要通过低层通用
  JSON接口读取这些代际数据，或用JSON.parse/Number重编码token。
  Go使用uint64，Java使用BigInteger；Java不可使用有符号long代替u64。

请求、页面和输出body共享每数据库上限1MiB的control池（同时受process父预算
限制），新登记/fail的输入/响应也使用该原池。正在发送/排队及被克隆的Bytes仍收费，最后body owner释放后才
归还；限流不是RSS或磁盘删除证明。响应使用no-store和精确Content-Length。

嵌入式Rust使用`Database::retention_generations`、`retention_generation`及
`retention_health`；前者接收可信`RetentionReadScope`和累计ResourceBudget，
请求deadline只收紧已有期限，不重置工作/I/O额度。Scope不是认证凭据，
宿主负责信任边界；HTTP只在真正鉴权及system校验通过后构造Scope。
返回页拥有reservation，`view()`只借用rows；不得丢弃费用后复制输出。

## Rust网络客户端

`cognivium-client`复用固定Transport与错误envelope；类型化方法不自动重试
或收集全目录。一次读取及显式下一页：

```rust
use cognivium_client::{
    Client, ClientConfig, RetentionGenerationsRequest, RetentionReadRequest,
    encode_retention_continuation,
};

let client = Client::new(ClientConfig::builder("https://database.example.com", token)
    .max_response_bytes(131072).build()?)?;
let request = RetentionGenerationsRequest { limit: 32, ..Default::default() };
let first = client.retention_generations(&request).await?;
if let Some(position) = first.continuation {
    let next = RetentionGenerationsRequest {
        continuation: Some(encode_retention_continuation(&position)?),
        ..request
    };
    let second = client.retention_generations(&next).await?;
    // 本例只读取一次下一页；若继续遍历，调用方显式设置总页/行/工作/时间界。
}
let metadata = client.retention_generation(7, RetentionReadRequest::default()).await?;
let health = client.retention_health(RetentionReadRequest::default()).await?;
```

`*_with_options`可传入RequestOptions，网络timeout不得延长配置；它与服务端
deadline_ms是两个不同上限。列表在流读取前收紧为maximum_output_bytes，
get/health收紧到2048B；均受配置上限约束，并在注入Transport返回后复核。
严格typed response违约为Protocol；409保留原ServerError，不隐式重开目录。

## MCP管理读取

默认工具不包含全局管理读取，需为专用system/retention.read凭据显式配置：

```bash
cognivium-mcp --base-url https://database.example.com \
  --tools cognivium_retention_generations,cognivium_retention_generation,cognivium_retention_health
```

token只由受保护环境注入；工具开启不能替代服务端权限。list参数为上述
分页字段的平面对象，health接受`deadline_ms`，get参数例如
`{"generation":"7","deadline_ms":1000}`，不接受tenant/subject/origin覆盖。

输出metadata/health的所有u64及page revision使用精确十进制字符串；examined
仍是小整数。`continuation`为字符串或null，直接原样放入下一次list参数，
不要解析后按浮点数重编码。空rows不是末页。schema从tools/list获取，错误
继续通过原稳定code/retryable/trace脱敏返回，409不会自动重新扫描。完整MCP
结果（含content与structuredContent）仍受配置上限，可能拒绝HTTP可容纳的页。

## Python与TypeScript

Python的同步Client和AsyncClient均提供`retention_generations`、
`retention_generation`和`retention_health`；请求模型分别为
`RetentionGenerationsRequest`与`RetentionReadRequest`。TypeScript使用相同
camelCase方法及请求字段。所有返回u64分别为Python int与TypeScript bigint，
后者向Agent序列化时显式转为十进制字符串。

两者的`page.continuation`均为不透明字符串或None/null，可直接放入下一页
请求；保持state筛选一致，不因空rows结束。SDK验证闭合字段、排序、额度和
revision/epoch/位置推进，不验证MAC，不隐式重试或全部收集。409为原ServerError，
`timeout`/`timeoutMs`只收紧网络期限，不混同服务deadline_ms/deadlineMs。
传输前收紧字节预算，并在自定义Transport返回后、协议/JSON解析前复核。
示例见[Python](../sdk/python/README.md)及[TypeScript](../sdk/typescript/README.md)。

## Go与Java

Go使用`RetentionGenerations(ctx, request)`、`RetentionGeneration(ctx, id, request)`
及`RetentionHealth(ctx, request)`，可选对应WithOptions；所有u64为uint64。
请求nil用默认值，非nil须完整有效，建议先取Default函数再修改。
续页时只原样赋值`request.Continuation = *page.Continuation`并保持State。

Java使用`retentionGenerations(request)`、`retentionGeneration(id, request)`
及`retentionHealth(request)`，可追加RequestOptions。所有u64为BigInteger，
generation也可传规范十进制字符串；immutable请求从defaults组合with方法。
以下是在已有客户端上的一次显式续页，不是无界目录遍历：

```java
RetentionGenerationsRequest request = RetentionGenerationsRequest.defaults().withLimit(32);
RetentionGenerationsResponse first = client.retentionGenerations(request);
if (first.continuation() != null) {
    RetentionGenerationsResponse second =
        client.retentionGenerations(request.withContinuation(first.continuation()));
}
RetentionGenerationMetadata metadata = client.retentionGeneration("7", null);
RetentionHealthResponse health = client.retentionHealth(null);
```

Go空Continuation表示无续页，Java使用null。返回页的空rows不是结束；
Continuation/continuation为nil/null才代表末页。两者均校验闭合字段、排序、
filter/work/行数及revision/epoch/位置，不认证MAC，不隐式重试。
get/health响应cap2048；list采用request预算与配置最小值。409沿用APIError/
ApiException，取消/总网络timeout与服务工作deadline分开。

## 验收边界

26项新增（含真实daemon重启E2E）及107项相关回归通过，见
[公开读取验证](RETENTION_PUBLIC_READ_VERIFICATION.md)。当前分支未合入主线。
Rust/MCP新增20与相关44唯一用例通过，含真实Client/MCP到daemon及重启
续页拒绝，详见[客户端验证](RETENTION_CLIENT_MCP_VERIFICATION.md)。
Python sync/async与TypeScript新增读取及真实重启专项已通过，见
[语言SDK验证](RETENTION_LANGUAGE_SDK_VERIFICATION.md)。Go/Java新增读取、
实际重启及162不同列项已专项通过，见[Go/Java验证](RETENTION_GO_JAVA_VERIFICATION.md)。
全生命周期写操作、历史常驻预算/Ready恢复、新组合L3、双原生、
物理HDD/性能/安全长稳等生产门禁仍开放，execution_ready=false。

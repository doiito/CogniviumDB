# Retention公共目录读取

当前提供Engine与HTTP只读控制接口，使用[OpenAPI](openapi.yaml)中的严格
请求/响应合同。完整生命周期写接口及客户端易用封装仍在开发；读取可用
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
- JSON整数可达u64最大值；JavaScript不得静默舍入generation、revision
  或commit。SDK将复用既有精度拒绝合同；其 typed 接线尚未交付。

请求、页面和输出body共享每数据库上限1MiB的读取池（同时受process父预算
限制）。正在发送/排队及被克隆的Bytes仍收费，最后body owner释放后才
归还；限流不是RSS或磁盘删除证明。响应使用no-store和精确Content-Length。

嵌入式Rust使用`Database::retention_generations`、`retention_generation`及
`retention_health`；前者接收可信`RetentionReadScope`和累计ResourceBudget，
请求deadline只收紧已有期限，不重置工作/I/O额度。Scope不是认证凭据，
宿主负责信任边界；HTTP只在真正鉴权及system校验通过后构造Scope。
返回页拥有reservation，`view()`只借用rows；不得丢弃费用后复制输出。

## 验收边界

26项新增（含真实daemon重启E2E）及107项相关回归通过，见
[公开读取验证](RETENTION_PUBLIC_READ_VERIFICATION.md)。当前分支未合入主线。
SDK/MCP、全生命周期写操作、历史常驻预算/Ready恢复、新组合L3、双原生、
物理HDD/性能/安全长稳等生产门禁仍开放，execution_ready=false。

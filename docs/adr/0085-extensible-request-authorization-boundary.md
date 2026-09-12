# ADR-0085：可扩展请求认证与能力授权边界

- 状态：Implemented（第一阶段静态 provider）；远程身份、行级策略、KMS、外部不可变审计与原生 ARM64 门禁开放
- 日期：2026-09-12
- 关联：通用 Agent 知识数据库安全与合规要求、ADR-0012、0031、0077；HTTP API、QueryContext、索引管理与审计边界

## 背景与问题

当前 HTTP 服务把静态 bearer key 映射为 tenant，业务处理器再把 tenant 传给 Engine。该机制能隔离常规租户数据，Engine 也会对索引管理执行 `system` 身份复核，但它不能表达调用主体、角色、具体能力、用途、工作区、资源域、有效期或策略代次；新增端点只能重复“拿 tenant”而无法在编译期声明权限。认证还发生在 handler 内，带 JSON body 的请求可能先完成 body 提取和反序列化再被拒绝，不满足低成本拒绝与统一拒绝顺序。

生产边界必须同时避免两种错误：一是把所有 bearer key 视作租户所有者，二是把 API gateway 的判定误作数据库权威。认证提供者、授权策略和数据库对象可见性需要分层；API 层负责在读取 body 或调用 Engine 前拒绝不具备端点能力的主体，Engine 继续根据 token 导出的 tenant、MVCC、资源状态以及管理不变量做最终复核。索引、查询、存储和 SDK 不能依赖某一种 token 格式。

本 ADR 冻结第一阶段的进程内 SPI、静态配置兼容格式、拒绝顺序和测试门禁。mTLS/OIDC 验证器、分布式策略服务、行级关系授权、KMS 加密和外部不可变审计分别需要后续设计和证据，不因本 ADR 被记为完成。

## 威胁模型与信任边界

- bearer token、用途和工作区 header 均来自不可信网络；不得从 request body、query string 或客户端提交的 tenant 字段取得身份。
- 静态 token 配置属于服务端 secret source。进程只保存 token 的 BLAKE3 摘要，`Debug`、日志、错误、指标和 panic 文本不得包含 token、完整摘要或配置原文。
- API 授权只能缩小请求权限，不能扩大 Engine 权限。tenant 始终由认证结果注入；handler 不接受 tenant header 覆盖。
- 所有对象读取仍由 Engine 在固定 snapshot 上复核 tenant、时态、deleted/status 和完整 predicate。索引只返回候选，不能声明已完成 ACL。
- 健康存活与就绪端点不泄露租户数据并保持匿名可用；metrics、audit 和全部 `/v1` 业务路由受保护。未知业务路由不因分类遗漏而获得权限。
- token 摘要比较遍历全部固定配置项且不在首个匹配处提前返回；重复 token 摘要在启动时拒绝。该措施降低本地比较时序差异，但不把普通 bearer token 宣称为抗离线猜测的密码存储。

## 决策

### 1. 认证与授权 SPI

API 模块新增对象安全、线程安全的 `AuthorizationProvider`：

```text
authenticate(Credential, RequestSecurityContext, now_ms)
    -> AuthorizedPrincipal | AuthenticationFailure
policy_generation() -> u64
```

`Credential` 只携带经严格语法和长度校验的 bearer bytes。`RequestSecurityContext` 携带端点声明的 action、可选 purpose、workspace 和资源域，不携带 request body。provider 返回不可变 `AuthorizedPrincipal`：tenant、subject、roles、capabilities、约束、token 时间窗、provider/policy generation，以及由规范化非秘密字段计算的 security-context digest。

provider 负责“凭证有效且策略允许”这一组合判断，并区分稳定的 authentication 与 authorization 原因类别；HTTP 对外仍只返回有限的 `UNAUTHORIZED`/`FORBIDDEN`，不暴露 key 是否存在、哪项 role 命中或策略内部结构。内部 reason code 进入有界计数和结构化日志。

`router_with_authorizer` 接受 `Arc<dyn AuthorizationProvider>`。现有 `router(Database, ApiKeys, limit)` 保持为兼容构造器，并把 `ApiKeys` 包装为内置静态 provider。未来 mTLS workload identity、短期签名 token 或远程策略 provider 只实现 SPI，不修改 handler、Engine、query planner 或 wire model。

### 2. Action、角色与 capability 的交集

端点不使用模糊的 read/write boolean。第一阶段定义稳定的内部 action 集合：

```text
metrics.read
knowledge.read / knowledge.write
schema.read / schema.manage
semantic.read / semantic.write
resource.read / resource.write
memory.read / memory.write
provenance.read / provenance.write
receipt.read / receipt.write
event.read / event.ack
query.execute / retrieval.execute
index.read / index.manage
audit.read
```

每个受保护 handler 的第一个业务 extractor 必须在源码中声明恰好一个 action。macro 只生成薄 extractor，不隐藏 route→action 映射；新增 route 缺少授权 extractor 时由结构门禁失败。认证/授权 extractor 是 `FromRequestParts`，必须位于唯一 body extractor 之前，因此无权请求不会读取或反序列化 body。

内置角色只是 capability 集合的模板：`reader`、`writer`、`schema_admin`、`index_admin`、`auditor`、`operator`、`owner`。最终权限为角色展开集合与 token 显式 capability allowlist 的交集；显式 deny 优先于 allow。配置未声明 allowlist 时使用角色模板，不允许空角色隐式升级为 owner。`index.manage` 通过 API 层后仍必须满足 Engine 当前的 system 管理身份约束；本 ADR 不删除该复核，也不把普通租户的 `index_admin` 解释为全局管理员。

action 名和 role 名是配置协议，不按枚举序号持久化或上线。未知、重复、冲突或大小写非规范的值在启动时 fail closed。

### 3. Capability 约束

静态 provider 支持以下约束，它们与 action capability 同时满足才授权：

- `not_before_ms` 与 `expires_at_ms`：半开区间 `[not_before, expires_at)`，缺省分别为无下界/无上界；反向或溢出配置拒绝启动。
- `purposes`：token 声明后，请求必须携带规范化 `X-Cognivium-Purpose` 且精确命中；未声明时请求可不带，携带值仍纳入 security context。
- `workspaces`：规则同 purpose，header 为 `X-Cognivium-Workspace`。
- `resources`：只允许端点预先声明的稳定资源域，如 `knowledge`、`schema`、`resource`、`memory`、`event`、`index`、`audit`；不是用户可伪造的对象 ID。
- `tenant`：必须是 provider 配置的单一 tenant。跨 tenant token 与通配 tenant 不进入第一阶段。

purpose/workspace/subject/tenant/role/capability/resource 均使用长度上限、UTF-8 和规范字符集；header 重复、无效 UTF-8、空值或超限均拒绝。资源对象 ID 级和关系级 ABAC 后续在 QueryContext/Engine authority 中实现，不能用本阶段资源域约束冒充。

### 4. 静态配置与兼容

已有逗号分隔的 `key=tenant` 保持有效，并明确解释为兼容 `owner` 身份；subject 从 token 摘要导出的非秘密短标识生成，token 本身不保存。该兼容只为无停机升级，部署验证会告警 `legacy_owner_entries > 0`，正式最小权限门禁要求迁移到扩展格式。

扩展记录采用单行、无引号、无转义的确定性语法：

```text
key=tenant|subject=service-a|roles=reader+writer|allow=query.execute+knowledge.write|deny=audit.read|purposes=rag+verify|workspaces=prod|resources=knowledge+query|not_before_ms=...|expires_at_ms=...|policy_generation=...
```

逗号分隔记录，竖线分隔字段，加号分隔集合；因此扩展 key/值禁止这些保留字符。第一个字段必须是 `key=tenant`，其余使用唯一命名字段。配置 parser 对未知字段、重复字段、空集合成员、重复 key、无 role 且无 allow、过期启动配置、非法 tenant/subject/header value 和 generation 冲突全部报稳定 `INVALID_INPUT`，不做宽松忽略。

所有记录使用同一非零 `policy_generation`；缺省 generation 为 1。热更新只有在新 provider 完整解析后以 `Arc` 原子替换，并递增 generation；本 ADR 第一实现可以只支持启动加载，但 SPI 和 cache key 不允许省略 generation。

### 5. QueryContext 与缓存隔离

`AuthorizedPrincipal` 生成规范化 `AuthorizationContextKey`：

```text
provider_id
+ policy_generation
+ tenant
+ subject
+ effective capability set
+ purpose/workspace
+ resource constraints
+ token time-window class
```

它以 canonical length-prefixed bytes 计算 BLAKE3 digest，不能使用 Rust `Hash`、map 遍历顺序、native endian 或 `Debug` 文本。相同安全上下文跨 x86-64/ARM64 得到相同 digest；任何 policy generation、tenant、subject、能力或约束变化必须改变 digest。

第一阶段 handler 把 principal 的 tenant 作为唯一 Engine tenant，并在调用前完成 action 校验。后续 prepared-plan/result cache 接入时，cache key 必须包含该 digest；若缓存实现尚不能携带它，则受策略影响的结果禁止跨请求复用。当前实现不得宣称已完成行级 policy rewrite。

### 6. 拒绝顺序、错误与副作用

请求处理顺序固定为：

1. 协议版本校验；
2. route 已声明的 credential 提取与认证；
3. token 时间窗、action、deny、purpose、workspace、resource 域授权；
4. content type/body size/body JSON 提取；
5. 幂等键与业务参数校验；
6. Engine 权威复核与事务。

第 1～3 步失败不读取 body、不调用 Database、不分配与 body 大小成比例的内存、不写幂等记录/outbox/audit 业务行。401 响应携带规范 `WWW-Authenticate: Bearer`，401/403 都使用稳定 error envelope、protocol response header、`Cache-Control: no-store`，且不回显内部 reason。

认证失败只记录 request/trace、action、provider、reason category，不记录 token、Authorization header、tenant guess、purpose 原值或 workspace 原值。已认证后的授权失败可记录 tenant/subject 的有界摘要与 action。日志失败不得改变授权决定。

### 7. 可观测性与资源治理

authorizer 维护饱和原子计数：attempts、authenticated、authorized、unauthorized、forbidden、expired、constraint_denied、configuration_generation。读取计数不持有 provider secret 锁，指标 label 不含 tenant、subject、purpose、workspace 或 token，避免高基数和隐私泄露。

`/metrics` 自身要求 `metrics.read`，并在保持既有数据库指标字段兼容的前提下增加有界 `authorization` 子对象；健康端点不暴露这些计数。provider 每次调用的配置扫描、集合数和字段长度都有启动上限，请求路径不做网络 I/O、不读取磁盘、不按用户输入创建无界 cache。

远程 provider 的 latency、circuit breaker、decision cache、撤销传播和故障策略需要单独 ADR。默认故障策略必须 fail closed，不能因策略服务不可用退回兼容 owner。

### 8. 模块边界与文件规模

```text
src/api.rs                  route、handler 与 wire response 组装
src/api/authorization.rs    公共 SPI、principal、action、extractor、错误映射
src/api/static_keys.rs      静态配置 parser、摘要匹配、角色/capability 计算
src/api/authorization_tests.rs
                             parser、矩阵、顺序、缓存键与泄密负测试
```

Engine 不依赖 axum/header/token parser；authorization 模块不依赖 storage/index provider。通用 canonical digest 和字符校验若出现第二个调用方再下沉到 common crate，第一实现不提前创建无语义工具箱。每个源码文件继续尽量小于 3,000 行；结构门禁同时限制 API 主文件继续增长，新增授权逻辑不得回填到 `api.rs`。

## 正确性、安全与兼容门禁

- 对每个受保护 route 自动枚举 method/path/action/resource 域，证明没有业务 route 缺少声明；live/ready 是唯一匿名 allowlist。
- legacy `key=tenant` 的全部既有成功/401/403 E2E 不变；扩展 reader/writer/schema/index/auditor/operator/owner 做允许与拒绝矩阵。
- 缺失、空、重复、错误 scheme、小写 scheme、无效 UTF-8、超长 Authorization、未知 token 和前后空白全部为 401；相同长度未知 token 与有效 token 均扫描全部 entries。
- expired/not-yet-valid、deny-overrides-allow、缺 purpose/workspace、错误约束、错误 resource 域为 403；body 无效且无权限时必须先返回 401/403，而不是 JSON 400/413。
- token tenant 不可被 header/body/query/path 覆盖；两个租户使用相同对象 ID 时不得交叉读取，索引候选和 cache 命中后仍复核 tenant。
- 所有 parser 边界、重复/未知配置、时间边界、计数饱和、并发请求和 provider panic/错误路径不得泄漏 secret 或污染业务状态。
- security-context canonical vector 在 x86-64 与 ARM64、debug/production、不同 map 插入顺序上一致；任一安全字段或 generation 改变均改变 digest。
- Rust/Go/Java/C SDK E2E 增加 401/403、purpose/workspace 和最小 capability 场景；客户端不得记录 bearer token。
- formal architecture gate 阻断单文件超过 3,000 行、缺少 route action、正式第三方参考品牌、产品 unsafe 以及缺失 x86-64/ARM64 双 Tier 构建。

## 性能门禁

授权 benchmark 与服务 E2E 根目录必须位于 `/dev-data` 等持久非 tmpfs 文件系统；纯 CPU microbenchmark 可以不依赖介质，但不得冒充 HDD 结论。使用 1/64/1,024/配置上限 entries，legacy 与扩展约束，命中首/中/末和 miss，至少 30 组交替样本，报告吞吐、P50/P95/P99、CPU、分配和完整原始数组。

功能硬门槛是请求路径无磁盘/网络 I/O、无 token 明文常驻、无 body-before-auth、无高基数 metric。首个静态 provider 发布门槛：64-entry 命中/拒绝 P99 不高于 250 微秒，单次认证固定分配不随 body 大小增长；1,024 entries 只作为容量与退化证据。若线性扫描不能满足目标，只能改为固定时间摘要索引加等价泄漏分析，不能直接用 secret 字符串 map 或降低比较正确性。

授权层不使用自定义 SIMD、`io_uring` 或压缩：该路径没有大块可并行数据或存储 I/O。BLAKE3 可使用其经验证的 x86-64/ARM64 runtime dispatch，portable 结果必须逐字节一致；跨架构性能分别报告，不能以一方代替另一方。

## 实施顺序

1. 独立提交本 ADR，冻结 SPI、action 表、兼容格式、拒绝顺序和门禁。
2. 拆出 authorization/static provider 模块，保持 legacy router/API 行为，增加 provider 注入与 secret-redacted Debug。
3. 给全部 route 接入 action extractor，增加角色、allow/deny、时间与上下文约束，确保授权先于 body。
4. 接入有界 metrics、结构化 reason 与 canonical security-context key；更新 OpenAPI、部署配置和 SDK。
5. 跑单元/属性/并发/HTTP/E2E/性能/双架构门禁，保存 revision、环境、命令、原始数据和摘要；证据不足项继续开放。
6. 后续分别设计 mTLS/OIDC、策略热更新/撤销、QueryContext 行级 ABAC、KMS/加密、外部不可变审计与 break-glass 双人审批。

## 不采用的方案

- 不让每个 handler 自行解析 Authorization 或手写角色字符串；容易遗漏端点并产生不同拒绝顺序。
- 不把 tenant header、JWT 未验证 payload 或 request body 当作身份。
- 不以中间件中的粗粒度 method/path 前缀猜测 action；路由演进时容易漏授权。
- 不在普通查询中只检查 `reader`，也不把 `owner`/`system` 作为长期唯一权限模型。
- 不删除 Engine 的 tenant/管理复核；gateway 不是数据库 authority。
- 不把 API key 的快速摘要误称为密码哈希，也不记录摘要供排障关联。
- 不在尚无 prepared-plan policy key 和行级 rewrite 时声明 ABAC 完成。

## 当前完成判定

第一阶段已在实现 `ff50d1666f3fb7aa8a3e7d65e8a9268992a5ba74` 接入静态 provider、全部 46 个业务 handler 的 action extractor、角色/allow/deny、时间与请求上下文约束、metrics、canonical context digest、结构门禁和 legacy E2E。x86-64 production benchmark 的 64-entry 最慢 batch-mean P99 为 490 ns；完整数据、环境、命令和诚实边界见[请求授权验证记录](../AUTHORIZATION_VERIFICATION.md)。

mTLS/OIDC、热更新与撤销、行级 ABAC/planner rewrite、KMS、外部不可变审计、break-glass、typed SDK context helper、渗透测试和原生 ARM64 证据未完成，组合安全需求继续为 `Partial`。

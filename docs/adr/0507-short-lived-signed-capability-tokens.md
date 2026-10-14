# ADR-0507：短期签名 capability token 与可轮换信任快照

- 日期：2026-10-14；状态：Partial / 内核、provider、daemon来源、客户端合同及Rust/MCP/五语言SDK production E2E已实现
- 承接：原方案23.2、32.3，ADR-0085、ADR-0506
- 范围：标准紧凑JWS验证、本地受信JWK快照、短期claims、能力与上下文约束、热更新、
  有界验证资源和客户端长度合同

## 问题与分层

ADR-0506已经让静态摘要key可从私有文件单调轮换，但静态key本身没有签名、issuer、
audience、签发时间或强制短生命周期，不能满足用户和Agent使用短期token以及capability
token绑定tenant、workspace、purpose、资源和时限的要求。

现有`AuthorizationProvider`、`RequestSecurityContext`和`AuthorizedPrincipal`边界可以
复用；handler、Engine、planner和wire模型不应知道token格式。新实现必须分为三层：

1. 独立safe Rust验证内核，只处理有界JWS/JWK、签名、issuer/audience/time和claims；
2. API provider把已验证claims映射为既有principal、action和上下文约束；
3. daemon控制面读取并轮换完整信任快照，请求路径不读文件、不联网、不等待刷新。

传输TLS/mTLS属于连接级身份、证书链、listener和撤销生命周期；远程OIDC discovery/JWKS
还需要HTTPS、缓存、刷新退避、持久代次和SSRF边界。两者不得塞入本单元的请求provider，
后续分别设计并复用本单元验证内核和ADR-0506快照交换。最终目标范围不因此缩减。

生产实现保持provider-neutral，不绑定或引入完整的第三方IAM/IdP服务栈。只有某项基础能力
无法由现有组件合理满足时，才可单独评估粒度足够小的库；准入必须记录必要性、安全维护状态、
传递依赖与制品体积、许可证、可替换边界以及基准/故障验证。此类库不得把服务端身份产品模型
渗入数据库内核，也不得无理由成为SDK或MCP客户端的运行时依赖。

## 标准输入与信任配置

### 1. Token格式

只接受三个非空段的紧凑JWS。编码必须是无padding的base64url；总credential上限16 KiB，
protected header、payload和signature解码上限分别为4 KiB、12 KiB和1 KiB。禁止未签名
token、detached payload、压缩、`b64=false`、未知`crit`、`jku`、`x5u`和从token指定的
任何网络或文件key来源。

protected header必须含唯一的`alg`、`kid`和`typ=at+jwt`。`kid`为1～128字节token-safe
ASCII。生产注册表首批只启用：

- `EdDSA`：Ed25519，公钥32字节、签名64字节；
- `ES256`：P-256/SHA-256，JWK坐标各32字节，JWS固定宽度签名64字节；
- `RS256`：RSA PKCS#1 v1.5/SHA-256，模数2048～8192位，奇数指数3～2^33-1，
  按验证backend能力校验最小无符号编码，超出范围的key在加载时拒绝。

算法由`SignatureAlgorithmRegistry`按显式allowlist注册；header算法、JWK类型/曲线和本地
issuer allowlist必须三方一致，拒绝算法混淆。新增算法只扩展验证器注册，不修改claims、
provider或handler；production构造器不会加载动态代码或接受配置自定义算法实现。

### 2. Trust snapshot

本地文件是严格JSON envelope `cognivium.authorization-trust.v1`，包含非零
`policy_generation`和1～32个issuer。每个issuer冻结：

- 精确issuer、一个或多个audience；
- 允许算法、最大token生命周期、最大时钟偏差；
- 可授予action的本地capability ceiling；
- workspace/purpose是否为该issuer的必填上下文；
- 可选`minimum_issued_at`紧急撤销水位；
- 一个标准JWK Set。

全快照最多256个key、1 MiB原始JSON。issuer、audience和`(issuer,kid)`必须唯一。JWK只
允许验签用途；`use`若存在必须为`sig`，`key_ops`若存在必须含`verify`且不能含签名或
解密能力。任何私钥成员、未知曲线、弱RSA、证书/URL间接key、重复JSON成员或非规范
base64url均拒绝整个候选。配置错误不部分接受issuer或key。

文件使用ADR-0506相同的绝对UTF-8、非符号链接普通文件、精确`0400/0600`、no-follow
和路径/fd/读取前后身份合同。虽然JWK是公钥，issuer策略和信任根仍是安全配置；daemon
永远不接收token签名私钥。

## Claims与授权语义

### 1. 必需claims

payload必须有唯一且类型精确的`iss`、`sub`、`aud`、`iat`、`exp`、`jti`和
`cognivium`对象；`nbf`可选。时间是非负整数秒，禁止浮点、字符串和溢出。`aud`可以是
单字符串或非空唯一数组，且至少一个值命中本地issuer audience。

`cognivium`包含：

- 单一`tenant`；
- 非空唯一`capabilities`和`resources`；
- 可选非空唯一`workspaces`、`purposes`。

标识符沿用现有有界校验；集合有固定项数与总字节上限。capability必须是已知`Action`，
resource必须是已知action domain。token capability先与issuer ceiling求交；请求action
还必须同时存在于token capability，且其domain存在于resources。求交后为空或token试图
越过ceiling均失败关闭，不静默降权掩盖错误签发。

若workspaces/purposes非空，请求必须携带对应header且命中；issuer策略要求某上下文时，
claims和请求两侧都必须存在。tenant只来自签名claims，不接受header、query或body覆盖。

### 2. 时间与撤销

`iat < exp`且`exp-iat`不得超过issuer最大生命周期；production最大允许值为1小时，推荐
默认15分钟。`iat`不能超出允许时钟偏差的未来；`nbf`若存在必须不早于`iat`且早于`exp`。
每次请求（包括缓存命中）都重新检查`nbf/exp`，边界采用半开区间。`iat`早于issuer
`minimum_issued_at`的token视为已撤销。

信任快照generation是principal的`policy_generation`。key删除、issuer ceiling收紧或
撤销水位推进必须以更高generation整体发布；双人审批因此不能组合两个信任代次。JWK重叠
允许平滑换钥，但旧key是否保留是显式配置决定，不按`kid`猜测宽限。

### 3. 安全上下文摘要

签名token使用独立domain tag，摘要包含provider generation、trust snapshot摘要、issuer、
tenant、subject、有效capability、完整约束集合、`iat/nbf/exp`和本次请求的action/domain/
purpose/workspace；不包含原token、signature、JWK、`jti`原文或其可逆表示。不同安全语义
不能共享plan/审批上下文；日志和Debug不得输出token、claims全文、token/JWK摘要或subject
之外的敏感字段。

## 有界性能与抗滥用

签名验证是CPU放大点，不能让任意无效token形成无界并发。provider包含：

- 固定分片、固定槽位的成功验证缓存；只保存token BLAKE3索引和有界已验证claims，不保存
  原token，默认4096项；每次命中仍检查时间和请求约束；provider交换自然丢弃旧缓存；
- 原子并发验签permit，默认64、范围1～1024；无排队，耗尽立即返回可重试provider
  unavailable并进入低基数指标；
- 只缓存完整签名和claims验证成功的结果，失败不缓存；每个分片的查找/替换有固定上界，
  锁中毒失败关闭；
- `AuthorizationMetrics`增加签名验证、缓存命中和验签过载计数，reload聚合不回退。

缓存不得改变拒绝原因、有效期、generation、context digest或双审批结果。性能基准按
EdDSA/ES256/RS256分别测valid hit、valid miss、invalid signature和过载，报告吞吐、线程
CPU、P50/P95/P99及缓存内存；SIMD由经过审计的密码学backend选择，不自写密码学SIMD。

## 模块与配置

```text
crates/auth-token/
  src/lib.rs                 public verifier facade and bounded types
  src/json.rs                duplicate-safe bounded JSON
  src/jws.rs                 compact framing and protected header
  src/trust.rs               strict trust snapshot and issuer/key policy
  src/claims.rs              issuer/audience/time/capability validation
  src/algorithm.rs           extensible compiled algorithm registry

src/api/signed_tokens.rs     AuthorizationProvider adapter, cache, permits, metrics
src/api/signed_tokens/tests.rs  provider, cache, concurrency and reload contracts
src/bin/cogniviumd/
  authorization_source.rs   provider-neutral file source and reload state machine
  signed_token_options.rs   CLI/trust snapshot preparation
```

现有`authorization_reload.rs`拆为provider-neutral来源与静态key codec，禁止复制第二套轮询
状态机。所有文件保持小于3,000行，目标是每个新模块远低于1,000行。

`serve`新增`--signed-token-trust-file`/
`COGNIVIUM_SIGNED_TOKEN_TRUST_FILE`，与`--api-keys`和`--api-keys-file`三者严格唯一。
新增通用`--authorization-reload-interval-ms`；旧API key轮询选项作为兼容别名，二者同时出现
拒绝。初始trust在开库/监听前完整验证；后续同内容只恢复，更高generation才发布，错误候选
使新请求失败关闭，语义与ADR-0506一致。

daemon接线细节如下，按此边界实施：

- `authorization_codec.rs`定义object-safe `AuthorizationCodec`，只负责固定label、最大文件
  字节、文本读取策略和`decode`，输出`PreparedProvider { authorizer, legacy_owner_entries }`。
  静态key与签名trust分别实现codec；签名codec只装载production算法注册表、默认有界缓存/
  permit和一个跨代共享指标sink，不接受配置指定的动态算法或签名私钥。
- `authorization_source.rs`由原轮询模块移动/重构，持有路径、codec、最后良好文件身份与
  内容摘要；唯一状态机只操作完整provider，不知道API key或JWK字段。同内容恢复不重建
  provider，更高代发布才替换并重置缓存。初始来源匹配和区间校验同时在CLI和prepare复核。
- `shared/secret_file.rs`增加私有JSON文本入口，复用同一个权限/no-follow/身份/字节读取
  实现；JSON入口只额外允许TAB/CR/LF，最后由严格trust parser解释。原单行配置与单token
  入口保持原拒绝合同；所有snapshot Debug隐藏文本。
- 新旧轮询参数使用两个互斥的可选CLI字段，统一解析为默认1000毫秒；不能通过两个默认值
  覆盖显式设置。CLI/环境来源互斥，内联静态key继续不热更新，managed replica复用相同
  authorizer控制器。
- L1覆盖三来源所有缺失/两两/三方冲突、参数上下界/别名、pretty JSON/控制字符/权限/
  链接/读取竞态，以及真实Ed25519 trust解析。L2的同一轮询任务验证N→N+1 key删除、
  非单调/破损/缺失失败关闭、同字节恢复、更高代恢复、跨代累计指标和shutdown abort。
  新codec的业务HTTP效果在长度合同接线后做production E2E，不以provider直接调用替代。

HTTP主凭证和审批凭证统一允许8～16,384个token-safe ASCII字节。静态API key本身仍保持
512字节上限；长度放宽只让签名token能到达provider。Rust、Python、TypeScript、Go、Java
和MCP客户端的主/审批token校验、敏感header标记与Debug脱敏必须一致。

## 实施顺序

1. 建立独立crate、严格JSON/JWS/JWK/claims和三算法注册表，先完成golden/负例/fuzz种子；
2. 实现provider、固定缓存、验签permit、metrics和与双审批/上下文摘要的组合测试；
3. 将daemon轮询重构为provider-neutral source，接入trust文件及严格CLI唯一性；
4. 对齐HTTP与五语言SDK/MCP的16 KiB主/审批凭证合同；
5. 完成真实production daemon签发/过期/换钥/撤销/坏文件恢复/重启/脱敏E2E；
6. 执行L2、strict Clippy、默认构建、规定GCC ARM64交叉、密码算法基准和一次稳定L3。

每一步先保持上一层合同可独立测试，再接下一层；不得用完整集成测试替代解析器和密码负例。

## 当前实施进度

独立`cognivium-auth-token` crate已经实现严格重复成员检测和结构/字节上限、紧凑JWS framing、
trust snapshot与issuer policy、Ed25519/P-256/RSA-2048～8192验签、issuer/audience/time/
撤销水位/capability ceiling和请求上下文约束。生产算法注册表只装载编译期实现，自定义注册表
测试证明新增算法不修改claims和trust层；所有key类型的`Debug`都不输出key material，验证器
不接收私钥成员。

确定性测试覆盖三算法有效签名和逐算法bit flip/未知kid、alg混淆、错kty/curve、弱RSA、
非规范base64url、危险`key_ops`、重复JSON、claims类型/集合/时间/撤销/ceiling及请求约束，
当前18项全部通过，JSON深度/节点预算在反序列化每个value前执行，避免先构造超预算树。
RSA测试使用公开标识的固定测试密钥和已有密码学backend签发，未增加另一个RSA实现依赖。
默认关闭的窄fuzz harness直接调用生产JSON/JWS/trust解析器，独立fuzz
workspace target与三份初始语料已编译；coverage-guided campaign及其长期双原生证据尚未执行，
不能由harness编译替代。

`SignedTokenProvider`已经实现已知Action/domain词表映射、默认4,096槽/16分片的固定直接映射
缓存、默认64个无排队验签permit、完整约束与时间重校验和安全上下文摘要。缓存只保存token
BLAKE3索引及`Arc`已验证结果，命中在锁中只克隆引用；签名成功但词表非法的结果不入缓存。
缓存结果绑定原始trust摘要与generation，不能被另一个同代次快照复用；过期项被移除，每次
命中仍检查时间与请求约束。provider检查Action与固定domain映射，拒绝调用方的错误组合。

共享`SignedTokenMetricSink`累计verification attempts/cache hits/overloads，并通过
`ReloadableAuthorizer`当前provider导出；daemon codec必须给新旧provider传同一个sink，
因此在途旧lease结束后仍保留累计计数。provider 11项合同已通过，包括真实Ed25519生产注册表、
缓存/无缓存oracle、过期、固定容量、过载、锁中毒、摘要与跨代指标。相关API组合一次执行
141通过/5失败/26ignored，5个Retention构建/调度期限失败未关闭，因此完整L2未通过；
原失败隔离成功不覆盖组合失败，见[验证记录](../AUTHORIZATION_SIGNED_TOKEN_VERIFICATION.md)。
规定GCC ARM64全workspace/all-targets/all-features交叉检查通过，仅证明可编译。

daemon来源已经按先行细节设计实现：两个codec共享唯一轮询状态机与私有文件读取，新增三方
CLI互斥、通用轮询参数及旧参数互斥兼容入口；签名codec跨代复用同一个指标sink。完整daemon
39项通过，包含真实Ed25519来源轮询的overlap/delete、非单调/破损/缺失失败关闭、原字节/
更高代恢复、撤销水位和任务取消；普通/全特性strict通过。首次路径接线错误与原默认测试
特性条件缺失已保留并局部修正，未重跑原172项API组合，见
[来源验证](../AUTHORIZATION_SIGNED_TOKEN_SOURCE_VERIFICATION.md)。

HTTP与五语言客户端长度合同已经由ADR-0508 A/B关闭，包含共享oracle、精确16 KiB双
header、Python/TypeScript删除保留helper和全客户端SDK门禁，见
[验证记录](../AUTHORIZATION_BEARER_SDK_VERIFICATION.md)。MCP审批来源由ADR-0508 C关闭；
Rust/MCP签名token双审批production E2E由[ADR-0510](0510-signed-dual-approval-production-e2e.md)
关闭，包含单provider lease、真实删除记录、重试、重启、换钥/撤销和秘密扫描；五语言SDK
组合再由[ADR-0511](0511-five-language-signed-governance-e2e.md)关闭。算法性能和双原生运行仍按
下列门禁保持开放。daemon源采用
provider-neutral codec选择读取语义：
静态key继续单行无控制字符合同；trust JSON允许JSON规定的空白，由严格解析器检查完整文本。
两种codec共享私有文件的no-follow/权限/读取前后身份验证与唯一轮询状态机，不能通过放宽
所有secret文件的文本校验来接入多行JSON。

TypeScript审批凭证选项/端点与Python治理helper已经补齐；MCP已按ADR-0508 C使用私有审批
来源与调用边界，并按ADR-0510通过真实production daemon签名双审批。ADR-0511另以六条隔离
执行通道、独立三凭据和中点重启完成五语言SDK组合；两份证据不相互冒充未覆盖范围。

## 验收门禁

1. 对每种算法覆盖有效签名、bit flip、错alg/kty/curve/kid、弱RSA、非规范编码和算法混淆；
2. 覆盖重复JSON成员、深度/数量/大小上限、所有claims类型错误、audience、时间边界、ceiling、
   tenant/resource/workspace/purpose和`minimum_issued_at`；
3. 缓存hit/miss结果逐项与无缓存oracle一致，过期不从缓存复活；并发permit、锁错误和随机
   无效token保持有界，metrics不泄露高基数值；
4. generation单调、坏trust失败关闭、同内容恢复、key overlap/delete、在途旧snapshot和
   双人审批跨代拒绝；静态API key兼容路径不变；
5. 所有受保护handler继续pre-body授权；401/403/503、ready/live和no-store合同不变；
6. 五语言SDK和MCP接受16 KiB主/审批token、拒绝超限/控制字符，任何异常和Debug不泄密；
7. production E2E必须消费摘要绑定制品，在持久非tmpfs目录验证签发、过期、轮换、撤销、
   故障恢复、重启和日志扫描；
8. x86-64与ARM64交叉必须通过；原生双架构、远程OIDC、TLS/mTLS及全安全组合未完成前不得
   宣称全产品生产就绪。

## 后续边界

下一安全单元在本内核上实现远程OIDC：issuer只来自管理员allowlist，HTTPS无重定向、严格
discovery issuer/JWKS URI、响应与deadline上限、合并刷新、unknown-kid不触发同步网络、
持久缓存和单调代次。再下一单元实现TLS 1.3/mTLS workload identity、证书链/SAN/SPIFFE
映射、吊销/轮换和listener drain。对象/关系级ABAC与planner rewrite、KMS/envelope
encryption、外部不可变审计及break-glass仍分别设计，不能由签名token冒充完成。

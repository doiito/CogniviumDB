# ADR-0512：有界远程 OIDC Discovery 与 JWKS 授权来源

- 日期：2026-10-14；状态：Partially implemented / daemon scoped and maximum-scale gates passed
- 承接：ADR-0506、ADR-0507、ADR-0510、ADR-0511
- 范围：管理员显式准入的 OIDC issuer、Discovery/JWKS 获取、耐久缓存、后台刷新和授权快照发布
- 不改变：token 签发、登录/授权流程、数据库格式、业务 HTTP 协议、SDK API 或请求路径验签语义

## 问题与结论

当前 `cognivium.authorization-trust.v1` 以私有本地文件交付 issuer policy 和公钥，已经具备严格
JWS/JWK/claims 校验、短生命周期、audience、capability ceiling、请求约束、不可变 provider lease
和单调热更新。生产部署仍缺少从管理员准入的远程身份提供方安全取得轮换公钥的能力。

实现远程 OIDC 有价值，但范围必须保持为“授权公钥来源”，而不是在数据库进程中实现身份系统：

1. 只接收管理员私有配置中逐项列出的 issuer，不做 WebFinger、动态客户端注册、授权码、token、
   user-info、登出或浏览器流程；
2. 只读取 OpenID Connect Discovery 的 `issuer` 和 `jwks_uri`，其余 metadata 不进入信任决策；
3. 复用现有 `TrustSnapshot` 和 `SignedTokenProvider`，不新增第二套 JWT/JWK 验证实现；
4. token 请求路径不联网。未知 `kid`、错误签名和无效 claims 只产生稳定拒绝，不触发同步刷新；
5. 不引入完整 IAM/IdP 服务或客户端认证框架。新增依赖必须是职责单一、可替换、许可证与供应链门禁
   均可审计的基础库；已有锁定 HTTP/TLS、JSON、摘要和文件能力足够时不再增加依赖。

Discovery issuer 必须与配置值逐字节相同；`jwks_uri` 必须为 HTTPS，并与配置的精确 URI相同，
或在未配置精确 URI 时与 issuer 同 origin。该约束落实
[OpenID Connect Discovery 1.0](https://openid.net/specs/openid-connect-discovery-1_0.html)和
[RFC 8414](https://www.rfc-editor.org/rfc/rfc8414.html)的 issuer/metadata 绑定，并以
[RFC 8725](https://www.rfc-editor.org/rfc/rfc8725.html)的算法、issuer 和 audience 校验要求作为
现有验签内核的安全基线。条件重验证只使用
[RFC 9111](https://www.rfc-editor.org/rfc/rfc9111.html)定义的 ETag/`If-None-Match`语义。

## 模块边界

新增独立 safe Rust crate `cognivium-oidc-jwks`，禁止依赖 Engine、Storage、HTTP API 或 daemon：

| 模块 | 单一职责 | 禁止承担 |
|---|---|---|
| `config` | 严格解析策略/传输配置、URL 与上限，生成语义摘要 | 网络、文件发布、JWT 验签 |
| `discovery` | 严格解析并绑定 `issuer`/`jwks_uri` | 接受授权端点等无关 metadata |
| `fetch` | object-safe `OidcFetch` SPI、请求/响应 DTO 与 production HTTPS adapter | provider 发布、token 驱动刷新 |
| `refresh` | 单飞状态机、条件请求、到期与退避、全 issuer 原子候选 | 请求路径联网、部分 issuer 发布 |
| `cache` | 双槽耐久代次账本、摘要链、0600/0700 与崩溃恢复 | 信任未验证远程字节 |
| `compose` | 把本地 policy 与已验证公钥组成现有严格 trust envelope | 自建 JWK/claims 验证器 |
| `metrics` | 低基数计数和状态快照 | issuer、URI、`kid`、token 标签 |

daemon 只负责 CLI 私有路径、把 crate 输出的 `TrustSnapshot` 转成现有 provider、将候选交给
`ReloadableAuthorizer`，以及启动唯一后台任务。远程来源与 inline API key、本地 API key 文件、本地
signed trust 文件严格四选一。各源保持独立解析器，不向现有通用文件轮询器塞入网络状态。

生产实现继续 `#![forbid(unsafe_code)]`。每个源文件尽量不超过 3,000 行；配置、传输、缓存、状态机、
组合器、错误、指标及测试夹具分别成文件。

## 配置合同

私有 JSON 格式固定为 `cognivium.authorization-oidc.v1`，最大 1 MiB、最大 32 个 issuer，拒绝重复
键、未知字段、控制字符、重复 issuer 和零值。授权语义与运行策略分离：

- `policy_epoch`：管理员非零单调 epoch；issuer policy 变化时必须严格增加；
- 每个 issuer：精确 `issuer`、可选精确 `jwks_uri`、audiences、允许算法、最大 token 生命周期、
  时钟偏差、capability ceiling、workspace/purpose 要求及可选 `minimum_issued_at`；
- refresh：最小/最大刷新周期、最大错误陈旧窗口、连接/整请求 deadline、退避和最大并行数；
- failure backoff：初始毫秒、最大秒数和 0～25% 确定性抖动显式配置；退避按失败次数指数增长、
  不超过本地上限，也绝不能越过陈旧 deadline；
- network：默认仅允许公共地址；私网身份服务必须由管理员显式打开 private-address scope；测试中的
  loopback 也必须显式打开。可选额外根 CA 来自另一个绝对、非链接、私有且有界的 PEM 文件；
- cache：使用独立绝对目录。目录必须是非链接 0700，槽文件必须是非链接 0600。

issuer 是 HTTPS URL，禁止 user-info、query、fragment、非默认语义端口漂移和非规范编码；允许
OIDC 定义的 issuer path。Discovery URL 只按 OIDC 规则从 issuer 派生，不能由远程 token、claims
或响应重定向。`jwks_uri` 禁止 user-info、fragment；query 缺省拒绝，只有管理员精确配置同一 URI
时才可接受。

配置语义摘要覆盖所有会影响授权结果的 policy 字段；timeout、refresh interval 等运行参数单独
摘要，不伪造授权代次。配置变更先严格解析全部 issuer，再一次性采用；不允许保留旧 policy 与新
transport 的混合状态。

## HTTPS、DNS 与响应边界

production adapter 使用项目已经锁定的 Rust TLS HTTP 能力，并强制：

- TLS 1.3、系统可信根加可选私有根、证书主机名验证；禁止明文降级；
- redirect 为 none，禁用环境代理，`Accept-Encoding: identity`，不发送 Authorization/Cookie；
- 每轮解析主机后先检查所有地址。默认拒绝 unspecified、loopback、private、link-local、multicast、
  documentation、benchmark、共享地址及 IPv4-mapped 绕过；显式 private scope 仍拒绝
  unspecified/multicast，并把实际连接固定到本轮已检查的地址集合以防 DNS 重绑定；
- connect 和完整请求各有非零上限；每 issuer 同时最多一个请求，全部 issuer 并发受总 permit 限制；
- Discovery body 最大 64 KiB，JWKS 最大 1 MiB；先检查 `Content-Length`，再逐块有界读取；拒绝
  非 identity `Content-Encoding`、超限 header/ETag、非 JSON content type、尾随数据和重复 JSON key；
- 只接受 200 或有既存匹配缓存时的 304。3xx、认证挑战、partial content、204 和其他状态均失败；
- ETag 是最长 512 字节的合法实体标签，只作为条件请求 validator，不能成为信任或 generation；
  `Cache-Control: max-age/no-cache`只决定下次重验证时间并被本地最小/最大周期夹紧；`no-store`
  与必须耐久缓存的生产合同冲突，拒绝该来源。

HTTP 错误只输出低基数阶段/原因，不输出 issuer、完整 URI、响应 body、header 值、`kid` 或底层可能
携带 URL 的错误字符串。

## 严格 Discovery/JWKS 合成

Discovery 根必须是 JSON object，`issuer`和`jwks_uri`各出现一次且为有界字符串。为兼容标准
provider，可以存在标准扩展 metadata，但解析器只允许有界成员数、深度和总 token 数，并完全忽略
其值；安全关键两个字段仍逐字节绑定本地配置。远程响应不能扩大本地 issuer allowlist。

JWKS 仍由 `cognivium-auth-token`的算法注册表解析。只允许本地 issuer policy 中显式启用的
EdDSA/ES256/RS256；每个 key 必须有唯一 token-safe `kid`、精确 `alg`、签名用途和公开验证材料，
拒绝私钥参数、对称 key、`none`、算法混淆、重复 `kid`、未知关键成员、空集合及全局超过 256 key。
本地 audience、生命周期、时钟偏差、capability ceiling 和请求约束永远不从远端 metadata/JWKS
推导。

所有 issuer 的 Discovery 和 JWKS 都成功验证后，`compose` 才生成确定性的
`cognivium.authorization-trust.v1`候选并再次通过现有 `TrustSnapshot`完整解析。以规范化授权语义
和公钥材料计算 semantic digest；纯 JSON 排版、ETag 或无关 metadata 变化不触发新代次。

## 耐久代次与崩溃一致性

远端没有可信的 CogniviumDB policy generation，因此本地 cache 同时是代次权威账本。双槽记录包含
固定格式、递增 sequence、前记录摘要、policy epoch/摘要、semantic digest、有效 generation、最近
成功重验证时刻、每 issuer 的有界 Discovery/JWKS 规范字节和 validators。每槽自带 domain-separated
BLAKE3 seal；打开时逐字节校验、验证链并选择最新完整记录。

代次算法固定为：

1. 全新空 cache 的首个有效快照使用 `policy_epoch`；
2. semantic digest 不变时保持 generation，不清空验签 success cache；
3. 远端有效 key 材料变化时使用 `checked_add(1)`；
4. 本地 policy 变化必须提高 `policy_epoch`，新 generation 为
   `max(policy_epoch, previous_generation + 1)`；
5. 溢出、policy epoch 回退、同 epoch 改 policy、两槽均损坏、非空未知 cache namespace或时钟倒退
   均失败关闭，不能从网络静默“重建”并复用旧代次。

新记录按“同目录创建 0600 `STAGING`→完整写→file sync→有界 readback/重新解析→原子 rename 到
sequence 奇偶槽→directory sync”的顺序持久化，之后才调用 `ReloadableAuthorizer::activate`。这样即使在任一切点崩溃，重启只能看到旧快照或已经分配
的新 generation，不会先发布内存再丢失代次。缓存只含公开 verification key，但仍按私有配置保护，
因为 issuer policy、拓扑和轮换时序属于安全元数据。

## 刷新、陈旧与失败关闭

启动时先验证本地配置和 cache。满足相同 policy 摘要、未超过 `stale_if_error` 且系统时钟不早于
记录时刻的 cache 可以立即构造 provider；随后在 readiness 前或后台立即条件重验证。无可用 cache
时必须在启动 deadline 内完成一次全 issuer 200 获取，否则 daemon 不开始服务。

后台只有一个 refresh coordinator：同一轮对 issuer 有界并发，不重叠轮次；每个 URI 使用自己的
validator，304 只复用已经验证且摘要匹配的 body。成功的 200/304 全轮会更新最近验证时刻和刷新
计划；semantic digest 未变时不切 provider。失败采用有界指数退避和确定性上限内 jitter，但不能把
下一次尝试推到陈旧 deadline 之后。

网络/DNS/TLS/HTTP/解析失败期间可继续使用最后良好快照，最长到本地配置的
`last_success + stale_if_error`。进程内同时用单调时钟限制窗口；重启时使用持久 UTC 秒并拒绝倒退。
到期后 `mark_unavailable`，业务授权返回现有可重试 503、readiness 503、liveness 200；后续完整成功
且 semantic digest 相同用 `recover_same_snapshot`恢复，不制造 generation。新有效材料则以新代次
恢复。与远程暂时失败不同，本地配置、cache 链或安全绑定损坏立即失败关闭。

未知 `kid` 不缩短 refresh 周期，不建立旁路队列，不等待网络；这避免攻击者用随机 `kid`制造
远端放大和请求尾延迟。换钥由发布者在至少“刷新上界 + 最大 token 生命周期 + 时钟偏差”期间保留
新旧 key；紧急撤销以本地 `minimum_issued_at`/policy epoch 和远端删 key 的受控发布完成。

## 指标与运维

新增指标只使用固定 stage/reason 枚举：fetch attempts/success/failure/304、cache open/publish/failure、
refresh rounds/coalesced、semantic changes、snapshot generation、last-success age、next-refresh、stale
deadline、availability 和 per-stage latency histogram。禁止以 issuer、host、URI、`kid`或 token 为标签。

启动日志只报告 issuer 数、generation、cache/remote 启动路径、刷新边界和 availability。审计与
metrics 不记录公钥响应原文。运维发布顺序、平滑换钥窗口、紧急撤销、cache 备份/恢复和显式代次
恢复程序必须在实现验证文档中给出；不得通过删除 cache 绕过回退保护。

## 实施顺序与硬门禁

严格按以下批次实施，每批先定向测试，范围完成后才做组合回归：

1. `config/discovery/compose`：严格 JSON/URL/issuer/JWKS 绑定、规范 semantic digest；
2. `cache`：双槽、seal、单调代次、时钟和全部写入切点故障注入；
3. `fetch/refresh`：mock SPI 的 200/304/超限/timeout/退避/陈旧状态机，再接 production TLS adapter；
4. daemon：第四授权来源、唯一后台任务、readiness/metrics/脱敏日志；
5. production E2E：临时 CA 的真实 TLS 1.3 Discovery/JWKS 服务，首启、304、overlap rotate、删旧 key、
   错 issuer/URI/redirect/body/私钥、断网陈旧→503→恢复、TERM 各耐久切点和秘密扫描；
6. 非功能：固定内存/并发/响应上限、未知 `kid` 网络计数为零、32 issuer 批次、换钥授权 P50/P95/P99
   与静态 trust 基线、持续失败 CPU/RSS/FD、fuzz/Miri/ASan、依赖审计；
7. x86-64 与 ARM64 硬门禁：规定 GCC 14.2.0 原生构建/测试、固定 musl ARM64 全 workspace 交叉，
   以及两种原生架构上的 TLS/缓存/换钥 E2E；交叉编译不能替代原生 ARM64。

performance 和 E2E 在项目持久盘运行，不使用 `/tmp` tmpfs 冒充磁盘结果。完整 workspace、SDK、
MCP、C ABI、生产制品、物理 HDD、长稳和安全门禁只在本功能批次收敛后执行，避免每个小修改重复
消耗完整回归。

## 当前实现状态

已完成 `config/discovery/compose/cache/fetch/refresh/schedule/metrics`和 daemon 第四授权源接入：严格
私有配置与额外 CA 读取、TLS 1.3 production adapter、DNS 地址检查和固定、有界 200/304 获取、全
issuer 原子候选、双槽代次账本、双时钟陈旧窗口、指数退避/确定性抖动、缓存先发布再切 provider、
本地配置/CA 热更新、固定字段指标并入既有`/metrics`，请求授权路径不持有 fetcher。相关 crate 24 项、
daemon 42 项、受影响授权 API 8 项、testkit 43 项通过，真实TLS 1.3 production daemon E2E完成
首启、304、换钥/撤旧、未知kid零网络、陈旧失败关闭/恢复、cache重启和秘密扫描；严格Clippy及规定
真实TLS拒绝矩阵进一步覆盖redirect、错误issuer/URI、超限body/header、编码/no-store、私钥JWK、
证书主机名和TLS 1.2-only；严格Clippy及规定GCC 14.2.0 ARM64全workspace交叉通过。详见
[验证记录](../OIDC_AUTHORIZATION_SOURCE_VERIFICATION.md)。

production profile最大配置门禁又以32 issuer、8并发、20轮和1,280次fetch验证首轮200、后续304、
cache sequence连续且generation不漂移；最新刷新P99为89.340毫秒，RSS峰值增量294,912字节、FD
7→7，10,000次未知`kid`共21.111毫秒且网络增量为零。ADR-0513进一步以10,000失败round关闭
deterministic资源/cache不变性，以虚拟时间关闭退避边界，并以30对相同token证明OIDC composition
不分叉请求验签热路径。测试制品和双槽cache均位于项目持久盘，脚本拒绝`/tmp`。尚未关闭本 ADR
的真实wall-clock持续失败daemon长稳、fuzz/Miri/ASan、原生ARM64运行与双原生架构证据；在这些
硬门禁完成前不得把本项标记为 production complete。

## 非目标与开放项

- 本 ADR 不签发 token，不保存客户端 secret，不提供用户登录或管理 UI；
- 不把 OIDC access token 默认等同于 Cognivium capability token；只有满足现有严格 claims 合同的
  签名 token 才能授权；
- 不实现请求触发刷新、soft-fail 无限陈旧、HTTP 回退、redirect、跨 origin 自动信任或缓存删除恢复；
- 不替代服务端入站 TLS 1.3/mTLS、SPIFFE 等服务身份、对象/关系级 ABAC planner rewrite、KMS/HSM、
  外部不可变审计、break-glass、WORM、SBOM/签名或完整 production certification。


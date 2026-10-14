# ADR-0515：入站 TLS 1.3、mTLS 与工作负载身份绑定

- 日期：2026-10-14；状态：Partial（服务端基础与真实daemon E2E已完成，客户端/N门禁开放）
- 承接：原方案 23.2、23.4，ADR-0085、ADR-0506、ADR-0507、ADR-0512
- 范围：production daemon 入站传输、服务端证书、客户端证书链、SPIFFE URI SAN、
  Bearer 主体绑定、热更新、资源治理、五语言 SDK 与 MCP 客户端
- 不改变：数据库 format 1.3、HTTP wire、Bearer/JWS/OIDC 格式、Engine 租户边界、
  索引/存储格式、出站 OIDC TLS 或现有明文 loopback 开发合同

## 问题与结论

当前 daemon 只监听明文 TCP。OIDC 上游已经强制 TLS 1.3，但它保护的是 daemon 到身份
提供方的出站连接，不能保护客户端到 CogniviumDB 的入站请求，也不能证明调用方所在工作
负载。只在反向代理终止 TLS、把证书身份放进 HTTP header 会扩大信任边界；直接把证书当作
全部数据权限又会绕过现有短期 token、capability、tenant、purpose 和 workspace 约束。

本 ADR 采用分层交集模型：TLS 层验证服务端和客户端证书并产生不可伪造的连接身份；现有
`AuthorizationProvider`继续验证 Bearer；独立的传输策略再要求证书身份、Bearer principal、
action 和 TLS 配置 generation 同时匹配。任一层缺失、陈旧、不可用或不匹配均失败关闭。
handler、Engine、planner 和持久格式不知道证书格式。

production listener 只启用 TLS 1.3。保留无 TLS 模式用于现有嵌入式/loopback 开发与测试，
但未配置 TLS 时只允许 loopback 监听地址；非 loopback 明文在打开数据库和绑定端口之前拒绝。
服务端 TLS 与强制 mTLS 都受支持，只有强制 mTLS + 工作负载绑定才能关闭“服务身份”需求。

## 威胁模型与明确边界

- 网络、SNI、ALPN、HTTP header、客户端证书、Bearer 和所有配置路径均不可信；
- 只相信当前 TLS snapshot 中 CA 验证成功的证书链，不相信 CN、DNS SAN、转发 header、
  socket 对端地址或代理声称的身份；
- 工作负载身份只来自客户端叶证书中唯一、规范的 SPIFFE URI SAN；零个、多个、非规范、
  未允许 trust domain 或超长身份均拒绝握手；
- mTLS 证明工作负载，不替代 Bearer。证书绑定只会收窄 Bearer 已授予的 tenant、subject 和
  action，不能增加 capability；
- 配置损坏、私钥不匹配、未知字段、同代不同内容、证书过期、链/EKU/签名/CRL失败、握手
  超时、并发耗尽和旧 generation 长连接全部失败关闭；
- 私钥、证书原文、完整身份、Bearer、绝对秘密路径及其摘要不得进入日志、Debug 或公开指标；
- 本单元不实现外部证书签发服务、在线 CA、自动 ACME、外部策略服务、KMS、数据静态加密、
  对象/关系级 ABAC、代理协议或 TCP 负载均衡器信任。

TLS 不能防止已经获准的应用进程滥用自身权限，也不替代主机隔离、短期凭证、外部审计和
数据库返回前的权威 tenant/版本复核。

## 配置与严格快照

daemon 新增唯一入口：

```text
--tls-config-file /absolute/private/path.json
COGNIVIUM_TLS_CONFIG_FILE=/absolute/private/path.json
--tls-reload-interval-ms 1000
COGNIVIUM_TLS_RELOAD_INTERVAL_MS=1000
```

配置是严格 JSON `cognivium.transport-tls.v1`，拒绝重复/未知成员、BOM、尾随内容、错误
类型和越界集合。根文件及其引用材料均使用共通 private-file 合同：绝对 UTF-8 路径、
非符号链接普通文件、`0400`/`0600`、`O_NOFOLLOW`、有界读取，以及路径与已打开 fd 在读取
前后的设备/inode/长度/mtime/ctime 身份一致。

快照包含：

- 非零且严格单调的 `generation`；
- `mode=server` 或 `mode=mutual-spiffe`；
- 服务端 PEM 证书链和唯一 PKCS#8 私钥路径；
- mTLS 模式下的客户端 CA bundle、可选 CRL bundle、允许的 trust domain 和绑定表；
- 握手 timeout、并发数和成功队列容量，只能在编译期硬边界内取值。

固定边界为：配置 1 MiB、服务端证书链 1 MiB/最多 16 张、私钥 64 KiB/恰好一把、客户端
CA 4 MiB/最多 256 张、CRL 4 MiB/最多 256 份、trust domain 64 个、绑定 4,096 个、每个
tenant/subject/action 集合各 256 项，单个身份 2,048 字节。所有计数和累计字节使用 checked
arithmetic。证书链、CA、CRL、私钥匹配、身份和全部绑定先完整验证，之后才构造不可变快照。

`server` 模式禁止出现客户端 CA、CRL、trust domain 或绑定；`mutual-spiffe` 模式要求非空
CA、trust domain 和绑定。CRL 是显式可选：短期证书部署可通过 CA/绑定 generation 轮换
撤销；配置 CRL 时必须完整覆盖并严格检查未知/过期状态，不能静默降级。

配置中不接受密码、私钥内联、动态算法名、远程 URL 或环境变量展开。PEM 解码使用现有
密码学类型的有界解析；叶证书 SAN 使用一个最小、safe Rust、无网络行为的 X.509 DER
解析依赖。该依赖只负责结构解析，链、时间、EKU、签名和撤销仍由 TLS 验证器完成。

## 工作负载身份与授权交集

### 1. 规范 SPIFFE 身份

只接受 `spiffe://<trust-domain>/<path>`：scheme 和 trust domain 使用小写 ASCII；禁止
userinfo、port、query、fragment、反斜杠、百分号编码、空 path segment、`.`/`..` segment、
控制字符和非 ASCII；总长不超过 2,048 字节。trust domain 必须命中当前快照 allowlist。
叶证书必须恰好有一个 SPIFFE URI SAN；不回退到 CN 或 DNS SAN。

连接扩展 `TransportSession` 只保存规范 identity、TLS generation、mTLS 标志和叶证书
BLAKE3 指纹的内部二进制值。Debug 仅显示 generation/mode，结构化日志只记录低基数拒绝
原因，不记录身份或指纹。

### 2. 绑定表

每个 mTLS 绑定使用精确 `identity`，并声明非空 `tenants`，可选非空 `subjects` 和 `actions`：

- Bearer principal 的 tenant 必须在绑定 tenant 集合；
- 声明 subjects 时 principal subject 必须精确命中；
- 声明 actions 时当前 action 必须命中；
- 双审批请求对两个 principal 使用同一连接身份逐一检查，原同 tenant、不同 subject、同授权
  generation 规则保持；
- 重复 identity、重复集合项、未知 action、空字符串和通配符全部拒绝配置。

身份映射是有界不可变表，请求查找不读证书、不解析 DER、不访问文件或网络。安全上下文
digest 增加 transport generation、identity 和叶证书指纹的 domain-separated 摘要，使计划、
审批和审计上下文不能跨传输身份复用；公开响应不返回这些字段。

`server` 模式只提供机密性和服务端认证，不创建工作负载身份，也不执行绑定表。mTLS 模式
若请求不是来自当前 generation 的验证连接，则在 Bearer 成功后仍返回统一 403；传输配置
不可用或连接 generation 陈旧时返回统一 503，以迫使客户端重新握手。

## 热更新、长连接与 readiness

启动顺序固定为：读取配置根 → 有界读取全部材料 → 严格解析/验证 → 构建 TLS 1.3
`ServerConfig`和绑定快照 → 打开数据库 → 绑定 TCP → 发布 readiness。启动没有完整快照时
直接失败，不监听明文回退端口。

轮询复用 ADR-0506 的“完整候选后原子交换”原则，但传输快照独立于 Bearer provider：

1. 同一 composite digest 恢复可用性，不重建或升代；
2. 内容发生变化必须使用更高 generation；回退、同代不同内容和跳过完整验证均拒绝；
3. 候选根或任一材料改变后，只在所有材料来自一个完整有效候选时原子交换；发布新材料时
   应先创建新文件，最后原子替换配置根；
4. 损坏、缺失、权限错误或不完整轮换立即把传输控制器标为 unavailable：拒绝新握手，
   readiness 为 503，liveness 保持 200；
5. 已建立连接携带握手 generation。每个请求在 Bearer 判断后复核当前 snapshot；配置不可用
   或 generation 已变化时拒绝，因此旧 keep-alive/HTTP2 连接不能无限保留撤销身份；
6. 新握手只克隆一次当前 `Arc<ServerConfig>`，在途握手和请求持有不可变 lease；锁内不做
   文件、证书、网络或密码学工作。

服务端证书、私钥、CA、CRL和绑定在同一个 generation 下切换；不提供多个互不协调的轮询
任务。TLS generation 与授权 provider generation 分别单调，授权结果同时绑定两者。

## Listener、资源治理与协议

新增独立 TLS listener runtime，不把 accept/握手循环写进 `cogniviumd.rs`：

- TCP accept 后立即设置 `TCP_NODELAY`，使用无等待 permit 控制在途握手；默认 256，允许
  1～4,096；耗尽时立即关闭连接并计数，不创建任务或排队；
- 每个获准连接以单调 deadline 执行 TLS 握手，默认 5 秒，范围 100 ms～30 s；超时、TLS
  错误、身份错误和下游成功队列满都释放 permit、关闭连接并使用固定类别计数；
- 成功队列默认 256，范围 1～4,096；后台 accept task、握手 task 和 channel 总量均受上限；
- 只启用 TLS 1.3，ALPN 只允许 `h2` 和 `http/1.1`，0-RTT 保持关闭；
- axum 每连接 service 在构造请求前插入只读 `TransportSession` extension。任何同名 HTTP
  header 都无效；
- shutdown 停止 accept、取消未完成握手、关闭队列，并让 axum 完成已有请求；不得产生
  detached task；
- listener 只输出聚合计数：TCP accepted、handshake started/succeeded/failed/timed-out/
  overloaded、identity rejected、active/peak、generation/reload success/failure/available。

错误日志不得打印 TLS 库的任意对端输入全文。低层错误折叠为固定枚举；详细错误只在受控
测试断言中使用。指标使用饱和原子计数，静止时 active 必须归零。

## 模块设计

```text
crates/transport-tls/
  src/lib.rs                 稳定 facade 与公开有界类型
  src/config.rs              严格 JSON、路径和硬边界
  src/material.rs            PEM/PKCS#8/CA/CRL 与 TLS 1.3 config
  src/identity.rs            叶证书 URI SAN 与规范 SPIFFE ID
  src/policy.rs              identity × tenant × subject × action 交集
  src/snapshot.rs            不可变快照、generation、available 与 metrics
  src/listener.rs            有界 Tokio accept/握手 runtime

src/api/transport.rs         TransportSession、请求绑定和 transport metrics
src/bin/cogniviumd/
  tls_options.rs             CLI 与非 loopback 明文门禁
  tls_source.rs              private-file 组合读取、轮询和原子激活
  serve.rs                   明文/TLS 两种 listener 的窄启动与 shutdown 适配
```

`cogniviumd.rs`只解析选项并调用模块，不增加证书/握手细节。每个文件目标低于 1,000 行且
硬性低于 3,000 行。TLS crate 不依赖 Engine、Storage、索引或具体 Bearer provider；policy
方法只接受稳定字符串/action key。SDK 的证书装载不依赖服务端 crate。

## SDK 与 MCP 易用性

Rust、Python sync/async、TypeScript、Go、Java 和 MCP 到 daemon 的 HTTP client 都增加同一
概念配置：`server_ca_file`、`client_certificate_file`、`client_private_key_file` 和明确
`server_name`。默认仍使用各平台安全 TLS 验证；只要传入任一 mTLS 字段就要求三件套完整，
拒绝相对路径、符号链接、宽权限私钥、空证书、禁用 hostname verification 和
“跳过证书验证”开关。

SDK constructor 在第一次网络请求前完成本地校验，错误不包含 key/cert 内容。证书材料按
语言能力进入受支持的 TLS client，不写临时文件、不转成 HTTP header、不自动重试非幂等
请求。MCP 从私有配置文件获得相同路径，只把 TLS 选项传给共享 client；stdio framing 和
工具协议不变。README 提供最小 server/mTLS 示例和证书轮换顺序，不引入外部身份平台概念。

## 验证分层与硬门禁

### L0/L1：局部开发

- strict config：重复/未知字段、边界、模式互斥、路径、generation、绑定唯一性；
- PEM/DER：多 key、错误 key 类型、key/cert 不匹配、空/超长链、弱/过期/错误 EKU、CA 与
  CRL 错误；
- 身份：URI SAN 零/一/多、trust domain、规范化和所有危险 URI 反例；
- policy：tenant/subject/action 交集、双审批、server 模式、旧 generation、unavailable；
- listener：并发/队列/timeout 精确边界、permit/active 归零、shutdown、日志脱敏；
- fuzz target 直接覆盖严格配置、PEM/DER 和 URI SAN parser；harness 编译不冒充 campaign。

小迭代只跑受影响模块。完成 parser、snapshot 或 listener 一个范围后运行该 crate 全测试和
严格 Clippy，不为文档或局部夹具修正重复完整工作区。

### L2：功能单元验收

真实 production daemon E2E 至少覆盖：

1. TLS 1.2、明文到 TLS 端口、错误 SNI/CA/客户端 EKU、无证书、未知 CA、多 SPIFFE SAN
   均不能到达 HTTP handler；
2. 正确 mTLS + 正确 Bearer 成功；正确证书 + 错 tenant/subject/action，及正确 Bearer +
   错证书均失败；伪造身份 header 无效；
3. HTTP/1.1 keep-alive 与 HTTP/2 连接在配置升代后立即被请求级 generation gate 拒绝，
   新连接使用新证书/CA/绑定；
4. 坏轮换令 readiness/业务 503、liveness 200；同内容恢复和更高代恢复；重启只接受最后
   完整磁盘快照；
5. 六个 SDK 执行真实 health/read/write/governance 流程，MCP 执行真实工具调用；服务名、
   CA、client cert/key 的各类负例在发送业务请求前失败；
6. 10,000 慢握手/错误证书/连接后不发 ClientHello 的抗滥用门禁，证明任务、RSS、FD、
   active permit 和队列有界且恢复归零；
7. production profile 握手 cold/warm 与复用连接请求开销，x86-64/ARM64 分开记录 P50/P95/
   P99、CPU、RSS、FD、吞吐和二进制体积；功能正确性不冒充性能通过。

### L3/N：稳定批次与发布

- 完成受影响 workspace、production build/E2E、全部客户端/MCP、正式文档、依赖审计、
  架构门禁和固定 GCC 14.2.0 的 ARM64 workspace 交叉；
- 原生 x86-64 与原生 ARM64 都运行 TLS/mTLS、HTTP1/HTTP2、轮换/撤销、资源和性能门禁；
  交叉编译不能替代原生；
- 至少 24 小时真实 daemon 证书/CA/CRL/绑定轮换 soak，覆盖坏候选、恢复、旧长连接和连接
  风暴；报告绑定 clean commit、实际制品和持久非 tmpfs 证据根；
- TLS 是 CPU/网络能力，不以共享虚拟盘或 `/tmp` 得出 HDD 结论；本单元也不关闭物理 HDD、
  KMS、外部审计、ABAC、渗透测试或全产品长稳门禁。

## 实施顺序

1. 先提交本 ADR 和需求矩阵，状态保持 Designed；
2. 建立 transport-tls crate，完成严格 config、材料、身份和 policy 的 L0/L1；
3. 实现 snapshot/metrics 与有界 listener，完成确定性 timeout/overload/shutdown 测试；
4. 接入 API transport gate、readiness/metrics 与 daemon 私有来源/热更新；
5. 完成真实 production daemon TLS/mTLS、升代/失败恢复和抗滥用 E2E；
6. 接入 Rust、Python、TypeScript、Go、Java 与 MCP，完成真实跨客户端组合；
7. 运行受影响 L2、规定 ARM64 交叉和一次稳定 L3；最后在双原生分别执行非功能与 24 小时
   轮换认证。

设计提交之后才能编写生产实现。任何依赖新增先限定为最小底层能力并做锁文件、许可证、
审计、双架构和制品体积检查；不引入完整身份服务或客户端认证框架。

## 完成判据

- TLS 1.3 server 和 mandatory mTLS/SPIFFE 两模式均有正反 production E2E；
- 工作负载身份只来自验证后的唯一 URI SAN，并与 Bearer principal/action 做收窄交集；
- 配置/全部材料可作为一个严格单调快照热更新，坏候选失败关闭且旧长连接不能绕过；
- 握手并发、队列、timeout、任务、FD、RSS 与指标有硬上限并在故障后归零；
- 六个 SDK 与 MCP 具备一致且默认安全的 CA/client-cert/key/server-name 配置；
- x86-64/ARM64 编译硬门禁通过，双原生功能/性能/24 小时轮换证据分别完成；
- 在上述证据全部满足前，本 ADR 保持 Partial 或 Designed，全产品
  `execution_ready=false`。

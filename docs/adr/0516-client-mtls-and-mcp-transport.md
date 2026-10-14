# ADR-0516：客户端 mTLS 与 MCP 传输安全契约

- 日期：2026-10-14；状态：Implemented（软件范围）
- 承接：ADR-0508、ADR-0511、ADR-0515
- 范围：Rust、Python sync/async、TypeScript、Go、Java 客户端和 MCP 到 daemon 的
  TLS 1.3/mTLS 配置、材料装载、默认传输与跨语言验收
- 不改变：数据库 format 1.3、HTTP wire、Bearer/JWS/OIDC 格式、API 重试语义、服务端
  SPIFFE/绑定策略、索引或存储格式

## 结论

六条客户端执行通道和 MCP 必须使用同一个安全语义，而不是只提供语言特有的底层 TLS
旋钮。公共配置采用四个概念字段：`server_ca_file`、`client_certificate_file`、
`client_private_key_file` 和 `server_name`。默认平台信任根仍可用于普通 HTTPS；显式
`server_ca_file` 时只信任该 bundle，避免意外扩大私有部署的信任边界。客户端证书和私钥
必须同时出现，且必须在构造默认网络 client 时成功组成身份。

`server_name` 不是连接改写或跳过验证开关。配置 TLS 材料时它必须存在，并与规范化
`base_url` 主机精确一致；实际 TLS 栈继续验证 URL 主机、证书链、有效期、EKU 与签名。
因此 SDK 不提供 `verify=false`、任意 SNI 覆盖、CN fallback 或证书身份 HTTP header。

MCP 不维护第二套 TLS 实现。CLI/环境变量只收集四个字段，交给共享 Rust client 完成完全
相同的读取、校验与 TLS client 构造；`--check-config` 在不联网的情况下完成这些工作。

本 ADR 澄清 ADR-0515 中“三件套”的含义：`server_ca_file` 是服务端信任配置，可独立使用；
客户端身份是 certificate/key 二件套，不允许只给其中一个。只要出现上述任一材料，就必须
同时给出 `server_name`。普通 HTTPS 没有显式材料时使用平台根和 URL 主机名，不强制重复写
`server_name`。

## 威胁模型与失败关闭规则

- URL、DNS、代理环境、证书/私钥文件、文件路径、PEM 内容、HTTP 响应和调用取消均不可信；
- TLS 材料必须在第一条网络请求前读取并解析；路径/权限/大小/PEM/配对失败直接令构造失败；
- 不把私钥、证书原文、Bearer、绝对材料路径或内容摘要写入 Debug、异常、日志、JSON 或指标；
- 不把客户端证书转换为 header，不接受调用方伪造的工作负载身份字段；
- redirect 默认关闭，代理默认关闭，非幂等请求不会因 TLS/连接错误自动重试；
- 显式 CA 替换而非合并平台根；不存在“同时信任私有 CA 与全部公网 CA”的隐式模式；
- TLS 设置不能用于明文 loopback URL；明文 loopback 仍只服务显式开发合同；
- 配置对象是不可变快照。材料轮换通过先原子替换文件、再重建 SDK client/MCP 进程完成；
  本阶段不做每种语言各自的后台文件轮询，也不把旧连接静默升级为新身份；
- 自定义 transport 是测试/高级 SPI。调用者提供 transport 时，由该 transport 承担 TLS；
  SDK 必须拒绝同时配置内建 TLS 材料与自定义 transport，防止配置看似生效而实际被忽略。

## 统一配置合同

| 概念 | Rust/MCP | Python | TypeScript | Go | Java |
|---|---|---|---|---|---|
| 服务端 CA | `server_ca_file` | `server_ca_file` | `serverCaFile` | `ServerCAFile` | `serverCaFile` |
| 客户端证书链 | `client_certificate_file` | `client_certificate_file` | `clientCertificateFile` | `ClientCertificateFile` | `clientCertificateFile` |
| 客户端私钥 | `client_private_key_file` | `client_private_key_file` | `clientPrivateKeyFile` | `ClientPrivateKeyFile` | `clientPrivateKeyFile` |
| 服务名断言 | `server_name` | `server_name` | `serverName` | `ServerName` | `serverName` |

公共不变量：

1. 路径必须是绝对 UTF-8 路径、非符号链接普通文件；Unix 上模式只能是 `0400` 或 `0600`；
2. CA bundle 为 1..=4 MiB，证书链为 1..=1 MiB，私钥为 1..=64 KiB；读取时对已命名路径和
   已打开文件做身份复核，语言不能提供无竞态 fd API 时至少执行 lstat→open/read→fstat→
   lstat 的设备/inode/长度/mtime 一致性检查；
3. CA/证书必须是 PEM；客户端身份只接受一把受支持的非加密私钥，拒绝空 bundle、未知
   块、多个私钥和无法配对的材料。私钥不得在字符串格式化或异常链中出现；
4. certificate/key 必须 both-or-neither；任一材料存在时 `server_name` 必填；全部材料缺失时
   `server_name` 也必须缺失，避免形成无效安全暗示；
5. `server_name` 是 1..=253 字节规范 DNS 名或规范 IP 文本，禁止控制字符、尾点、通配符、
   user-info、端口和 Unicode 混淆；它必须等于 URL 解析后的规范 host；
6. TLS 最低和最高版本均为 1.3。默认传输禁用 redirect、代理和自动内容解压，保持请求/
   响应已有字节上限、deadline、取消及错误分类；
7. 配置的公开 Debug/JSON 只显示四个布尔值或 `[CONFIGURED]`，绝不显示路径或材料；
8. 配置来自环境时只读取字段值，不做 `$VAR`、`~`、相对路径或 shell 展开。

`server_ca_file` 缺失时使用语言运行时的平台根；存在时使用其中全部且仅这些根。客户端
certificate/key 不要求私有 CA：服务端如何验证客户端链是服务端策略，客户端信任服务端的
方式与客户端向服务端出示的身份是两个独立方向。

## 模块设计

### Rust 共享客户端

```text
crates/client/src/
  tls.rs          TlsClientOptions、规范主机、私有文件读取、PEM/身份解析
  config.rs       builder 不变量、不可变材料 snapshot、脱敏 Debug
  transport.rs    TLS 1.3 client builder、唯一根集合、identity 与现有有界 HTTP
```

复用 workspace 的 private-file 读取器并对私钥使用清零容器；不依赖服务端 TLS crate。TLS
解析错误映射为固定配置类别，不透传可能包含输入的底层消息。`Client::new` 在返回前完成
reqwest client 构造；`Client::with_transport` 在存在 TLS 材料时返回配置错误，避免绕开。
如果保持兼容性需要保留原方法签名，则新增 checked constructor，并将旧入口限定为无 TLS。

### MCP

```text
crates/mcp-server/src/config.rs
  --server-ca-file / COGNIVIUM_MCP_SERVER_CA_FILE
  --client-certificate-file / COGNIVIUM_MCP_CLIENT_CERTIFICATE_FILE
  --client-private-key-file / COGNIVIUM_MCP_CLIENT_PRIVATE_KEY_FILE
  --server-name / COGNIVIUM_MCP_SERVER_NAME
```

CLI 不读 PEM；它只把路径传给 `ClientConfigBuilder`。正常启动和 `--check-config` 都调用同一
构造路径，因此检查成功意味着材料已被安全读取、解析且可构造 TLS client。能力清单、stdio
协议和审批 broker 不接触 TLS 字段。

### Python

```text
sdk/python/src/cogniviumdb/
  tls.py           路径/身份快照、SSLContext 构造与脱敏错误
  config.py        frozen TLS 选项和环境映射
  transport.py     sync/async 共用同一 context factory
```

使用运行时 `SSLContext`，固定 TLS 1.3，显式 CA 用 `cafile`/受控内容装载，client chain 直接
装入 context，不产生临时文件。sync/async 共享同一验证模块。由于运行时装载 key 的 API 只
接受路径，必须先按公共合同验证稳定文件身份，并在装载后再次复核；期间不复制到 `/tmp`。
自定义 http transport 与内建 TLS 设置互斥。

### TypeScript（Node.js）

```text
sdk/typescript/src/
  tls.ts            fs.open/lstat/fstat/read、TLS snapshot、规范主机
  node-transport.ts node:https Agent/request、TLS 1.3、bounded response/cancel
  transport.ts      稳定 Transport SPI 与现有 FetchTransport
  config.ts         TLS 选项和脱敏 JSON
```

标准 Fetch 接口不能可移植地表达 client certificate/key。默认 Node.js client 在 HTTPS 下使用
`node:https` 的显式 Agent；无 TLS 材料时仍可使用安全默认根，有材料时传入已验证的 CA/cert/
key 和 `servername`。不增加运行时包。Agent 保持有限 keep-alive socket，`close()` 主动销毁；
response 按现有上限流式读取，过长、超时或取消立即销毁 request/socket。FetchTransport 保留
为无 TLS 材料的显式注入测试 SPI。

### Go 与 Java

Go 使用标准 `crypto/tls`、`crypto/x509` 和定制 `http.Transport`：TLS 1.3 only、显式
`RootCAs`、`Certificates`、`ServerName`、`Proxy=nil`、redirect 拒绝，并保持连接池上限。

Java 8 使用 JCA/JCE `SSLContext`、`CertificateFactory`、`KeyFactory`、内存 `KeyStore` 和
`X509TrustManager`；不增加认证框架。PEM 解码只接受有界 certificate 与 PKCS#8 key，默认
socket factory 继续使用平台根；显式 CA 构建仅含该 bundle 的 trust store。启用的协议只含
TLS 1.3；若目标 Java 8 运行时不支持 TLS 1.3，构造时明确失败，不降级 TLS 1.2。

## 生命周期、性能与可维护性

- TLS context/Agent/client 每个 SDK client 只构造一次，请求热路径不读文件、不解析 PEM；
- 连接池沿用现有有界值；轮换通过重建 client，旧 client 的 `close` 销毁 idle connection；
- 证书配置不会进入每个请求的 clone/JSON；密钥缓冲在 Rust 中清零，其他语言尽快释放引用；
- 新模块目标低于 800 行，硬性低于 3,000 行；客户端业务 helper 不混入 TLS 解析；
- 不采用 SIMD、io_uring 或自定义密码学：本路径耗时由握手和成熟 TLS 实现主导，这些技术
  不降低文件只读一次的实际成本，反而扩大安全面；性能结论由真实握手/复用 AB 证据决定。

## 实施与验证顺序

1. 提交本设计及需求矩阵，保持 `Designed`；
2. 实现 Rust `tls` 模块和 transport 接入，完成材料/互斥/脱敏/真实 TLS 单元测试；
3. MCP 增加 CLI/env 与 `--check-config`，跑 MCP 定向合同；
4. 实现 Python sync/async 共用 TLS context，完成单元和真实 daemon E2E；
5. 实现 TypeScript Node transport，完成取消/timeout/上限/连接关闭和真实 daemon E2E；
6. 按同一合同实现 Go、Java，禁止通过放宽协议或验证追平；
7. 跑六通道 + MCP 的同一 production daemon 组合、规定 GCC ARM64 workspace 交叉和一次
   稳定客户端 L2；完整 L3、双原生和长稳仍按 ADR-0515 独立记账。

小迭代只执行受影响语言的格式、类型/编译、定向单元测试；一个语言范围完成后跑该语言完整
门禁；全部通道完成后才执行跨语言 L2。不会为文档或单个夹具反复跑耗时全工作区。

## 验收矩阵

- 配置：四字段组合、HTTP/TLS 互斥、路径/符号链接/权限/边界、host 规范与不匹配；
- 材料：空/超长/损坏 CA、零/多 key、错误 key 类型、cert/key 不匹配、错误链；
- 安全：TLS 1.2-only、错误 CA/SNI、无 client cert、未知 client CA、伪造 header 全部失败；
- 正例：六条 SDK 通道和 MCP 分别完成 health/read/write/governance，服务端观察到正确 mTLS
  身份与 Bearer 权限交集；
- 资源：构造后请求热路径零文件读取；超时/取消/过长响应后 socket/FD/任务归还；至少
  10,000 次连接/失败构造测试证明 RSS、FD 和并发有界；
- 脱敏：异常、Debug/JSON、MCP stderr 和制品扫描均无私钥、Bearer、材料绝对路径；
- 架构：x86-64 和 ARM64 编译硬门禁；原生双架构握手/性能证据不由交叉编译替代。

上述软件验收条件已由实现提交`cb45c510`关闭：全部六条 SDK 通道与 MCP 在同一个
mandatory-mTLS production daemon上退出0，完整客户端/MCP门禁及规定ARM64交叉通过，证据见
[客户端mTLS验证记录](../CLIENT_MTLS_VERIFICATION.md)。这关闭ADR-0515的客户端接入缺口，
不关闭入站TLS的连接规模/性能、双原生、轮换长稳或完整L3；全产品仍为
`execution_ready=false`。

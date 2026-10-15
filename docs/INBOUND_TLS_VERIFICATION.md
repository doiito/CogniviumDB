# 入站 TLS 1.3、mTLS 与工作负载身份验证

- 日期：2026-10-14
- 设计提交：`7ea99673`
- 服务端基础提交：`db656e6e`
- 状态：服务端基础与本机真实daemon L2通过；客户端/MCP接入已由ADR-0516关闭，非功能、
  双原生与长稳门禁开放，
  `execution_ready=false`

## 已实现边界

[ADR-0515](adr/0515-inbound-tls13-mtls-workload-identity.md)的服务端基础按模块交付：独立
`transport-tls` crate只依赖严格JSON、密码学/TLS、异步运行时和最小X.509结构解析能力，不依赖
Engine、Storage、索引、HTTP客户端或具体Bearer provider。架构门禁同时禁止应用层反向依赖、
safe核心中的`unsafe`和超过3,000行的源文件；本批最大新增Rust文件为535行。

配置拒绝重复/未知字段、相对路径、零generation、模式材料混用、重复绑定、未知action及所有
越界集合。服务端只启用TLS 1.3、`h2`/`http/1.1` ALPN并关闭0-RTT；mandatory-mTLS由当前CA
验证链、时间和EKU，可选CRL由同一快照装载。工作负载身份只从客户端叶证书中唯一且规范的
SPIFFE URI SAN产生，不回退CN、DNS、socket或HTTP header。

Bearer provider先授权，再由不可变传输策略按identity、tenant、subject和action做收窄交集。
安全上下文摘要绑定TLS generation、身份和叶证书指纹。配置、证书链、私钥、CA、CRL和绑定作为
一个composite digest候选读取；私钥一经读取即进入零化缓冲。完整候选才可原子激活，generation
必须严格递增；错误候选令新握手、readiness和业务失败关闭，同内容可恢复。每条连接固定握手代次，
每次请求复核当前代次，因此旧keep-alive不能继续使用已撤销身份。

listener同时使用4,096全局硬上限、每快照握手permit、100毫秒～30秒deadline和1～4,096成功
队列边界。过载不创建握手任务，timeout/错误/身份拒绝均释放permit；成功队列和listener销毁时
计量归还。公开指标只包含低基数计数、当前generation和available状态。

daemon未配置TLS时只允许loopback；非loopback在打开数据库和绑定端口前拒绝。TLS配置与全部
材料复用私有文件的绝对路径、no-follow、普通文件、`0400/0600`、有界读取和文件身份复核合同。
正式文档与源码的引用门禁禁止引入完整身份平台概念；当前只采用职责单一的通用底层库。

## 实际软件证据

| 门禁 | 结果 |
| --- | --- |
| `cognivium-transport-tls`配置/材料/身份/policy/snapshot/listener | 12通过/0失败 |
| daemon TLS CLI、私有材料与轮换 | 4通过/0失败 |
| API transport generation门禁 | 1通过/0失败 |
| 真实`cogniviumd` server TLS/mTLS E2E | 2通过/0失败 |
| transport crate及daemon/E2E strict Clippy | 全部退出0 |
| fmt、diff、architecture、formal reference | 全部退出0 |
| ARM64 workspace all-target/all-feature交叉 | Rust 1.98.1、GCC 14.2.0，退出0 |

真实进程E2E位于源码树持久`target/inbound-tls-e2e`，不使用`/tmp`。测试动态生成隔离CA、服务端
证书和多个客户端证书，启动实际`cogniviumd`并验证：

- server TLS模式不要求客户端证书，但仍拒绝明文；mandatory-mTLS正确证书和Bearer返回200；
- 无证书、未知CA、错误trust domain、错误客户端EKU、零SPIFFE、多个SPIFFE、错误server name、
  TLS 1.2-only和明文均不能到达HTTP；
- 正确证书配错误Bearer tenant或subject返回403，伪造身份header不改变已验证连接身份；
- generation 1长连接在generation 2激活后返回503，新连接取得generation 2；
- 损坏配置令业务/readiness返回503而liveness为200，新握手被拒绝；恢复同一完整快照后返回200；
- TERM后以磁盘generation 2重启，只接受完整快照；日志不包含测试Bearer、身份或私钥标记。

## 未关闭门禁

当前不能称为完整ADR-0515或全产品生产认证。Rust、Python sync/async、TypeScript、Go、Java和
MCP的一致CA/client-cert/key/server-name接入及同daemon production E2E已经由
[ADR-0516验证](CLIENT_MTLS_VERIFICATION.md)关闭；HTTP/2旧连接、真实CRL撤销与CA/证书材料
联合轮换仍需独立E2E。10,000慢握手/错误证书/静默连接的任务、RSS、FD、permit和队列恢复门禁，
配置/PEM/DER/SAN fuzz，production握手/复用开销及二进制体积也尚未执行。

ARM64交叉只证明可编译，不替代原生ARM64运行。原生x86-64与原生ARM64的功能/性能、至少24小时
证书/CA/CRL/绑定轮换、完整软件L3、渗透、外部证书签发/KMS/审计和全产品长稳保持开放。正在运行
的OIDC持续失败认证使用更早的冻结源码，只验证出站身份公钥路径，不能移记为本入站TLS证据。

## ADR-0517实现候选与预检

2026-10-15已按[ADR-0517](adr/0517-inbound-tls-lifetime-admission-and-load-gate.md)完成模块化实现：
连接配置与跨字段不变量、Linux open-file余量和listener有效硬上限、全局/快照/per-IP准入、贯穿
HTTP生命周期的I/O owner、取消安全握手终态、连接/握手/队列守恒指标，以及共通PID资源采样与
持久盘production负载runner。`transport-tls`当前19项单测通过，严格Clippy通过。

非认证预检在本机持久`ext2/ext3`文件系统、production profile上以每场景32次通过：32次静默
连接全部timeout、32次畸形TLS和32次不受信客户端证书全部归为handshake failure、32次已认证
空闲连接压力全部由per-IP准入拒绝；最终`activeConnections=1`仅为既有metrics keep-alive，
`activeHandshakes=queuedConnections=metricContractFailures=0`，FD 13→13、线程33→34、RSS
21,356,544→22,937,600字节，HWM增量1,581,056字节。该结果只证明runner shape和产品路径可用，
`certified=false`，不能替代四场景各10,000次的干净源码正式门禁。

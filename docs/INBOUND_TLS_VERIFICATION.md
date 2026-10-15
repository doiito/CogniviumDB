# 入站 TLS 1.3、mTLS 与工作负载身份验证

- 日期：2026-10-15
- 设计提交：`7ea99673`
- 服务端基础提交：`db656e6e`
- 全生命周期实现提交：`4b3ec4d7`
- CRL/HTTP2/联合轮换实现提交：`2f094de4`、`7843a373`
- 状态：服务端、客户端/MCP、连接资源及ADR-0518撤销/轮换专项通过；性能、fuzz、双原生与长稳
  门禁仍开放，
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

ADR-0518进一步在快照激活前验证CRL完整DER、时效窗口、最多20字节CRL number、issuer scope和
当前CA直接签名。trust authority以subject DER+SPKI DER识别；相交authority不能降号、同号换
内容或移除scope，完全换根才允许清除旧scope。最早`nextUpdate`由lease、授权、readiness和指标
共用，到期立即失败关闭；watcher只为同一错误候选记录一次，修复的更高代候选仍可被观察和激活。

listener使用`min(4,096, soft nofile - 256)`全局连接硬上限、每快照连接/握手permit、规范来源
IP配额、100毫秒～30秒deadline和1～4,096成功队列边界。连接owner贯穿accept、握手、成功队列
和完整HTTP生命周期；过载不创建握手任务，timeout/错误/身份拒绝/取消均由RAII分类并释放。
公开指标只包含低基数守恒计数、峰值、当前generation和available状态。

daemon未配置TLS时只允许loopback；非loopback在打开数据库和绑定端口前拒绝。TLS配置与全部
材料复用私有文件的绝对路径、no-follow、普通文件、`0400/0600`、有界读取和文件身份复核合同。
正式文档与源码的引用门禁禁止引入完整身份平台概念；当前只采用职责单一的通用底层库。

## 实际软件证据

| 门禁 | 结果 |
| --- | --- |
| `cognivium-transport-tls`配置/材料/身份/policy/snapshot/listener | 19通过/0失败 |
| daemon TLS CLI、私有材料与轮换 | 4通过/0失败 |
| API transport generation门禁 | 1通过/0失败 |
| 真实`cogniviumd` server TLS/mTLS E2E | 2通过/0失败 |
| CRL/同socket h2/联合换根/重启production E2E | 1通过/0失败，4条200→503栅栏 |
| transport crate及daemon/E2E strict Clippy | 全部退出0 |
| fmt、diff、architecture、formal reference | 全部退出0 |
| ARM64 workspace all-target/all-feature交叉 | Rust 1.98.1、GCC 14.2.0，退出0 |
| clean production四类连接资源专项 | 各10,000次daemon accept，全部退出0 |

真实进程E2E位于源码树持久`target/inbound-tls-e2e`，不使用`/tmp`。测试动态生成隔离CA、服务端
证书和多个客户端证书，启动实际`cogniviumd`并验证：

- server TLS模式不要求客户端证书，但仍拒绝明文；mandatory-mTLS正确证书和Bearer返回200；
- 无证书、未知CA、错误trust domain、错误客户端EKU、零SPIFFE、多个SPIFFE、错误server name、
  TLS 1.2-only和明文均不能到达HTTP；
- 正确证书配错误Bearer tenant或subject返回403，伪造身份header不改变已验证连接身份；
- generation 1长连接在generation 2激活后返回503，新连接取得generation 2；
- 损坏配置令业务/readiness返回503而liveness为200，新握手被拒绝；恢复同一完整快照后返回200；
- TERM后以磁盘generation 2重启，只接受完整快照；日志不包含测试Bearer、身份或私钥标记。

## ADR-0517正式资源认证

clean提交`4b3ec4d7`（tree `11587d1f`）以Rust 1.98.1、GCC 14.2.0、production profile在
本机持久`ext2/ext3`文件系统执行一次正式shape，报告`certified=true`，总耗时86.251秒：

- 静默ClientHello：10,000 attempts/accepts，10,000 timeout，82.884秒；
- 畸形TLS：10,000 attempts/accepts，10,000 handshake failure，0.461秒；
- 不受信客户端证书：10,000 attempts/accepts，10,000 handshake failure，1.338秒；
- 已认证空闲连接：先使单IP活动连接精确达到32，再完成10,000次per-IP拒绝；释放后新增可信
  握手成功。报告多出的1次accept即该恢复探针，不计入10,000次压力目标。

daemon总计40,033次accept，最终连接守恒为`30,033 = 30,032 + 1`，握手守恒为
`30,033 = 33 + 20,000 + 10,000`；活动握手和队列均为0，合同失败0。活动连接峰值32、握手
峰值16、队列峰值1，均不超过配置。8,421个资源样本记录FD 13→峰值44→13、线程33→峰值34
→34、RSS 20,828,160→峰值/最终25,645,056字节，HWM增长4,816,896字节。完整脱敏绑定见
[ADR-0517证据摘要](evidence/inbound-tls-load-0517.json)，原始报告SHA-256为
`b193cc921ceaf3b29fc54e7bf7b2b125638bc3701b51d14e1f921cba9ebd31dc`。

## ADR-0518撤销与轮换认证

干净提交`666867ff`（tree `b8b73b33`）用固定Rust 1.98.1和GCC 14.2.0运行真实daemon状态机，
13.416秒退出0。测试预发布未引用材料而不触发代次变化；generation 2的CRL撤销A1后，A1同一
h2 sender/本地端口从200变为503且新连接不能到HTTP，A2新连接仍为200。过期generation 3候选
激活前拒绝且只记录一次；即时签发的短寿命generation 3激活后跨过真实`nextUpdate`，同一A2 h2
连接/readiness为503、liveness为200且新连接失败；fresh number 4恢复。

generation 5把server cert/key、client CA和client identity原子切换到完全不相交CA-B：旧A2同
socket返回503、A系新连接失败、B1成功；TERM重启后仍仅B1成功。四条同socket栅栏均为200→503，
`configurationReloadFailures=2`，最终连接守恒`12=11+1`，`metricContractFailures=0`，日志无
Bearer、SPIFFE、PEM或私有路径。报告绑定daemon/test BLAKE3、commit/tree和本地端口，见
[ADR-0518证据摘要](evidence/inbound-tls-rotation-0518.json)，SHA-256为
`f0f696c9b5569dbdefcbcba219ac4e948463a82f07a31aff2e17a2ca0b4fea84`。

## 未关闭门禁

当前不能称为完整ADR-0515或全产品生产认证。Rust、Python sync/async、TypeScript、Go、Java和
MCP的一致CA/client-cert/key/server-name接入及同daemon production E2E已经由
[ADR-0516验证](CLIENT_MTLS_VERIFICATION.md)关闭；连接全生命周期和四类各10,000次资源门禁已由
ADR-0517关闭；HTTP/2旧连接、真实CRL撤销/到期与CA/证书材料联合轮换已由ADR-0518关闭。配置/
PEM/DER/SAN fuzz，production握手/复用开销及二进制体积仍未执行。

ARM64交叉只证明可编译，不替代原生ARM64运行。原生x86-64与原生ARM64的功能/性能、至少24小时
证书/CA/CRL/绑定轮换、完整软件L3、渗透、外部证书签发/KMS/审计和全产品长稳保持开放。正在运行
的OIDC持续失败认证使用更早的冻结源码，只验证出站身份公钥路径，不能移记为本入站TLS证据。

## ADR-0517实现预检

正式认证前按[ADR-0517](adr/0517-inbound-tls-lifetime-admission-and-load-gate.md)完成模块化实现：
连接配置与跨字段不变量、Linux open-file余量和listener有效硬上限、全局/快照/per-IP准入、贯穿
HTTP生命周期的I/O owner、取消安全握手终态、连接/握手/队列守恒指标，以及共通PID资源采样与
持久盘production负载runner。该批当时的`transport-tls` 19项单测通过，严格Clippy通过。

非认证预检在本机持久`ext2/ext3`文件系统、production profile上以每场景32次通过：32次静默
连接全部timeout、32次畸形TLS和32次不受信客户端证书全部归为handshake failure、32次已认证
空闲连接压力全部由per-IP准入拒绝；最终`activeConnections=1`仅为既有metrics keep-alive，
`activeHandshakes=queuedConnections=metricContractFailures=0`，FD 13→13、线程33→34、RSS
21,356,544→22,937,600字节，HWM增量1,581,056字节。该结果只证明runner shape和产品路径可用，
`certified=false`；它只验证runner shape，未用于替代上述正式认证。

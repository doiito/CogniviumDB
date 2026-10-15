# ADR-0518：CRL单调撤销、HTTP/2代际栅栏与联合轮换

- 日期：2026-10-15；状态：Implemented
- 承接：ADR-0515、ADR-0517
- 范围：客户端CRL激活/到期/防回滚、同一HTTP/2连接的请求级代际栅栏、CA/服务端证书/客户端证书联合轮换
- 不改变：数据库format 1.3、HTTP wire、TLS 1.3 only、SPIFFE语法、Bearer交集、连接资源上限

## 问题与结论

现有实现把CRL交给TLS verifier并在握手时启用`nextUpdate`检查，能拒绝已撤销证书，但仍有三个
尚未闭合的生产缺口：

1. 快照构造只证明CRL DER可解析，不在激活前证明签名者属于当前client CA、`thisUpdate`没有
   超前、`nextUpdate`仍在未来，因此错误候选可能显示ready却拒绝全部新握手；
2. 当前快照跨过`nextUpdate`后，TLS握手会失败，但readiness、已有连接和配置可用指标没有同一
   即时失败关闭authority；
3. 更高TLS generation可重新装载较旧CRL或移除仍在使用的trust set对应CRL，意外重新放行已
   撤销序列号。已有测试也没有证明一条物理HTTP/2连接在快照升代后不能继续使用旧身份。

本ADR增加独立`revocation`模块。快照激活前对每份CRL做完整DER、新鲜度、当前CA直接签名和
CRL number检查；控制器按信任集合交叠关系执行单调继任；快照保存最早`nextUpdate`，所有lease、
authorize、readiness和metrics可用性使用同一墙钟判断，过期即失败关闭。真实production E2E在
同一个h2 sender上跨代发请求，并完成CRL撤销、错误候选、恢复、全材料联合轮换和重启。

本范围不把CRL轮询下载、OCSP、外部PKI签发、KMS/HSM或长期轮换soak带入数据库进程。运维系统
仍负责以私有文件提供完整候选。

## CRL激活合同

`clientCrlFile`继续是可省略字段；一旦存在，candidate必须同时满足：

- 文件仍受4 MiB、最多256个PEM section、私有普通文件和稳定身份边界约束；
- 每个section是单一完整DER CRL，无尾随字节；底层TLS verifier仍执行其完整RFC profile解析；
- `thisUpdate <= now + 300s`，必须存在`nextUpdate`且`nextUpdate > now`；允许有限正向时钟偏差，
  但不把未来发布的CRL提前激活；
- 必须存在CRL number；规范无符号大端值最多20字节；同一scope内用于单调比较；
- issuer DN必须精确匹配当前client CA bundle中的证书subject，且CRL签名必须能由至少一个同名
  CA公钥验证；没有匹配、错误签名或歧义中的全部签名失败均拒绝candidate；
- scope identity是issuer DER与可选issuing-distribution-point DER的domain-separated BLAKE3；
  同一candidate中的scope必须唯一。完整CRL摘要只用于等号判定，不输出材料；
- TLS verifier保持unknown revocation fail-closed、检查完整验证链并强制CRL expiration；数据库
  不自行替代TLS证书路径验证。

`RevocationState`同时保存规范trust authority指纹集合、scope→`{number,digest,next_update}`和
最早到期时间。authority指纹对subject DER与SPKI DER做带域分隔摘要；证书顺序或同一subject/公钥
证书的重新签发不改变trust set identity，不能用编码变化绕过旧CRL；只有换公钥或subject才构成新
authority。

## 单调继任与信任轮换

控制器在替换快照前比较当前与candidate：

- 两代trust authority指纹集合有交集时，当前每个CRL scope都必须仍存在；number不得下降；number
  相同则完整CRL摘要必须相同；number上升可新增撤销项；
- trust集合完全不相交时视为完整CA切换，旧CRL scope可移除；新trust set如果配置CRL，仍须通过
  本代全部激活检查；
- 采用old+new重叠CA的渐进轮换时，旧CRL必须保留到旧CA从trust set删除，避免利用增加新CA绕过
  旧撤销状态；
- 从“无CRL”升级为CRL允许；同一或交叠trust set从“有CRL”降为无CRL拒绝；server-only模式的
  revocation state为空。

这是进程内防误配置/回滚合同，不替代配置来源的访问控制。直接old→new trust set的联合切换由
根配置generation原子发布；若需要平滑客户端迁移，使用显式的old+new重叠代并同时携带旧CRL。

## 到期失败关闭

快照提供`temporal_available(now)`。`ReloadableTls::lease`、`authorize`、`is_available`和metrics
的`configurationAvailable`均先检查当前快照最早`nextUpdate`；到期后：

- 新连接不能取得快照；已有HTTP/1.1或HTTP/2连接的新请求返回可重试503；
- readiness返回503，liveness仍为200；
- reload watcher每个tick把首次到期转换为一次`configurationReloadFailures`并保持失败关闭，
  不产生高频重复计数；
- 必须以更高generation和当前有效CRL恢复；仅改写同generation CRL不得绕过快照单调性；
- 使用Unix秒比较，`now == nextUpdate`即到期。系统墙钟回拨不会降低已激活CRL number；外部可靠
  时间同步仍是部署前提。

不在每个请求解析CRL或读取文件；热路径仅读取快照中一个可选`u64`期限并取得当前系统时间。
解析、签名检查、scope构造和有序比较只发生在配置候选路径。

## 模块设计

```text
crates/transport-tls/src/
  revocation.rs       CRL profile、新鲜度、签名、scope、number与继任检查
  material.rs         PEM/DER解析和TLS verifier装配，返回server config + RevocationState
  snapshot.rs         保存state；lease/authorize/readiness统一时间可用性

src/bin/cogniviumd/
  tls_source.rs       watcher tick触发一次性到期失败关闭；更高代恢复

tests/inbound_tls_rotation/
  certificates.rs     两套隔离CA、显式serial与fresh/short-lived/expired CRL
  h2_client.rs        TLS1.3+h2单socket client，不含自动重连
  state_machine.rs    CRL撤销、错误候选、恢复、联合轮换、重启
tests/inbound_tls_rotation.rs
```

所有生产模块保持低耦合并远低于3,000行。`revocation`只依赖有界X.509结构解析、摘要和当前时间，
不依赖daemon、HTTP、Engine、Storage或测试证书生成器。测试直接使用h2协议库，不通过会自动重连
的高层HTTP client证明“同一连接”。

## Production E2E状态机

持久源码树`target/inbound-tls-rotation`中启动一个真实mandatory-mTLS daemon：

1. generation 1：CA-A、server-A、client-A1/A2；A1建立一条ALPN=`h2`连接并成功读取metrics；
2. 预发布fresh CRL-A与后续材料到未被当前配置引用的新文件名，generation/availability不变；
3. generation 2配置最后原子发布，CRL-A只撤销A1：同一A1 h2 sender的下一请求返回503且socket不
   重连；A1新连接不能到HTTP；同CA未撤销A2新h2连接成功并看到generation 2；
4. generation 3错误候选引用过期CRL，激活前拒绝；A2旧h2请求/readiness为503、liveness为200、
   新连接失败且错误候选只记录一次；同generation改为即时签发的短寿命CRL后激活，因为失败候选
   从未成为权威快照；
5. generation 3跨过真实`nextUpdate`后，同一A2 h2连接/readiness立即503、liveness仍200且新连接
   失败；以fresh CRL number递增并保持撤销A1、generation 4恢复；回滚number、同number不同内容、
   错误签名和相交trust set移除CRL在纯模块定向测试中拒绝；
6. generation 5把server cert/key、client CA、client cert与配置切换为完全不相交CA-B，配置根最后
   发布：A2旧h2返回503，A系新连接失败，B1新h2成功；
7. TERM后以generation 5磁盘状态重启，只接受B1。日志扫描不得出现Bearer、SPIFFE值、PEM或路径。

每次切换都等待明确generation/available指标而非固定sleep；阶段有10秒deadline，总测试60秒。
连接指标在最终静止时守恒且回到metrics基线。测试报告记录每条h2连接唯一client-side local port、
各请求状态、代次、reload计数和最终资源状态，但不记录证书、serial、身份或token原文。

## 测试与实施顺序

1. 先提交本ADR和需求矩阵，保持Designed；
2. 实现`RevocationState`纯模块及freshness/signature/scope/number/successor单元测试；
3. 把state接入material/snapshot/controller和watcher到期失败关闭，补确定性时钟边界测试；
4. 实现两CA夹具、无自动重连h2 client及完整真实daemon状态机；
5. 跑transport、daemon、既有inbound TLS/mTLS/连接负载夹具的定向回归，不重跑正式4×10,000；
6. 跑strict Clippy、architecture/formal和规定GCC 14.2.0 ARM64全workspace交叉；
7. 保存脱敏证据、更新验证与需求矩阵，再转Implemented。

配置/PEM/DER/SAN coverage-guided fuzz、握手/复用性能A/B、原生ARM64和24小时轮换分别进入后续
ADR，不能由本功能E2E代替。

## 完成判据

- CRL激活前证明当前有效、由当前CA直接签名并具备唯一scope/number；
- 相交trust set不能回退、替换同number内容或移除既有CRL scope；
- 到期令lease、已有连接请求、readiness和metrics统一失败关闭，更高代fresh CRL才恢复；
- 同一物理HTTP/2连接跨代后不能使用旧身份，且真实撤销/未撤销证书行为正确；
- 完全CA/服务端材料联合轮换及重启只接受新根；
- 定向、真实daemon、strict、架构和ARM64交叉门禁全部退出0。

## 实施与验证结论

提交`2f094de4`实现独立`revocation`模块、激活期签名/freshness/scope/number验证、trust authority
连续性、防回滚、动态到期失败关闭及控制器接入；`7843a373`实现无自动重连的裸h2客户端、两套CA
状态机和失败候选watch基线推进；`960a7767`增加二进制/提交绑定报告，`666867ff`固定本机
GCC 14.2.0并禁用隐式ccache。

干净提交`666867ff`（tree `b8b73b33`）的正式状态机13.416秒退出0：四条物理h2连接均在同一
local port上完成200→503；撤销客户端的新连接不能到HTTP，未撤销客户端可用；过期候选拒绝、
真实`nextUpdate`到期、fresh高号恢复、完全换根和重启均通过。`reloadFailures=2`，无效候选日志
精确1次，最终连接守恒`12=11+1`且合同失败0。完整脱敏绑定见
[ADR-0518证据](../evidence/inbound-tls-rotation-0518.json)。TLS crate 24项、daemon watcher 2项、
API generation 1项、既有入站TLS E2E 2项、新状态机1项、负载夹具编译、strict Clippy、架构/
正式引用和规定GCC 14.2.0 ARM64全workspace交叉均退出0。

本ADR完成判据已关闭并转Implemented。它不关闭性能A/B、fuzz、双原生运行、24小时、物理HDD或
完整L3，全产品继续`execution_ready=false`。

# ADR-0444：Java单次交换传输SPI与有界HTTP/1.1

- 日期2026-10-10；先行设计基线7dd6613f；状态：已实现，专项L1/L2通过，N/最低原生运行时待验
- 负责人主代理；前置0443管理写，所有Java HTTP消费者均直接受影响

## 依据与取舍

0443真实旧Go/Java客户端在服务端消费POST后断连均发送两次，证据在
`target/verification/adr-0443.transport-baseline.aLWcP55F`。Go清除GetBody后
全部100具名叶用例/race/vet通过；Java固定长度streaming虽然关闭重发，
但0443 L2 `ClientContractTest`真实401抛出HttpRetryException，丢失原正文。
失败终态在`adr-0443.l2.tvvZ2Brg`，后续E2E未执行。不能伪造错误正文、
放宽原401断言、只修部分端点、改变JVM全局重试配置或用幂等掩盖隐式重放。

保持Java8、零第三方运行依赖和现有构造方法；新增可注入HttpTransport，
默认使用标准Socket/JSSE的单次HTTP/1.1交换。网络协议与业务DTO分离。
这增加HTTP framing维护成本，故明确限制为数据库API所需子集，并用独立
恶意帧/实际TCP/TLS合同验证，不能仅凭管理用例通过宣布生产认证完成。
不实现HTTP2、压缩解码、自动认证、重定向、代理发现、隐式重试；默认直连
原origin，代理/其他HTTP库通过SPI显式集成，不能偷偷转发凭据到新origin。

## 模块与复用

| 模块 | 责任与调用者 |
|---|---|
| HttpTransport | 公开AutoCloseable SPI：exchange(TransportRequest)，恰好一次尝试；close无受检异常 |
| TransportRequest/TransportResponse | 不可变快照，字节getter复制，headers只读；request携带原origin/固定endpoint、绝对单调deadline、connect帽、response帽；toString脱敏 |
| SocketHttpTransport | 默认实现；单origin、有界idle池、TLS与单次交换编排，不解析业务JSON |
| Http1Codec | 有界请求编码与响应framing，不含租户/业务状态/幂等算法 |
| TransportDeadline | 有界DNS执行器、绝对deadline、socket关闭watchdog；共用标准运行时，不增加每调用线程 |
| CogniviumClient | 原请求准入、header、期限/帽及响应协议/JSON错误；不再持HttpURLConnection |

Client(config)创建并拥有默认transport；Client(config,transport)转移专属所有权，
禁止多个client共享同一有状态实例，close幂等关闭idle及活动socket。无网络准入
失败不调用SPI；合法请求只exchange一次，异常绝不重新调用。SPI实现是受信
扩展：须遵守deadline/cap/单次规则；Client仍复核响应大小、协议版本、媒体
类型/状态和截止时间。Client不能强行中断任意用户SPI实现，因此不承诺将不
遵守合同的插件变安全。所有Java端点共用该路径，原401/403/407正文按原字节
交给apiError，不从status编造code/trace/details。

请求固定origin-form与Content-Length，UTF-8 body不转换；已允许的非ASCII
opaque header按UTF-8编码，拒绝CR/LF/NUL/DEL等控制及非法host/path。不收紧
旧ClientConfig允许的Unicode token构造；不把消息/header或凭据写入异常文本。
TransportRequest是Client包内创建的闭合路由，外部SPI只读取，不提供raw绕过。

## 协议、资源与安全边界

HTTP status仅HTTP/1.0或1.1、三位100..599；拒绝101升级。行帽8192B，
总header/trailer/信息响应合计32768B/128字段，信息响应至多4个。严格CRLF，
拒绝obs-fold/非法字段名/控制字符；关键单值字段重复拒绝，CL与TE同时出现
拒绝；CL为有界ASCII十进制，超过原body帽在读正文前拒绝。仅支持chunked
transfer、identity content encoding；chunk extensions语法有界，trailer不能
覆盖framing/路由/认证/协议字段。chunk大小先与剩余帽比较，正文流最多帽+1。
CL提前EOF为失败，chunked必须完整终止；close-delimited有界且不复用连接。
204/304无正文，非法204 framing拒绝。实际错误status不触发重发/重定向。

依据[RFC9112](https://httpwg.org/specs/rfc9112.html#body.message)实现长度与
分块边界；比规范允许的相同多CL更严格，fail closed。不以available作为正文
完整性证明。每socket保留有界buffer，解析完仍有多余buffer内容不进入池，
不将多余内容作为后续响应。idle池每client最多8个、60秒TTL；不限制原默认
调用并发、不排队业务请求，不pipelining；活动连接close可取消。旧idle失效
直接返回不确定传输失败，绝不新建连接再发同一请求；调用方显式持原key重放。

实施前资源复核：另设每响应chunk framing（长度行/extension/数据后CRLF）
合计1MiB帽，最多body帽+1个chunk（含终止chunk），防止有界body伴随巨大
控制开销。header/trailer原32768帽独立。DNS pending Future同时由watchdog/
client close取消；socket终止先shutdown再close，避免单timer线程被TLS
close-notify的潜在阻塞拖住。正常连接复用不执行终止动作。

原request/connect timeout与消息帽不变。绝对System.nanoTime deadline覆盖
DNS、connect、TLS、发送、响应；SO_TIMEOUT动态收紧，watchdog到期关闭socket
以覆盖阻塞write/慢滴流。watchdog用共享daemon ScheduledThreadPool、取消即
移除；状态原子转移active→finished/expired防止回收后误关复用socket。
DNS共享2worker/64有界队列，Future.get仅剩余时间；拒绝排队/中断归原transport
或timeout。平台DNS若忽略中断最多占有两worker，不无限创建线程；不引入
可绕过DNS权限的外部命令/服务。connect不自动遍历地址重试，同一次请求
只能建立一个连接。首次JSSE系统初始化的运行时开销另记，TLS握手受deadline。

TLS复用Tls12SocketFactory，系统信任根、TLS1.2+，明确设置
[HTTPS endpoint identification](https://docs.oracle.com/javase/8/docs/api/javax/net/ssl/SSLParameters.html#setEndpointIdentificationAlgorithm-java.lang.String-)
及DNS SNI；IP不伪造SNI，不trust-all、不绕过hostname、不改JVM全局工厂。
SPI可接受独立信任策略的实现，默认构造不增加不安全开关。Origin使用真实host
校验，与解析出的地址独立；IPv6方括号只用于Host而不用于peer hostname。

## 开发与验证卡

先设计提交，再实现SPI/codec/deadline/default、接Client，先原401与实际断连
反例L1，再收敛恶意帧、连接复用和TLS/期限；不每次编辑跑全Rust或全部SDK。

- L1：原401正文、generic断连恰好1次；SPI零网络拒绝、header/原body快照、
  一次调用/关闭/脱敏/响应帽及deadline复核；固定/chunked/close framing，
  100/204/304、冲突CL/TE、truncated/巨大/非法行/多字段/尾部攻击；真实fresh
  与reused断连、复用及close；慢header/body/blocked write仍受原deadline。
- L2：全部Java原Client/Retention89、新管理119及新transport具名合同；严格
  --release8/all class52；真实可信TLS正向、不可信/错hostname负向，测试专用
  truststore仅隔离子JVM，不修改主环境。原Go100/race/vet/实际live程序经
  source/SHA复核复用，不因纯Java改动重跑Go。未执行的实际Go/Java新写+原读
  daemon E2E、Rust测试harness strict/default、静态与原cross补完。
- L3/N：稳定生命周期组合仍需全客户端/配置、production；默认transport新增
  parser必须补安全/fuzz、资源/并发/连接复用与真实TLS性能认证，Java8原生
  runtime矩阵另验。Java17上的class52不能充当Java8 runtime证据。原双原生、
  物理HDD/长稳/30对等门禁不变；本单元不宣称完整数据库可发布。

新候选绑定HEAD、源/命令/工具SHA、实际Java class归档/程序、inventory与终态；
编译和用例wall分开，保留0443所有失败、不重复相加。运行时冻结文件，失败
只补受影响层级；Rust1.98.1/GCC14.2.0/原musl/jobs2/容量8GiB/持久盘不变。

### 自动入口接线（先于脚本实现）

check-client-sdk.sh现有Java严格编译后加入管理写、SPI/framing/socket/断连
合同，class52校验扩大到全部实际class。TLS夹具提取check-java-tls.sh，
只接收已有classes目录，自己在持久target新建唯一证据目录、生成三证书及
有限测试truststore，分三个隔离JVM运行，不清理历史证据。L2只调用Java
实际消费者与该TLS脚本；不为验证新增入口重跑完整五SDK。

### 共通传输直接消费者补验（先于进程夹具实施）

除了Retention读/管理写，新默认传输还影响原Java Resource/Memory/Outbox。
新增独立core进程夹具，复用原30秒Runner/64KiB日志和原daemon：before由小
Java适配器直接调用未改ClientE2eTest（资源幂等/读回、Memory联合检索、
Outbox/ack及wrong-token 401）；TERM重开后after读取同资源/Memory/Outbox，
最终离线verify。隔离DB避免污染管理写的原commit审计断言。适配器不复制
原核心测试算法、不改变任何产品期限/帽，仅衔接原phase/base/file参数。

### TLS取消所有权复核（先于反例与修复）

00b29806 L2现有全部通过仍不证明TLS阻塞write的关闭锁行为。当前guard的
attach把底层TCP替换成TLS wrapper，watchdog调用wrapper shutdown/close
可能碰到provider输出锁；不能让共享单timer线程依赖provider锁进展。
先补可控socket所有权反例：attach raw再wrapper，到期必须关闭raw而不
触碰wrapper；另外加真实可信TLS复用连接上的8MiB阻塞write、实际栈与
200ms原调用deadline验证。测试服务端有限延迟解除仅用于失败收尾，不能
用它代替watchdog成功或增加产品期限。

guard保留raw abortSocket，TLS attach仅更新读timeout目标；finish原子清掉
两者，idle复用重新attach原raw及TLS。active集合只持raw，Connection保存
raw/wrapper二者；终止先close raw再close wrapper，正常复用不关闭。
watchdog/client cancel只关闭raw，provider清理由退出交换的线程执行。
新连接失败、TLS包装/attach/池释放和client close竞态都不得遗失raw。
所有权单元+实际TLS阻塞/原Socket合同L1；稳定后Java原读/写/401与三项
真实daemon路径L2。Go/Rust生产/夹具未改，原实际程序与strict/cross经SHA/
差异证明复用，不重新编译Engine或启动完整产品。Java8原生运行仍单独列门禁。

最终65e17d93按上述设计关闭两个实际反例，结果见
[专项验证](../RETENTION_NATIVE_MANAGEMENT_VERIFICATION.md)。原L2及失败均保留，
最新397不同用例不与旧轮重复相加；L3/N与完整产品目标仍开放。

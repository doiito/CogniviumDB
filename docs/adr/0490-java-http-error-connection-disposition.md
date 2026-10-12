# ADR-0490：Java HTTP错误响应连接处置

- 日期：2026-10-12；状态：已实现，相关L2通过
- 输入：ADR-0489 Retention控制case 13/22的同构`Broken pipe`
- 范围：Java 8默认HTTP/1.1传输；不修改服务端鉴权顺序或产品数据语义

## 问题与不变量

Java默认传输最多缓存八个同源HTTP/1.1连接。当前codec在完整读取响应后，只要
响应是HTTP/1.1、未声明`Connection: close`且输入buffer没有多余字节，就允许
复用；它不考虑最终status。0489中管理POST的鉴权提取器按设计在body之前返回
403。服务端可以在未消费请求body时结束该HTTP/1连接，而响应未必携带显式
close token；Java把socket放回idle池，紧接着的第二个请求在写入时收到
`Broken pipe`。

必须同时保持以下不变量：

1. 未授权请求不读取、不缓冲、不解析body，避免慢请求和大body绕过前置鉴权；
2. transport对任何请求都只尝试一次，尤其不得在部分或完整写入后自动重放
   管理写；不依据幂等键臆测服务端是否已经提交；
3. 2xx成功响应继续允许有界keep-alive复用，显式close、HTTP/1.0、close-delimited
   body、多余buffer和协议错误仍禁止复用；
4. 不修改REST/OpenAPI、格式1.3、凭据、deadline、响应大小或生产资源预算；
5. Java源码继续以`--release 8 -Xlint:all -Werror`编译，class major保持52。

## 方案裁决

把“连接是否可复用”定义为codec完成响应 framing 后的保守传输策略：仅2xx响应
有资格进入既有HTTP版本/header/buffer复用判定；所有非2xx响应在返回原始
`TransportResponse`后关闭当前连接。`CogniviumClient`仍按原逻辑解码并抛出
原始`ApiException`，调用方下次显式调用才新建连接。

选择全部非2xx而不只401/403，是因为路由、协议版本、内容类型、鉴权、限额和
业务前置检查都可能在消费body前终止；传输层不应复制服务端每一种早退知识。
错误路径牺牲一次keep-alive不会影响成功热路径，却消除一类跨版本/代理实现的
半关闭复用风险。3xx同样是本SDK不接受的响应，因此也不进入idle池。

不在服务端通用错误对象中强塞`Connection: close`：它是HTTP/1 hop-by-hop语义，
会把传输协议细节带入业务响应，并可能与HTTP/2边界冲突。不使用socket存活探测：
探测与下一次write之间存在TOCTOU，TLS下也不能可靠无损窥探。不在write失败后
重连重放：write失败不能证明对端未收到完整请求。

实现保持局部：`Http1Codec`只收紧已有`reusable`布尔值，连接池和deadline所有权
不增加新状态、线程或锁。相关文件远低于3,000行，不引入依赖或新公共API。

## 验收设计

按由小到大的L1/L2顺序执行，并受主机负载准入约束：

1. codec确定性合同：无close header的200可复用；204可复用；300、401、403、
   409、503均不可复用；显式close/HTTP1.0/多余buffer原合同保持；
2. socket合同：第一个连接返回没有close header的403后结束，客户端保留原
   status/code/body；下一次显式管理调用建立第二个连接且服务端只观察一次
   请求。既有“复用连接断开不重放”和“stale idle不重放”继续通过；
3. 全Java合同、真实socket/TLS、Java 8严格编译和major-52检查通过；不因本次
   Java局部改动重复五语言全回归；
4. 在持久ext4、原1.98.1工具链和低I/O压力窗口中，只重跑0489失败的case 13、
   22；要求Go/Java before/cross/after、TERM、原key重放和审计全链退出0；
5. 架构、正式文档和git清洁门禁通过，保存命令、stdout/stderr、源码及证据
   manifest。Java字节码架构中立，本批不以交叉编译冒充原生ARM64运行。

任何测试不得增加请求/服务端deadline、修改凭据序列、删除第二个拒绝请求、
开启自动重试或把0489原失败改写为通过。相关L2通过后另行设计全新完整软件L3；
物理HDD、原生x86-64/ARM64、性能、安全、断电和长稳N门禁仍保持开放，
`execution_ready=false`。

## 实施终态

实现`b29e35fb`只修改Java codec及两个合同文件，共39行增、3行删。codec完成
framing后仅允许2xx进入原有HTTP/1.1/header/buffer复用判定；非2xx仍把完整
status/header/body交给上层形成原`ApiException`，随后关闭连接。连接池、deadline、
请求次数、服务端、Rust/Go及公开API均未修改。

有效Java L2在同一进程等待34个样本，遇到训练I/O峰值avg10/avg60
69.67%/37.37%时保持等待，最终连续12个样本合格后以0.03%/1.17%准入。
137个class全部为major 52；完整Java合同产生740条具名PASS，真实socket证明
403连接不复用且后续管理写只发送一次，原断线/stale禁止重放合同及TLS四路径
全部通过。先前一次仅到preflight即退出的`java-l2-01`保留且不计执行成绩。

精确进程回归再次在同一进程等待12个样本后准入；复用0489已哈希的Rust测试
程序、production daemon和Go程序，只替换当前Java class。原case 13取得
Go/Java before/after通过，原case 22取得Go/Java before/cross/after通过，分别
1通过/0失败，原deadline、凭据、请求序列、TERM和审计断言未改变。架构、
Rust 1.98.1及正式文档门禁通过。详见
[验证记录](../JAVA_HTTP_ERROR_CONNECTION_VERIFICATION.md)和
[结构化证据](../evidence/java-http-error-connection-0490.json)。

因此`java_http_error_connection_l2_pass=true`，0489两个具体失败已在当前实现
上关闭，但0489本身仍为失败且不得续接；新完整L3及所有N门禁仍开放，
`software_l3_pass=false`、`execution_ready=false`。

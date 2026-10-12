# Java HTTP错误响应连接处置验证

- 日期：2026-10-12
- 设计基线：`8b1ce5f7d7f62fbcee01fc3b51e7c39f0b8df701`
- 实现：`b29e35fb5416b1f9739c6c4a9ec900b1dbec02ac`
- 实现tree：`1143fbaf0d7071762803ac2ddaef1662e5f08683`
- 结论：Java相关L2及0489两项精确真实daemon回归通过；完整软件L3尚未重跑

## 实现与安全边界

`Http1Codec`在完整读取并验证响应framing后，只有2xx响应才有资格进入原有
keep-alive判定；3xx、4xx和5xx均返回原始响应后关闭连接。2xx仍要求HTTP/1.1、
无`Connection: close`且buffer无额外字节。该策略覆盖服务端可能在请求body前
返回的路由、鉴权、协议、限额和业务拒绝，无需把服务端早退知识复制到客户端。

客户端不探测idle socket、不在write/read失败后重连、不自动重放任何请求。
服务端未授权body仍保持零poll，响应status/code/details/raw body不变。实现只改
3个Java文件，共39行增、3行删；最大相关文件328行，无依赖、线程、锁、公共API、
REST/OpenAPI、格式1.3、deadline或资源预算变化。

## Java完整L2

有效证据根为
`target/verification/adr-0490-implementation/java-l2-02`。runner在同一获准
进程中每10秒检查当前提交、clean tree、8 GiB容量及I/O PSI，要求连续12次
full avg10/avg60均不超过5%。03:04:13 UTC启动后共记录34个样本；训练负载使
峰值达到69.67%/37.37%，runner没有提前执行。03:09:47 UTC以0.03%/1.17%、
可用162,152,271,872字节准入，03:09:59 UTC退出0。

全部Java main/test源码以`javac --release 8 -Xlint:all -Werror`编译；137个class
全部为major 52。客户端核心、Retention read/write/switch/scrub/reclamation/
catch-up、SPI、replay、codec、socket、deadline ownership共取得740条具名PASS；
TLS继续通过可信HTTPS、hostname mismatch、不可信证书及blocked-write取消。

新增确定性覆盖证明：200/204可复用；300/304/401/403/409/503不可复用；一个
无close header的403返回后，下一次显式管理写建立第二条连接且只被服务端观察
一次。原“复用连接断开不重放”和“stale idle不重放”均继续通过。

第一次`java-l2-01`在获准进程开始时仅写入START/TERMINAL并于preflight退出1，
没有进入编译或测试，且不计成绩；其目录保留。随后把等待与执行收敛到同一
进程，避免外部观察与实际启动之间的窗口竞态，没有覆盖失败证据。

## 0489精确真实daemon回归

证据根为
`target/verification/adr-0490-implementation/targeted-live-01`。runner再次要求
连续12个合格样本，于03:17:13 UTC以0.00%/0.89%、可用155,489,677,312字节
准入。它验证0489原Rust测试程序SHA
`48a18c2995c0f9ef7dc50c4f8db5251fa33b7fb61b444cb89d501c6459552d57`、
production daemon SHA
`3589fd4f9d281d2c7ef9295509dcb551c9b6a4aa45229230399be29cf74b645f`
及原Go制品manifest，并验证除docs/Java外相对候选`4c5849af`无源码变化。

只执行原失败两项，均保持`--exact --ignored --nocapture`和原请求/期限：

| 原case | 实际阶段 | 结果 |
|---:|---|---:|
| 13 switch | Go before、Java before、Go after、Java after | 1通过/0失败，1.84秒 |
| 22 reclamation | Go/Java before、cross、after | 1通过/0失败，2.63秒 |

case 13/22的capacity guard最低可用空间分别为155,489,341,440和
155,489,034,240字节。真实daemon启动、鉴权拒绝、后续管理写、审计、TERM、
原key重放及重开验证全部执行；没有运行其余24项，也没有用旧绿色结果替代。

## 证据与裁决

Java L2 runner、stdout、stderr、source manifest及证据manifest SHA-256分别为
`6db2981716f78d729db51e1bc60252bc2497951aaed1426e750428dbaa8ca3d9`、
`bcfd44445a3c017879877bccde0961e7cf1073fed7290bafe1f42253f77e4ebd`、
`03cafb01c34a9cdea9505a0d25b9bd9aba0df591e037470bbe424837a9e34361`、
`1c2e128fe47a7decd946c2855e14e2cb2718d21ce4278263352fe40a0fbbfde0`、
`a94784ca145fa6e00e730574dab363caa3cafa5459c0864ddd05fb5db8c2d72a`。
精确回归runner、case 13 stdout/stderr、case 22 stdout/stderr及证据manifest
SHA-256分别为
`897becaf53b63bcc8431fd81ae77eb53f2c3cb074c63d076d4757e9ccdcde8b0`、
`8a10e3aa89e69e86bbe5165e7346aaf11cb374eec678230833586d37840ddb43`、
`e21d4134e4fc1d3ea0f73ce420ed184c601a631ddf8ddc74ebd6e712053d38bd`、
`be57aa30fe833ba8c0cc8bbae073be3c73159b4015594810fd36626b35aa903e`、
`a7a02b309e54203110c53b2a335014933db4513a6a00efcaaeb8919d45d4c25a`、
`d7e6932f7bba5dbeef6306ffcb893e3f2dd5d2fbb2bc2a5c5a1c7507f883b75a`。

架构/3000行、API前置鉴权、Rust 1.98.1和正式文档门禁通过。因此只关闭
`java_http_error_connection_l2_pass`。0489仍为失败，新完整软件L3必须从零
执行；原生双架构、物理HDD、性能、安全、断电和长稳N门禁均不变，
`execution_ready=false`。

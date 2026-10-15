# ADR-0517：入站 TLS 全生命周期准入与 10,000 连接资源门禁

- 日期：2026-10-15；状态：Implemented / scoped production gate passed
- 承接：ADR-0515、ADR-0516
- 范围：TCP accept 到 HTTP 连接销毁的准入、单来源公平、守恒指标、production 资源压力验收
- 不改变：数据库 format 1.3、HTTP/API wire、TLS 1.3/mTLS 身份语义、Bearer 授权、请求重试语义

## 问题与结论

现有 listener 有全局与快照级握手 permit、握手 deadline 和成功队列，但 permit 在握手任务结束时
释放。握手成功并交给 HTTP runtime 后，keep-alive 连接不再受 transport 层硬上限约束。因此
现有“最大 4,096”只证明在途握手有界，不能证明 daemon 的连接 FD、连接任务和 TLS session
内存在合法但空闲的 TLS 连接风暴下有界。

本 ADR 增加独立的连接全生命周期准入。一个连接 permit 从 TCP accept 后开始持有，贯穿握手、
身份提取、成功队列和 HTTP/1.1 或 HTTP/2 生命周期，直到最终 I/O 对象销毁才由 RAII 归还。
同时增加按规范化对端 IP 的上限，避免单一直接来源占满全部连接。握手 permit 继续作为更小的
CPU 并发子上限，两者职责不合并。

完成实现后，以四类各 10,000 次的真实 production daemon 场景证明资源上限和恢复：不发送
ClientHello、畸形 TLS、未知客户端 CA、以及已完成 TLS 但保持空闲的连接。该门禁关闭
ADR-0515 的 10,000 连接资源缺口，但不关闭握手/复用性能 A/B、parser fuzz、双原生、24 小时
轮换或完整 L3。

## 配置合同

`cognivium.transport-tls.v1`增加可省略的闭合对象：

```json
{
  "connections": {
    "maximumConcurrent": 512,
    "maximumPerIp": 128
  },
  "handshake": {
    "timeoutMillis": 5000,
    "maximumConcurrent": 256,
    "acceptedQueue": 256
  }
}
```

不变量：

- `maximumConcurrent`与`maximumPerIp`均为1..=4,096，且per-IP不得大于总连接上限；
- 握手并发与成功队列均不得大于总连接上限，拒绝不可到达或自相矛盾的配置；
- 缺省总连接上限512、单IP上限128；原握手缺省256、成功队列256不变；
- 同一配置快照拥有自己的连接 permit，热更新后旧连接继续占用旧快照额度；独立 listener 级
  4,096硬 permit跨全部快照生效，防止代际叠加突破进程transport上限；
- IPv4-mapped IPv6地址先规范化为IPv4，同一地址不能通过两种表示绕过per-IP上限；
- per-IP计数表只为活动连接保留条目，零计数立即删除，因此条目数不超过活动连接数；
- Linux启动和热更新在激活前读取当前进程open-file soft limit，要求至少容纳配置连接上限加
  固定256 FD运行余量；listener全局额度进一步取`min(4,096, soft limit - 256)`，使多代旧连接
  叠加也不能侵占保留FD；解析失败或额度不足失败关闭。非Linux不伪造已验证证据，平台发布矩阵
  仍只认证Linux x86-64与ARM64。

连接上限不是请求并发、租户限流或DDoS清洗。反向代理/NAT下多个客户端可能共享一个IP，部署者
应按拓扑显式提高`maximumPerIp`，但不能超过总上限。内核SYN/backlog、网络层速率限制和上游
清洗仍由部署层负责。

## 模块设计

```text
crates/transport-tls/src/
  config.rs             ConnectionLimits与跨字段不变量
  process_limit.rs      Linux /proc/self/limits严格有界解析与FD余量检查
  admission.rs          全局/快照permit、规范IP计数、RAII守恒owner
  governed_io.rs        持有connection admission的AsyncRead/AsyncWrite TLS包装
  listener.rs           accept、连接准入、握手子准入与成功队列
  snapshot.rs           快照级permit及低基数守恒指标

crates/testkit/src/
  process_resource.rs   指定PID的RSS/HWM/FD/thread/CPU只读采样

tests/inbound_tls_load/
  plan.rs               不可变shape、阈值及配置校验
  resources.rs          daemon采样、峰值与最终恢复裁决
  workload.rs           四种10,000连接actor
  evidence.rs           闭合、无覆盖、源码/制品绑定JSON报告
tests/inbound_tls_load.rs
scripts/test-inbound-tls-load.sh
```

生产模块每个文件目标低于800行、硬性低于3,000行。资源采样放在共通testkit，不复制OIDC/MCP
测试的`/proc`解析。生产TLS crate继续不依赖Engine、Storage、索引、HTTP client或测试模块，
不增加完整认证框架或第三方连接池。

### 准入所有权

accept loop按固定顺序尝试：当前快照lease → listener全局连接permit → 快照连接permit →
规范IP计数owner → 握手permit。任何一步失败立即关闭socket，不创建等待future。连接owner在
取得三项连接准入后增加`connectionsAdmitted/activeConnections`，随后移动进握手任务；失败
握手、身份拒绝和队列拒绝直接drop，成功则移动进`GovernedTlsConnection`。HTTP runtime销毁
I/O对象时才增加`connectionsClosed`并归还全部连接额度。

握手结果改为显式RAII outcome。task在成功、TLS失败、timeout、身份拒绝、队列拒绝或取消中
恰好记录一种终态；listener shutdown/abort不能只减少active而漏记结果。

不在热路径构造高基数标签，不记录IP、证书、SNI或底层TLS错误文本。per-IP map只用于准入，
不导出成员。

## 守恒指标

在已有指标上增加：

- `connectionsAdmitted`、`connectionsClosed`；
- `connectionsOverloaded`、`connectionsPerPeerRejected`、`connectionsUnavailable`；
- `activeConnections`、`peakActiveConnections`、`activePeers`、`peakActivePeers`；
- `handshakeCancelled`。

静止健康状态必须满足：

```text
tcpAccepted
  = connectionsAdmitted
  + connectionsOverloaded
  + connectionsPerPeerRejected
  + connectionsUnavailable

connectionsAdmitted = connectionsClosed + activeConnections

handshakeStarted
  = handshakeSucceeded
  + handshakeFailed
  + handshakeTimedOut
  + identityRejected
  + acceptedQueueRejected
  + handshakeCancelled
  + activeHandshakes
```

累计计数使用饱和原子；active/peer owner不得使用饱和减法掩盖双重释放，递减CAS发现零值时
保持零下界并记录合同失败计数。指标只用于诊断和门禁，不作为准入authority。

## 10,000连接production门禁

专项只接受显式的新持久工作目录和新JSON报告路径，拒绝`/tmp`、`/dev/shm`、tmpfs/ramfs、已有
路径、非当前源码绑定production二进制和不匹配摘要。存储介质不是TLS性能结论，但持久证据不能
因tmpfs或自动清理丢失。

一个真实mandatory-mTLS production daemon按固定配置运行；测试先建立一条健康复用连接用于
读取metrics，随后按独立阶段执行，每阶段目标是daemon实际`tcpAccepted`增量至少10,000，而非
只统计客户端attempt：

1. `silent_client_hello`：连接后不发送字节，命中握手deadline；使用有界wave，客户端自身不
   同时持有10,000 FD；
2. `malformed_tls`：发送固定有界畸形record，必须归为握手失败或连接过载，不能到HTTP；
3. `untrusted_client_certificate`：完整TLS 1.3尝试但客户端链不受信，固定并发不超过握手上限，
   确保证书验证路径真实执行；
4. `authenticated_idle`：先占满单IP连接额度并保持握手后的空闲TLS连接，再执行至少10,000次
   额外连接；必须由per-IP准入拒绝且既有metrics连接仍可用。释放idle连接后新连接必须恢复。

每阶段都检查daemon未退出、HTTP业务恢复、metrics守恒、`activeHandshakes/queuedConnections`
归零、`activeConnections`回到基线。全程精确峰值不得超过配置。daemon进程资源硬门禁：

- final FD不超过baseline+4，final thread不超过baseline+2；
- final RSS不超过baseline+16 MiB，HWM相对baseline不超过128 MiB；
- 每阶段有300秒单调deadline，总门禁有20分钟deadline；
- 客户端actor并发和本地FD同样有硬上限，连接失败不能无界重试，attempt上限为目标accepted的
  四倍；若内核backlog或主机能力无法产生目标accepted则明确失败，不缩小10,000目标。

报告保存每阶段attempt/accepted、固定错误分类、wall/进程CPU、资源baseline/peak/final、完整
前后指标和所有裁决。时间只用于证明deadline内完成，不声明吞吐SLA或性能改善。

## 测试与实施顺序

1. 先提交本ADR与需求矩阵，保持`Designed`；
2. 实现ConnectionLimits、FD soft-limit解析和边界单元测试；
3. 实现模块化全局/快照/per-IP admission、governed I/O与指标守恒；
4. 完成in-process连接生命周期、代际叠加、queue/shutdown/cancel和恢复测试；
5. 实现共通process sampler及production 10,000×4专项，先用缩小shape验证harness；
6. 在本机资源准入后只执行一次正式shape；本机无法满足loopback/FD能力时才使用既定远端x86-64，
   远端结果必须绑定同一源码和production二进制；
7. 跑transport/daemon定向L2、strict Clippy、architecture/formal、规定GCC 14.2.0 ARM64交叉；
8. 结果通过后更新ADR、验证记录和需求矩阵。性能A/B、fuzz、原生ARM64和24小时轮换另行设计。

小迭代只跑受影响模块；完整10,000门禁只在实现冻结后执行一次，不因文档或夹具小改反复运行。

## 完成判据

- 成功TLS连接在HTTP生命周期内持续占用listener与快照连接permit；
- 单一规范IP不能突破配置额度，代际叠加不能突破4,096硬上限；
- 全部拒绝/取消/失败/正常关闭路径守恒且静止归零；
- 四类各10,000次production场景、daemon业务恢复和RSS/FD/thread门禁退出0；
- x86-64软件门禁与规定ARM64全workspace交叉通过；
- 正式文档不把本门禁表述为性能、fuzz、双原生、长稳、物理HDD或完整L3通过。

只有以上全部完成后，本ADR转为`Implemented`。全产品仍保持`execution_ready=false`。

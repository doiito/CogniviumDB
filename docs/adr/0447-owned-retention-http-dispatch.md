# ADR-0447：Retention HTTP 共通有界工作调度与失败取证

- 日期：2026-10-10
- 状态：已实现，专项L1/L2通过；全产品L3/N仍开放
- 基线：a3143b6615a7ec06259b06fcd575fd80702ad09d

## 问题与边界

register/fail 在异步 handler 中直接调用同步 Engine 持久提交；build 已使用
spawn_blocking。实际 Storage 同步暂停会阻塞当前异步执行线程。此前两项真实
HTTP E2E 分别发生客户端5秒超时和408，但未读取错误 body、临时日志在 unwind
后被删除，不能追溯408的准确操作或错误码，也不能认定调度是唯一原因。

本单元只修复写接口调度所有权并完善诊断，不修改 WAL、持久布局、fsync、
Engine 提交算法、期限、默认并发、请求合同或SDK。实际存储慢尾与生产认证仍
是独立未关闭项；不引入猜测性的延迟同步或批量同步。

## 设计

1. `api/retention/dispatch.rs` 共通 helper 接收数据库 Arc、原请求内存 owner、
   worker closure 和 JoinError 映射函数。预留原 build 的8192字节 dispatch
   费用后才入实际 blocking 队列。请求 owner 移入 closure，HTTP future 被取消
   不会提前退款；队列和执行期间均持有。有限父预算限制实际排队总量。
2. register/fail 在原权限、query/header/body/语义验证后冻结绝对 deadline，
   owned tenant/scope/key/request 全部移入工作项；同步 Engine 调用与受预算
   receipt 编码均在工作线程。排队不能重置期限；过期调用仍走原 Engine 零
   副作用校验。普通错误保留原合同；异常 JoinError 返回503 RecoveryRequired
   `RETENTION_WRITE_WORKER_FAILED`，要求原键恢复，不声称回滚已持久提交。
   Engine 原 WAL unwind fencing 不变，不在 HTTP 再建立第二套恢复协议。
3. build 复用调度 helper，保留现有 catch_unwind、进度错误与费用转移：dispatch
   owner 显式传入 closure，错误 response 继续持有它直到 body 释放。成功 body
   继续由原受预算编码 owner 持有。不得因抽取 helper 改变 build 错误码。
4. testkit 提供无异步依赖的有界诊断内核：只解析允许的稳定错误码、retryable
   与 canonical UUID trace_id；拒绝重复关键字段、非法码/trace、超长/畸形输入。
   不输出 message/details、原 body、请求/key、认证头或完整 reqwest 错误 URL。
   root 进程夹具共用有界响应 reader，错误最多4096字节，成功仍使用原输出上限，
   保持原客户端总5秒期限。错误包含静态操作标签、status和经过筛选的诊断。
5. Daemon 保留最初 stdout 文件的只读克隆 handle；panic 时先 kill/reap 原 child，
   再从该已验证 regular-file handle 复制最多64KiB尾部到显式配置的
   `COGNIVIUM_TEST_EVIDENCE_DIR`。使用私有随机 create-new 文件，0600，禁止覆盖；
   不通过日志路径重新打开，不将原始日志打印到对话。无环境变量或保存失败
   best-effort 返回，不在 Drop 再 panic。证据目录为受信任的本机运行器目录，
   不声明原始日志已脱敏；受限文件供人工诊断，终端只显示保存结果。

## 计划与验证

先提交本设计，再实现。L1 首先验证真实 current-thread runtime 的 Storage prepared
暂停：独立线程有界 backstop 无论成功失败都释放暂停；暂停期间 health 必须
响应。覆盖 register/fail、HTTP abort 后费用保留/最终退款与原键唯一重放；
真实 blocking queue 饱和的1ms绝对期限、有限准入503、未开始时零 I/O/零提交、
abort 后仍持有费用。新增诊断内核测试畸形/超长/重复/秘密字段、私有证据权限、
文件尾截断、输出碰撞不覆盖和错误 best-effort。

L2：原 build 调度两项、Retention API 全非进程合同（默认并发）、受影响 root/testkit
严格检查；同源码实际 daemon 的 build/write 两项 E2E，原请求默认1秒及客户端
5秒不变。失败保留当前终态、body分类和日志，不能通过改超时挑绿。读取夹具
共通 reader 改动时加原 read 进程 E2E。检查实际用例数量，ignored/0项不算通过。

生产影响限定 HTTP 写调度；Engine/native算法未改，ADR-0446 的132个 Engine
与99进程/60 WAL场景证据可以按源码差异复用但不宣称新运行。当前两项 HTTP
失败只有本轮实际相关证据才能更新状态；全客户端、生命周期后续switch接口、
L3/N、物理HDD及双原生仍按原追踪门禁，不能由局部通过代替。

工具链Rust1.98.1、原GCC14.2.0、jobs2、8GiB保护及持久盘TMPDIR不变；不用云端
或磁盘清理扩张本轮范围。每个源文件少于3000行；记录编译和测试wall，冻结
运行候选直到 handle 终态，不在后台验证期间改源码/HEAD/文档。

## 异常路径验证细化（先于新增夹具）

实际异步 worker 的 JoinError 不能只用合成 panic 证明。新增 register/fail 各自
真实 WAL AppendBegin 的 Error/Panic 组合，在公共 router 验证非成功结果；Panic
必须映射原设计503错误码。真实故障触发、父费用归零、关闭数据库并重新打开、
原键/原请求成功恢复和 verify 都实际执行。不替换 Engine 原20项 WAL矩阵，
也不将4个嵌套场景当4个新增独立case。客户端及产品期限保持不变。

非 daemon 的既有 SDK/MCP 子进程虽复用 Child owner，但仍不保存原始日志尾；
其新字段显式None，仅实际数据库 daemon 持有原日志handle。不改变这些客户端
的执行、输入或验收合同，不因初始化字段修正默认全客户端重跑。

## 结果

9865eabf先设计，9124e0f6取得旧同步handler真实阻塞反例，084bfe0c实现，
0a6db822补常量引用及非daemon初始化；392a0ece先细化实际WAL验证、9bd2309e
新增，81c4f5d4仅纠正零I/O夹具baseline。41不同用例通过（14新/27相关），
33项默认并发API及实际daemon write/build/read三项原期限E2E通过；严格、默认、
静态与原cross通过。首次编译/夹具失败保留，历史慢同步不据单次关闭。
程序、终态及复用范围详见[专项验证](../RETENTION_HTTP_DISPATCH_VERIFICATION.md)。
未合主线/未发布，execution_ready=false；其余功能和L3/N仍开放。

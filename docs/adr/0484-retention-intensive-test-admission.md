# ADR-0484：Retention耗盘故障矩阵的有界并发准入

- 日期：2026-10-11；状态：已实施并通过默认并发Retention L2
- 基线：`aa9ea322`；承接ADR-0482失败与ADR-0483隔离诊断
- 原则：保留产品期限和默认test harness并发，以显式资源类准入替代碰运气

## 诊断与边界

0482主库lib在32个默认测试线程中同时运行batched Ready、public prepared、
native switch和warm WAL四个完整故障矩阵。保留日志中的四个不同父线程及进度
相互交叠；三个进程矩阵还各自串行创建真实子进程。失败均发生在已完成25～31
个内部观察之后。三个构建失败的收据没有底层failed/cancelled I/O，错误是原
30秒操作期限；pause失败也是原30秒等待。0483用同一旧程序逐项隔离时4/4通过，
但测试自身把I/O PSI full avg60从3.34%最高推到23.39%。

这些证据证明当前失败与组合负载相关，但不证明某个PSI值是充分根因。产品在
deadline内未完成时拒绝是正确语义，不能延长期限、自动重试、删除同步或启用
0481未获数值资格的策略来让测试变绿。默认`DatabaseRuntime`不使用隐式全局
registry也是公开隔离合同；不能为测试把所有独立数据库暗中接到生产单例。

本ADR治理所有会自行遍历完整WAL或进程故障点的Retention test-only负载，而不
只给0482失败项加特例。静态清单共11项：build的actual/batched WAL及
native/batched process四项，catch-up的warm WAL/public prepared两项，switch的
activation/rollback WAL及native process三项，terminal的WAL/process两项。
四个child entry仍保持ignored且不单独取得permit；四场景的switch install测试
不是全故障点矩阵，不进入该资源类。

本ADR不改变生产Rust/API、
格式1.3、I/O governor、耐久屏障、矩阵内容、内部进程并发、资源帽、产品期限、
libtest默认线程数或ignored状态。跨进程生产部署仍应使用明确的实例/runtime
规划与操作系统I/O隔离；本次不把测试调度器伪装成生产host governor。

## 资格测量

实施前复用0482旧程序SHA-256
`f3a5c4422aaa2f4be2d3cca8193688af9de4e421a06c129fb32b1ca158cd332e`。在持久ext4、
`I/O PSI full avg60 <= 5%`及8 GiB capacity guard下只运行一次两组二路并发：

1. batched Ready与public prepared；
2. native switch与warm WAL。

每项仍是独立`--exact --nocapture`进程，使用全新TMPDIR；记录程序/runner、起止、
exit、wall、前后PSI及stdout/stderr摘要。任一失败就拒绝容量2，不反复挑绿，
重新设计而不是退化为全局串行锁。全部通过只证明本机该固定输入的二路资格，
不是性能或物理HDD认证。

## 共通准入组件

在`cognivium-testkit`新增独立小模块`concurrency_gate`，提供固定容量、FIFO ticket、
单调期限和RAII permit。构造时拒绝0容量；等待者按ticket顺序进入，permit Drop
归还并唤醒；mutex poison、ticket溢出、期限到达均返回明确错误，绝不soft skip。
快照至少暴露capacity、active和waiting，用于合同断言，不暴露路径、payload或
环境秘密。只使用safe Rust标准库，x86-64与ARM64语义一致。资格实际于
13:47:32～13:50:07 UTC执行，预检full avg60为0.01%；两组4/4退出0，单项wall
40.040、73.046、82.048、59.044秒。第二组开始时full avg60已为19.09%仍通过，
但这只支持固定容量选择，不形成压力阈值或性能声明。

Retention测试父模块拥有唯一test-only静态gate，容量固定为2且无环境变量降级。
上述11个外层矩阵在创建第一个fixture前获取permit并保持到全部内部场景结束；
子进程不重复获取，因为其生命周期被父permit覆盖。最多两个矩阵并发，不是
全局串行；其余约893个主库测试仍由原默认harness调度。等待上限固定10分钟，
超时必须panic并包含有界快照，不能转为ignored、return或重试。

直接合同覆盖：容量2确实允许两项重叠、第三项FIFO等待、释放后精确交接、等待
超时不泄漏active/waiting、panic展开时permit Drop归还、快照不越界。测试只用
channel/barrier建立happens-before，不以sleep先后冒充FIFO证明。所有新增或修改
文件保持3000行以内。

## 验证与裁决

实施顺序是：先提交本设计；执行一次资格测量；资格通过后实现共通gate和11处
显式接线；运行testkit精确/L2、11项清单/精确接线路径及root strict Clippy/原ARM64
交叉静态门禁。随后用一次默认并发`engine::retention_control::`组合确认gate在
真实harness中被竞争，而不是仅靠单元测试。失败保留终态并回到设计，不重跑。

该范围闭环且候选冻结后，0482以来的test-only修复组成一个稳定批次，才启动
一次新的完整软件L3。L3命令仍不传`--test-threads`，所有原矩阵和期限不变；
必须验证实际gate快照/竞争合同，不能把不同源码的隔离绿灯拼成通过。完整L3、
原生双架构、物理HDD、性能/RSS/P99、安全和长稳仍分别裁决，
`execution_ready=false`。

## 实施终态

共通gate、11处外层接线及固定诊断已按设计实施。gate合同6/6、testkit 41/41、
代表性process精确项、root/testkit严格Clippy和原ARM64交叉静态门禁通过。唯一
一次默认并发Retention L2清单145，实际138通过/0失败/7 ignored；11条ticket
为0～10，`peak_active=2`、`peak_waiting=9`，证明容量和FIFO在真实harness中
生效。完整结果见[验证](../RETENTION_TEST_LOAD_ADMISSION_VERIFICATION.md)及
[结构化证据](../evidence/retention-test-load-admission-0484.json)。

本结果关闭0484的L1/L2交付，不改写0482原失败。新软件L3尚未执行；其余N门禁
保持开放，`execution_ready=false`。

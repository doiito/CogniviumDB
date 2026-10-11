# ADR-0475：原账户绑定的共通有界耐久屏障

- 日期：2026-10-11；状态：A共通组件实现及L1/L2通过，B/C接线与性能待实施
- 基线c88709f1；承接0474同步等待证据，不关闭三项期限失败

## 总体计划与本单元边界

完整优化按依赖推进：A共通原账户绑定和有界同步屏障；B制品workspace的
显式可选接线、延迟文件所有权和Manifest前屏障；C直接消费者/故障恢复及
配对性能、双原生/物理介质验证后决定默认。不能用A完成冒充B/C或原慢尾
修复，本轮实现A。B必须保持全部文件耐久后才能install/Ready/WAL，不能
简单并发现有write_final、删除同步或让后台工作逃逸到方法返回之后。

现有作用域是TLS，仅run线程内生效。调度worker若仅clone未绑定governor
会漏记原累计账本；这是并行屏障的先决条件。本轮不改期限/容量/默认
并发、格式、生产发布流程或新默认，不对原同候选批次再跑以挑绿。

## 共通接口及算法

resource-governor复用既有capture_write_operation：通过已有resolve校验
TLS/显式账户、调度domain及冲突，新增capture_required_write_operation
严格wrapper要求确有原observer且可用；
返回同domain/同observer的显式绑定clone。不新建observer/期限/预算，
无作用域或原账户过期/封印/冲突均拒绝。允许可信worker携带原账户，不
授权绕开治理或跨domain。只读账户拒绝同步写能力，原scope仍不隐式跨线程；
seal后所有绑定均拒绝。不改变既有capture对无observer维护任务的合法行为。

新增独立durability模块，算法中立FileSyncBackend SPI接收借用File；
首backend使用File::sync_all，不改变耐久语义。入口SyncBarrierAccounts
携带原memory/governor/context/absolute deadline。DurabilityBarrier最大
并发1～8、文件数≤4096，调用方参与一个worker，其余最多七个scoped
thread；串行使用同一算法。借用原FD数组，不克隆FD、不按文件数建heap
队列，不持有路径或格式信息。原设备调度器仍决定实际准入和公平性。

动态AtomicUsize索引分配，每个文件至多调用一次；AtomicBool失败停止
尚未开始的工作，已进入同步的调用必须settle。所有worker先经可取消启动
门闩，只有全部spawn成功才允许I/O；spawn失败唤醒/合并已有worker并返回
明确错误，不能产生部分隐蔽同步。采用显式stack_size 256KiB，每个新
worker另预付64KiB控制/TLS等保守费用，固定控制4KiB；全部费用在spawn前
由原父预算预留、join后释放，计算checked。这是治理费用，不冒充完整
进程RSS/内核内存证明，后续原生RSS门禁仍保留。禁止额外账户和静默降并发。

每次sync走已有metadata_operation_until，使用显式绑定原observer和原
绝对期限，保留before/after检查、设备permit及原错误映射。同步返回晚了
仍计实际I/O但不得返回及时成功。返回前检查整个屏障期限及原账户状态；
success receipt只有全部文件成功时才产生。失败保留最低文件索引的实际
StableError（仅已尝试项），不自动重试/补额。panic捕获仅为停止后续工作
并等待所有worker后resume_unwind，原permit按取消settle；不吞unwind。
内核阻塞同步不能保证即时取消，本接口承诺join/不逃逸，不虚构硬实时中断。

SPI首版为同步屏障，不引入unsafe/native依赖或假称io_uring支持。未来
异步批量backend必须另外提供可证明的提交/完成/取消合同，不能用一个
sync_all trait偷换完成语义。架构无关Rust路径支持x86-64/ARM64，原生性能
和交叉编译分开。此API尚未接入Local publication默认路径。

## 验证、消费者与失效范围

L1先旧surface反例，再新增绑定与屏障合同：无作用域/同账本跨线程/跨domain/
显式冲突/封印/原deadline；配置/文件数/原父费拒绝零I/O；串行/有界并行/
真实8文件fsync与原计数；启动失败零I/O；逐项失败/晚完成/permit取消/
unwind必须join及资源释放。使用确定性门闩而非时间竞争证明并发上界和
没有逃逸，外层等待只防测试死锁，不改变产品期限。

功能收敛后一次resource-governor完整模块L2、严格检查和直接stream/directory/
tree消费者相关验证；Engine strict/default与原ARM cross/static验证编译
集成，不重复无变化的全部Engine/SDK/26E2E/production/workspace软件链。
原普通服务行为不变，有源差异证明的旧证据可复用；resource-governor
作用域语义与消费者证据按本轮重新验证，编译不当作行为测试。

Rust1.98.1/GCC14.2.0/原ARM链、jobs2/incremental0、持久ext4 TMPDIR和
8GiB保护；冻结源/HEAD/runner与实际程序/Cargo JSON/测试inventory。失败
保留原终态，只续受影响及未执行步骤；无专门清盘/上云。A本身不宣称
性能提升或期限根因修复。B接线后升级真实发布/WAL/进程故障/消费者L2，
C保留原30配对及全部N/双原生/HDD/RSS/安全长稳门禁，execution_ready=false。

## 实际交付

a8455f14实施账户strict wrapper与共通屏障/SPI；一次治理模块123通过/
4ignored及strict/default/原cross/static通过。原rlib surface探针E0599
与局部测试编译错误保留。4336ec17仅加固测试门闩、受影响两项及新缺peer
反例实际通过，并补component严格及原cross/static；不重跑原整链。
本轮去重124（14新/110相关），ignored不计；详见
[接口、验证与未完成边界](../GOVERNED_DURABILITY_BARRIER.md)。
该次A未接线；后续[ADR-0476](0476-workspace-durability-publication.md)已实现
Local显式存储SPI，Retention/Engine可选策略及冻结费用仍待B2。默认保持，
不宣称期限修复、端到端提速或完整生产认证。

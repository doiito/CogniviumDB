# ADR-0427：设备准入超时完整计量

- 日期：2026-10-09
- 状态：Accepted；f2bbc615先设计、93573ff9旧反例失败，18a3216e实现及L2通过
- 基线：9447a106；关联ADR-0059/0164/0375/0413

## 证据与不改变的合同

主线ab409263的完整组合在RecoveryPack正常inventory遇到1ms准入超时，
实际终态101及未执行后续阶段保持不变。当前namespace用无显式期限的
metadata_result_operation，每次操作走acquire_default。它在调用开始生成
绝对期限；acquire在容量保留前及交付permit前检查，即使没有排队也可能
合法过期。None不会把1ms应用到已完成的文件系统操作后检查。因此不能
把该失败归因于metadata闭包超过1ms，也不能只因精确重跑成功关闭根因。
原失败日志不包含线程调度轨迹，不能声称已证明当时实际抢占的时点。

本设计不把default wait改为“进入队列才计时”，不延长产品或原测试期限，
不修改原namespace用例、默认并发、cap、调度、公平性和任何持久格式。
增加确定性的过期/空容量反例，区分合法拒绝和吞吐测量；原成功路径的
1ms偶发失败及Retired并发30s失败仍需后续分别解决和组合验证。

发现独立可证明的生产遥测缺陷：进入队列的超时会计timed_out_total，
但准入前过期没有计量；已保留容量/登记admission后、permit交付前过期，
只释放并计cancelled_total，也漏计超时。调用方看到IO_ADMISSION_TIMEOUT，
设备指标却可能仍为零，使低期限诊断和维护债务观测失真。

## 模块设计

1. AtomicIoCounters分离“记录一个超时”和“离开队列后记录一个超时”。
   无队列的拒绝不能调用leave_queue，避免usize下溢、破坏公平队列屏障。
   原queued timeout继续精确退队一次，饱和计数规则不变。
2. DeviceIoGovernor在准入前deadline失败时记一次超时；将原fast/queued
   admission后的同一检查和permit构造提取为私有交付函数，晚交付失败
   记一次超时、按原协议释放容量/唤醒waiter并计取消。
3. 交付前已经发生的admission事实不撤销；其cancelled表示已占用容量但
   没有执行I/O，timed_out表示取消原因。两者不能相加作为独立请求数。
   成功交付后的正常Drop/failed finish不额外算准入超时。
4. Observer reserve失败仍保留IO_OPERATION_*语义，不冒充设备准入超时。
   未交付的原OperationTicket按既有Drop退款，原account/期限/cap不重建。
5. 不新增公共配置或内存对象；成功路径不新增锁、原子计数或时钟检查。
   测试放入独立io/timeout_tests.rs，源文件各自保持3000行以内。

## 计划和验证卡

- L1：先用公共acquire过期反例证明旧指标漏计；保留实际失败终态。
  实现后覆盖四class及data/metadata、空队列、已登记其他waiter、1ms
  到期协议、晚交付取消和原observer退款/最后owner释放。
- L2：共通resource-governor模块、实际流消费者RecoveryPack/WAL的现有
  合同；默认并发不改。原namespace用例照常运行，不增deadline换通过。
  fmt、受影响严格Clippy、architecture/formal及原ARM64 cross。
- 本轮不为指标修复跑完整Engine、production、SDK、多配置E2E或N。
  稳定关联批次集成时另做L3；交叉编译不代替双原生。
- 证据：持久TMPDIR/原工具链/jobs2/8GiB守护；绑定冻结源码、实际Cargo
  程序和命令；编译与测试执行分别计时，失败后仅补必要范围。

本功能只关闭设备准入超时漏计，不关闭原1ms/Retired失败、全部生命周期、
全产品L3或N认证。execution_ready=false，完整生产目标不变。

## 实际执行

93573ff9的公共acquire过期反例于01:10:58 UTC真实终态101：错误码符合合同，
timed_out_total=0而非1，保留失败及原程序。18a3216e的新增8、原governor102、
RecoveryPack21、WAL46分别通过，9项可选测试ignored不计覆盖；两种strict、
fmt/architecture/formal和原ARM64 cross于01:16:02 UTC真实终态0。
原namespace用例未修改，本次通过不抵消原间歇性组合失败。
完整输入、程序身份和验证边界见[专项记录](../ADMISSION_TIMEOUT_ACCOUNTING_VERIFICATION.md)。

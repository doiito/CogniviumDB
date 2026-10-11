# ADR-0487：软件L3稳定压力窗口准入

- 日期：2026-10-12；状态：launcher准入通过，新L3在workspace测试失败
- 输入：ADR-0486 B首次runner在启动时被PSI硬门禁正确拒绝
- 产品/测试候选：`17ee06f8821e5db0c32f4d6c5088bf0f7631079c`

## 问题

外部观察到I/O PSI达标后，权限批准和实际进程调度可能间隔较久；0486 B实际
启动时full avg10已从0反弹到13.84%。runner内部preflight正确失败，但“先在
受限进程观察，再另行启动获准进程”存在时间竞态。不能通过移除PSI、提高5%
阈值、在runner失败后原地重试或停止无关用户进程解决。

## 两层设计

新增独立admission launcher，与全新L3 runner及其证据根分离。launcher在获准
本机loopback执行边界内运行，最长等待7,200秒，每10秒采样一次。每个样本先
核对控制HEAD/tree、工作树为空、候选非文档零差异、runner SHA和至少8 GiB
空间；再读取`/proc/pressure/io`。只有连续三个样本同时满足full avg10<=5%
且avg60<=5%，才记录`ADMITTED`并立即以`exec`替换为冻结runner。源码、runner
或容量漂移立即失败；超时退出75。等待过程不是L3阶段，不能记测试通过。

新runner保留独立preflight，再次检查同一5%阈值及所有0486身份/工具/介质条件，
并先完成双向loopback探针。两层检查之间没有新的权限请求或人为调度点。runner
仍从零执行0486设计的完整29阶段，不继承0485、0486资格或B首次启动结果，不传
`--test-threads`，不改产品deadline、资源帽或测试样本。

## 证据与终态

launcher和runner各自记录不可变SHA、UTC、样本、容量和终态。launcher超时或
拒绝时不得创建“L3失败/通过”结论；runner一旦启动，任一阶段失败仍按完整L3
失败保存且不得续接。全部runner阶段同一次退出0才可记
`software_l3_pass=true`。

执行继续位于本机持久ext4，不使用`/tmp`、不上云、不终止无关进程、不专门
清盘。即使软件L3通过，物理HDD、双原生架构、规模/RSS/P99、安全、断电和
长稳门禁仍开放，`execution_ready=false`。

## 执行终态

launcher证据根`target/verification/adr-0487-admission/admission.MZTYVHWX`从
22:38:28 UTC等待50秒；前三个样本不合格，随后连续三个样本为
1.11/4.28、2.76/4.18、1.44/3.68%，于22:39:18 UTC准入并直接`exec`。
runner证据根`target/verification/integration-0487/software.mMo7Hktz`随后再次
以2.99/3.89%通过preflight，双向loopback、L0、严格Clippy及测试编译通过。

workspace默认并发运行599.267秒后，`cognivium-retention-paged`的
`actual_build_scope_expiry_keeps_debt_recoverable_without_extending_the_old_deadline`
在128通过/1失败处终止。产品路径正确返回`IO_OPERATION_DEADLINE`，但测试要求
在1秒窗口内先抵达第5次source scan；实际调用数仍为4，说明操作在注入点前
已经到期。100个已结束harness累计1,861通过/1失败/45忽略，只是失败前缀；
后续ARM64、production、SDK/E2E未执行。

本轮证明稳定窗口launcher消除了启动竞态，但不保证执行期共享盘无新负载；
结束后full avg10/avg60为17.40/33.14%。不能增加产品期限、重跑碰绿或把正确
deadline错误当通过。`software_l3_pass=false`、`execution_ready=false`；详见
[验证记录](../INTEGRATION_0487_VERIFICATION.md)、
[结构化证据](../evidence/integration-0487-failure.json)及后续先行设计
[ADR-0488](0488-paged-retention-test-load-admission.md)。

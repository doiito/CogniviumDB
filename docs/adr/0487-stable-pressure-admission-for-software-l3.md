# ADR-0487：软件L3稳定压力窗口准入

- 日期：2026-10-12；状态：先行设计，尚未执行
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

# 原生稀疏推理期限取消验证

- 日期：2026-10-07
- 设计：ADR-0386，先行dba256e1/68efcade；预算修正先行4a511f6f
- 实现：d9c721d2；显式模型验收入口95402d79；驻留预算修正a0c4d5e3
- 状态：Partial；独立分支已实现、组件与真实模型功能专项通过，未合入主线

## 实现范围

原实现只在native run返回后检查deadline。现每producer一个拥有生命周期的watchdog，
最多64个固定slot，实际容量绑定session池；等待最早绝对期限，不逐请求创建线程。
每次run独立RunOptions，登记/撤销RAII，锁外取消及指针身份防止slot重用时撤销或取消新请求。
native实际返回前始终持有session lease；过期错误保留DEADLINE_EXCEEDED，无业务输入或原生错误正文。
失败或panic隔离后拒绝新登记；关闭时通知并join，随后归还控制内存，不留后台线程。

这是协作取消，不保证立即打断单个原生kernel、处理native死锁或满足硬实时SLA。
取消attempt计数不是native已终止或RSS已回收证明。execution.cancellation通过既有Engine指标透传，
仅包含固定整数计数和faulted标志。默认推理服务也执行此保护，不依赖benchmark feature。

512 KiB请求线程栈加64 KiB控制预留，从原resident总额内划分；模型物化必须装入余量。
模型和控制分别显式向同一父/child记账，总额、模型线程、batch、精度、索引格式和4 GiB父策略不变。
逻辑记账不是OS RSS硬隔离。新生产模块234行、独立控制测试300行、真实模型测试103行。

## 首轮失败与修正

95402d79下31项adapter单元、1项隐私进程、严格Clippy、固定GCC ARM64交叉、Engine指标及静态门禁通过。
原生取消三次及后续session复用通过（2.66秒），数值oracle通过，但Engine::open被MEMORY_BUDGET_EXCEEDED拒绝。
原因是新增576 KiB直接叠加到已用满的3 GiB推理child之外；不是模型数值错误，也不能扩大预算绕过。
原日志及脚本在分支`target/verification/adr-0386/committed.PPH30y/`；链00:07:14 UTC退出101，
后续document reuse未执行，不记作整链通过。

4a511f6f先设计总额分割，a0c4d5e3实施，并增加精确父/子边界、少1字节、模型物化超限、
underflow及drop归零测试。独立adapter使用较大父池不能替代实际Engine子池边界，因此继续重跑全部真实专项。

## a0c4d5e3当前功能证据

绑定HEAD/source-files SHA256、dirty、mount、capacity及完整命令的证据目录：
`target/verification/adr-0386/recheck.Td4MFo/`，链2026-10-07 00:13:33 UTC退出0。
Rust1.98.1，原/usr/local/gcc-14.2.0与/base-devp/rust-builder-linux-musl-14.2.0；
tracked clean，仅保留未归属:memory:.ses。未读取或删除其内容。

| 检查 | 终态 | 边界 |
|---|---|---|
| adapter完整组件 | 33通过、1项旧性能忽略；隐私进程1通过 | 含12项新增控制/预算测试；8线程共8,000次登记回收 |
| 全workspace/all-target/all-feature Clippy | 严格通过 | 不是完整workspace测试 |
| 固定GCC ARM64全目标/特性交叉 | 通过 | 不是原生ARM64执行 |
| 格式/架构/正式文档 | 通过 | 新模块均远低于3000行 |
| Engine指标JSON合同 | 1通过 | cancellation字段透传且无敏感信息 |
| 原生取消专项 | 1通过，3.19秒 | 三次200 ms请求期限；进入forward并发出取消、无postprocess输出，同producer随后正常推理 |
| 原真实模型数值与Engine生命周期 | 1通过，30.52秒 | 单条/batch/role/raw-logit oracle、build/activate、tenant/delta/delete/rollback/verify/reopen/backup restore |
| 文档复用数值/预算与Engine生命周期 | 1通过，16.03秒 | query不复用、冷/热/clear、模型与缓存完整释放 |

实际dev测试产物由成功Cargo JSON选择，SHA256：
`d82b718d70e79923b3c9ce412db58ebc4d69bd71f09257c30b30834d730d8713`。
模型/数据在/dev/sdd1持久ext4，编译与其临时文件独立放在tmpfs；共享Virtual Disk不等于物理HDD。
8 GiB容量保护最低观测12,207,042,560 B。上述测试时间不是SLA或性能加速比。

## 继续验收

本节为功能专项完成时的待办；后续pilot见下节、正式30对见[独立审计](SPARSE_FORMAL_REPEAT_VERIFICATION.md)。
正式采样已完整结束，但两次wall超60秒，性能门禁未通过；完整workspace/production全目标/五SDK/C ABI/HTTP/MCP组合待重验。
关闭复用的旧dc9854b1固定重建60.173秒失败仍成立，不因取消功能通过而被改写；
仍须测量并优化forward成本，原60秒/4 GiB不变。不从成功发出取消推断吞吐改善。
原生ARM64/双向互换、独占物理HDD、RSS/P99、故障和24h/7d/30d长稳、安全门禁仍开放；
完整产品execution_ready=false。

## production严格pilot复核（771ffb90）

源码771ffb90（Rust实现a0c4d5e3）在原256条、60秒/4 GiB、相同bundle/native/线程/batch下
执行一对AB，2026-10-07 00:21:14 UTC退出0。关闭复用52.475秒，恢复填充复用25.762秒；
两臂均为256条/gen3/head1496且六阶段完整，启用臂128次document hit。关闭后的retained memory、
I/O操作/字节、容量reserved及全部queued均为零；本次没有触发取消。
summary expected=2/recorded=2/failed=0，complete=true、all_passed=true，仍production_certified=false。

实际production优化test产物SHA256：
`8588c537c0ba4a00d62580b09412bdb35066db1920ff9279c18392fcfeeece89`。
报告、provenance、收据、mount/capacity和命令位于分支
`target/verification/adr-0386/pilot.g3LYzN/`，系列目录`reports/sparse-pair-y9f6p6h5/`。
编译根tmpfs、模型/数据/报告持久ext4；容量最低11,763,085,312 B。成功pair与私有bundle按既有所有权
自动回收，报告及旧失败现场保留。不是物理HDD、OS冷读、独占CPU或干净工作树认证。

旧dc9854b1的60.173秒失败不改写；单对通过不能证明取消机制提升吞吐，也不能关闭60秒SLA。
下一步正式30对AB/BA，保留所有失败样本；完整workspace/production全目标/SDK/ABI/HTTP/MCP、
双原生/RSS/P99/长稳仍开放。分支771ffb90的CI运行37551059864再次因付款/额度未启动三个
audit/x86-64/ARM64任务，portable跳过；官方注释及JSON保留在上述pilot目录中。

正式30对后续终态：c9f652ff于01:35:43 UTC退出0，但旧summary仅检查功能和资源；独立wall审计发现
60.435/65.494秒两个超标样本，性能失败。所有native cancellation_attempts均为0，不存在取消加速证据。
源pull均未超过60秒，额外耗时仍需构建阶段归因；ADR-0388先修复验收判定，不放宽原预算。

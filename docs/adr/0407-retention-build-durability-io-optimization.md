# ADR-0407：Retention构建耐久I/O归因与优化

- 日期：2026-10-08
- 状态：诊断计划已设计，优化决策待实际证据；尚未实现
- 基线：0d9d2cf6；原始全部生产目标与ADR-0405调度规则不变

## 问题与顺序

ADR-0406模块回归有两个旧原10秒期限失败，其中persistent用例单独运行仍失败，
不能只归因为测试并发。profile毫秒级而publish_and_open约10.59秒后拒绝；实际
字节与阶段计时尚不足以认定fsync或设备根因。先用原实际debug程序做一次相关
系统调用诊断，不重编译或重跑workspace/production/SDK/E2E；若仍不确定，补充
有界定位证据再决策，不先删除同步点或调整期限。定位后先细化本设计再改生产。

已有实际代码区分最终制品（必须同步）与本地artifact workspace scratch（不
要求同步），外排序workspace另有owner、run与目录同步。优化必须根据各对象
重启后用途区分耐久边界，不能将所有scratch一概当可丢失，也不把最终Manifest/
安装/父目录sync视为可删除。原owner-last清理、未知归属保留、故障恢复和实际
父memory/I/O/deadline账户保持有效。

## 诊断设计与证据

1. 冻结HEAD/源码和原实际程序SHA（8472a9c2...）；仅显式原persistent失败用例，
   原默认test harness、绝对10秒/512 MiB、耗尽负例和FullArtifact均保持不变。
2. 使用本机strace，仅跟踪fsync/fdatasync与rename/unlink相关系统调用的实际
   返回值、路径与wall耗时，不捕获read/write payload、环境或其他进程数据。
   trace保存到独立持久ext4证据根，容量守卫8 GiB；不测/tmp、不调用云端。
3. 原退出码传播，源码/程序终态复核，既有失败保留；诊断开销包含在测试wall，
   跟踪下通过或失败不等于未跟踪性能门禁。不能由fsync=0时间猜测物理I/O。
4. 分开记录测试完整wall、原构建账本阶段和每类系统调用的次数/总wall/最大wall；
   找出实际路径及源代码调用方。最多一次失败定位采样，非30对性能认证。
5. 若优化改动touch共有external-sort/资源工具，L1边界/反例后一次L2全部实际
   调用方、故障/reopen/cleanup；原默认Retention回归通过前不能关闭旧期限失败。
   正式性能以production同源30对及真实HDD等原门禁独立验证，不移记诊断成绩。

## 后续决策要求

对每个候选写清：对象是否可重建、崩溃后谁读取、发布前完整校验、数据与目录
sync的偏序、失败/Drop归属及资源费用。只有证明某个同步点不承载所需耐久边界
才能去重/延后；若证据指向实际host stall，明确限制且继续其他功能，不用降低
测试并发、换tmpfs或延长原期限掩盖。优化需独立模块/可复用策略，不复制代码。

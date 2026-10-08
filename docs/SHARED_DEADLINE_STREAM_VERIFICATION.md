# 共通绝对deadline流验证

- 日期：2026-10-08
- 范围：ADR-0413；ADR-0412的基础工具，不是逻辑回收接线完成
- 先行设计：3510499f；实现5bb883d4，测试类型修正b0c679d6

## 实际失败与修正

5bb883d4的adr-0413.deadline.JUAN2zJF真实handle77451于12:02:32 UTC
终态101。原ab409263失败程序的单次精确诊断1通过；这是观察，不是修复
间歇性准入失败。新工具测试构建因三处never-executed spy缺少明确返回类型
失败，未执行新工具测试/模块/strict。原日志与程序SHA复核通过并保留。
b0c679d6仅给这些拒绝spy补充Result<()>类型，不改变实现/期限/预算/断言。
补充链没有再跑已完成的原程序诊断，不重启原完整软件L3。

## 模块及直接消费者

实际受测b0c679d6，证据adr-0413.corrected.1myeIlDf；真实handle39824
于12:06:20 UTC终态0。一次Cargo JSON构建并绑定四个实际lib测试程序，
初始hash一次、终态复核；源码/runner/新文件集保持冻结。固定Rust1.98.1/
GCC14.2.0、jobs2、8GiB容量保护，TMPDIR为同盘持久ext4；没有/tmp性能声明。

| 实际范围 | 通过 | 忽略 |
|---|---:|---:|
| 新绝对deadline合同 | 10 | 0 |
| 原resource-governor模块，排除已执行新10项 | 69 | 4 |
| LocalArtifactStore完整lib（含真实跨进程pin） | 93 | 4 |
| RecoveryPack完整lib，原1毫秒测试未改 | 21 | 2 |
| Backup完整lib | 24 | 0 |

合计217通过/10忽略，不重复计算新10项。四模块all-targets/all-features
strict Clippy通过。产物账本SHA为
482e80f1168550baa1ed198859dc2365d5c0ca99e9fdacc96ac1346dad3f938f。
这里没有全workspace/production/E2E/cross/双原生/HDD/性能/安全/长稳证据。

覆盖绝对期限不刷新、bounded分片、EINTR停止、迟到真实字节结算后拒绝、
read/seek/两种metadata入口、错误/unwind释放、外层更紧deadline/byte/
metadata cap、原设备wait上限及跨域/observer冲突失败关闭。默认入口仍按
原governor准入，不安装新scope、不换调度域，不提升原资源上限。

## 后续设计与文档组合

继续ADR-0412的真实Manifest绑定exclusive claim、有界集合及WAL前接线；
基础工具通过不关闭这些功能。主线48540a1e仅更新ab409263已失败L3的
真实终态和追踪；feature与main已经分叉，不能ff。本记录先提交，然后
只把该主线状态文档合入feature，无生产组合变化，按L0验证，不重跑217项。
主线原用户.gitignore不暂存、不覆盖；原生产目标与execution_ready=false不变。

按本计划已以45138a8e无冲突合入48540a1e，只有两份主线状态文档变化。
L0 diff/正式文档检查通过，无运行输入或生产组合变化，没有重跑模块或L3。

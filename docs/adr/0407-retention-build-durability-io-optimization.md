# ADR-0407：Retention构建耐久I/O归因与优化

- 日期：2026-10-08
- 状态：6d2fc4ae已实现，模块/消费者/故障/原期限3轮通过；随5a83d22d合入，完整集成与性能认证另验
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

## 实际诊断与实现前细化

2ddbf42d先行计划后，trace.Juz0neO0绑定未变的d2bf9bab实际程序，09:19:31 UTC
阶段/runner退出0，原用例12.45秒；原构建/最终FullArtifact累计3.118903877秒，
原期限剩余6.881079323秒。跟踪下通过不能覆盖旧失败或认定根因修复。
完整用例240次fsync/fdatasync累计wall11.706804秒，最大0.240663秒来自备份
WAL fdatasync；这是全用例，不是原10秒构建窗口。路径分类：排序run4次0.115818秒、
owner5次0.323419秒、排序目录35次1.881791秒、artifact staging25次1.439982秒，
其他171次7.945794秒。源代码确认实际冗余，不由这些数字推断旧超时根因或HDD。

本轮不取消run、owner、最终文件或目录的必需同步，只消除已完成边界后的重复：

1. External-sort OwnedWorkspace Drop调用共通remove_flat_directory，成功返回
   必须已完成MembersSynced→marker-last→EmptyDirectorySynced→rmdir→ParentSynced。
   此后无新变更，原Drop无条件再sync_root是重复。改为只有cleanup Err才保持
   原best-effort root同步；包括rmdir已完成而parent sync失败的修复，不改变
   原错误处理/归属/额度。成功不再花额外open/sync两个metadata admission和一次fsync。
2. OwnedStaging新增已安装状态及消费式install(final_path)。只有原install_staging
   已完成staging目录同步→no-replace rename→generations父同步→staging父同步
   后才标成功。成功Drop不对已搬离且已耐久的旧路径再次metadata/open/sync。
   失败与展开保持原cleanup，尤其两个父同步失败仍隔离不确定发布，不能提前
   disarm。预付清理预算仍持有到guard结束。四个实际发布路径统一走此拥有型
   安装方法，不保留绕开状态的调用；原低层install_staging仅供该方法内部使用。

不会增加新I/O策略、平台分支或format，不改变完整文件校验；父预算与deadline
仍覆盖全部实际必需同步。ExternalSortIoStats不作为所有共通cleanup syscall总数，
其wrapper计数随真实调用减少；资源governor实际operation receipt仍完整记账。

### 必需验证

- 新反例先在旧实现失败：成功cleanup后第二次root sync冗余；成功安装消耗式guard
  不得再I/O。保留cleanup失败的root修复与安装不确定性行为，错误/unwind释放。
- 实际作用域账本证明每个排序workspace成功Drop少两个metadata；staging安装后
  无额外三次metadata。任何同步拒绝/失败不得标installed或成功发布。
- L2：external-sort全目标/故障进程矩阵、共通目录cleanup、artifact-local全目标
  全故障点、Retention paged/runtime及Engine相关原默认并发/期限；受影响target
  strict与固定ARM64交叉。生产证据冻结后一次执行，不为文档重复。
- 新模块均小于3000行。配对性能、双原生与物理HDD认证独立保留，不以一次trace
  或移除几个冗余调用宣称全产品生产性能通过。

已先以789d67ac证明两条旧反例101，再6d2fc4ae实现；模块及实际消费者补齐、
三个实际故障矩阵和原默认Retention共3轮通过，完整记录见
[耐久I/O验证](../RETENTION_DURABILITY_IO_VERIFICATION.md)。初始两个过滤器0项
明确不记覆盖；相同实际程序补齐41项，不重建/重跑无关组件。原账本metadata
382→369、读写字节与父peak不变；不是旧超时根因修复或正式性能认证。

# 共通制品代际保护与备份所有权验证

- 日期：2026-10-08（日志UTC）
- 先行设计5fe73630 / ADR-0408；旧反例e5415c7d；物理实现c68a678f
- 备份细化先提交740aad98，再实现c21f5519
- 状态：物理模块/备份所有权/预付清理L2与strict/cross通过；按bea47efb计划以753e18a0合入，稳定批次L3及非功能待验

## 已实现的实际边界

本地Store使用generation目录inode的OS shared/exclusive guard，非阻塞try-lock，
受治理metadata及原load父预算先准入，NOFOLLOW/DIRECTORY/CLOEXEC与锁后inode
复核。无需不互通的进程内lease表或额外锁文件；Manifest身份仍在共享保护内验证。
export view、eager读取、range读取，以及独立逃逸source统一使用该保护；每个
range source还保留真实snapshot reservation，不能只保留fd却提前归还内存。
quarantine/sweep/uncertain发布迁移使用同一exclusive；锁忙不rename、不报告purged。

backup-local新增独立source_owners模块，类型擦除的owner集合不依赖索引/Retention
算法。BackupPlan显式使用已有父预算，最多原max_files，容量增长先预约旧/新Vec
重叠峰值，拒绝保留旧pin；真实publisher持有owners直到复制、readback、语义
校验和最终耐久发布结束，错误/unwind自然释放。Engine真实导出清单先把opaque
pin移入plan，再添加文件；原commit guard、Storage/replication leases仍保留。
原BackupSource/磁盘wire和必要fsync不改，不增加独立内存池或放宽期限。

## 实际证据

| 证据根 / 实际受测源码 | 范围及终态 |
|---|---|
| adr-0408.old.itQRAGYo / e5415c7d | 真实source escape+独立Store隔离反例0通过/1失败，实际test101；旧quarantine错误成功移动1272字节。预期反例runner于10:19:03 UTC终态0，不记旧产品通过 |
| adr-0408.targeted.TN3p05kz / c68a678f | directory protection5、escape1、range预算/完整性/持有/导出4、实际父池1、共通file-lock2，共13；fmt/架构/正式文档、两package strict通过；10:25:48 UTC终态0 |
| adr-0408.backup.Zf94Jxrp / c21f5519 | source owners6（上限/无隐式预算、重叠内存拒绝保旧pin、unwind、真实发布成功/错误/校验panic）及Engine真实清单1；fmt/架构/正式文档、三个package全目标全特性strict通过；10:44:31 UTC终态0 |

过滤器先核对实际inventory与数量；0项不记覆盖。每轮冻结HEAD/源码/新文件
集合，实际Cargo JSON、命令/工具链/持久介质、程序SHA及终态复核保留于证据根。
13项与7项属于不同源码、不同功能范围，不拼成一次完整模块或完整产品通过。
没有为小迭代执行workspace/production/全SDK/E2E或性能矩阵。

物理单元实际artifact程序SHA：
fc91fbfa4caaa8a8823c693bae2edf78214fd9e6fb09db7f0559faa85b4bb7dd。
备份程序及Engine实际SHA分别保存于backup.Zf94Jxrp/artifacts.sha256。

## 模块闭环、实际失败及预付清理修复

按8f937781先行计划以66e04d78纳入主线0183f5aa清理完成修复，再实现真实
跨进程source逃逸：子drop snapshot/Store仅保留source，ready后才竞争隔离，
另一个reader保留至子进程实际正常退出/process::exit(86)/SIGKILL信号9之后。
最后reader释放才允许隔离，原Manifest和每个payload字节复核。ignored child
harness必须显式配置/精确启动，不把子harness或退出前标记当额外产品通过。

| 证据根 / 实际源码 | 范围和终态 |
|---|---|
| adr-0408.process-l2.0HlTfRLQ / 2a542f1e | 三个真实进程用例通过；完整artifact模块88通过/1既有eager预算夹具失败/4忽略，11:00:31 UTC终态101；后续未运行。源码/实际程序终态复核通过 |
| adr-0408.remaining-l2.DjkD1h15 / 0832a2f8 | ADR-0410按4bd27c4e先设计修正夹具，生产费用/cap不变；只复核原失败1并补file-lock2/backup24/runtime12。Engine默认110通过/1压力清理失败/1忽略，75秒，11:06:40 UTC终态101；原两个真实checkpoint恢复矩阵通过，strict/cross当时未运行 |
| adr-0411.quarantine.WMOYU3nU / 52c4b019 | ADR-0411按1a0552e1先设计再实施预付隔离SPI；完整Index API43/artifact93（含原发布/进程故障及新增准备4）/file-lock2/backup24/runtime12；原压力失败1与其它Engine消费者108通过。共283通过、5忽略；strict及原全workspace ARM64交叉通过，11:19:31 UTC阶段/runner终态0 |

压力缺口不是诊断计数问题：实际load池剩余1字节时open拒绝，后续新exclusive
guard也拒绝，导致失败制品未隔离。新prepare_quarantine能力在所有持久Index
发布之前从原父池预付，不做metadata/data I/O；exact key和费用随Published
结果保留至reopen/ready/Catalog结束，失败消费时仍取得真实独占锁并复核身份。
NonPersistent不收费，冲突reader不强删；自身index先释放，失败记录physical
pending。没有独立池、格式变更、去锁或放宽cap/deadline。

实际Engine压力注入时仍仅剩1字节；返回后预付费用已经释放，夹具显式记账
释放量。rejections=1、零Catalog/WAL、真实quarantine和同key重开重试全部
保留并通过。新本地测试还证明准备零I/O、拒绝零I/O、1字节下预付隔离成功、
busy/unwind归零及read-only拒绝。未受影响的两个慢恢复矩阵保留0832身份，
没有为补丁反复重跑它们；新L2没有重复原精确失败用例的消费者覆盖。

52c4b019实际artifact程序SHA：
87d1cfe56323771956c31b4b3bda4107c3c0278f88e695936c3058026630095c。
Engine程序SHA：ac65d291c3c917bc78472eb78193d02816a28d93cb6f4d0f6e1f5f19218902bc。
所有source/程序/runner/命令/介质/工具链与阶段证据保留，各轮冻结后终态核对。
5 ignored包含child harness与原非功能用例，不记通过；283不是完整workspace。

## 仍需完成的验证与生命周期

已实测本机Linux x86-64同进程/跨进程、正常退出/跳过析构/真实SIGKILL，固定
ARM64交叉仅证明编译。非Unix失败关闭，不代表其它平台可用。主线0409已组合
并完成上述L2；下一阶段先设计主线集成并冻结稳定批次一次L3。原0407 L3失败
及所有原专项身份保留，不能把模块成绩继承成workspace/production/SDK/E2E通过。

索引strong_count逻辑预检尚未替换为WAL前有界all-or-error claim；公开Retention
生命周期、共享claim的逻辑/物理协调、Ready恢复、历史父预算、有界quarantine树
及债务报告仍开放。本机Virtual Disk不是机械HDD；原生ARM64/互换、正式性能、
真实模型质量/RSS/P99、安全与长稳未执行。完整目标不缩减，execution_ready=false。

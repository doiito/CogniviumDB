# 共通制品代际保护与备份所有权验证

- 日期：2026-10-08（日志UTC）
- 先行设计5fe73630 / ADR-0408；旧反例e5415c7d；物理实现c68a678f
- 备份细化先提交740aad98，再实现c21f5519
- 状态：两单元L1及对应严格检查通过；未合入，完整模块/消费者/组合与非功能待验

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

## 仍需完成的验证与生命周期

目前只实测本机Linux x86-64与同进程独立Store竞争，未将内核锁推断当跨进程
退出/kill的实际验收。目录保护的非Unix实现失败关闭，不代表其它平台可用。
下一阶段先设计将主线ADR-0409收据修复合入该独立分支，再集中一次L2 artifact/
backup/file-lock、Retention/index/备份直接消费者、原发布故障和cross检查；原
L3的5个迁移失败及主线b9修复专项成绩保留，不能把本分支L1当它们的组合通过。

索引strong_count逻辑预检尚未替换为WAL前有界all-or-error claim；公开Retention
生命周期、共享claim的逻辑/物理协调、Ready恢复、历史父预算、有界quarantine树
及债务报告仍开放。本机Virtual Disk不是机械HDD；原生ARM64/互换、正式性能、
真实模型质量/RSS/P99、安全与长稳未执行。完整目标不缩减，execution_ready=false。

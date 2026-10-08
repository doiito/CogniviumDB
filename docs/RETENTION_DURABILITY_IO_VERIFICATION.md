# Retention耐久I/O去重验证

- 日期：2026-10-08（日志UTC）
- 先行计划2ddbf42d、细化设计bb08efe6，ADR-0407；旧反例789d67ac，生产实现6d2fc4ae
- 状态：模块与实际消费者/故障/原期限3轮通过；按4147e144计划随本批次合入，新组合L3与非功能另验

## 实际生产边界

只消除已完成耐久边界后的重复，不取消任何数据/run/owner/Manifest/安装必需同步。
外排序共通cleanup成功已完成owner-last、rmdir及父同步，Drop不再重复open/sync；
失败仍保留原best-effort父修复。OwnedStaging消费式install在原no-replace rename与
两个父同步成功后才标installed，成功Drop不再清理已搬离路径；失败/展开及不确定
安装仍执行原清理/隔离。四个实际发布路径统一使用该拥有型方法，低层安装私有。
没有新依赖、format、平台特例或资源池，不延长期限/提高cap；正式目标不缩减。

## 原始证据与终态

证据保留在独立分支target/verification/adr-0407.*，每轮含冻结HEAD/源码摘要、
命令/日志/实际程序SHA、工具链/持久介质、阶段及runner终态；终态复核通过。

| 证据 | 实际范围与结果 |
|---|---|
| trace.Juz0neO0 / 2ddbf42d | 未改d2bf9bab实际程序的一次sync/rename/unlink跟踪；原用例12.45秒通过，09:19:31 UTC终态0；原构建/FullArtifact 3.118903877秒、余量6.881079323秒；不是未跟踪性能门禁或旧根因修复 |
| old.LxqY6nrg / 789d67ac | 旧成功cleanup同步wrapper计数3而非2，旧安装metadata为7而非4，两个反例均实际101；失败cleanup保留内容/修复用例通过；09:29:09 UTC预期反例runner0，不记旧产品通过 |
| module.UgzWgUGU / 6d2fc4ae | sort36、artifact80/3忽略、governor69/4忽略、paged105、runtime12；Engine默认Retention42/1忽略；实际排序error/unwind/process-exit/SIGTERM/SIGKILL故障矩阵3、跨crate合同2；受影响六package严格检查及原全workspace ARM64交叉通过，09:44:51 UTC终态0 |
| consumers.cd7xXfbR / 同一6d2fc4ae程序 | 先核对实际inventory，resource22/persistent-index7/artifact-memory7/provider-memory4/idempotency1，共41；另两轮默认Retention各42/1忽略，09:47:23 UTC终态0；无重新编译 |

初始module两个消费者过滤器没有匹配（0项），不记验证通过。终态后明确发现并
用实际inventory及原已知命令核对数量，补齐正确41项；没有重复已通过组件或从
完整workspace/production起点重跑。模块和补充均同HEAD/实际源码/程序，不能
把runner0或轻层过滤器0当完整覆盖。默认重复因已有期限失败触发，总共3轮
含module首轮，非新增独立覆盖。其总wall为26.62/7.71/7.34秒，不当构建阶段成绩。

最终Engine实际程序SHA为
db2c3efbbd05d222d184833c175b01a83783bf8ffe5d5fbb2fc094a87323646e。
原ADR-0403/0406失败全部保留；新的3轮通过属于新源码，不证明旧超时根因消失。

## 调用减少与性能结论边界

原完整跟踪240次fsync/fdatasync总wall11.706804秒，最大0.240663秒来自备份WAL，
这是全用例而非10秒构建窗口。源码确认冗余并由旧反例证明；实际账本原382次
metadata变为369（减少13，约3.40%）：5个排序workspace少各2次open/sync admission，
成功staging安装少3次旧路径metadata/open/sync。仍是326次data、read137188/write9818
字节、零unclassified，原父peak113432727字节、source/verification账户不变。

新三轮原构建/FullArtifact累计8.368724489/2.717752193/2.415599394秒，原10秒
余量分别1.631264111/7.282238207/7.584389606秒；不是paired speedup或长期SLA。
跟踪与默认回归负载不同，不能把旧3.118秒与新8.369秒比较后宣称加速，也不能
因后两轮更快推断稳定HDD/P99。必需文件、目录和owner-last同步仍由原故障矩阵
及全artifact故障点验证；错误路径的父修复、预付清理和压力拒绝未移除。

Rust1.98.1、GCC14.2.0/原musl、jobs2、持久ext4 TMPDIR与8 GiB保护不变；Virtual
Disk不是机械HDD，交叉不是原生ARM64。本轮未执行全产品L3、正式production30对、
真实模型质量/RSS/P99、双原生/互换、物理HDD/断电、安全或长稳。四项相关
生命周期/诊断/写前预检/I/O改动组成稳定批次后先计划合入，集中一次L3，而非
每个小提交启动完整链。全部公开生命周期、shared lease、Ready恢复/历史预算/
verified-prefix、有界隔离树及完整产品execution_ready=false仍开放。

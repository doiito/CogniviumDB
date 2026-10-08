# ADR-0409：以真实清理完成收据验证迁移耐久边界

- 日期：2026-10-08
- 状态：4b9be23d先行设计，b9bc978e已实施；排序/迁移/真实故障及strict/cross专项通过，完整新组合待验
- 基线：受测74e5d6ab；完整workspace主库528通过/5失败/6忽略
- 关联：ADR-0407成功cleanup同步去重；ADR-0405风险分层回归策略

## 已核实失败及原因

software.ypH7uZYx于10:29:21 UTC阶段与runner均终态101，实际handle17407已退出。
后续ARM64交叉/production/SDK/ABI/MCP/E2E均未执行，原ff9cc1b8成功不能继承。
5个真实authority migration用例均拒绝于同一生产收据校验，不是观察超时。

迁移要求directory_sync_calls至少3；这是外排序逻辑wrapper尝试数，不是实际
清理fsync完成数。创建根和owner发布有两个wrapper；旧Drop还重复父sync一次。
ADR-0407消除第三个冗余wrapper，共通owner-last仍执行成员目录、空目录及父目录
全部必要同步。旧常量使正确物理收据被拒绝，L2直接消费者清单漏掉迁移路径。

workspaces_removed在DirectoryRemoved事件就递增，早于ParentSynced；仅把常量3
改2不能充分证明清理父目录同步成功，更不能把旧失败改为成功或删掉断言。

## 实施合同

1. 在共通ExternalSortIoStats新增workspace_parent_syncs_completed，独立于
   directory_sync_calls。只在共通清理真实ParentSynced回调完成后checked递增；
   错误、计数溢出/poison仍失败关闭。不在rmdir或计划推算时伪造完成。
2. 迁移要求workspaces_created/removed/owner各1、父清理完成各1，保留已有run
   文件同步、codec/CRC、计划峰值及所有其它关系。wrapper最低2只对应创建根/
   owner发布，不能充当物理清理完成证明。
3. 模块化单独io_receipt测试：健康2 wrapper+1完成接受；缺失/重复完成、未删
   workspace、必要发布wrapper不足及原run同步/codec不一致全部拒绝。
4. 外排序真实成功Drop测试要求完成计数+1、wrapper不增加；未知成员拒绝要求
   完成计数不变且原best-effort修复保留。生产目录与文件同步代码不增加/删除。

新字段属于运行态诊断统计，不改变WAL/Manifest/page持久格式。既有使用统计的
消费者按实际关系验证；不能把false completion用于健康、恢复或物理删除证明。

## 验证与回归节点

先提交设计与失败记录，再实现。L1先跑新增收据反例与原失败迁移路径、对应严格
检查；稳定后一次L2排序、完整authority migration/预算/恢复与真实进程切点。
未完成或0匹配不计通过，原5失败及源码/程序保留。不为纯报告重跑workspace，
修复L2后再先计划稳定候选一次完整组合L3。原deadline、默认并发、容量/资源、
named故障样本和双原生/机械HDD/非功能门禁不放宽，全部生产未关闭项保持不变。

实际两个同源码证据根、42通过/1忽略及原脚本统计终态1均保留，见
[清理完成验证](../SORT_CLEANUP_COMPLETION_VERIFICATION.md)。只补未执行范围，
没有为脚本计数修正重跑已通过模块或完整软件链。

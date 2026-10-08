# 外排序清理完成收据与迁移消费者验证

- 日期：2026-10-08（日志UTC）
- 先行设计4b9be23d / ADR-0409；实现及实际受测源码b9bc978e
- 状态：排序/Authority迁移/真实故障与严格/原交叉专项通过；完整新组合尚未重验

## 真实失败和修复合同

原74e5d6ab完整workspace于10:29:21 UTC终态101，主库528通过/5迁移失败/6忽略，
原日志/实际程序绑定保留，后续production/SDK/E2E未执行。迁移生产校验错误要求
directory_sync_calls>=3，第三次是ADR-0407已删除的冗余Drop wrapper。实际必要
owner-last同步未删除，不能恢复重复I/O掩盖消费者漏测，也不能只降低阈值。

共通统计新增workspace_parent_syncs_completed，只从真实ParentSynced事件checked
递增；DirectoryRemoved仍独立计数。迁移同时要求一个workspace创建/删除/owner、
一个真实清理父sync完成，以及创建根/发布owner的至少两个wrapper；全部run
sync/校验、codec/CRC和峰值关系保持。无WAL/Manifest/page格式、资源或期限变化。
真实父sync被预算拒绝时rmdir=1而完成=0，健康Drop完成=1且wrapper没有增加。

## 同一源码专项及终态

| 证据 | 实际范围 |
|---|---|
| adr-0409.module.lXrA80qA | b9bc978e冻结；fmt/架构/正式文档和两个lib编译通过；外排序36通过，2.07秒；默认Authority42通过/1性能忽略，43.16秒，包含原5迁移失败、2收据反例、预算/恢复及真实exit切点 |
| 原module脚本终态 | 10:37:36 UTC exit=1：脚本误将inventory的43项都要求为通过，未识别1项原ignored；产品Authority阶段实际exit=0。不改旧日志，也不把ignored记通过，剩余故障/严格/交叉当时未执行 |
| adr-0409.remaining.OlXjl9sE | 复核原source/程序SHA及42通过/1忽略后，只补未执行范围；真实排序error/unwind/process-exit/SIGTERM/SIGKILL矩阵3通过，104.65秒；受影响root/sort全目标全特性strict和原全workspace ARM64交叉通过；10:41:27 UTC终态0 |

没有重跑已通过排序/Authority，没有重启完整workspace/production/E2E。两个证据
均绑定b9bc978e及同一源码/参数，补充开始与结束复核通过；不是不同源码拼绿。
本专项81项实际通过，1项性能忽略；嵌套进程child harness不另加独立覆盖数。

实际Engine程序SHA：
203eedac821fc46ea96b2424f9971bba95a117cf08f4f68c41b39bf85d667859。
命令、Cargo JSON、源码/程序摘要、工具链/持久介质和阶段终态在相应证据根保留。

Rust1.98.1、GCC14.2.0/原musl、jobs2、持久ext4 TMPDIR及8 GiB保护未改。
交叉不是原生ARM64，Virtual Disk不是机械HDD。原74完整链仍失败，b9专项不
替代新源码完整集成、production/SDK/E2E、正式性能/模型/双原生/安全/长稳。
完整目标及所有未关闭生产门禁不变，execution_ready=false。

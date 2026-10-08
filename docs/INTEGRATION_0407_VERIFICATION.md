# Retention终态合同与耐久I/O功能批次集成

- 日期：2026-10-08
- 状态：先行计划4147e144后合入；新组合受测74e5d6ab完整workspace于10:29:21 UTC终态101
- 输入：主线36b71f11；分支1a888847；共同祖先39842729

## 功能批次及已有证据

按ADR-0405，把已完成专项验证的相关单元集中集成，不为每个补丁重跑全产品。
本批次包含ADR-0403有界Failed逻辑废弃及独立WAL事件、ADR-0404固定栈测试阶段
诊断、ADR-0406有界Retired回收和真实storage/WAL前的借用预检，以及ADR-0407
成功owner-last清理与staging耐久安装之后的重复I/O去除。逻辑回收不等于物理
删除；共通同步优化不移除任何必要耐久边界，失败路径仍保留修复。

生产实现6d2fc4ae的组件、真实排序故障矩阵、跨crate合同、直接消费者41项、
受影响严格检查及固定工具链ARM64交叉通过；默认Retention总共3轮各42通过/
1忽略。实际过滤器0项没有计作覆盖，已按inventory补齐。Catalog48项绑定原
4952cbaf，诊断30对CPU绑定原ed4a1c29，不能冒充本组合的全量证据。旧期限、
Clippy及冻结漂移失败保留，新的通过不宣称旧超时根因或机械HDD SLA已修复。

## 先计划、再合并、冻结、一次完整软件链

1. 先提交本文。只读经典merge-tree已核实仅REQUIREMENTS_TRACEABILITY冲突；
   合并分支1a888847，人工保留主线ff9cc1b8完整链终态及分支增量/旧失败。
2. 保留用户未提交.gitignore，不暂存、不覆盖；原摘要必须仍为
   0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。
3. 更新正式记录为已合入、新L3待验；提交后冻结实际HEAD、全部受控文件及
   新文件清单。运行期间不改该worktree的源码、文档、HEAD；后续开发另开worktree。
4. 完整软件顺序：fmt/架构/正式文档/gate-tools/严格workspace检查→完整workspace
   全目标全特性编译并绑定Cargo JSON实际程序→默认并发回归（含Core真实进程矩阵）
   →原ARM64交叉→production全workspace全目标全特性→五SDK/C ABI/MCP合同→
   SDK、八配置daemon和MCP E2E。失败立即停止，保存实际阶段与终态。
5. 沿用原target/build-main-0388.zybuLj，确认无其他本项目构建占用；唯一证据根
   target/verification/integration-0407/software.*，TMPDIR置于同一持久ext4。
   Rust1.98.1、GCC14.2.0/原musl链、jobs2、CARGO_INCREMENTAL=0、遥测关闭、
   8 GiB容量保护保持不变；不延长产品deadline/提高预算或更改默认测试并发。
6. 记录命令、源码、实际程序SHA、工具链/介质、各阶段wall和真实退出码。
   观察超时不重启；新受测源码不能继承ff9cc1b8整链通过。纯报告随后仅L0。

## 验收边界

这是稳定功能批次的L3软件集成，不是全产品生产认证。ARM64交叉不替代原生
ARM64，ext4 Virtual Disk不替代物理HDD。公开Retention生命周期、共享lease、
Ready恢复/历史父预算/verified-prefix、有界隔离树、真实模型质量/RSS/P99、
正式配对性能、双原生/互换、机械HDD/断电、安全和长期稳定门禁仍开放。
完整目标不缩减，production-complete execution_ready=false。

## 实际合并准备终态

经典merge-tree确认共同祖先39842729；实际合并5a83d22d仅需求追踪文档冲突，已人工保留
主线ff9cc1b8整链终态、已采用ADR-0405策略及本批次所有原失败/新专项成绩。
没有生产代码冲突，没有重跑组件或把旧组合成功移记新源码。正式状态提交后
创建唯一证据根，冻结新HEAD再启动一次完整软件链。

## 实际新组合失败终态

唯一software.ypH7uZYx冻结74e5d6ab00f5e17747bde42c07d06fff9f78d9f5，实际handle17407
已经退出101；10:29:21 UTC阶段与runner终态一致。静态/工具/严格workspace检查
与全目标全特性测试编译通过，主库528通过/5失败/6忽略，66.09秒；整个workspace
在该失败停止，不记完整workspace通过。五项authority migration均报
projection external-sort I/O receipt violates its frozen plans；后续交叉/production/
SDK/ABI/MCP/E2E未执行。源码终态后复核通过，证据和实际程序SHA保留于原证据根。

ADR-0409先核实旧directory_sync_calls>=3错误依赖已消除的重复wrapper，设计
新增真实ParentSynced完成账本，不简单降低断言后宣称耐久通过。按分层策略先
修复失败用例与受影响消费者，再做模块闭环；不立即重复整条全产品链。

先行设计4b9be23d后以b9bc978e修复，排序36、默认Authority42/1性能忽略和真实
排序故障矩阵3通过，strict/原ARM64交叉10:41:27 UTC补充终态0。原模块脚本因
将ignored误算应通过而终态1，产品测试阶段0；仅补未执行范围，全部失败保留。
见[专项记录](SORT_CLEANUP_COMPLETION_VERIFICATION.md)。该L2不替代新源码L3；
原74e5d6ab完整链仍记失败，未重跑workspace/production或多配置E2E。

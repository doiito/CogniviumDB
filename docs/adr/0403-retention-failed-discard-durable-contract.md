# ADR-0403：失败Retention代际的独立耐久废弃合同

- 日期：2026-10-08
- 状态：Implemented / 4bd4ba0e；旧默认失败保留，后续6d2fc4ae默认3轮通过；按4147e144计划随本批次合入，新组合L3待验

当前集成状态见[本批次记录](../INTEGRATION_0407_VERIFICATION.md)；下方分阶段记录
保留当时源码、失败及尚未合入的历史，不作为实时状态或完整生产认证。
- 基线：ff9cc1b8；原方案23.5和ADR-0387完整公开生命周期的必要依赖

## 1. 已核实缺口与交付顺序

Catalog已有Building/Ready到Failed，已有Retired到Reclaimed；失败绑定仍参与备份，
但没有Failed到Reclaimed原语或独立WAL事件。不能把Failed塞进原Retired回收事件，
也不能因构建失败而静默丢失备份引用或删除文件。本轮先交付可复用且有界的逻辑/
耐久合同及真实恢复验证；随后公开控制面接入同一合同和实际lease/物理协调。
本轮不把私有耐久接线或逻辑废弃当成HTTP/SDK/MCP和物理空间回收已经完成。

## 2. 模块及原子转换

Catalog新增独立failed_discard模块及RetentionFailedDiscard载荷，含唯一有序generation
集合和commit_seq；deny_unknown_fields，不复用RetentionReclamation类型。单次1..256
个严格递增、非零generation，非零commit，非法集合在取得写锁前拒绝。先构造有界
返回载荷，再取得同一Catalog写锁，复核全部记录及checked summary，最后整体提交。
不clone provider_config、不扫描历史、不在半批转换后调用可能失败的验证或分配。

全部记录必须为Failed、非active、具有合法failure_code且没有activation/retirement/
reclamation；commit必须晚于target及原delta。无artifact必须保留Building原零水位；
有artifact必须复用原完整Ready绑定验证。只改state与reclaimed_at，原failure_code/
descriptor/config/target/watermark/可选artifact完整保留，不抹掉来源或制造物理字节。
summary只增加一次revision，Failed数减、Reclaimed数增，扣除原真实binding字节，
total及历史config计费不减。任何不存在、错状态、时序、统计溢出均不改变任何记录。

validate_record的Reclaimed分支区分两种合法来源：退休回收保留artifact及activation/
retirement且没有failure；失败废弃保留合法failure，没有activation/retirement，
有/无artifact各保持原绑定/零水位。共通失败来源校验只保留一份；不得扩大原
reclaim的Retired前提，不允许通过register/publish直接插入Reclaimed伪造真相。

## 3. 单一WAL真相及备份

IntegrationOperation追加DiscardFailedRetentionGenerations；载荷commit必须精确等于
DurableRecord.commit_seq，generation集合不在重放时重排修正。Engine独立校验/应用
入口委托Catalog原子转换并核对实际载荷；与原统一Integration幂等、audit/Outbox及
Storage authority路径一致，没有独立状态文件。旧reader未知variant失败关闭，本项目
没有正式release，不增加猜测式版本兼容分支，也不改变既有已知variant规范字节。

Catalog同时提供只读prepare_failed_discard，复用同一形状/逐项/统计算法；调用方必须
持有原mutation gate跨准备、WAL与应用，载荷自身不证明当前revision或artifact lease。
不能直接调用既有底层commit_integration才在WAL追加后发现批次非法。真实Engine夹具
在commit guard内先幂等检查、精确next head与prepare，再追加耐久事件；重放仍全量
复核原Failed前置，不能把prepare成功当成可反序列化的状态授权。

该耐久操作只释放Catalog备份引用，不自动quarantine/purge、不报告回收物理空间。
在原WAL/Storage/replay路径中必须先有Fail事件再有Discard事件。Reclaimed tombstone
继续保留，checkpoint/tail重放及backup恢复必须保持来源和统计。Failed有binding在
废弃前仍必须被备份；废弃后该确切generation不再复制，其他binding继续精确复制。
保持原覆盖复制全程的commit guard，shared lease证明完成前不得缩短它。

## 4. 验证顺序及门禁

1. Catalog：实际Building/Ready→Failed→Reclaimed，有/无绑定及混合批；原字段保留、
   summary/分页/visitor、1和256边界、空/257/重复/逆序/零/错状态/时序/缺项、
   统计溢出反例的全批不变；原Retired reclaim拒绝Failed，不能重复废弃。
2. Wire/Engine：规范variant golden、未知字段/顺序/commit拒绝；真实持久数据库
   两来源混合批、精确head/原幂等响应重放、checkpoint前后tail/reopen及备份恢复；
   废弃前绑定仍复制、废弃后不复制且仍可恢复tombstone，没有隐式物理删除。
3. 保留完整Catalog/retention组件与Engine资源/幂等/内存/backup回归，再严格Clippy、
   固定ARM64交叉与静态/工具门禁；实现合并另先行计划、冻结主线完整软件链。
4. Rust1.98.1、GCC14.2.0、原musl交叉链、独占target/jobs2、持久ext4 TMPDIR、
   8 GiB保护及原期限/cap不变；模块均低于3000行，不改正在验收的主线源码。

完整公开生命周期、强制预算、共享lease/Ready恢复/历史父预算/verified-prefix、
有界隔离树、真实模型/质量/RSS/P99、重复性能、原生双架构/互换、物理HDD/断电、
独立安全及24h/7d/30d长稳仍开放；原始完整目标不变，execution_ready=false。

## 5. 首轮实际终态与继续验证顺序

checked.8e3E2LiL受测a00d4b61及完整工作区patch/新文件归档；静态与实际Engine/
组件编译通过，新增耐久3项及完整Catalog43/paged105/跨crate2/runtime12项通过。
原Retention回归32通过/1失败，06:21:33 UTC阶段及runner退出101；后续资源/内存/
索引/幂等/严格Clippy/交叉/工具尚未执行，源码与实际产物SHA已复核，原现场保留。

原persistent_artifact_is_scrubbed_caught_up_installed_and_reused_without_second_open
在tests.rs:710的最终publish_and_open收到DEADLINE_EXCEEDED；该夹具实际只有10秒，
覆盖固定源捕获、profile、预算耗尽反例及正常发布/最终重开，不是新失败废弃测试。
不将它改为30秒、不重置阶段期限、不删反例。新三项已证明实际checkpoint/tail/
backup恢复和非法请求零WAL，但不能抵消完整回归失败；主线ff9cc1b8完整链仍在独立
target运行，不改变其冻结源码。下一步以同一实际程序先定向诊断原用例，再独立执行
未覆盖的资源/严格/交叉门禁；完整默认并发Retention仍须在独立整轮重验通过。
定向通过不是并发/性能归因证明，不能把尚在运行的整链或旧通过移记为本次成功。

## 6. 不放宽原期限的第二轮实际结果

supplement.4UcdlCe6绑定实现4bd4ba0e；实际Engine程序SHA
38a1f2c90acac2576452ffb570c5f0d7ce68ad02e46faff574c80b17cf5fd9d1与首轮完全
相同。原用例定向通过（整个用例79.55秒，不是10秒构建阶段的性能成绩）；新耐久
3项及Catalog43项通过，随后默认并发Retention仍32通过/1失败，06:28:04 UTC
阶段与runner退出101：同tests.rs:710收到IO_OPERATION_DEADLINE。原两轮日志/
源码/产物全部保留，不重复相加计数；没有修改原10秒deadline、code或test并发。

完整回归失败仍开放，尚未合入。下一步独立执行此前未运行的资源/内存/索引/幂等/
严格/交叉/工具补充链，该链不重新宣称默认Retention成功；主线ff9cc1b8整链仍
绑定其原HEAD独立运行，不覆盖本实现或该回归失败。原10秒期限与前四表完整构建/
最终重开/预算耗尽断言全部保留，再诊断真实阶段耗时及并发条件，不先修改阈值。

gates.JXeTQ4HS绑定5ddd1194及相同实现，41项资源/内存/索引/幂等补充通过，严格
Clippy06:37:22、固定ARM64交叉06:37:56、工具门禁06:38:07 UTC退出0；补充链
06:38:08 UTC终态0。该链未重跑默认Retention，不覆盖原两轮失败；完整证据见
[废弃验证](../RETENTION_FAILED_DISCARD_VERIFICATION.md)，尚未合入或完成公开控制面。

# ADR-0406：有界Retired回收与写前预检

- 日期：2026-10-08
- 状态：Implemented / 4952cbaf；旧模块失败保留，后续6d2fc4ae默认3轮通过；随5a83d22d合入，新组合L3待验
- 基线：99109a4c；生产级生命周期控制按ADR-0387继续推进

## 计划及真实缺口

现有Retired reclaim复制任意长度输入、排序去重，并在Engine重放时变更Catalog
之后才比较实际收据与输入。非规范倒序事件可能先改变Catalog，再以不匹配报错。
通用integration写入在append WAL前不验证这两个终态操作的生命周期与实际seq。
本功能单元一起关闭有界输入、只读准备、完整Retired结构、摘要原子性与真实
Engine写前拒绝；不把纯逻辑墓碑当物理回收或整个公开生命周期完成。

先把已独立设计并验证的ADR-0405文档规则合入本开发分支；merge-tree已核实
无冲突，仅AGENTS/策略/TESTING/追踪文档，不修改主线正在冻结运行的源码。
再实现下述生产路径及其调用方测试，稳定后一次L2模块回归，后续生命周期
批次稳定时L3；本次不启动完整workspace/production/所有SDK/E2E或CPU重复。

## 模块与合同

1. Catalog新增私有generation_batch模块，共通检查非空、最多256、非零严格递增
   及非零commit；在任何复制前检查原借用输入。Failed discard复用，不新建
   独立限额或不同规范。现有公开Failed上限保留，Retired公开对应上限。
2. RetentionReclamation移入独立reclamation模块，保留原wire字段，拒绝未知字段，
   validate不规范化顺序。项目尚无正式release，不增加旧倒序兼容或格式分支。
3. prepare_reclamation只读检查并返回有界准备载荷；另提供借用载荷预检，不复制
   输入/config/历史，不改变revision。借用Failed预检也复用其原摘要检查。
4. Retired必须非active；复用实际validate_for_open(Retired, commit-1)检查完整
   config、真实绑定结构及激活/退休/水位一致性；退休必须严格早于本次commit。
   预先计算全部统计与revision的checked结果。锁内全批检查后一次变更，变更
   循环只操作已验证键、无分配/可失败路径；保留绑定、历史、原统计含义。
5. Engine通用integration在已有state读锁和next_seq之后、storage准备及WAL之前，
   对Reclaim/FailedDiscard做载荷seq精确匹配及借用Catalog预检。既有调用方仍
   必须持commit gate跨预检/WAL/apply；本设计不发明授权token或新锁顺序。
   重放也在状态变更前做规范载荷与seq检查，不接受先变更后报错。

输入硬上限控制复制至最多2048字节，预检复杂度O(batch log(history))，不扫描
完整历史、不I/O、不重新哈希制品。config校验最坏256×64 KiB，父预算/期限
及公共控制面强制接线继续按ADR-0387实现；上限不等于父池预算已完成。
prepare返回不是lease、grace政策或可跨revision消费的授权；准备后的Catalog
变化会在实际apply再次检查。实际shared read pin/exclusive claim及物理隔离、
debt协调仍必须完成，未具备前不得开放危险删除或取消backup完整commit保护。

## 验证设计与影响范围

- L1：1/256边界、257/空/零/重复/倒序拒绝；只读准备、收据一致、一次revision；
  后项不存在/非Retired/active、伪造绑定/时间/水位/终态及checked统计溢出均
  全批零变更；canonical wire/未知字段。Failed共通校验不能退化。
- Engine实际写入：非法seq/倒序/混合角色/不存在批次在WAL head、storage、Catalog、
  audit/outbox与幂等记录变化前拒绝；同key随后正确请求可成功。原真实checkpoint/
  tail/reopen/backup回归继续覆盖有效Retired及Failed墓碑，不能只测纯helper。
- L2：Catalog全模块、Engine retention_catalog与真实Retention runtime；实际影响
  target严格Clippy及固定工具链ARM64交叉，不因纯文档再重复该层。默认并发与
  既有期限/cap保持原样，不增加无依据固定重复轮次。
- 更新追踪记录，失败原样保存；没有物理删除、HDD性能、双原生或产品完成宣称。

所有新文件保持3000行以内；共通校验与角色特定验证分离，原始全部生产目标不变。

## 首轮结果与夹具修正设计（先于修正）

checked.8vocr4J9冻结4952cbaf，源码/实际程序终态复核通过；48项Catalog（含5项
新增）、12项runtime通过。Engine默认Retention 39通过/3失败/1显式CPU忽略，
08:47:52 UTC阶段及runner均101，后续strict/交叉未执行。
新增通用写前拒绝夹具复用旧Catalog fixture.bin制品，不是paged provider格式。
第一次激活按既有策略成功提交后将runtime围栏，下一写入在commit gate被
DATABASE_RECOVERY_REQUIRED拒绝，尚未到新增非法请求验证。不能删除围栏断言
或修改生产readiness来使夹具继续。本夹具只证明真实耐久Catalog/WAL路径，
修正为沿用已有durable_catalog_events测试的激活后关闭/reopen流程，每次仍
实际恢复全部WAL；不宣称这些fixture.bin制品是有效paged runtime。

另外两个旧用例在原10秒期限失败：candidate_open真实候选IO_OPERATION_DEADLINE；
persistent_artifact为PAGED_RETENTION_BUILD_CLEANUP，构建与scratch清理同期限
耗尽。没有证明其负载/介质根因，不移记为本次回收代码失败或已修复。原诊断
exhausted-publish累计6.610610084秒、publish-open失败10.582445378秒，真实账本
保留。修正只改新增夹具；按ADR0405先单独失败用例与受影响target严格检查，
再在稳定节点重验原并发，不从workspace/production起点重跑。全部旧失败保留。

上述修正以d2bf9bab实施，两个实际新测试通过；旧persistent单独仍失败，说明
仅隔离测试并发未解决原期限问题。原candidate单独及严格/固定交叉补充通过，
默认模块失败仍未关闭，详见[实际验证](../RETENTION_RECLAMATION_PREFLIGHT_VERIFICATION.md)。

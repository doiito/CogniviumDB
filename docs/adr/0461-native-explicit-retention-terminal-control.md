# ADR-0461：公开原生 Retention 显式批量回收与失败废弃

- 日期：2026-10-10；状态：原生单元已实现，专项L1/L2通过（2026-10-11）
- 基线：873f37d6；完整ADR-0387及原始生产目标不变

## 计划与范围

上一单元0460已完成类型化I/O修复，原慢尾仍开放。本单元实现公开Rust
reclaim_retention_generations和discard_failed_retention_generations，不再要求
使用者构造私有IntegrationOperation。顺序为设计提交、旧接口反例、实现、
确定性边界L1、收敛后一次相关L2、追踪与推送。危险物理动作只经现有共通
ReclamationBatch/lease/claim、耐久屏障和quarantine，不增加第二套删除器。

原生接口完整交付后仍须接有界只读reclaim-plan、HTTP、五SDK/显式MCP与
常规进程门禁；独立catch-up、生命周期长稳和全部L3/N仍未完成。显式集合
允许由已有目录读取选择；本单元不把缺失的计划或客户端入口称为已实现。

## DTO、策略与易用性

provider-neutral control crate增加独立terminal模块。两类request均显式包含
1..256个非零严格递增generation、expected_catalog_revision及受服务器
限制的资源/绝对期限；拒绝空/重复/倒序/未知字段，不悄悄排序去重或跳过。
Retired回收另含minimum_retired_commits，默认1且只能>=1；使用当前durable
head与retired_at的差，不把commit序数解释为秒。物理隔离后的墙钟grace
继续由已有quarantine策略管理；此接口不purge、不报告物理删除证明。

所有generation必须Retired或（独立discard入口）Failed；后项不合法全批
不写WAL。Reclaimed保留原binding/失败来源。只有system可信管理scope可
调用，管理subject及全部语义字段/limits参与原Integration幂等摘要。
CAS在幂等重放之后：同key必须能在后续目录变化/重启/备份恢复后返回原结果。

返回内存owner不可Clone，拥有固定上界Vec及reservation。logical包含原操作
kind、完整generation集合、Reclaimed、commit、trace和replay；physical progress
另列本次隔离数/bytes/pending及可选device receipt，重放没有执行物理动作就
返回None，而不是新零收据或凭当前目录拼造“原逻辑结果”。不自动重试/激活。

## 共通架构与执行

1. 复用write::validate_identity/deadline/digest、原父费用及每DB昂贵操作permit。
   静态验证、response/input费用、短try-commit、幂等检查、revision/状态/grace
   全批检查；不在state/Catalog锁内I/O。全部pre-WAL拒绝保持原命名空间。
2. 共通Integration核心新增可选借用reclamation ResourceBudget的内部入口，
   旧调用者和switch participant保留原入口/默认行为。ReclamationBatch开放
   既有prepare给该内部入口，消费调用者原账本与deadline，不重置候选/I/O。
   原prepare_default仍供未变调用者使用；不复制WAL/Storage/audit构造器。
3. 一次scoped writable device observer贯穿claim、Storage/WAL及隔离；原最后
   cancellation boundary之前检查caller deadline，WAL开始后仍完成或fence，
   不因HTTP取消/期限到期把已耐久提交当作未发生。物理隔离失败留下原债务，
  逻辑成功与物理pending分开；后续仍由已有启动/后台补偿，不重新执行逻辑。
4. 全批exclusive claim在原WAL前取得并持有，覆盖原独立Store/read pin和
   backup commit保护；失败释放全部已取得claims。不用Arc计数代替lease。
5. 多generation重放从原durable operation做精确单点有界读取，不全历史
   枚举、不从当前Catalog猜测集合。Authority增加provider-neutral、fail-closed
   的单条bounded byte visitor；Local实现使用现有governed Storage point
   lookup，校验物理key/seq/schema/type/current-head及payload上限后借用bytes。
   terminal replay只投影必要envelope字段和RawValue operation，限制集合256、
   payload32KiB，解析前预留工作费；不反序列化所有业务DurableRecord变体。
   复核原key/digest/tenant/seq/audit trace及精确kind/集合/count；不信任request
   hash单独替代原operation读取。未知provider无该port时拒绝，不退回全扫。

文件拆为terminal/command、receipt、replay及测试子模块；共通I/O准备仍在
artifact_reclamation，point读取仍在authority。新增文件远低于3000行，不把
算法塞回engine.rs，不改持久格式/依赖/默认参数。

## 验证卡与升级理由

L1：旧公共surface缺失；DTO上下界/严格JSON/max u64；原生Retired批、混合
bound/unbound Failed批、original receipts、revision/grace/状态全批拒绝；
独立Store pin、permit、父费、期限/候选/逻辑/设备/metadata拒绝与同key重试；
bounded replay的实际点读、过大payload/错误type/seq/kind/集合拒绝；空输入
不制造commit。测试使用真实公开register/build/activate/fail构造合法paged
制品，不拿Catalog-only假文件冒充物理provider。

L2（共通提交及危险物理路径变化，必须升级）：control/runtime/projection、
Catalog、authority point、artifact_reclamation/debt与原管理HTTP直接消费者；
现有WAL Error/panic/独立Exit/TERM/KILL及quarantine故障矩阵完整保留，另补
新入口Storage prepare后到期/原key恢复、原生restart/checkpoint/backup及读
pin/backup/回收竞争。仅受影响target strict/default、原ARM64 cross/static；
完整公共客户端18进程/production/workspace集中到稳定批次L3，不每补一行
就全量回归。新公共HTTP/SDK接线另触发合同/E2E，不能拿原生通过替代。

沿用Rust1.98.1/GCC14.2.0/原cross链、jobs2/incremental0、持久ext4 TMPDIR与
8GiB容量保护；验收前冻结HEAD/源码/runner，失败保留并只重跑受影响阶段。
编译/执行/审批等待分记，不专门清盘/上云。没有新的物理HDD/双原生/性能
认证，也不改变旧30秒/1秒期限或关闭慢尾根因，execution_ready=false。

## 实现前补充的验证切点（2026-10-11）

首轮8194ff8b的DTO2、原生6及外部public surface1已通过。接下来复用原
test-only channel rendezvous的共通arm/wait实现，增加每DB独立的
reclamation-committed slot；仅在共同耐久apply完成且即将finish quarantine
时暂停。验证同一原5秒deadline跨过WAL后到期：已知逻辑结果仍返回、隔离
pending、源内容保留、重开补偿及原key重放；不能用任意sleep猜测提交切点。
原Storage-prepared slot及其调用者不变。新增slot/hook只在cfg(test)，无
产品回调/clock/配置。重放progress=None仅指没有物理隔离尝试；实际单点
读取的设备收据另由io()给出，不伪造零账本。

## 默认特性接线修正计划（2026-10-11）

08985ceb相关模块L2实际执行通过，默认all-target编译发现新增WAL故障测试
未按已有fault-injection条件隔离。仅为FaultPoint导入/对应矩阵及Unix进程
子模块补cfg，不改变两项真实deadline测试或任何生产表达式。先复验默认
编译及受影响strict，再续原未执行cross/static/普通服务三HTTP；保留原
exit101及原all-feature程序/清单，差异证明后复用已完成L2，不重跑矩阵。

## 实施结果

最终15e0772f仅修正测试feature接线；生产实现8194ff8b，相关模块实际受测
08985ceb。去重292合同（16新/276相关）通过，含新入口40个WAL故障、60个
独立进程场景及普通daemon三HTTP直接消费者；子场景不重复加计。默认/
strict/原cross/static通过，原失败与清单/沙箱拒绝保留并按影响续跑。
完整身份、成本与边界见[验证记录](../RETENTION_NATIVE_TERMINAL_VERIFICATION.md)。
原生reclaim/discard不等于公开plan/HTTP/五SDK/MCP或独立catch-up已交付，
原慢尾/L3/N仍开放，execution_ready=false；未合主线或发布。

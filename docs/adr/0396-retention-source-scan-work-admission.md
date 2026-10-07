# ADR-0396：固定源全类型扫描的累计工作准入

- 日期：2026-10-07
- 状态：先行设计后以d19ae33b实现，203项专项与严格/交叉门禁通过；按INTEGRATION_0399计划合入，新完整组合待验
- 前置：ADR-0391固定源、ADR-0394共享预算和ADR-0395物理I/O作用域

## 1. 问题与边界

真实Retention源经AuthorityReadSnapshot、SnapshotReader和Base/Run/Delta合并读取。
仅在输出RetentionRecord时收费，会漏掉非目标类型、历史版本、删除记录和没有投影输出
的Resource。纯内存Delta或页缓存命中也不会消耗物理读取额度，不能只依赖I/O作用域。

本步建立同一固定源跨profile与各表重放的累计源工作准入，并把deadline传入合并循环。
这是公开构建必需的下层能力，不替代公开生命周期、投影展开/排序CPU、常驻内存或物理
I/O治理，不把一项源预算称作完整生产预算。主线8a7559d4验收冻结，开发在独立工作树。

## 2. 计费模型与性能选择

固定快照已拥有经过验证的Segment row_count与Delta长度，输入集合在扫描期间不变。
每次全类型扫描在任何游标创建/候选读取前，一次性准入：

`source_work = sum(Base/Run physical row_count) + Delta.len + Base/Run数量 + 1`

最后1是Delta源槽；空源也收费。使用checked加法，不按最终可见行、匹配类型或输出数
缩减。既有唯一类型快路径仍保留，泛型MVCC路径与快路径服从同一准入。源数量项覆盖
游标初始化/元数据检查，行数项覆盖历史、删除、类型不匹配以及批预取。这是保守的
**整次扫描准入量**，不是实际CPU指令数或已访问行数；提前停止/错误不退还已准入额度。

选择一次性共享账本扣费，避免每一物理行都锁共享Mutex。Retention本来就要求完整源
遍历；其他短扫描调用者仍可使用原接口，但有预算接口不允许静默降级。该选择对提前停止
较保守，必须在API文档与测试明确。deadline在准入前、每次游标推进前后、materialize
与visitor边界复核；单次不可中断工作仍受既有row-group/批大小上限约束，不宣称硬实时。

## 3. 模块与接线

1. storage-api增加带deadline和SharedResourceBudget的类型扫描选项及独立方法；默认
   实现返回UNSUPPORTED_STORAGE_OPERATION，禁止用旧无预算扫描假装实现新合同。
2. storage-delta在原扫描实现中复用快慢路径，以轻量借用options完成计划准入与deadline
   检查；LocalSnapshot转发，不复制合并算法。旧接口保留现有语义。
3. AuthorityReadSnapshot新增显式预算端口，未支持的provider失败关闭；Local实现把同一
   账本传到storage，不在解码后的visitor里重新估算物理行数。
4. capture_authority_retention_source必须接收与父内存和原deadline绑定的共享源账本；
   捕获coverage点查额外准入一个工作单位。绑定错误在获取快照前拒绝。后续scan的有效
   deadline取请求与原账本的较早者，允许缩短但不得延长；下层直接传入较晚期限则拒绝。
   这保留通用重放者可提出更严格期限的能力，不要求每次复制同一个deadline值。固定源持有账本，
   scan_all融合Resource与scan_table重放都复用，克隆不得获得新额度。
5. 不改中立Retention记录格式、不暴露分页物理类型、不更换已有快照/设备句柄；原
   profile、排序、发布与验证算法继续复用。第三方native实现属于可信合同，不声称沙箱。

## 4. 先设计后实现的验收顺序

先实现并测试下层准入、错误与deadline，再接线Authority/固定源及真实Engine构建。
测试覆盖纯Delta非匹配/历史/删除、Base唯一类型快路径、混合Base/Run/Delta、空输入、
不足/恰好预算、重复扫描累计、提前停止保守收费、过期与deadline漂移、未实现provider
拒绝、源父账本身份与最终释放。结果与原无预算oracle对照，避免预算改变MVCC语义。

在持久ext4独立target执行专项、严格Clippy、固定GCC ARM64交叉、格式/架构/正式文档
门禁。保留原deadline、内存与8 GiB容量线；原生ARM64、物理HDD和端到端性能另验。
后续公开build强制接入与投影展开工作量依旧未完成；清理恢复已由ADR-0397/0398另行实现并专项验证，不移记本次或主线整链成绩。

实际证据和原失败见[源工作验证](../RETENTION_SOURCE_WORK_VERIFICATION.md)。下层176项与
最新Engine27项分别绑定其受测源码，交叉编译不替代原生执行，不宣称端到端性能改善。

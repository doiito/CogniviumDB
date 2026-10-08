# ADR-0412：绑定身份的WAL前共享回收claim及耐久后隔离

- 日期：2026-10-08
- 状态：Stage1/2已实现；Stage3组合及ADR-0416有限目录/进程矩阵通过，其他组合/全局债务/完整控制面仍开放
- 基线：ab409263；该HEAD完整L3实际handle7291已确认11:49:29 UTC终态101，失败保留
- 关联：ADR-0387、0408、0411；不缩减全部原始生产功能与认证范围

## 问题及最终合同

物理目录pin已经阻止独立Store/进程隔离正在读取的generation，但当前逻辑
回收仍可能先写Reclaimed，再发现quarantine忙。引用数预检不是跨进程授权；
仅预付隔离内存也不是已经获得独占锁，更不证明Manifest绑定身份。

必须把明确非空、唯一、有序的Retention Retired回收/Failed废弃，以及既有
Index策略选中的实际绑定generation，接入同一共通claim。所有选中绑定
在WAL前实际取得exclusive并复核Catalog声明的key+Manifest digest；任一忙、
缺失、错误、预算不足则整批无WAL/Storage/Catalog/幂等提交。无artifact的
Failed/非持久Index只允许原逻辑转换，不报告物理字节。未知身份失败关闭。

## 共通资源SPI

Index API独立ArtifactReclamationClaim：不可Clone/Deserialize，借用key/digest
及消费型quarantine(reason)；ArtifactStore.claim_reclamation接受调用者
ResourceBudget，未知适配器明确unsupported。返回的claim实际拥有目录
exclusive guard和精确身份，直到放弃/错误/unwind/进程退出或真实隔离完成。
新reader/export/backup通过同一个目录shared协议，exclusive存在时立即忙。

Local独立reclamation_claim模块先从原load父池收费，再分配key/digest/Box/
guard及有界工作路径。取得真实OS try-lock，NOFOLLOW/CLOEXEC和inode复核后，
从共通Manifest读取器读取并验证canonical body digest及seed key。它不扫描
payload、不声称FullArtifact当前健康；原Catalog完整证明与显式scrub仍独立。
Manifest读取/解析工作费用由原父池收费，不另造孤立lease表或长期sidecar。

共通Manifest模块抽取原export验证，避免两套key/digest规则。返回值在消费
Manifest期间拥有其working reservation；claim只保留收费的固定身份，export
后续完整metadata集合所有权审计另行继续，不以此关闭其历史缺口。

所有锁/metadata/read admission使用同一调用者绝对deadline；扩展共通受治理
I/O工具的显式deadline入口，保留原默认调用行为和外层operation更紧限制。
candidate和Manifest长度+EOF探针在实际读取前从同一ResourceBudget扣除。
deadline/字节不足或锁忙不读取payload、不rename、不sync目录。消费claim
隔离不重新申请自己的exclusive，不允许自锁忙后错误删除；持锁重验inode、
原子无覆盖rename并完成两个父sync，保留必要fsync与原格式。

## Engine整批及锁顺序

新增独立artifact_reclamation模块；一次最多原256项。先收费身份Vec和claim
Vec实际容量、控制开销及增长重叠，fallible分配后复核。Catalog新增借用式
选中binding读取，不克隆每代64KiB config/全历史。state/Catalog读锁仅用于
收集精确身份；在Manifest I/O前释放，原commit gate保护同一目录修订。

顺序为commit gate → state/Catalog读取 → retained-cache准入 → Store try-claim。
retained-cache mutex只决定能否释放唯一旧cache，不能授予物理删除权限。
已有外部Arc不移除；唯一cache释放后，独立source/backup/其他进程的真实
pin仍会阻止claim。缓存驱逐是易失变化，不改变active/Catalog，失败可以重开。
取得全部claim后释放cache mutex，避免后续synchronize_indexes重入死锁。

generic Integration写路径必须覆盖Retired、Failed和Index，不允许私有调用
绕过；先Catalog合法转换预检，再整批claim，之后才构造/准备Storage及append
WAL。WAL错误/不确定或apply失败仅释放claim，不隔离可能已被提交引用的内容，
沿用fence/reopen。成功apply/sync后消费claim隔离；隔离失败是可重试物理债务，
不撤销真实Reclaimed提交、不虚报回收空间。内部响应显式携带物理receipt，
公共Index响应合并该receipt与后续债务协调，不能丢字节或重复计数。

既有Index策略的保留数/commit-age/已知reader leased结果和幂等wire保持；
本轮不把其策略请求偷改为Retention显式集合，也不静默降低命名硬门禁。
Catalog原Index规范排序须在WAL前拒绝漂移，不先append再发现apply不一致。
启动/后台债务有界化、公开Retention API/SDK/MCP与Ready恢复仍需继续交付。

## 实施与验证顺序

1. 本设计先提交。实现共通deadline工具、Manifest模块与独占identity claim。
   L1真实文件验证：多reader忙、claim阻止新pin、wrong key/digest、损坏Manifest、
   父内存/工作/字节/deadline拒绝、NOFOLLOW、unwind释放及消费时不自锁。
2. 增加现有generic Retention写路径面对真实独立source仍提交的反例，保留旧
   失败；实现有界收集和WAL前接线、正常/失败消费与精确receipt。
3. 扩展实际Index Retired、Retention Retired/Failed/无绑定集合，覆盖第二项忙/
   漂移时首项claim释放和零副作用，同key重试、真实checkpoint/reopen/backup、
   WAL不确定/退出及隔离失败债务。独立进程竞争沿用0408共通testkit工具。
4. 单元稳定后一次受影响模块/消费者L2及strict/cross；主线L3重型I/O期间不
   并行同盘重型故障/性能，只做安全的L0/L1与独立CPU构建。稳定批次再L3。

不能用Stage1 SPI通过冒充Stage2/3真实逻辑安全或全部公开功能完成。全流程
不改cap/deadline、默认并发、持久wire及原双原生/HDD/性能/安全/长稳门禁。

共通deadline工具已按ADR-0413设计实现，b0c679d6模块/消费者217通过、
10忽略及strict。真实claim按ADR-0414设计、f30af05c实现，374项模块/
消费者通过、9忽略；40b9877b补充3项边界、strict/固定cross通过，原strict
失败保留。8aeeaf3c真实generic反例仍在独立source活着时提交seq7，未接线。
详情见[物理claim及逻辑反例验证](../BOUND_RECLAMATION_CLAIM_VERIFICATION.md)。

随后按ADR-0415细化设计实现generic all-or-error整批准入，ef73e544功能单元
289通过/9忽略及五模块strict。原逻辑反例现在实际拒绝并完成后续断言。
真实健康Retired组合通过；新Storage fence反例的6,230字节错误隔离保留，
35f9ae69复用完整is_ready判定后，51项受影响/补缺消费者、strict及原cross
于13:35:48 UTC通过。未重跑全workspace/L3/N；独立进程退出/真实隔离故障、
有界全局债务/历史预算和公开控制面仍需交付，见[整批准入验证](../RECLAMATION_BATCH_ADMISSION_VERIFICATION.md)。

后续按ADR-0416先设计，真实generic Failed七边界Error/Panic/Exit/TERM/KILL、
公共Index Error及独立reader四种结束共88场分阶段覆盖；夹具失败和default
strict旧lint保留，修正后132项模块/消费者、default补缺3项和原cross通过。
完整证据见[目录与进程矩阵](../RECLAMATION_TRANSITION_MATRIX_VERIFICATION.md)；
不能据此关闭其他生命周期组合、物理债务的持久恢复或主线L3/N。

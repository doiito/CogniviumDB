# ADR-0426：后台已修改树的跨窗口独占保护

- 日期：2026-10-09
- 状态：Accepted / 协作后到lease阻塞已修复及专项通过；完整生命周期/L3/N待验
- 基线：81660a89；ADR-0424/0425

## 问题和计划

后台active tree逐窗释放generation lock，删除一个成员后新的shared reader可
进入并永久阻塞后续树工作；不能丢弃原TreeCleanup，否则已删除字节和父屏障
收据会遗失。仅对未修改候选defer不能解决此场景。

先提交本设计，新增真实锁反例，再实现并验收Local/Engine/daemon实际消费者。
本单元改变后台物理保护生命周期，不增加无界in-flight集合，不改严格oldest
API的原逐窗语义；完整公开生命周期、持久grace/取消债务等仍须继续实现。

## 细节设计

Active增加Option<Arc<GenerationProtection>>，最多一个原父账户预付的保护句柄。
在TreeCleanup::advance前转入Active字段，因此错误/unwind后仍能保留保护。
正常返回或错误时用纯progress检查：removed_members=0且未removed_directory
可释放，保持旧未修改计划可被reader接入并defer的合同；发生删除则持有至
完整树收据及namespace父sync完成。RootRemoved阶段也不提前释放opened inode。
panic保守保留字段保护，即使尚未修改；后续成功推进或drop释放。

保护只阻止已清理中的同一隔离inode被协作reader/reclaimer再次pin，不持有
State/commit或全局namespace锁跨窗口。其他generation发布/隔离、根后续批次
继续使用原窗口及串行worker。新候选仍先try-lock后分配TreeCleanup；busy且
未删除仍不挡后续候选。完成时release，最多O(1)额外resident保护，不新建账户。

保留锁不等于刷新其I/O期限。GenerationProtection保存原已验证opened identity，
提供纯getter；跨窗口仅保留RAII锁，不调用旧期限的I/O方法。每窗named/Tree/
父sync仍使用Sweep原captured governor/context和本窗预算，原外层account期限、
sealed/read-only与累计cap继续收紧窗口。不能以新scope替换旧账户。
原保护身份捕获复用已有fstat，不增加该保护路径metadata次数；取得保护后
与candidate身份复核，阻止named检查与lock间重绑定。每窗新named仍须复核。

将纯identity保存在GenerationProtection，sizeof-based原父费自动包含字段；
不改变public wire、持久格式、WAL或默认后台enabled=false。每文件<3000行。
未协作raw文件修改、永久namespace锁、取消/进程退出后未完成逐成员字节的
持久恢复计量不在此证明中，不能宣称所有对抗性公平与耐久生命周期完成。

## 验证范围

L1先用旧实际shared lock可进入已修改active树的反例；新测试单独模块：
partial阶段shared/exclusive均拒绝；仍可发布/隔离另一个generation；原work=1
推进至所有候选实际删除并只计完整收据；owner drop释放锁/原费用；错误/unwind
时保留同一保护；replacement不能产生删除收据；sealed/期限不逃逸。
旧mutated-active测试改为更强的不允许新lease进入，原unmutated-defer保留。

L2受影响background（包括原32/2048相同batch内存门禁）、borrowed/owned、
generation保护/独立pin、实际Engine purge/debt与daemon worker E2E；只跑这些
相关路径，不跑workspace/全SDK/配置矩阵。收敛后Local/root两种strict/static/
原cross；原生双架构、HDD混合负载/30对/RSS/P99及完整组合L3/N另行验收。
失败保留，夹具/lint修正只补原失败及其影响。原cap/deadline/并发/样本不降低。

## 实际落地

1c00c6b4真实锁反例失败后按3b4ff88c实现，279f6bbf接入实际Engine合同；
6新/68相关分别取得有效结果，21399966只移除无调用包装后补strict/static/
原cross及新daemon。实际worker于00:59:20 UTC终态0，未重复已通过73项。
见[专项证据](../BACKGROUND_MUTATION_PROTECTION_VERIFICATION.md)。
不将协作保护证明扩大为所有公平性、公开控制或完整生产认证。

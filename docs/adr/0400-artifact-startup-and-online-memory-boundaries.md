# ADR-0400：制品启动与发布后加载的真实内存边界

- 日期：2026-10-08
- 状态：按d7276bfe先行设计以3065e17d实现；151项专项及严格/交叉门禁通过，新完整组合待验
- 前置：ADR-0397/0398实际清理峰值，ADR-0399隔离年龄；基线753e4742

实际源码/产物及阶段边界见[内存边界验证](../ARTIFACT_MEMORY_BOUNDARY_VERIFICATION.md)。

## 问题与计划

integration-0399.841ldpcc完整链已停止：workspace阶段01:14:45 UTC退出101，主库
518通过/1失败/5忽略。失败是online_memory_rejection_returns_backpressure_without_catalog_commit
在Database::open时即遭ARTIFACT_MEMORY拒绝；原夹具制品池仅1字节，已不能支付新启动
reconcile峰值。原配置拒绝是正确行为，不得绕过启动收费或提高生产默认cap修复测试。
后续soak/660场Core矩阵、交叉、production/SDK/ABI/MCP/E2E均未执行；旧成绩不移记。

先提交本设计和真实终态；按先行集成计划合入ADR-0399；再细分启动与发布后加载测试，
定向验证、严格/静态/交叉后冻结新源码完整重跑。保持持久ext4和原工具链/容量门禁。

## 真实账本与可复用合同

LocalArtifactStore提供只读load_memory_budget借用，返回它实际使用的SharedMemoryBudget，
而非同容量的新根。ArtifactLoadMemory仅增加crate内同一账本借用；没有调整cap、脱离
祖先或替换池的setter。嵌入式资源编排可在同一池持有工作reservation；费用仍受真实
祖先约束，公开HTTP/SDK请求不直接获得此句柄，准入计数不把外部reservation冒充manifest。

新增组件反例证明该句柄与注入账本shares_account、charges_to父池；占满工作余量时
真实manifest读取拒绝，释放后同一store正常读取，全部owner销毁后祖先归零。

## 夹具细化与阶段压力

原在线测试先用足以支付真实启动的显式4 MiB池open并ingest；同一实际池不再被替换。
只在测试编译下，在build_index_generation的Published分支、真实publish成功且进入
open_published_generation前调用一个线程局部压力钩子。钩子与该store的账户身份绑定，
不影响其他数据库/测试线程，不在NonPersistent或幂等replay路径触发，也不注入假错误。

测试作用域RAII拥有同一池的reservation，使此时有效剩余额度严格等于原1字节；失败
来自真实manifest admission，保留ARTIFACT_MEMORY、manifest/snapshot admissions=0、
rejections=1、无Catalog generation、无耐久提交及已发布制品被隔离的原断言。先验证
临时used仅含压力费用，释放作用域后实际used=0；同key重开重试仍得到generation 2。
压力在构建发布之前不得扣费，否则staging创建就会失败，不能冒充发布后加载反例。

钩子仅cfg(test)且不加入Database生产字段/分支/布局；独立测试模块内实现guard、账户
绑定、单次触发和Drop恢复，已有engine.rs仅保留现有模块声明。不修改资源默认值、
实际发布/打开/清理算法、Manifest/Catalog wire、deadline或错误分类。

原1字节配置另加真实空库启动拒绝测试；既有active artifact启动压力及原namespace
不变断言继续保留。测试只把两个阶段分开，绝不以放宽阈值、删除隔离断言或mock成功通过。

## 验收顺序

1. 原失败绑定753e4742及原日志；source-files.sha256在诊断前复核通过。日志不覆盖。
2. 真实账户组件反例、全部Engine artifact memory与index provider memory、索引生命周期/
   幂等及Retention专项；钩子触发次数、实际余量、祖先/最后释放、失败后同key重试。
3. fmt/3000行/正式文档、全workspace严格Clippy、原GCC14.2.0 ARM64交叉及gate-tools。
4. 新唯一持久证据目录、固定完整HEAD/源码/实际Cargo产物，完整workspace默认并发、
   production全目标/全特性、五SDK、C ABI及SDK/八配置daemon/MCP E2E重跑。
5. 每阶段保留真实child exit；旧runner的workspace exit101和TERMINAL exit1均如实保留，
   新runner改为传播非零stage状态，不将沙箱限制或未执行任务记通过。

本次修正不等于共享artifact lease、公开Retention生命周期、有界quarantine树清理、
真实模型/性能/安全/双原生/物理HDD或长稳完成；production-complete仍execution_ready=false。

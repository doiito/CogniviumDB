# ADR-0467：公开原生Catch-up与线性候选所有权

- 日期：2026-10-11；状态：原生实施及相关L1/L2通过，网络入口/完整生产认证开放
- 基线：e346099b；承接0387/0401/0437/0445，原全部目标与生产门禁不缩减

## 计划、取舍与完整目标

当前只有内部open_candidate/advance，普通嵌入式调用者无法保留/推进已验证
实例，也不能把它交给激活/回滚。不得以仅返回报告再销毁实例，或伪造Catalog
delta水位来冒充可用catch-up。本单元交付完整原生所有权与消费闭环，下一单元
另外设计HTTP跨请求有界所有权/取消与五SDK/MCP合同；本单元不冒充网络入口。
公开catch-up最终须贯通全部入口，完整管理面及生产认证目标保持不变。

先提交本设计和外部旧surface失败反例，再实现DTO/共享准入/公开线性句柄、
增量advance与既有switch复用/Active刷新，L1收敛后做相关L2及进程故障验证。
不因容易测试而退化为只读元数据、无作用的一次性报告或仅内部测试接口。

## API与易用性

Database::catch_up_retention_generation(tenant,&RetentionCatchUpRequest,&scope,deadline)
返回RetentionCaughtUpGeneration<'db>：字段私有、不可Clone/Serialize/Deserialize。
句柄只属于原Database及管理身份，不暴露provider、proof、路径、config或裸指针。
请求包含generation和RetentionSwitchLimits；显式generation，有限默认limits。
复用原switch资源/最后suffix帽，不能随advance或消费重新补充额度/延长期限。

句柄response()返回固定大小、可序列化的观察DTO：generation/state/base_seq/
catalog_revision/observed_head/full_artifact及原完整验证计数、累计catch-up
examined/applied/mutations、累计候选/逻辑I/O/设备读写metadata。观察不是新租约
或全库健康证明，不包含可反序列化复用的能力。句柄真正保留实例和读lease。

advance(self)消费旧句柄，冻结新的实际head，以原实例/线性prefix及原账本
只验证新suffix，成功返回新句柄；失败/到期/生命周期漂移销毁全部候选所有权。
同head不得重扫base/历史/delta，费用不刷新；成功后report为累计真实工作。
不自动重试、分页或追赶无界变化的head。

activate(self,key,expected_active,&scope)/rollback(self,key,expected_active,&scope)
消费句柄，scope摘要必须与准备身份相同；方法构造原RetentionSwitchRequest，
沿原digest/幂等账本/短try-commit/最后suffix帽及exact Integration participant。
原key可通过普通activate/rollback确认，不能依赖旧句柄跨进程恢复。
Ready仅activate、Retired仅rollback，Active不能伪装这两种角色。

refresh_active(self)仅对实际Active，短try-commit中重验原记录与最新head，
受原最后suffix帽推进并消费非prospective prefix证书后替换易失runtime。
不写Catalog/WAL/audit，不修改activated_at/retired_at或重置fence。只允许健康
可写Database；只读副本允许准备/advance观察但不允许消费安装或耐久切换。
失败旧runtime保持；禁止把一次本地刷新称为新耐久提交/灾后fence修复。

## 模块与资源、锁、证明

新增control-api/catch_up.rs、engine/retention_control/catch_up.rs及admission/
consume/response/tests模块。Engine/lib仅re-export。沿原工厂SPI，不按算法名
分支。原InspectionSession抽取角色/固定head/可配置响应帽和稳定操作类型；
scrub默认合同/响应2048/只读I/O不变，新catch-up响应帽4096。
catch-up可消费为switch，故从开始保留可写scoped I/O账本；准备/advance代码
只读物理base和authority、只改隔离内存delta，response实际device_write应为零。
新旧begin复用有限配置准入/父预算/真实共享昂贵permit与实际lease，不建新池。

句柄持有permit直到消费或Drop，至多一个每DB昂贵操作；这是显式RAII资源，
不能把deadline误称自动销毁句柄。消费方法过期失败并释放；借用型response()
到期失败仍保留owner，未消费句柄需调用方Drop，文档明确作用域。候选先析构，
再归还permit，费用释放不可早于
真实provider/lease销毁。无全局无限缓存或后台裸线程。

准入冻结记录/revision/head，结构/角色/预算在制品I/O前校验；昂贵FullArtifact
与catch-up在state/commit锁外执行，完成后只重验该目标身份，允许其他无关提交。
advance同样冻结head并在末尾重验目标；不因无关revision增长误拒绝已验证前缀。
目标Failed/Reclaimed/Active切换等变化拒绝；始终保留真实原生命周期。

prefix增加独立certify_observed：消费非prospective证明，检查同实例/父预算/
身份/watermark/lineage/deadline及实际authority coverage。产出字段私有
CertifiedRetentionRefresh，仅它可进入新install_refreshed。不能拿普通Opened
候选或prospective switch证明安装Active。安装不清fence/opening；旧实例所有权
移出runtime锁，并在commit guard释放后析构，复用原RetiredRetentionHandle。

prepared switch不复制Integration/WAL算法，也不递归获取同一permit。提取旧
admission请求验证/语义digest纯函数供新旧路径共用；最终commit保留原key优先、
CAS/目标复核、suffix及actual record参加者。准备失败不提交；WAL开始后的原
错误/异常/fence/reopen语义不变；响应持费到最后，所有字段/预算来源明确。

## 验证卡与影响升级

影响：control DTO、InspectionSession、switch admission公共复用、candidate/prefix
证书及runtime易失安装。直接消费者为scrub/switch、启动/业务delta/reaper、
恢复/backup。HTTP wire、五SDK/MCP、持久格式/Integration variant不改变，但
普通daemon需当前Engine重建，不能复用0466旧生产程序证明新引擎。

L1：外部旧surface实际编译失败；DTO精确u64/闭合unknown/duplicate/limits；
真实Ready/Retired/Active完整打开、原生命周期/目录/WAL/audit不变、lease/父费用/
单permit；同head零历史/物理I/O与无费用刷新、业务suffix逐条正确与预算累计；
不可Clone/Serialize/Deserialize编译反例。非法角色/tenant/generation/超配置/到期/锁忙/内存/
IO预算、物理损坏/authority失败、目标漂移、resume失败后不可复用均覆盖。

消费：Ready激活/Retired回滚实际复用同一provider/已读base，原key普通API确认；
scope/CAS/错误角色/最后tail帽拒绝零新提交；Active刷新不增WAL/audit、业务读者
旧lease有效，旧实例锁外析构。readonly可准备不能消费、fenced不可清、费用/permit
Err与unwind释放。新warm路径WAL错误/异常保留原fence与实际恢复；真实Exit/TERM/
KILL在候选完成后及既有WAL切点验证，不拿catch_unwind冒充进程故障。

L2一次稳定受影响组合：DTO、默认并发Engine retention projection/runtime/control/
catalog与恢复/backup/reaper直接合同；现有原生switch完整故障矩阵及新的prepared
消费故障/实际进程，实际普通daemon原switch/scrub/build相关链。root严格/default/
原ARM64 cross/架构（含新模块防物理耦合）/格式。旧paged期限慢尾若再现保留并
诊断，不串行/放宽deadline或删除样本换绿；旧成功不证明当前Engine。

先L1后受影响L2，不每补丁跑workspace/production/全SDK/全22。稳定完整生命周期
批次再L3；原双原生/互换/物理HDD/真实模型/30对性能/长稳/安全全部N仍开放。
Rust1.98.1、原GCC14.2.0/ARM64链、jobs2/incremental0、持久ext4 TMPDIR与8GiB
容量保护，不专门清盘/上云；运行中HEAD/源码/docs/runner冻结，保留失败与精确handle。

## 本单元结果

e2a30aae先设计/旧surface反例，ca8291c9实施，b2dcdbb0补边界并最终受测。
339不同合同（30新/309相关）及新40场WAL/66场独立进程通过；原cold66场
同时回归，当前普通daemon三相关E2E通过。strict/default/原cross/架构/格式
通过；ignored/重复/编译不算实际通过。见[验证](../RETENTION_NATIVE_CATCH_UP_VERIFICATION.md)
与[调用指南](../RETENTION_NATIVE_CATCH_UP.md)。HTTP/五SDK/MCP追平、历史慢尾/
完整L3/production/全部N仍开放，未合主线/发布，execution_ready=false。

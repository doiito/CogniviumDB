# ADR-0438：固定源Retention构建与Ready耐久协调

- 日期2026-10-09；基线f2ad6ad3；状态：原生协调已实现；专项通过，默认并发L2失败未关闭
- 承接ADR-0387/0434/0436/0437；完整原始生产目标不变

## 计划与交付边界

实现实际Database构建协调器，组合原工厂prepare/publish/final-open及原
Integration幂等/WAL/审计，而非增加另一测试专用构建器。原生Rust入口
build_retention_generation按登记的generation执行，返回原Ready收据及独立
物理/预算进展；恢复规则与故障验证完成前不将新入口宣称可用，不开放HTTP。
后续HTTP/五SDK/MCP仍必须贯通；本次拆分不削减完整生命周期、L3/N或生产目标。

实施6589f157，ed821f74拆分物理恢复所有权与重建阶段，016587df补测试边界及
公开DTO导出。22新增具名测试通过，包含20个WAL、33个进程和3个prepare后
过期场景。L2其余172相关通过；runtime默认并发28通过/1项原10秒期限失败，
旧/新程序隔离诊断通过不关闭该失败。strict/static/原cross通过；不开放HTTP、
不合主线、不宣布单元L2完成，详见[验证](../RETENTION_BUILD_READY_VERIFICATION.md)。

后续ADR-0439已实施源回放无副作用预检，bd41c29d原默认runtime29及当前
受影响L2、原Ready20/33/3矩阵通过，见[后续验证](../RETENTION_REPLAY_PREFLIGHT_VERIFICATION.md)。
以上原失败记录仍保留，不宣称所有历史间歇根因已消失或网络构建已交付。

## 合同与硬限制

control-api新增独立严格RetentionBuildRequest，纯数字、deny_unknown_fields、
缺省可用；不接受path、provider/config、source/proof、generation/head或tenant。
全部u64，checked转usize。字段及缺省如下：

| 字段 | 默认值 | 静态/服务器上限 |
|---|---:|---|
| deadline_ms | 3,600,000 | 1..=7天，且不超过原open_timeout_millis |
| maximum_workspace_bytes | 64GiB | 非零，不超过原open_io_budget_bytes |
| maximum_external_scratch_bytes | 64GiB | 可零，不超过原open_io_budget_bytes |
| maximum_combined_device_bytes | 128GiB | 非零，不超过原open_io_budget_bytes |
| maximum_operation_memory_bytes | 512MiB | 非零，checked usize且不超过原root retained limit |
| maximum_candidates | 10,000,000 | 非零，checked usize且不超过原open_candidate_budget |
| maximum_logical_io_bytes | 128GiB | 非零，不超过原open_io_budget_bytes |
| maximum_device_io_bytes | 256GiB | 非零，不超过原open_io_budget_bytes |
| maximum_metadata_operations | 1,000,000 | 非零，不超过原open_candidate_budget |

这是新构建操作的有限默认，不修改任何既有open/worker/全局deadline或cap。
布局声明的最坏workspace与profile后的精确计划仍由原工厂逐层验证；默认值是
上限，不是预分配128GiB文件。服务器较小限制不能被客户端扩大。caller绝对
deadline与请求取min，所有阶段共享；摘要分帧全部字段、generation和管理身份，
同key任一限制/身份漂移冲突。固定schema/policy generation沿用原构建seed的1。

## 模块与所有权

Engine retention_control/build下拆request/admission、session、publish/commit及
receipt；engine.rs/lib只re-export。private BuildSession由实际公开原生入口使用，
测试可分阶段驱动交错，不建立另一生产/测试实现。session借用Database/key/
可信scope，持有原Building、request/digest、单permit、source Arc/pins、Prepared/
Verified、同SharedResourceBudget及DeviceIoScopedOperation，直到提交或取消。

原control子池预付2*64KiB+16KiB元数据和1024B输出owner，覆盖冻结record、Ready
payload及固定会话/结果；工厂、source、observer和候选仍用原root父预算，不能
再建独立大池。成功RetentionBuildReceipt借用原WriteResponse并保留输出费用，
同时暴露固定大小进展。RetentionBuildFailure拥有原Error、同进展和可用的输出
reservation；保留独立隔离moved_bytes及实际I/O，不把物理动作伪装成逻辑Ready。
错误结构用有界Box避免大Err栈；无源文本、路径或凭据。观测不可用报告None，
不新建预算补零、不用观测错误覆盖原业务/WAL错误。

## 执行与重试

1. system/幂等key、DTO/服务器limits、原期限及元数据预付；短try-commit gate
   检查writable/readiness/原精确重放。重放直接返回原Ready generation/commit/
   trace，即使当前Failed/Reclaimed；不取昂贵permit、不读源/文件。
2. 首次取ADR-0437单permit，冻结真实Building且artifact=None，再释放state/
   commit guard。缺失404、其他状态409。静态拒绝不占key、不创建目录或写WAL。
3. 创建一个原root SharedResourceBudget用于source/profile/验证；DeviceIo
   observer覆盖capture、profile、scratch、发布、final-open及Ready提交的同步
   governed I/O。禁止无scope派发后台I/O。只捕获target_seq的历史快照；历史
   不可用失败关闭，绝不换最新head。source Arc一直保留到Ready提交/会话销毁。
4. 原registry.prepare_build在锁外profile并冻结精确计划；再presence_with_budget。
   已存在目录时短gate复核原Building/无Ready key，释放gate后调用exact-seed
   claim/quarantine，保存独立receipt，然后原源重建；不采用丢失的内存receipt。
   fail/discard可能在释放gate后使原Building终止，但不能给未绑定制品新建
   binding；隔离仍只针对原完整seed，最后Ready重验拒绝终止态。未知/冲突目录
   失败关闭，没有key-only删除、覆盖或补写Ready。
5. Prepared.publish_and_open从最终目录取得FullArtifact Verified，再短gate
   精确重放/健康/Building全身份复核、source parent/binding复核。允许普通业务
   head已推进；Ready base/delta仍是原target，后续激活负责catch-up。构造完整
   Ready及artifact proof，实际subject走原commit_retention_command，恰好一次
   PublishIntegration/WAL/Storage/审计/outbox。不自动激活或Failed。
6. Scope运行要保留原Engine错误，不能让observer的退出deadline覆盖WAL故障。
   如果Ready已提交而scope退出才到期，返回期限失败/原进展，不回滚、不删已绑定
   制品；同key恢复原Ready收据。WAL开始后沿用原finish/fence，不新增取消点。
   commit busy可由内部会话在原期限内重试，不重建/补充预算；公开单次调用不
   自旋/自动重试。任何错误/drop/unwind释放本次permit/内存/pins，制品可能留作
   下一次exact-seed恢复，逻辑状态不自动Failed。

## 验证卡

补充细节：精准Storage prepare后过期采用仅cfg(test)的Engine一次性暂停槽，
resources在实际prepare返回后、原最后期限检查前调用；默认产品与daemon编译
没有该字段/调用/开销。槽用有界channel进入/释放、30秒测试夹具等待上限，取出
后不持槽锁等待。用原caller绝对期限等待到期，再释放，验证register/fail/build
三真实原生入口均不追加WAL、退款prepared write、同key可重试。公共生产提交
逻辑不改，不用WAL AppendBegin代替已经错过取消点的暂停。因触及共通提交测试
接线，L2补原Engine WAL/publication及Integration直接消费者；不重跑未变组件
WAL/Storage全量。已有首轮错误保留：空表夹具违反retention成对字段，及native
Panic后测试再次取已poison的WAL Mutex；后者改用注入前捕获的controller clone，
不修改产品poison/fence/恢复逻辑、故障点或样本。

负责人主代理；影响control DTO、Engine build协调/exports。直接消费者为原
Registry/Paged factory/source/scratch/artifact store、Catalog/WAL/Storage、
恢复/backup/审计/幂等和后续HTTP/SDK。没有运行中链；保留main用户.gitignore。

- L1：DTO默认/边界/未知重复/负数/溢出；实际原生register→build→Ready、非零
  空四表；登记后业务推进及checkpoint再捕获历史target；构建期间业务提交；
  最后身份漂移/fail、commit/昂贵permit忙、请求/父预算/期限拒绝零耐久副作用。
- 准确重放必须在held昂贵permit和已终止态、重启/backup后仍无需重建；全部字段/
  身份漂移冲突；收据/错误在Database drop后保持费用。实际session中断后重建
  相同Manifest；未知seed不删除；隔离成功后重建失败仍返回moved_bytes。
- Native Ready WAL APPEND原10点Error/Panic矩阵、恢复同key/Building或Ready实际
  durable状态；新独立进程Exit/TERM/KILL原10点及final-open到Ready之间中断，
  保留PID/信号/文件/重放证据，不把drop称crash。精准Storage prepare后到期
  暂停交错不能拿普通到期测试替代，未关闭则明确列为开放。
- 稳定L2一次覆盖build单元、control/runtime/catalog/projection/recovery/backup/
  原公用Integration及相关HTTP、组件build/open/recovery消费者；不默认重复整个
  Engine/WAL/Storage/workspace/production/不相关SDK。原样本/并发/deadline不变。
- 冻结候选/runner，Cargo JSON实际程序SHA、命令/inventory/终态和编译/执行wall；
  root default/all strict、逻辑DTO strict、fmt/架构/正式文档及原arm64 cross。
  Rust1.98.1/GCC14.2.0/原musl、jobs2、8GiB保护及持久TMPDIR不变，不清盘/上云。
- 整个生命周期批次仍须L3/production、网络写/五SDK/MCP、双原生/互换、物理HDD、
  30对/RSS/P99、断电/安全/fuzz/长稳；本单元不启用新算法或宣称全部生产完成。

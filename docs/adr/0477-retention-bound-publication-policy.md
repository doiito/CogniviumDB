# ADR-0477：Retention冻结资源与存储绑定的可选耐久策略

- 日期：2026-10-11；状态：已按先行设计实施，相关L1/L2通过；C仍开放
- 基线a64cc0ae；落实0476的B2，C默认/性能裁决仍独立

## 计划、职责与接口

先共通runtime发布准备对象及资源合同，再Engine/部署显式接线，最后真实
四表、Ready/WAL/故障/进程和相关模块L2。保持原全产品范围、旧三项期限
失败及历史慢尾开放；不改变默认策略、期限、cap、格式或原矩阵样本数。

新增独立publication_policy模块，RetentionPublicationPolicy为Immediate
（Default）或Batched { participants:1..8 }，无自动回退。原prepare_build/
PreparedRetentionBuild::publish_and_open接口保持。新增消耗self的
bind_publication(store, policy)，返回PreparedRetentionPublication<'store>：
借用具体ArtifactStore直到发布/恢复结束，不允许准备后换store。内部
保存原Prepared、冻结策略、原planner费用及公开只读增强plan；非执行
时不能把策略配置伪装成耐久已完成。

原Prepared记录请求limits。Immediate不调用新store planner，未知adapter
默认行为不变。Batched只用绑定store的workspace_sync_memory_bytes，
零/非法费用或未知SPI拒绝。增强峰值为max(原algorithm构建峰值+同步
全生存期费用, 原包含最终open的operation峰值)，checked运算、原limits
validate及原父预算预检；不扩大原上限、不用load_memory代付、不再额外
新建内存池。algorithm原plan保持，用独立增强plan避免伪造provider
计划；source、algorithm、verification仍需同原父身份。

执行及interrupted recovery之前复核绑定store费用/策略/增强plan，漂移
拒绝在producer/发布/恢复物理动作之前。共享原publish-and-open实现按
冻结策略选择旧publish_workspace或新publish_workspace_with_sync，后者
传原Prepared.memory；仍需原写I/O scope/绝对期限，无续期/补额/重试。
之后全部Manifest/输出/proof/final-open/source身份校验保持。只有原
VerifiedRetentionBuild可进入Ready/WAL；sync Err/unwind不能跳过验证。

## Engine、部署与幂等边界

RetentionRuntimeConfig新增build_sync_participants:Option<usize>，None为
旧逐文件同步，Some(1..8)为显式合批。非法值在Database::open之前拒绝。
BuildSession在prepare时绑定db.artifact_store及冻结策略，publish/recover
仅消费该准备对象，不重复从可变配置选择策略。部署独立Args模块提供
--retention-build-sync-participants / COGNIVIUM_RETENTION_BUILD_SYNC_PARTICIPANTS，
纳入原StorageTuning共享serve/verify/backup配置；不碰请求schema或SDK。

策略是本地执行方式，不改变已耐久幂等key/请求digest/Ready内容。重启
可用不同本地策略恢复相同key及Catalog真值；不能因策略切换重复提交或
将未Ready制品当Active。新sync选择不授权修改注册/切换/追平/回收流程。

## 验证及失效范围

L1先策略/冻结峰值/原limits/预算拒绝/未知store/费用漂移/借用绑定；
真实空/非空/外排四表构建+最终range-open，1/4/8配置及原metadata/字节
账本；父费竞争失败无candidate/Ready，恢复费用复核和合法重开。用
独立可观测adapter验证传原memory/指定SPI、不重用旧维护默认；不把
只读清单或编译当实际执行。共通FD/spawn/join/瞬态错误合同复用0475/76。

Engine新策略实跑Ready/历史目标/幂等重开、发布后未Ready恢复、原内存/
I/O上限拒绝及WAL全部append的Error/Panic；新策略Exit/TERM/KILL覆盖
全部原append点及final-open边界，使用原矩阵尺寸/期限与进程保护机制。
原默认矩阵保持，不把新增内部场景数量加成独立case数。

功能稳定做runtime与paged factory相关完整模块及Engine构建/相关消费者
L2，CLI解析/边界/三个共享命令env测试、strict/default/原ARM cross/static。
若真实失败保留终态并诊断，只续受影响或未执行步骤，不重跑挑绿。
默认流程源码确实未变的证据可复用；不因局部修正重复全workspace/
production/全SDK/26E2E。不把新策略L2算作原三项失败关闭或性能门禁。

本单元L2清单收紧到实际影响：runtime全模块、paged factory::build_tests、
Engine build::tests及retention_runtime::tests、CLI配置模块。原默认Ready
WAL/进程矩阵仍实际执行；新增合批20场WAL/33场进程矩阵已在L1一次完整
执行，后续只改测试owner释放及新增限额/历史目标用例，生产源码和两矩阵
不变，保留原程序/源差异证明并复用，不重复重型运行。相关默认消费者和
原期限测试仍执行；失败保留，不据隔离成功关闭历史并发失败。原Local/
governor共通实现不变，复用0475/76，不重跑清理循环/HTTP/全SDK组合。

C仍需原30配对、物理HDD/RSS/原生双架构/互换、模型质量/长稳/安全/fuzz
及全部L3/N，再决定默认。Rust1.98.1/GCC14.2.0/原ARM链、jobs2/
incremental0、持久ext4 TMPDIR/8GiB保护保持。每源文件≤3000行、先设计
再实现；验收冻结HEAD/源码/docs/runner至实际handle终态。不专门清盘/
上云，不改用户main .gitignore，不合主线/发布，execution_ready=false。

实际实现977235e6；去重124通过（14新/110相关），2ignored不计；新旧
策略各20 WAL/33进程场景通过，strict/default/原cross/static通过。
旧oracle/Clippy失败及复用边界见[验证](../RETENTION_PUBLICATION_POLICY_VERIFICATION.md)。
本相关L2不是旧混合并发失败关闭或完整L3/N、性能/双原生/HDD认证。

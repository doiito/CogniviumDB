# ADR-0476：工作区发布前的显式有界耐久合批

- 日期：2026-10-11；状态：B1存储接线及组件验证交付，B2/C待实施
- 基线43d5505d；承接ADR-0475的B，不改变默认同步方式

## 完整推进计划

B1先实现通用ArtifactStore规划/执行SPI及Local发布接线，证明所有权、
原账户、资源预付、Manifest之前的同步和故障清理。B2再把可选策略接入
Retention的冻结构建计划、运行时及Engine配置，计入原operation memory
上限，并验证真实恢复/WAL/进程故障和直接消费者。C继续原30对性能、
原生双架构、物理HDD、RSS及全部非功能认证后裁决默认。本轮B1，不能以
存储SPI可调用冒充完整B2或旧三项期限失败修复，完整生产目标不缩减。

## SPI及资源合同

ArtifactStore新增workspace_sync_memory_bytes(plan, participants)与
publish_workspace_with_sync(seed, producer, memory, participants)。未知store
默认明确UNSUPPORTED，不能静默回退为另一种执行策略；原publish_workspace
保持逐文件同步。通用API只使用已有SharedMemoryBudget，不引入文件系统
或资源调度依赖。调用者提供原构建父账户，后续B2把规划费用加到冻结构建
峰值/原上限，检查同父身份，不能改用store的load_memory来代付。

Local实现用ADR-0475算法的真实费用函数规划：final_count限定1～4096，
participants限定1～8；pending每FD治理费用1024字节及固定4096字节，加
barrier的真实线程/控制费用，全部checked。Local同时复用实际发布plan校验，
其中scratch+final+Manifest总条目≤4096，所以无scratch时最多4095 final，
不让规划接受执行必拒绝的形状。FD费用是保守治理值，不是
完整内核RSS证明。所有费用在capacity/staging/emitter I/O之前一次预付，
转换为原预留支持的prepaid子预算；不是替换原父账户或再次计费。同步时
只在这个有限预付范围内预留barrier费。预分配Vec<File>，检查实际capacity
不越已付范围，禁止grow/reopen/clone FD/无限队列，拒绝时零发布I/O。

必须先capture_required_write_operation，取得原observer/domain并以
write_operation_deadline(unbounded)继承原绝对期限；没有独立新期限，
无原写账本/只读/封印/跨domain/过期均拒绝。各worker由显式绑定原账户
计费；不依赖TLS传播。原maintenance publish行为不受严格新入口影响。

## 所有权及顺序

拆出PendingFinalSync模块持有有限File数组、原绑定governor/context/
deadline及预付预算。emit_owned返回实际写入FD与原摘要；scratch仍沿用
旧行为，默认final仍立即sync。可选final完成flush/hash后移交原FD，保留
原final命名、长度、唯一性、工作区计量及语义readback，不用路径重开来
构造同步集合。未发布的staging readback不等于耐久承诺。

producer完成 → 验证output/工作区所有权及usage → joined barrier同步
所有原final FD → 释放FD/预留 → 原Manifest write+sync → 原目录同步/
no-replace rename/两父目录同步。barrier Err/unwind时不进入Manifest或
install；工作区先drop关闭所有FD/释放费用，外层OwnedStaging才清理。
spawn/晚完成/原帽拒绝/同步错误都沿用共通join语义，无重试/补额/删同步。
IO_ERROR沿用Local的ARTIFACT_IO映射，其他原StableError保持。

故障验证通过私有可注入backend调用同一个生产发布核心，真实成功路径
仍用File::sync_all；测试backend不是公开绕过耐久的API。保留既有
FileSync等故障注入行为，不能使原故障矩阵变成未触发的绿灯。

## 验证影响与门禁

L1：规划非法配置/数量/overflow边界；未知store明确拒绝；无原账本/
只读/封印/过期/错误domain/原父费不足在producer与发布I/O前拒绝；真实
串/多路publish/reopen一致；producer语义readback在屏障前但Manifest
始终在全部实际同步之后；receipt错误零同步；逐项失败/panic/晚完成/
原metadata帽耗尽不install，所有FD/费用/permit释放；重新open清理仅
原私有staging。注入backend审计全部FD身份/唯一性及Manifest不存在，
不以spy成功冒充真实耐久。同步有界/join/spawn合同复用0475真实证据。

稳定B1做一次index-api与index-artifact-local组件L2、strict/default/
原ARM cross/static；编译集成不冒充Engine运行。B2立即升级Retention
真实恢复/故障/消费者L2。原默认无行为变化的消费者有源差异证明可复用；
不对每个补丁重复workspace/production/全SDK/26E2E。原三项期限失败、
历史慢尾、L3/N均开放，execution_ready=false。

沿用Rust1.98.1/GCC14.2.0/原ARM链、jobs2/incremental0、持久ext4 TMPDIR
和8GiB容量保护；记录源码/程序/命令及原失败终态，验收handle运行时冻结。
文件≤3000行；不专门清盘/上云，不变用户main .gitignore，不合主线/发布。

## 39d58614批次后的错误映射补充设计

原完整B1模块批次237通过/7ignored，strict/default/原cross/static通过后，
复核发现历史component_io_error用新StableError重建IO_ERROR，丢失原
retryable=true。新屏障复用此映射，所以须修复，不能把“保留原错误”扩张
为未覆盖的瞬态分类也正确。先新增端到端私有backend反例，真实原账本/
发布核心返回TimedOut/WouldBlock/WriteZero及永久PermissionDenied，并
对照旧metadata入口；不产生耐久成功或Manifest。确认旧实现失败后，
只原位改code为ARTIFACT_IO，保留message/retryable；其他稳定码保持。

影响仅原IO_ERROR的retryable真值，不改错误码/期限/同步/布局/计费或
默认策略。补验新反例、原11新同步合同及共享故障/恢复/源错误消费者，
strict/default/原cross/static；源码未改且错误分支无关的原模块证据
可复用，不拼成一次最终源码完整模块，也不重复原长耗时清理循环。

实际39d58614模块237/7通过，原映射反例失败后b3b5d7e8补18项及strict/
default/原cross/static通过；去重238（13新/225相关），详见
[交付与未完成边界](../WORKSPACE_DURABILITY_PUBLICATION.md)。B2/C及原失败保持开放。

# ADR-0480：计划绑定的可重建External Sort run

- 日期：2026-10-11；状态：Implemented（软件L1/L2通过，非功能裁决开放）
- 基线56a16baf；设计提交7c5af3e0；实现提交ac667381；承接0479路径归因，
  不改0478原始正式结果

## 决策目标与语义

External Sort增加`ScratchRunDurability`策略SPI：`Durable`和
`Recomputable`。`SortPolicy`持有该字段并进入SortPlan摘要；默认始终
Durable，所有既有调用者行为、fault点、同步数和golden摘要保持。为避免
只因新增默认字段改变既有计划字节，Durable按serde default/skip编码为
缺省；Recomputable显式进入规范JSON和plan digest。run文件物理格式布局/
版本不变，仅其已有plan digest绑定新的非默认执行语义；scratch不会跨
正常执行被恢复消费，旧owner由reconcile只证后删，无升级读取复杂度。

Recomputable只取消中间run的`sync_all`：完整stream writer finish/flush、
受治理顺序write、规范block/CRC/BLAKE3/fence、重开全文件验证、归并及最终
输出字节不变。每次实际跳过计入checked telemetry；`RunFileSynced` hook
只在真正完成同步时命中，不能用虚假事件保持旧矩阵绿色。workspace/root
建立同步、owner temporary文件同步/rename/workspace目录同步全部保留，
这样崩溃后仍可识别私有owner并先证后删部分/完整run。删除输入不再承诺
中间输出掉电耐久；这是模式名称和计划摘要中显式表达的语义差异。

该模式只适用于以下全部条件成立的调用方：source是固定、可重扫、强绑定
authority；进程重启从头重建而不续中间merge；任何scratch都不是authority、
Manifest或恢复输入；最终制品由独立Store完成文件同步、目录/Manifest发布、
FullArtifact重开和权威摘要验证后才可见。External Sort无法自行证明这些
业务条件，故公共默认和projection/index/migration均保持Durable。

## Retention接线与配置

`RetentionRuntimeConfig`新增`build_recomputable_sort_runs: bool`，默认false。
Engine唯一physical adapter组合时复制共享排序参数、强制Reject，再仅按此
字段覆盖四表run durability；projection migration本身不受影响。CLI在
serve/verify/backup共享增加显式`--retention-build-recomputable-sort-runs`
及对应环境变量，遗漏为false；这是本地执行策略，不写格式、Catalog、
request digest或SDK/HTTP wire。和final-file Batched策略正交，先分别证明，
候选A/B固定Immediate最终发布，防止同时改变两个因素。

服务验证必须拒绝不满足重建条件的工厂接线：Paged build service新增显式
`source_recovery` capability枚举，目前只有`FixedAuthorityRestart`允许配合
Recomputable；缺省/测试构造若为Recomputable而无该能力，在接触source或
workspace前失败。该类型放在retention-paged物理层，不反向污染逻辑API。
Engine组合仅在既有capture固定head、source digest/父预算与重启全重放合同
之上构造能力。直接组件测试不能仅设置一个bool绕开前置证明。

## 账本、摘要和故障不变量

`ExternalSortIoStats`增加`recomputable_run_sync_skips`，每个完成flush且进入
跳过分支的run精确加一；Durable必须为0，Recomputable必须等于runs_created。
Retention external run-chain摘要加入策略tag和该计数；Normalizer复核四表
计划/收据，防止声明Recomputable却执行同步或反之。resident路径没有run，
两模式均为0，不伪造收益。所有算术checked，telemetry poison/overflow失败。

默认Durable的13个sort持久边界和10个reconcile边界矩阵逐项不变。新增
Recomputable矩阵覆盖workspace/owner全部旧边界，以及RunCreated/Written/
Verified/BeforeRemove/Removed的Error、panic与独立exit；RunFileSynced必须
明确不触发。每次失败/exit后用原owner规则reconcile，父内存/capacity归零，
同一固定输入从头重做并得到相同输出。另覆盖flush/write失败、run损坏、
final Store各同步/Manifest/FullArtifact/Ready WAL故障；任何失败不得发布。
不能以中间run可重建为由降级最终文件/目录/Manifest/WAL耐久。

## 实现模块与验证调度

变更保持模块化：plan.rs只定义策略/摘要；telemetry.rs只记账；workspace.rs
只选择实际run sync；retention-paged factory声明业务能力并复核收据；Engine
config/composition/CLI接线。不得在engine.rs堆逻辑；每文件继续≤3000行。
不引入unsafe、线程池、第二资源池、io_uring/Direct I/O或新格式版本。

L1先做计划默认摘要不变/显式摘要不同、Durable原同步数、Recomputable精确
skip、错误/损坏/缺能力前零source零namespace，以及配置/CLI反例。随后运行
新增Error/panic/独立exit矩阵和Retention四表真实构建/最终发布恢复。L2一次
external-sort全模块、retention-paged build/factory、Engine build/runtime/
CLI直接消费者、strict/default/原ARM cross/static；旧0478/79工具和原
180臂不因实现迭代重跑。稳定候选另设计新的production 30对A/B，比较
Durable Immediate与Recomputable Immediate，所有输入/顺序/期限/cap相同，
保存RSS/I/O及skip见证；不从诊断trace推算收益。

候选仍默认false，直至本机30对数值、故障恢复、目标物理HDD、原生x64/
ARM64和混合尾延迟硬门禁满足。若只对强制两条小run有效或真实大规模读写
回退，则保持opt-in或撤回，不能挑case改默认。旧三期限失败/历史慢尾、
全L3/N/模型/安全/fuzz/长稳仍开放。原Rust1.98.1/GCC14.2.0/ARM链、
jobs2/incremental0/8GiB/持久TMPDIR保持；不专门清盘/上云/合主线/发布，
execution_ready=false，完整目标不缩减。

## 实施与当前裁决

ac667381按上述边界交付。默认Durable的规范JSON省略新字段，原计划摘要及
原external generation摘要字节保持；Recomputable显式进入计划摘要，并以
独立domain把表身份、策略tag与实际skip数追加到run-chain摘要。四表构建在
返回收据前复核`runs_created/runs_verified/file_sync_calls/skip`精确关系；
未声明`FixedAuthorityRestart`的物理服务在source扫描和workspace I/O前拒绝。
projection migration继续只接受Durable，不能因共享SortPolicy被旁路切换。

External Sort 47项、完整fault矩阵4项、Retention Paged 129项、Engine直接
消费者5项及CLI 3项通过；严格Clippy、原ARM64 musl交叉、architecture和
formal-docs通过。新增矩阵覆盖Recomputable的12个Error、12个panic与12个
独立进程exit切点，并证明`RunFileSynced`不伪触发。两条路径产生逐字节相同
的最终`.tree/.data`，Durable同步计数为`runs+1`，Recomputable为1且skip
等于runs。共享盘高压时原四表30秒用例曾连续两次期限失败；未改deadline，
待`/proc/pressure/io full avg10`从约72%降到约1.3%后原样隔离重跑1.02秒
通过，失败现场不用于性能结论。

当前只完成软件正确性和跨架构可编译门禁，默认仍为false。新的普通
production 30对、RSS/I/O见证、目标物理HDD、原生x86-64/ARM64、规模、
混合尾延迟、设备断电、安全/fuzz/长稳及全L3/N仍开放；不得把本次组件
通过或0479 trace量级解释成默认切换或生产发布认证。详见
[专项验证](../RETENTION_RECOMPUTABLE_RUNS_VERIFICATION.md)。

# ADR-0398：逐成员治理、owner最后删除与中断清理恢复

- 日期：2026-10-08
- 状态：先行设计后已实现ee4ed7a1；428项专项及严格/交叉门禁通过；按INTEGRATION_0399计划合入，新完整组合待验
- 前置：ADR-0397有界枚举及独立耗尽恢复；原方案9.6恢复和25章维护要求

实际验证见[逐成员清理验证](../MEMBER_GOVERNED_CLEANUP_VERIFICATION.md)。

## 1. 问题与交付顺序

external-sort和artifact staging的启动及Drop仍用remove_dir_all，一次metadata准入
覆盖任意多个unlink。递归删除可能先删除排序owner，再留下run；下一次验证要求run有
owner，因而合法清理中断会被当作损坏拒绝。必须同时替换启动与Drop/创建失败清理，
不能仅修复测试用的reconcile入口。

先提交本设计；再实现共通扁平清理与内存所有权拆分；然后接通实际两个消费者，补成员
预算/内存/类型/所有权及真实进程Error、panic、exit、SIGTERM、SIGKILL恢复；最后做
严格Clippy、原固定工具链ARM64交叉、静态及Retention组合回归并记录源码/实际产物。
独立工作树/target、持久ext4/TMPDIR、8 GiB安全线；不改用户.gitignore或扩大默认cap。

## 2. 共通扁平清理

resource-governor独立directory_cleanup模块复用GovernedDirectory，提供显式目录、
设备、context、父内存、成员上限及可选marker_last。调用者先完成domain名称/所有权
验证并持有namespace独占；共通工具额外做完整类型/成员上限验证后才发生删除。
拒绝根/空/非普通最后组件、无父路径、符号链接/嵌套/特殊成员；不存在的目录返回未删除。
工具不递归，不承担外部恶意文件系统并发沙箱或跨进程写锁。

用固定64项批次逐一治理unlink，跳过marker；每个unlink单独申请metadata额度。全部
非marker成员删除后先fsync子目录，再单独删除marker并再次fsync子目录。最后用rmdir
删除空目录并fsync父目录。后者自然拒绝遗漏/新出现成员，不能降级递归删除。
marker可缺失：调用者已证明空目录/未完成owner临时发布合法，或artifact没有owner要求。
每个批次、unlink、sync和rmdir均复用原同步作用域，不刷新原deadline/额度。

中断状态：run仍存在时owner始终存在；owner被删除时，之前的run删除已经同步。
owner删除后的空目录可被重试清理。父sync失败时已删除目录也能重试，无存在性即成功
推断正式代际身份。OS进程终止验证只证明进程恢复；物理设备断电/重排序独立未关闭。

工具回调只提供常量enum事件：成员删除前/后、成员同步、marker删除前/后、空目录
同步、目录删除、父同步。回调不持有设备permit，不携带路径或修改账本；消费者默认
无状态闭包，测试接通自身编译期故障控制器。计数仅记录实际已完成删除，无假递归统计。
工作峰值为一层目录handle+batch+两条最大路径；硬上限最多1,000,000成员。

## 3. Drop预付内存与共通所有权拆分

MemoryReservation新增split_off：先验证不超额，再递归拆分祖先token；账户used/peak
不变，不释放后重申请，没有可被并发借走的空窗。返回独立非Clone token，各自Drop只
释放自身额度，保留实际父链；拒绝过量不改变任一token，零拆分与预付子池亦测试。

External Sort把共通清理峰值加入SortPlan计算，而不是提高生产内存cap。原main内存
一次预准入后split_off清理份额，转为workspace持有的预付账本；运行期原buffer/merge
仍由剩余token覆盖。工作区从创建前至最后owner释放持有清理份额，Drop无追加父准入。
pipeline下一阶段一次预准入完整next main，再拆清理份额并替换workspace赞助者，旧
份额退还原父池；失败仍由原workspace赞助者清理。保持单次/两阶段总峰值、源释放、
共享输出/iterator最后释放及codec会话原cap，不能把未计费的新池当作父链。
计划摘要变化是新实现的真实峰值变化，不增加持久格式兼容层或抬高既有请求预算。

初轮两个固定run摘要测试因上述计划峰值变化失败，原日志保留。修改golden前增加独立
对照：只把header中的plan digest及header CRC还原到旧峰值，完整文件摘要必须仍等于
旧golden，证明body/footer/framing未改变；新完整摘要另固定，不删除旧证据或放宽比较。
发布末次读回的内存压力夹具须把新增staging清理预付份额纳入压力计算，使读回时的
有效剩余额度仍为原VERIFY阈值减一，而不是在更小有效额度下冒充相同边界测试。

Artifact OwnedStaging创建前从现有ArtifactLoadMemory预留同一清理峰值并持有预付池，
Drop使用此池；rename后原路径不存在即可释放，不删除已发布generation。启动reconcile
复用ADR-0397原预付峰值，不能重复扣父预算。清理指标沿用独立reconcile准入计数。
默认缺少额度时允许保留自身债务供新有界启动重试，禁止无治理fallback。

## 4. 消费者边界

ScratchRoot保留先完整校验根、再mutation的两遍结构及原owner CRC/UUID/run名称/
特殊类型限制。每个workspace调用共通工具，owner.cgm最后删除；创建失败与Drop使用
同一逻辑且已有独占许可。Drop不能让测试panic再次展开：直接无故障回调；reconcile
接通常量事件并保留原工作区/根sync故障点。

Artifact保留全部候选完整校验后按UUID删除及legacy隔离；共通清理无marker。marker
.layout-v1永不成为候选。未知、超限或不安全候选导致任何删除前拒绝。OwnedStaging
清理仅限它创建的精确路径，已有正式代际/隔离目录不在本工具授权范围内。

## 5. 验证与未关闭门禁

1. split守恒、祖先/预付生命周期、过量零修改；目录成员0/1/64/65/多批、普通类型、
   超限/链接零删除、非法root、内存不足先拒绝、每成员账本及旧收据不可改写。
2. owner-last事件序列，成员后/marker后错误或panic可重试；超过批次的成员删除不遗漏。
   每个同步/删除阶段重新耗尽仍可新账本恢复；默认父cap与Drop最终归零。
3. external-sort扩展既有所有边界Error/panic/独立exit矩阵，新增有剩余runs的多成员
   清理前/中/末occurrence及SIGTERM/SIGKILL，暂停标记放在scratch外，拥有ChildGuard、
   有界父等待、明确wait回收；实际重开/排序重试并证明外部哨兵不变。
4. artifact成员/目录边界Error/panic/exit与真实信号中断；成员>64、哨兵正式代际、
   完整startup重开及耗尽矩阵复核。原失败与新增验证分开绑定受测代码。
   初次逐成员回归发现旧M-2切点落在末次父sync，而不再留下目录；夹具保持“剩余一项
   债务”断言，把配额切到末个子目录sync阶段，测试不以已零目录冒充债务恢复。
   通用marker_last拒绝NUL/非普通名字，invalid policy先于任何准入/删除。
   workspace removed遥测由实际DirectoryRemoved事件记账，即使后续父sync失败也不能
   漏记已完成的rmdir；不把整个helper返回成功当作单个删除的完成时点。
5. 完整组件、Engine Retention及资源治理回归、严格/交叉/静态门禁；源码/产物摘要、
   真实命令和终态齐全后提交报告。功能耗时不冒充性能改善。

公开控制面、Ready前恢复、Catalog历史预算、共享lease、双原生/互换、物理HDD、
性能/RSS/P99、真实模型、安全和24h/7d/30d长稳继续原要求，execution_ready=false。

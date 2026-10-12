# ADR-0237：修复覆盖证书、语义验证端口与不可变发布Journal

- 状态：Superseded in part by ADR-0265；本地最终发布、journal恢复、真实Engine适配、终态audit/回收和发布故障矩阵已实现；完整资源/零写、物理HDD及双原生认证仍开放
- 日期：2026-09-18
- 关联：ADR-0223、0224、0225、0235、0236

## 1. 上下文与目标

ADR-0236已经把Flat及Merkle三类文件动作推进到`AllFilesDurable`，但这只证明私有workspace中的规范
文件prefix已经完成同步与验证，不能直接把目录发布为可读generation。最终阶段还必须同时解决：

1. source Manifest、精确namespace、receiver控制和数据库语义全部一致；
2. 同一执行尝试中刚完成的full proof不能在发布前后无条件重复全量Hash；
3. 进程重启后不能把历史ledger当作当前介质健康，必须重新形成当前尝试的证明；
4. 删除`repair-control/`后workspace才是规范generation，但删除到generation rename之间可能退出；
5. generation rename与CURRENT替换都有不确定返回窗口，恢复结果必须是完整旧代或完整新代；
6. replication-local不能反向依赖数据库Engine，语义验证必须通过稳定、强制且不可伪造的端口接入。

本决策冻结attempt-local覆盖证书、强制语义验证端口、workspace外耐久publication journal和发布恢复
状态机。没有语义验证实现、证明不连续或journal身份漂移时统一失败关闭，不提供跳过验证的生产入口。

## 2. 模块边界

新增模块保持单文件3,000行以内：

```text
generation_store/
  repair_coverage.rs       # 当前尝试的文件身份/证明滚动证书
  repair_semantic.rs       # object-safe语义验证端口与强类型receipt
  repair_publication.rs    # 最终验证、seal、rename、CURRENT编排
  repair_publish_journal.rs# 固定bootstrap、双槽journal及恢复选择
```

`repair_executor.rs`只在文件checkpoint后更新内存覆盖证书；`repair_workspace.rs`只持有能力和当前证书；
普通generation `publish`的底层sync、no-replace rename、CURRENT fence和目录校验原语抽成私有共通内核，
不能复制一套弱化协议。普通staging仍保留自己的完整验证入口。

## 3. Attempt-local覆盖证书

### 3.1 证书语义

`RepairAttemptCoverage`不是持久格式，也不跨进程恢复。它绑定：

- execution、source generation、source receiver state和ledger coverage digest；
- 当前尝试已证明的规范文件prefix、全局range prefix及证明种类；
- payload和sidecar的规范路径、长度与打开前后稳定的文件身份滚动摘要；
- 完成证明的单调deadline域和证书版本。

文件身份至少包含长度、设备、inode、mtime和ctime的秒/纳秒字段；非Unix平台使用等价稳定元数据。
身份只用于检测同一尝试中的替换和metadata可见写入，不作为跨架构wire内容，也不声称检测保留全部可观察
元数据的原地写或静默位翻转；这一精确边界由ADR-0497补充冻结。
payload健康来自本次full proof或范围覆盖证明，长期静默损坏由progressive scrub负责。

证书使用常量空间滚动摘要，不按文件另建无预算`Vec`。事件显式绑定成员种类、Manifest ordinal、路径、
文件身份、内容proof digest和前一摘要。文件动作提交ledger后才能把对应事件加入证书；ledger发布不确定时
workspace被poison，证书立即丢弃。证书prefix与当前ledger不一致时不得补猜，必须从规范起点重新验证。

### 3.2 构造与重建

- 同一进程新完成文件：full proof结束后冻结payload/sidecar身份，ledger checkpoint成功后推进证书；
- resume：完整namespace证明后重新读取所有已完成文件，重建ledger coverage和attempt证书；
- 当前部分Merkle文件：混合恢复只重建range coverage，不把尚未完成文件加入文件证书；
- 全部文件完成：证书必须精确覆盖source Manifest的全部payload和sidecar，且prefix等于ledger；
- 最终seal前：只重新枚举namespace并计算文件身份摘要；摘要相同即可复用本尝试proof，变化则失败关闭，
  不允许静默回退到“相信ledger”。调用方可以显式重开以重新执行全证明。

因此每个文件在一个成功尝试中最多执行一次最终内容proof。普通发布协议原先的staging verify和rename后
load verify不能在repair路径重复调用；repair发布使用强类型覆盖证书进入共通rename内核，rename后只验证
Manifest、namespace和文件身份。进程退出会丢失证书，恢复时重新全读是安全边界而不是性能回归。

## 4. 强制数据库语义验证端口

replication-local定义object-safe `GenerationRepairSemanticVerifier`。输入是只读候选根、source Manifest、
execution identity、deadline以及受准入约束的读预算；输出`GenerationRepairSemanticReceipt`，至少绑定：

- verifier协议版本和实现profile；
- execution、source generation及receiver state digest；
- 已验证数据库格式/版本与权威root摘要；
- 实际逻辑读取、backend读取、metadata操作和耗时；
- 规范receipt digest。

端口必须在候选文件身份冻结期间运行，禁止写候选目录、生成临时成员或修改CURRENT。调用前后重新计算
namespace和文件身份摘要；任何变化即使语义调用返回成功也拒绝。receipt身份、预算或digest不一致时拒绝。
没有verifier时返回稳定`REPLICA_REPAIR_SEMANTIC_VERIFIER_REQUIRED`，不得提供默认成功实现。

Engine适配器必须以只读方式打开候选，执行格式/Manifest交叉验证、WAL/checkpoint一致性、索引与权威数据
水位、receiver state及最小代表性查询。测试verifier只允许在测试构建中存在，并必须真实读取指定成员和返回
可验证receipt，不能用空闭包作为生产证明。

## 5. Ledger与最终验证状态

现有ledger v1状态名保留，新增严格successor：

```text
BuildingFiles(all complete)
  -> VerifyingGeneration
  -> ReadyToPublish

publication journal: Prepared -> Sealed -> ControlRemoved -> GenerationMoved -> CurrentVisible
```

- `verifying_successor`只接受完整文件/range/字节prefix，sequence加1；
- Verifying阶段允许重复执行namespace、覆盖证书重建和语义验证，不把调用开始视为成功；
- `ready_successor`只在覆盖证书完整、语义receipt有效、根目录Manifest已create-new并同步后发布；
- Ready ledger仍位于`repair-control/`，其sequence和coverage不变，只改变phase；
- workspace ledger中的`Published`枚举保留为格式兼容值，但不得在即将删除的control目录中写入并依赖它；
  本地可见的发布事实由外部journal的`CurrentVisible`与CURRENT共同裁决。

根Manifest安装使用候选目录内唯一受控的`GENERATION.json.next`：先create-new、写入规范SOURCE字节、
sync文件，再no-replace安装为`GENERATION.json`并sync候选根。Verifying阶段只允许缺失、受限长度的next，
或逐字节等于SOURCE的final三种状态，不允许next与final并存；Ready阶段必须只有规范final。重启遇到完整next
可继续安装，遇到未完成next只能在完整namespace证明后删除、同步目录并重建。这样create/write/sync退出边界
不需要覆盖或信任半文件。

ledger不持久化OS文件身份或attempt证书，避免把机器相关元数据变成跨架构格式。语义receipt digest进入
publication journal；重启后即使journal记录旧receipt，也必须重新执行语义验证并与当前候选绑定。

## 6. Workspace外publication journal

### 6.1 布局和身份

在删除`repair-control/`前创建同一`staging/`下的journal：

```text
staging/
  repair-<execution>/                 # 候选generation
  repair-publish-<execution>/
    PUBLISH.bin                       # 固定长度bootstrap与尾部BLAKE3
    SLOT-0.json
    SLOT-1.json                       # 双槽相邻sequence
```

初始化仍经`repair-publish-init-<uuid>`逐文件sync、目录sync、no-replace rename及`staging/` sync。bootstrap
绑定root/store格式、basis/source/logical/execution/coverage、目标generation名称、Manifest精确字节、资源
上限和journal版本。slot绑定sequence、阶段、语义receipt digest和自身digest；相同execution的重试必须逐字段
相同，名称碰撞不能覆盖。

### 6.2 Journal阶段

```text
Prepared        journal已耐久，workspace仍含control
Sealed          GENERATION.json与Ready ledger耐久
ControlRemoved  repair-control已删除且workspace根已sync
GenerationMoved 候选已no-replace移入generations并同步
CurrentVisible  CURRENT已替换并同步root
```

每一步先完成被描述的文件系统事实，再发布下一journal slot。journal发布错误后当前store和workspace同时
fence，必须重开裁决。slot序号、阶段及文件系统事实不一致时失败关闭，不通过“选择看起来更靠后”修复。

### 6.3 故障注入边界与恢复合同

最终发布使用独立的`RepairPublicationFaultPoint`、controller和显式传递的operation-local hooks，不复用
普通generation发布或workspace构建controller，也不把测试控制器保存到持久格式或进程全局状态。默认构建
中的hooks为空操作；只有测试或显式`fault-injection`功能暴露controller入口。

初始化journal逐一覆盖：临时目录创建，bootstrap create/write/sync，首slot create/write/sync，临时目录
sync，no-replace rename及`staging/` sync。后续每个slot推进逐一覆盖：旧目标slot删除、删除后的目录sync，
候选slot create/write/sync及journal目录sync。最终文件系统事实逐一覆盖：control删除、候选根sync、
generation rename、`generations/` sync、同名幂等分支的候选删除与`staging/` sync，以及CURRENT发布调用前后。
CURRENT.next自身六个耐久边界继续复用已独立认证的共通CURRENT协议，不复制第二套实现。

同一point可按命中序号精确选择某一次slot推进，使Prepared到CurrentVisible的四次推进都可单独验证。Error与
panic在同进程测试；`exit(86)`必须由独立测试进程执行，父进程随后只通过真实store reopen、journal事实
裁决和公开恢复API收敛。故障发生在首个不可逆事实后，原store必须保持fence；测试不得在同一handle上继续
调用来掩盖不确定结果。每个case最终只能得到完整旧CURRENT或完整新CURRENT，且重新执行恢复后必须幂等。

## 7. 发布协议与崩溃恢复

1. 再次确认CURRENT仍为basis，或者已经精确等于source；其他CURRENT变化为冲突；
2. 从完整attempt覆盖证书进入Verifying，执行receiver和强制语义验证；
3. 把`SOURCE.json`的规范字节经create-new `GENERATION.json.next`写入并sync，no-replace安装根
   `GENERATION.json`后sync候选根；
4. 发布Ready ledger，初始化并同步journal，再发布Sealed；
5. 重新核对namespace与文件身份摘要后删除`repair-control/`，sync候选根，发布ControlRemoved；
6. no-replace rename候选到`generations/<generation-name>`并sync `generations/`，发布GenerationMoved；
7. 从最终namespace重新验证Manifest、精确namespace和文件身份，不重复payload内容Hash；
8. 复用CURRENT.next create/write/sync、replace和root sync fence，发布CurrentVisible；
9. 返回绑定source、旧/新CURRENT、semantic receipt和journal sequence的发布receipt；ADR-0265在此后先发布
   固定最新audit并读回，再以私有rename和有界成员删除退休终态journal，不能在audit耐久前直接删除。

恢复必须先完整枚举root、staging、generations和journal，再进行任何删除。每个journal阶段只接受以下事实：

- Prepared/Sealed：候选仍在staging；final通常不存在，但同名no-replace碰撞允许目标同时存在，前提是目标
  Manifest及精确namespace都严格绑定source，恢复时仍须重新完整验证目标内容和语义；
- ControlRemoved：候选无control但有规范Manifest；同名碰撞时允许上述受限final并存；
- GenerationMoved：staging候选不存在，final存在且CURRENT仍为basis或已为source；
- CurrentVisible：final存在且CURRENT精确为source。

no-replace返回目标已存在时，只接受目标Manifest逐字段等于source且完整namespace/内容/语义验证成功；否则
为不可恢复冲突。CURRENT不确定错误沿用store publication fence。journal缺失而出现无control repair目录、
journal指向两个候选、source final存在但父链不符或旧/新CURRENT之外的第三状态都失败关闭并保留证据。

## 8. 资源计划v6

v5在v4基础上增加语义验证准入；v6进一步把publication journal从模糊余量改成以下显式合同：

- 覆盖证书和文件身份摘要的常量resident字节；
- semantic verifier声明的resident、逻辑读、backend读、metadata和deadline上限；
- Manifest根副本、journal bootstrap、双槽、CURRENT.next及最坏目录allocation；
- seal/恢复时namespace与身份扫描的设备metadata上限；
- rename后Manifest/namespace/身份复核，不再计入第二次payload full proof；
- journal Error/panic/exit恢复需要的控制读写上界。

verifier预算由实现profile在admission前给出，执行receipt必须不超过计划。未知profile、零预算、算术溢出或
任一上限少1都在workspace I/O前失败。v6不改变SIMD、Direct I/O、`io_uring`和压缩默认策略，仍需独立物理
HDD与双原生A/B证据。

execution plan v6直接携带规范profile并绑定其摘要；固定768-byte workspace bootstrap v3携带完整profile，
使resume在解析可变JSON前即可恢复相同预算。semantic resident峰值参与父内存reservation，backend读取与
metadata上限进入设备计划，elapsed上限不得超过全程deadline。publication容量现在逐项计入Manifest、
CURRENT.next、640-byte bootstrap、两个最大control slot和journal目录的allocation取整；设备计划分别计入
bootstrap、五次slot发布、CURRENT写入及四个最坏恢复读取pass，不再使用固定allocation-unit余量冒充上界。
ADR-0265将后继计划升级为v7并补入audit旧值/读回、独立写入及回收metadata；本节保留v6历史合同。

## 9. 验证门禁

1. coverage纯状态机：Flat/Merkle三动作、重开重建、文件身份变化、ledger不确定和固定摘要；
2. semantic端口：缺失、错误identity/digest、超预算、候选写入、panic、deadline及真实Engine适配；
3. ledger四阶段successor：逐字段篡改、sequence少1/跳跃和跨架构wire；
4. journal每个create/write/sync/rename/delete边界的Error、panic和独立进程exit；
5. 发布E2E：旧CURRENT或完整新CURRENT二选一、同目标幂等、名称冲突、旧代lease与在线reader切换；
6. 重复Hash计数：同一无故障尝试每个最终文件只出现一次内容proof，rename后只读Manifest/metadata；
7. `/dev-data`持久卷功能与故障测试，独占物理HDD 1/4/16 MiB leaf至少30对；
8. 原生x86-64/ARM64分别生产、恢复、发布并交换Manifest/ledger/journal/receipt规范字节。

## 10. 当前实现边界

第一实现切片已增加独立`repair_coverage.rs`和`repair_semantic.rs`。每个文件在内容proof与ledger checkpoint
成功后把payload/sidecar的规范路径、Manifest ordinal和OS文件身份加入常量空间滚动证书；resume在重新读取
全部已完成prefix时重建证书。完整证书必须逐字段等于source文件/range/member总数和ledger coverage，seal前
可以只重新枚举身份；同长度inode替换或mtime/ctime可见写入会被拒绝。证书不落盘，重启后不会相信历史
健康。文件系统同一时间量子内保留全部可观察元数据的原地写不属于该O(1) guard的保证，见ADR-0497。

语义端口现有版本化profile、五类非零上限、object-safe verifier、强绑定execution/source/receiver/database
format/authority和实际I/O的receipt，以及profile/receipt跨架构固定摘要。workspace只有在完整coverage和当前
文件身份同时成立时才能把ledger从`BuildingFiles`推进`VerifyingGeneration`；语义调用前后各复核一次身份，
profile在调用边界漂移、receipt篡改或任一上限超额都失败关闭。资源v6把完整profile绑定到execution摘要及
bootstrap，并在workspace创建前准入resident/backend读/metadata/elapsed上限。

内容proof与coverage间的descriptor闭环也已实现：Flat readback保留实际打开文件的冻结身份；Merkle full
proof同时保留payload及已完整认证sidecar的冻结身份。ledger checkpoint后coverage只接受这些proof产生的
身份，并再次核对规范路径仍指向同一设备/inode/mtime/ctime/长度；proof与记录之间的同长度替换会失败，
随后语义验证前后的身份复核继续检测记录后的变化。

发布准备现已位于独立`repair_publication.rs`：完整namespace身份摘要包围语义调用并拒绝验证器写入；
Manifest next/final状态严格校验，五个create/write/sync/install/directory-sync Error及panic边界都能重开恢复；
Ready successor、Ready重开语义重验和同一attempt receipt复用均已覆盖。workspace外journal现以独立
`repair_publish_journal.rs`实现640-byte固定bootstrap、Manifest长度与摘要绑定、跨架构golden、严格五阶段
双槽successor、相邻sequence恢复选择，以及临时目录逐文件sync后no-replace安装。prepare在Ready ledger耐久
后幂等推进journal到Sealed；普通store重开只保留完整验证的durable journal，并只清理受控的初始化残留。
重开仍重新运行语义验证，不要求带实际耗时的最新receipt与历史receipt逐字节相同。

本地最终发布现已实现：control删除并同步、候选no-replace移动、`generations/`同步、共通CURRENT切换、
双槽journal依次推进到`CurrentVisible`，随后返回绑定旧/新generation和语义receipt的发布收据。正常尝试
沿用覆盖证书，不在rename后再次读取payload；同名目标碰撞和重启恢复共享私有单次内容证明内核：先冻结
Manifest/精确namespace/OS文件身份，再执行一次Flat强摘要或Merkle full scrub，语义调用后只重读Manifest和
身份。当前尝试的身份摘要绝不跨进程复用；重启后必须重新全读一次。碰撞目标与候选短暂并存时，启动先
要求两边Manifest和namespace都绑定同一source，恢复时再对目标执行完整内容和语义验证；冲突、同长度
损坏、跨两个journal阶段跳跃及第三CURRENT状态均失败关闭。

发布路径现有独立`RepairPublicationFaultPoint`，在测试/显式故障功能外不携带controller。journal临时目录
create/write/sync/rename、每次双槽推进、control删除、generation移动、碰撞候选清理和CURRENT前后原29个
故障case已由ADR-0265扩展为包含audit/回收边界的41个case，均已分别通过Error、panic和独立进程`exit(86)`后的真实store重开与幂等恢复；共通CURRENT.next
的内部边界沿用已认证的普通发布协议。相关测试位于独立`repair_publication_tests.rs`，源码文件仍低于
3,000行。此证据是`/dev-data`持久虚拟盘的功能/故障证明，不能冒充物理HDD性能或原生ARM64认证。

ADR-0260已接入真实Engine语义适配并通过完整Flat repair发布E2E；ADR-0261进一步以真实socket
组合远端Manifest/extent、语义收据和最终发布；ADR-0262又交付有界远端Merkle规划，ADR-0263交付
可恢复的一次调用库/CLI编排，ADR-0264交付真实HTTP稀疏range发布及36个独立进程退出恢复case。
仍开放：全链路资源与repair候选系统调用零写、物理HDD leaf大小与加速策略A/B、
双原生x86-64/ARM64生产/恢复/字节互换、在线reader和旧代lease端到端
认证。因此`ReadyToPublish`和`Sealed`均不是可见或生产就绪信号；仅`CurrentVisible`配合CURRENT可作为
本地发布完成事实。

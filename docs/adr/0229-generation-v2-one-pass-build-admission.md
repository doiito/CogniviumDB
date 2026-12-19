# ADR-0229：Generation V2 单次扫描构建与发布准入

- 状态：Store边界已实现；Engine接入、物理HDD与双原生认证开放
- 日期：2026-09-17
- 关联：ADR-0047、0072、0124、0175、0227、0228、0230

## 1. 问题

ADR-0228已经让generation store能够严格验证V2 sidecar，但生产安装仍先由调用方计算完整文件BLAKE3，再由未来构树器重新读取同一payload。这会在HDD上形成可避免的第二次全文件扫描，也无法证明sidecar来自受治理构建路径。

本决策冻结生产builder、资源准入和staging capability。目标是：每个源文件只在一种完整性模式下顺序读取一次；Flat文件得到完整BLAKE3，Merkle文件在同一次读取中得到叶、root和完整BLAKE3；任何资源或持久化失败都不能产生可发布的Manifest。

首次构建、最终完整发布证明及显式`FullPayloadProof`仍各自具有独立信任边界。本设计消除同一构建阶段的重复预Hash，不用缓存root替代最终介质健康证明。

## 2. 模块和公共合同

```text
generation_integrity.rs
  GenerationBuildFile
  GenerationIntegrityPolicy
  GenerationIntegrityRuntime
  GenerationIntegrityBuildReceipt
  checked选择与总量plan

generation_store/integrity_build.rs
  文件身份冻结
  容量准入
  Flat/Merkle单次扫描
  sidecar create-new/sync/readback
  私有失败清理

generation_store/integrity.rs
  namespace、Tree proof、范围与Full payload proof

engine/replication/install/verify.rs
  从数据库物理backup plan生成未读取payload的GenerationBuildFile
```

任何逻辑不得回填到`engine.rs`。新增测试使用独立模块；所有源文件继续受3,000行硬门禁。

## 3. 冻结输入

`GenerationBuildFile`只包含：

- 规范相对路径；
- 冻结payload长度；
- 物理provider已有时携带可选expected完整BLAKE3；
- 文件角色由规范路径推导，不接受调用方布尔捷径。

输入必须严格排序且无重复、祖先冲突或Manifest保留路径。`RECEIVER.json`强制Flat；只有`database/`真实成员可被策略选为Merkle。调用方不能传入root、叶数量、sidecar路径或声称已经构树。

数据库物理plan中的expected digest必须匹配builder产生的完整BLAKE3；不存在expected digest时，builder结果成为唯一文件摘要。不能为获得expected digest先执行一次额外扫描。

## 4. 显式策略

策略是不可变、可规范摘要的值，包含：

- `mode`：`FlatV2`或`MerkleV1`；
- 算法`AlgorithmKey`及规范配置；
- `minimum_payload_bytes`；
- `leaf_bytes`；
- 单文件与generation总sidecar硬上限。

选择仅依赖规范路径、冻结长度和策略；同一输入在x86-64和ARM64必须得到相同模式。达到Merkle阈值的文件若算法、内存、容量或I/O失败，整个构建失败，禁止单文件静默降级Flat。

默认production writer继续产生V1。V2只能由显式配置进入认证路径；物理HDD和双原生门禁完成前，不把任一leaf候选设为默认。

## 5. Checked计划与容量

builder在创建`integrity/`或读取payload前对全部输入完成计划：

1. 验证输入与策略；
2. 用注入算法注册表生成每个Merkle文件的`TreeBuildPlan`；
3. 求sidecar文件数、逻辑字节、最大单文件resident和Manifest最坏增长；
4. 查询目标文件系统allocation unit；
5. 计算并取得贯穿构建至发布的设备容量permit。

容量下界按每个对象分别取整：

```text
sum(round_up(sidecar_bytes_i, allocation_unit))
+ integrity_directory_allocation
+ round_up(maximum_manifest_growth, allocation_unit)
+ external_layer_workspace_peak
```

external builder已按每层scratch文件分别向allocation unit取整，并将串行构建中的最大单文件scratch峰值加入同一公式；resident兼容路径不使用workspace。所有加法、乘法、取整、文件数和`usize`转换均checked。少1字节在目录创建与payload I/O前返回可重试容量错误。

`GenerationStaging`持有capacity permit直到成功发布或被丢弃，防止计划通过后被并发任务消费同一空间。publish自身的Manifest/CURRENT原子替换permit继续与其共存，不能用已占用的sidecar物理字节冒充尚未持有的并发准入。

## 6. 父内存和算法运行时

生产入口必须由数据库`ResourceGovernor`创建专用child `SharedMemoryBudget`并构造`GenerationIntegrityRuntime`。运行时绑定：

- 已共享、不可替换的算法注册表；
- `TreeLimits`；
- 父级内存账户。

文件严格串行构建，峰值是最大单文件plan而不是总和。每个文件在打开payload前取得`resident_bytes`不可复制reservation，sidecar、节点、leaf buffer、算法session和结构余量释放后才释放。空注册表、零父预算、未知算法或少1字节均在payload I/O前失败。

扩展算法使用持久`algorithm_id + version + canonical_config`分派；Manifest只用算法无关`TreeShapePlan`验证持久形状，执行必须由运行时注册表精确解析，禁止回退内置算法。

## 7. 单文件状态机

对每个按路径排序的文件：

1. `lstat`要求真实常规文件并记录长度与平台文件身份；
2. `NOFOLLOW`打开只读句柄，复核打开后身份与长度；
3. Flat：同一句柄顺序BLAKE3一次；
4. Merkle：create-new规范sidecar，由受治理reader/writer执行`build_tree`，同一次payload读取产生叶、root和完整BLAKE3；
5. 要求payload精确EOF，并复核打开句柄身份与长度没有变化；
6. 对比可选expected digest；
7. flush、sync并关闭sidecar writer；
8. 重新NOFOLLOW打开sidecar，验证长度、强摘要、header、全部节点和root；
9. 生成`GenerationFile`，不提前写Manifest。

不能仅凭inode、mtime、ctime或路径复用内容证明。identity只负责检测换文件和构建期间变化，密码学内容仍由本次读取证明。

## 8. staging capability与发布绑定

成功构建后才创建V2 Manifest，并在`GenerationStaging`内部保存不可由外部构造或Clone的build capability；另向调用方返回字段只读且不可Clone的观测receipt。内部capability绑定：

- staging owner和私有路径身份；
- 策略摘要；
- generation digest；
- payload/sidecar文件数与字节总量；
- generation digest间接且完整地绑定每个Merkle文件ordinal、payload摘要、root与sidecar摘要；
- capacity permit的生命周期。

`publish`遇到含Merkle的Manifest时必须取得同一staging中的匹配receipt；手工放置sidecar、跨staging复用receipt、Manifest字段修改或第二次构建均失败。V1和V2全Flat保持既有发布兼容；只有Merkle V2需要该能力证明。

发布仍执行成员sync、sidecar重开与Tree proof、Merkle `FullPayloadProof`/Flat完整BLAKE3、Manifest sync、精确namespace与目录sync、no-replace rename、最终namespace完整重开、CURRENT替换。build receipt不能跳过最终证明。

## 9. 失败、重试和恢复

`integrity/`只在容量与内存计划通过后创建。builder使用私有guard；任何Error、unwind或进程exit都不能设置build receipt：

- 同进程Error/unwind先证明目录仍属于本staging，再删除完整私有`integrity/`并释放容量；
- 进程exit留下的整个`install-*`由现有启动reconcile在证明所有私有名称后删除；
- cleanup失败时staging不可再次用于构建或发布，只能丢弃并由重开协调；
- retry使用新的`integrity/`和create-new文件，不覆盖未知内容。

新增故障点覆盖目录create、sidecar create/write/flush/sync/reopen、Tree proof、payload EOF/identity复核、receipt冻结。每个持久边界执行Error、unwind和独立exit；恢复后只能看到旧CURRENT、完整新CURRENT或初始场景中的无CURRENT。

## 10. Engine接入顺序

1. 先实现provider-neutral输入/策略/计划和容量少1测试；
2. 实现store单次扫描builder、receipt和故障矩阵；
3. 将`freeze_generation_files`改为只冻结物理身份、长度和已有provider digest，不读取payload；
4. seed、advance、online refresh使用同一个显式V2构建入口和父资源池；
5. clone仍只复制`database/`，目标依据最终文件重新构树，不复制旧sidecar；
6. backup/restore、promotion、reclamation和管理verify识别V2；
7. 默认切换只在双原生与物理HDD门禁完成后评审。

V1读写在整个迁移期间保持可用。V2到V1仍禁止隐式降级。

## 11. 验收与性能门禁

正确性至少覆盖：Flat/Merkle阈值两侧、空文件、mixed generation、expected digest缺失/匹配/错误、文件换位/增长/截断、sidecar每个持久边界、容量和内存精确少1、扩展算法、receipt伪造/错staging、v1/v2链及全部集成流程。

性能在`${PERSISTENT_DIR}`先做持久虚拟盘工具验证，不声称物理HDD。最终在独占物理HDD对Flat与1/4/16 MiB叶执行至少30对交替cold/warm样本，报告：

- builder payload/backend/leaf-device读写与seek；
- 文件扫描次数和总扫描字节；
- wall、线程CPU、P50/P95/P99；
- sidecar/Manifest空间与allocation-unit放大；
- 父内存和scratch峰值；
- 前台查询与checkpoint干扰。

准入条件包括：Merkle构建阶段每个选中文件只有一次payload顺序读取；相对“先完整Hash再构树”显著减少真实设备读取；同时CPU、构建写放大、容量及前台尾延迟不越过预声明阈值。SIMD、Direct I/O、`io_uring`和sidecar压缩仍分别需要独立A/B。

## 12. 不采用

- 继续让Engine先调用`file_integrity`再让store构树；
- 允许调用方手工写sidecar后直接发布；
- capacity或内存不足时静默转Flat；
- 把所有文件计划resident相加后常驻，或并行构建却只取得单文件预算；
- 使用mtime/inode缓存跳过内容读取；
- 构建成功receipt替代最终namespace完整证明；
- 依据`/tmp`、page cache或单次虚拟盘结果切换默认格式。

## 13. 当前实现证据

`generation_store/integrity_build.rs`已经实现本ADR的store边界：输入和策略在I/O前完成规范校验、external build plan及paged readback plan；构建期取得两者最大父内存额度，以及按文件allocation unit取整的sidecar、最大逐层scratch、目录和Manifest容量permit。Flat成员只顺序计算一次完整BLAKE3；Merkle成员通过无seek的通用workspace在同一次payload读取中顺序生成叶，各父层顺序归约，最后流式产生root、完整文件BLAKE3及规范sidecar。源文件使用`NOFOLLOW`打开，前后复核设备、inode、长度及高精度修改/变更时间；这些身份字段只检测并发换位或写入，不替代摘要。

sidecar使用create-new、受治理writer、文件sync和完整Tree readback。成功后staging保存外部不可构造的capability并持续持有容量permit；publish要求generation digest与payload/sidecar精确总量全部匹配，手工sidecar或跨staging复用被拒绝。最终发布仍执行独立`FullPayloadProof`，没有用构建root降低信任边界。

自动测试覆盖Flat/Merkle阈值两侧、扩展算法、expected digest错误后清理并重试、非规范输入零I/O拒绝、父内存精确少1字节零文件系统I/O拒绝、容量拒绝先于目录和payload I/O、跨staging capability拒绝，以及包含scratch已落盘状态的8个构建边界Error、unwind和真实子进程Exit矩阵。进程退出后重开只得到无CURRENT，并在证明私有名称后清空staging。

Engine物理backup plan、seed/advance/online refresh统一入口、clone/backup/restore/promotion全流程、持久scrub cursor及resident上限以上的外排构建均已完成。物理HDD和原生ARM64门禁仍未完成；因此production writer默认保持V1，本状态不授权默认Merkle、SIMD、Direct I/O、`io_uring`或sidecar压缩。

Engine生产writer的统一配置、算法注册表、输入冻结与各入口接线由[ADR-0230](0230-engine-generation-v2-writer-integration.md)冻结。

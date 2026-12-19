# ADR-0228：副本 Generation V2 分块完整性集成

- 状态：Partial implementation；Manifest、精确namespace、完整证明及store单次扫描builder已实现，Engine生产writer与认证门禁仍开放
- 日期：2026-09-17
- 关联：ADR-0175、0207、0223、0224、0225、0227、0229

## 1. 决策范围

ADR-0227定义通用分块完整性树。本决策冻结它进入托管副本generation的边界，目标是：

- 保持既有generation v1逐字节可读，不回写、不伪造Merkle能力；
- generation v2把每个payload文件的完整BLAKE3和可选tree descriptor共同绑定进规范摘要；
- 构树复用冻结文件时本来就需要的顺序扫描，不额外增加一次源payload遍历；
- 范围认证、差异定位和渐进scrub可以读取必要块，不再被迫每次重算整文件摘要；
- 首次发布读回和显式`FullPayloadProof`仍读取全部payload，不把已保存root解释为当前介质健康。

本决策不授权自动切换默认格式。显式策略可生成v2用于正确性和性能认证；默认写入策略只有在物理HDD与双原生硬门禁通过后才能改变。

## 2. 模块边界

复制模块继续保持编排与算法解耦：

```text
cognivium-integrity-tree
  算法SPI、checked plan、sidecar codec、builder、reader、typed proof

cognivium-replication-local
  generation v1/v2 manifest、sidecar命名、namespace、容量、受治理I/O、发布与重开

engine/replication/install
  从数据库权威物理计划冻结文件、选择策略、取得父内存、构建v2、执行业务语义verify
```

新增逻辑不得回填到`engine.rs`。Manifest版本逻辑放入`generation_manifest.rs`及独立的`generation_integrity.rs`；文件系统sidecar构建/验证放入`generation_store/integrity.rs`。每个文件仍以3,000行为硬上限。

## 3. 兼容的Manifest线格式

### 3.1 版本

- v1：保持现有JSON字段、规范摘要域和验证规则完全不变；
- v2：使用独立摘要域`cognivium-replica-generation-v2\0`，禁止用v1摘要函数处理；
- 读取器只接受精确版本1或2，未知版本失败关闭；
- store根格式不因Manifest增加一个可读版本而升级，CURRENT和目录命名保持兼容。

### 3.2 文件记录

为保持v1真实wire兼容，文件记录继续固定包含`relative_path`、`bytes`和`digest`，其中`digest`始终是完整payload文件BLAKE3。v2增加可选且严格的`merkle`对象，包含通用`TreeEnvelope`的descriptor、sidecar长度和sidecar摘要。

`merkle`缺失是`FlatV1`，存在是`MerkleV1`。这两个状态在Rust公共API中暴露为显式枚举视图，不使用调用方可误解的布尔值。v1记录必须缺失`merkle`；v2允许Flat和Merkle混合，以避免小文件元数据放大。

Merkle descriptor的`file_digest`必须等于文件记录`digest`，payload/leaf/node/level数量必须与通用checked plan完全一致。所有摘要算法和值均执行严格小写BLAKE3格式验证。

### 3.3 sidecar身份和总量

sidecar路径只由严格排序后的payload文件ordinal派生，例如`integrity/f-0000000000000042.mtree`；业务路径不进入sidecar文件名。Manifest v2增加`integrity_file_count`和`integrity_total_bytes`。

两者都进入generation canonical digest，并必须等于Merkle记录推导出的精确总量。`file_count`和`total_bytes`继续只统计payload成员，避免改变既有容量和业务文件语义。

## 4. Namespace与证明层级

v1根目录只允许`GENERATION.json`、`RECEIVER.json`和`database/`。v2在确有Merkle文件时额外且仅允许`integrity/`。

`integrity/`必须是真实非符号链接目录，仅含由Manifest推导出的连续规范文件名；每项必须是长度精确的真实常规文件，不允许遗漏、重复、尾随、未知文件、子目录或特殊文件。

API保持不同证明类型：

1. Manifest proof：解析、规范摘要、parent chain和tree descriptor shape；不读payload或sidecar。
2. Namespace proof：枚举真实路径、类型和长度；不声明内容健康。
3. Tree proof：读取完整sidecar，验证强摘要、header、节点和root；不声明payload健康。
4. Authenticated range proof：读取覆盖叶并与已验证树归约关系比对；只证明该范围。
5. Full payload proof：顺序读取全部payload，验证每叶和完整文件BLAKE3；才可声明本次完整遍历健康。
6. Semantic proof：数据库自身verify；不能由Merkle替代。

现有`current()`的完整证明语义不得静默降级。需要避免重复payload扫描的调用方必须改用命名明确的低层proof，并证明其后续操作只依赖对应层级。

## 5. 构建与发布状态机

策略包含enabled、minimum payload bytes、leaf bytes、单文件/总sidecar上限和总resident上限。选择只依赖冻结的规范路径、长度和显式策略；同一输入跨架构必须选择相同模式。

Receiver控制文件保持Flat。数据库文件小于阈值保持Flat；达到阈值时必须成功构建Merkle，任何资源、I/O或算法错误都使整个v2 generation失败，禁止单文件静默回退Flat。

对Merkle文件，冻结阶段通过受治理reader调用通用builder：同一次顺序读取同时计算叶、root和完整文件BLAKE3。禁止先执行`file_integrity`再重新打开构树。Flat文件沿用完整BLAKE3扫描。

源文件在扫描前后复核打开句柄identity和长度；数据库物理计划中的expected digest存在时必须匹配builder产生的完整文件BLAKE3。sidecar写入同一generation私有staging，使用create-new和受治理writer。

发布顺序固定为：

1. payload位于私有staging且数据库语义verify通过；
2. 构建sidecar并关闭writer；
3. sync每个sidecar；
4. 重新打开sidecar并完成Tree proof；
5. Merkle payload执行Full payload proof，Flat文件执行完整BLAKE3；
6. 写入并sync Manifest；
7. 枚举精确namespace并sync文件与最深优先目录；
8. no-replace rename到`generations/`并sync父目录；
9. 从最终namespace重开并重复完整发布证明；
10. 最后原子替换CURRENT并sync根目录。

已构建root不能省略第5或第9步，因为它们分别证明staging内容和最终发布内容。性能收益来自后续范围、差异和渐进操作，而不是削弱发布正确性。

## 6. 资源治理

生产入口必须从数据库`ResourceGovernor`创建专用child memory pool，并显式传入generation store/reader；禁止在生产路径临时创建不受父进程约束的独立预算。

每次build/open在任何payload或sidecar I/O前生成`TreeBuildPlan`，以`resident_bytes`取得不可复制reservation。reservation覆盖sidecar/node/header/leaf buffer/算法session和结构余量，proof或builder及其拥有的内存释放后才释放。多个文件串行处理，峰值取最大单文件计划；未来并行化必须先取得所有并发峰值。

clone/admission计划在创建staging前计入每个sidecar的checked长度、每文件allocation-unit向上取整、`integrity/`目录项、Manifest增长、临时空间及database/WAL增长上限。容量permit贯穿sidecar构建、读回、rename和CURRENT发布，不能把sidecar偷算进未按文件数取整的通用growth余量。

payload和sidecar全部使用同一设备域的`GovernedReader`/`GovernedWriter`，seek计metadata，sync也进入设备账本。构建、full scrub和大量差异读取使用maintenance workload；在线范围认证使用请求自身上下文。

## 7. v1/v2链、clone、备份与回收

- parent chain允许v1→v2和v2→v2；generation摘要绑定父摘要，不能跨版本替换祖先；
- v2→v1默认禁止，只有显式离线迁移工具和完整重播种才可降级；
- clone复制`database/`，不复制旧sidecar；新generation依据最终payload重新选择和构树；
- backup/restore保存sidecar和Manifest原字节，恢复验证必须识别v1/v2；
- namespace-only回收不读payload或sidecar内容，但必须把精确sidecar列入删除证明；
- promotion seed验证完整旧generation后，从新lineage重新生成v2，不复用旧generation摘要。

## 8. 故障与安全

新增故障点至少覆盖sidecar create/write/sync/reopen、tree readback、payload full proof和integrity目录sync。每个点执行Error、unwind和独立进程exit矩阵，恢复后只能看到完整旧CURRENT或完整新CURRENT。

sidecar损坏、缺失、交换、截断、尾随、未知算法、配置摘要差异、root差异、payload叶差异和完整文件摘要差异均失败关闭。任何失败不返回部分认证payload，不删除仍可用旧generation，也不把Merkle文件降级为Flat。

路径继续使用NOFOLLOW和打开后identity复核。Merkle root不是签名，跨主机来源真实性仍由复制身份、TLS和外部制品签名负责。

## 9. 验证顺序和硬门禁

实现必须按以下顺序推进：

1. Manifest v1真实fixture逐字节兼容、v2 canonical golden和所有字段mutation；
2. namespace与sidecar命名/计数/容量/父内存少1字节测试；
3. 受治理的一次扫描builder、发布读回和v1/v2混合链；
4. backup/restore、clone、online switch、reclamation和promotion集成测试；
5. 每个新增持久边界的Error/unwind/独立exit矩阵；
6. 原生x86-64与ARM64各自产生v2 fixture，逐字节相等并双向消费；
7. `${PERSISTENT_DIR}`持久盘做工具smoke，但不认证物理HDD；
8. 独占物理HDD对Flat与1/4/16 MiB叶执行至少30对交替cold/warm样本，报告payload/backend/leaf-device I/O、CPU、空间、P50/P95/P99和前台查询/checkpoint干扰。

默认开启必须同时满足全部正确性与故障门禁、双原生，并在真实HDD目标工作负载上证明范围/差异/渐进scrub收益超过构建写放大、容量和CPU成本。SIMD、Direct I/O、`io_uring`或sidecar压缩各自需要独立A/B证据。

## 10. 明确不采用

- 把v1 Manifest反序列化后重写成v2；
- 仅验证sidecar root就声称payload完整；
- 为构树先做一次整文件Hash再第二次读payload；
- 隐式扫描目录发现sidecar或以业务路径直接命名sidecar；
- 资源不足时静默回退Flat或提高硬上限；
- 在`/tmp`、tmpfs、page cache命中或虚拟盘数据上开启默认策略；
- 未有双原生与物理HDD证据时默认启用额外SIMD、Direct I/O、`io_uring`或压缩。

## 11. 当前实现证据

首个实现切片已增加严格的Manifest版本分派：v1继续使用原字段顺序和原canonical域，v2使用独立canonical域并强制携带`integrity_file_count`与`integrity_total_bytes`，即使两者为0也不能省略。v2文件记录可携带通用`TreeEnvelope`；构造和读取验证完整文件BLAKE3、payload长度、算法配置、leaf/node/level及sidecar长度与checked plan完全一致。Receiver控制文件禁止使用Merkle。

公共API提供Flat/Merkle typed视图、规范ordinal sidecar路径以及显式`new_v2`构造；既有`new`在默认门禁改变前继续产生v1。parent验证允许v1升级v2并拒绝v2静默降级v1。固定golden绑定v1 JSON wire摘要、v2 generation摘要和v2 JSON wire摘要，另有缺失v2必需字段、v1携带Merkle、Receiver携带Merkle及全部新增总量/核心descriptor篡改测试。

第二个实现切片增加算法无关的`TreeShapePlan`，Manifest不再硬编码内置算法注册表；执行时由`GenerationIntegrityRuntime`注入冻结注册表、格式上限和必须来自父资源治理器的共享内存预算。没有运行时的旧入口只可处理Flat generation，遇到Merkle明确返回`REPLICA_INTEGRITY_RUNTIME_REQUIRED`，不创建隐藏的独立预算。

generation store现在按Manifest全局文件ordinal推导精确sidecar集合，仅在确有Merkle成员时允许真实`integrity/`目录，并拒绝缺失、未知、截断、符号链接和特殊成员。发布顺序为成员sync、受治理sidecar重开/强摘要/整树证明、payload `FullPayloadProof`、Manifest写入sync、目录sync、no-replace rename、最终namespace再次完整重开，`current()`原有完整证明语义没有降级。V1继续使用原路径；V2 sidecar sync新增独立Error/unwind故障点。

第三个实现切片完成store单次源扫描builder、构建前父内存/文件系统容量准入、只读构建receipt及staging内部capability。Flat与Merkle成员严格按策略选择，Merkle同一payload遍历同时产生完整BLAKE3和tree；sidecar完成create-new、sync、Tree readback后才冻结capability。资源少1、错误摘要、手工/跨staging sidecar以及7个边界的Error、unwind和独立进程Exit均失败关闭并释放资源或由重开协调。

Engine显式生产writer、父资源child、seed/advance/online/promotion与CLI进程链已按[ADR-0230](0230-engine-generation-v2-writer-integration.md)接入。持久scrub cursor、双原生与物理HDD门禁仍按第9节和[ADR-0231](0231-persistent-generation-progressive-scrub.md)推进；默认production writer保持V1。

生产builder、staging capability和容量生命周期由[ADR-0229](0229-generation-v2-one-pass-build-admission.md)进一步冻结。

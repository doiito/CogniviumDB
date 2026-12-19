# ADR-0227：版本化分块 Merkle 完整性森林

- 状态：Partial implementation；通用内核、generation V2、持久渐进scrub与有界外排builder已实现，生产认证证据仍开放
- 日期：2026-09-17
- 关联：ADR-0048、0066、0124、0175、0208、0225、0226、0228

## 1. 问题与目标

不可变副本generation目前使用“逐文件BLAKE3清单 + generation摘要链”。ADR-0225已经让中间祖先解析和旧代回收不再读取无关payload，但以下操作仍只有“整文件重算”或“完全不证明内容”两个粒度：

- 大文件范围读取后的密码学内容认证；
- 断点复制和两个不可变generation之间的差异定位；
- 后台渐进scrub与崩溃后从确定位置继续；
- 已认证块的复用、损坏块精确报告及后续定点修复。

本设计引入通用、版本化、可扩展的分块Merkle完整性森林。目标是增加`AuthenticatedRange`证明层级，而不是用一个已保存root冒充当前介质的完整健康证明。

## 2. 明确的证明语义

接口必须返回不同类型，禁止用布尔开关把低层证明当成高层证明：

1. `ManifestProof`：只证明规范Manifest、文件声明和root声明自洽；不读取payload。
2. `NamespaceProof`：证明真实目录、类型、路径和长度与Manifest一致；不读取payload。
3. `AuthenticatedRangeProof`：读取请求覆盖的全部payload chunk、对应叶和认证路径，并重算到Manifest绑定root；只证明该范围。
4. `FullPayloadProof`：读取文件全部payload，验证每个叶、root及完整文件BLAKE3；只有这一层能声明文件在本次遍历时完整。
5. `SemanticProof`：由数据库、索引或WAL格式自身执行页CRC、结构、可达性和领域不变量；Merkle证明不能替代它。

Merkle root只能认证被读取叶的路径。检测任意位置的静默损坏仍需要一次完整遍历，或由持久scrub游标最终覆盖全部叶。

## 3. 通用模块边界

新增独立workspace crate `cognivium-integrity-tree`，不得把格式、算法或证明逻辑塞入Engine或复制编排文件：

```text
crates/integrity-tree/
├── src/lib.rs          # 公共类型与错误合同
├── src/algorithm.rs    # 版本化算法SPI与冻结注册表
├── src/format.rs       # header/node规范codec
├── src/plan.rs         # checked大小、内存、I/O和容量计划
├── src/builder.rs      # 单次顺序payload读取与顺序sidecar写入
├── src/builder_external.rs # 固定内存、逐层顺序scratch构建
├── src/reader.rs       # bounded打开、范围proof和full scrub
├── src/proof.rs        # typed证明与frontier归约
└── tests/portable.rs   # 双原生golden与互换fixture
```

复制层只负责：选择哪些文件使用树、将tree descriptor绑定进generation Manifest、发布sidecar以及调用typed verifier。备份、索引制品和大对象以后可以复用同一crate，但必须由各自格式版本显式绑定，不能看到同路径sidecar就隐式信任。

所有文件继续遵守3,000行上限。

## 4. 可扩展算法架构

`IntegrityTreeAlgorithm`是object-safe SPI，算法身份由`algorithm_id + format_version + canonical_config`组成。注册表具备以下约束：

- 注册阶段拒绝重复ID、未知必需配置、零上限和非规范配置；
- 第一次共享后seal，运行中不得替换同ID实现；
- 打开持久文件时只按descriptor精确分派，不得静默回退另一算法；
- 算法必须报告最大digest、leaf、parent和session内存，计划在payload I/O前完成父预算准入；
- 跨架构golden失败的实现不能进入生产注册表。

首个内置算法为`blake3-binary-v1`，digest固定32字节。扩展算法不改变既有字节，也不能复用既有ID。SIMD只允许由同一算法内部选择经过逐字节oracle验证的后端；auto、portable和hardware必须输出完全相同的树，hardware不可用时显式hardware策略失败关闭。

## 5. 规范树定义

### 5.1 叶与父节点

文件按固定`leaf_bytes`分块。非末叶必须正好等于该大小，末叶保存实际长度；空文件具有一个长度为0的叶。

```text
leaf = BLAKE3(
  "cognivium-integrity-leaf-v1\0" ||
  algorithm_config_digest ||
  leaf_ordinal_be_u64 ||
  leaf_length_be_u32 ||
  payload
)

parent = BLAKE3(
  "cognivium-integrity-parent-v1\0" ||
  algorithm_config_digest ||
  parent_level_be_u32 ||
  parent_ordinal_be_u64 ||
  child_count_u8 ||
  left_digest || [right_digest]
)
```

奇数层最后一个节点使用`child_count=1`的一元父节点，禁止复制最后一个digest。ordinal和level参与摘要，防止重排、层混淆和不同奇数规则产生同root。文件路径不进入叶摘要，使相同内容chunk可用于差异比较；generation Manifest会把路径、文件长度、完整文件BLAKE3、tree descriptor和root绑定在一起。

### 5.2 sidecar格式

sidecar使用固定二进制格式，不使用JSON数值解析：

- 固定magic、major/minor、算法ID和规范配置摘要；
- payload长度、leaf大小、leaf/node/level数量；
- root digest、完整文件BLAKE3；
- 每层起始offset、节点数和固定digest宽度；
- header CRC32用于快速截断/随机损坏分类，header与全部节点另由Manifest中的sidecar BLAKE3认证；
- 叶层连续存放，其后按level从低到高连续存放父节点，root为最后一个节点；
- 所有整数固定大端，保留字节必须为0，文件无尾随字节。

sidecar文件名由Manifest中严格排序的文件ordinal派生，例如`integrity/f-0000000000000042.mtree`，不把业务路径直接编码成文件名。

### 5.3 generation v2绑定

generation格式升级为v2并保持v1只读兼容。每个文件记录新增显式模式：

- `FlatV1 { file_digest }`；
- `MerkleV1 { file_digest, leaf_bytes, leaf_count, node_count, root_digest, sidecar_bytes, sidecar_digest }`。

generation canonical digest绑定模式及全部字段。v2 namespace显式允许`integrity/`，但sidecar不作为数据库payload成员；未知目录、缺失/重复sidecar、ordinal不连续、符号链接和特殊文件均失败关闭。v1 reader维持现有语义，不伪造Merkle能力。

## 6. HDD访问与资源设计

### 6.1 顺序优先

- builder只顺序读取payload一次，同时更新完整文件BLAKE3与当前叶hasher；叶完成后立即顺序写sidecar叶区。
- 父层通过固定fan-in=2的逐层顺序归约产生。若叶digest不能驻留内存，使用同一私有workspace中的层文件顺序读写，不执行逐节点随机seek。
- full scrub顺序读取payload和叶区，边读边比较并归约root；不得为每叶读取一次父路径。
- range proof把连续payload chunk合并为一个或少数大extent，叶digest连续读取；每一父层至多读取一个合并frontier extent。顶部小层可进入有硬上限的共享只读cache。
- 任何“减少逻辑调用”都必须同时报告backend和leaf-device证据，不能把page cache命中计为HDD收益。

### 6.2 leaf策略

格式允许64 KiB到64 MiB的二次幂leaf。首轮候选为1、4、16 MiB；4 MiB仅是设计基线，不在物理HDD门禁通过前成为默认生产策略。小于阈值的文件继续使用`FlatV1`，避免sidecar和目录放大。

以4 MiB叶估算，二叉树全部节点约为每GiB payload 511个digest，即约16 KiB原始节点数据，未计固定header；完整树空间约为payload的0.0015%。实际容量计划必须按每文件allocation unit、header、层目录和临时归约文件取checked最坏值，不能用比例估计做准入。

### 6.3 内存、容量与I/O治理

计划在创建workspace或读取payload前冻结：payload bytes、leaf/node/level数量、sidecar bytes、scratch peak、resident top-level cache、builder/reader buffer、算法session memory、data/meta I/O上限及deadline。所有加乘、offset和向`usize`转换均checked。

builder峰值由两个payload buffer、sidecar buffer、算法session和每层一个digest frontier构成，不随文件大小线性增长。需要外排的层文件使用共通受治理workspace、owner marker、容量permit、文件/目录sync和先证后删reconcile。reader内存不足在payload I/O前返回可重试资源错误；损坏永不降级成Flat或未认证读取。

## 7. 发布、复制与scrub状态机

### 7.1 构建与发布

1. 冻结源文件identity、长度及资源计划；
2. 顺序读取源payload，同时计算完整BLAKE3与叶；
3. 顺序构建父层并写入私有sidecar；
4. 回读并验证sidecar header、强摘要、node计数和root；
5. 将descriptor写入私有generation Manifest；
6. generation完整内容proof通过后，沿用既有no-replace/rename/fsync协议发布。

任何失败都不得留下可见v2 generation。Manifest root与sidecar root不一致、完整BLAKE3不一致或源identity在读取期间改变均失败关闭。

### 7.2 范围读取和差异同步

调用方提交规范化半开字节范围。planner向外扩展到完整叶边界并返回“请求范围、实际读取范围、叶区间、frontier节点和最坏I/O”。reader只有在所有覆盖叶和路径归约到Manifest root后才返回数据owner；错误不得返回部分认证payload。

差异同步先比较文件root；root相同可证明声明内容相同，但不能证明任一介质当前无损。root不同再以有界批次比较同层节点，最终得到不同叶区间；复制端仍需读取、传输、写后回读并验证每个目标叶。不得仅凭相同root跳过首次加入副本所需的namespace和身份验证。

### 7.3 渐进scrub

scrub cursor持久绑定generation digest、文件ordinal、tree root、next leaf和已完成prefix accumulator。每批处理连续叶并在同一设备governor下限制bytes、wall time和前台干扰；只有覆盖全部叶后才发布独立的渐进覆盖完成记录，不能把跨批证明冒充一次调用中重算完整文件摘要的`FullPayloadProof`。generation改变、sidecar改变或cursor摘要损坏时从新活动代起点重做，不能跨root续用。

## 8. CRC、压缩与安全边界

- 页/块CRC继续负责快速局部损坏检测；Merkle负责跨范围认证，两者不互相替代。
- tree digest固定对解码后的文件字节计算，不受底层压缩、Direct I/O或`io_uring`实现选择影响。
- sidecar v1不压缩。节点数据熵高，压缩通常只增加CPU与故障面；任何压缩版本必须使用新format并通过真实HDD及双原生门禁。
- 路径打开使用`NOFOLLOW`、regular-file检查和打开后identity复核；发布使用create-new、私有workspace、no-replace、文件sync及父目录sync。
- root和proof不是签名。需要跨不可信主机传输时，仍由TLS、授权、复制source identity和外部制品签名提供来源真实性。

## 9. 验收与性能硬门禁

实现按以下顺序推进：

1. 通用算法/格式/plan单元测试：空文件、边界leaf、每个header/node bit损坏、奇数层、溢出、golden digest和随机oracle；
2. provider-neutral builder/reader：bounded memory、短读写、中断、deadline、容量、错误/unwind和独立进程exit矩阵；
3. generation v1/v2兼容、范围proof、完整proof、backup/restore、在线切换、回收零payload读取和差异同步E2E；
4. 原生x86-64与ARM64分别生成fixture，逐字节比较sidecar/Manifest并由对端执行范围与full scrub；
5. `${PERSISTENT_DIR}`持久虚拟盘完成工具与语义smoke，但不认证物理HDD；
6. 独占物理HDD对Flat与1/4/16 MiB候选执行至少30对交替cold/warm样本，覆盖大顺序文件、小文件、随机范围、渐进scrub、差异率0/1/10/100%、前台查询及checkpoint干扰；
7. 同时报告wall、线程CPU、logical/backend/leaf-device读写与seek、树空间、scratch peak、父内存peak、P50/P95/P99和置信区间。

默认启用条件不是“Merkle更先进”，而是：正确性与故障门禁全部通过，并且目标工作负载在真实介质上减少所需payload读取或恢复时间，且前台P95/P99、构建写放大、容量和CPU均不越过冻结阈值。若门禁失败，v1读取继续可用，新写默认保持Flat，报告保留失败证据。

## 10. 不采用

- 只在Manifest保存root而不保存/验证叶和认证路径；
- 用Merkle替代完整介质scrub、数据库语义verify或删除namespace proof；
- 以mtime、ctime、inode或page cache状态跳过密码学验证；
- 每读取一个chunk就在HDD上随机读取整条路径；
- 1 KiB级叶直接暴露BLAKE3内部chunk树，导致巨大索引和元数据I/O；
- 未经格式版本绑定的算法自动切换、未知算法回退或跨架构非确定输出；
- 在`/tmp`、tmpfs、单次warm-cache或虚拟盘结果上启用默认策略。

## 11. 当前实现证据

独立`cognivium-integrity-tree` crate已经实现首个通用内核：版本化object-safe算法SPI与显式扩展ID空间、冻结后不可外部构造的checked计划、固定大端sidecar header/层目录、IEEE CRC、sidecar BLAKE3、单次payload顺序读取、完整文件BLAKE3、规范奇数一元父节点、resident/paged sidecar打开、范围叶验证、full scrub及分层差异报告。差异定位按[ADR-0235](0235-hierarchical-merkle-difference-and-immutable-repair.md)从root向下剪枝，稀疏变化不再逐叶扫描，并由节点/range/deadline硬上限约束。provider可用受治理的`Read`/`Write`/`Seek`包装器接入同一设备I/O账本，并按执行模式计划的`resident_bytes`在任何sidecar/payload I/O前取得父内存额度。

自动测试覆盖空文件、每个leaf边界、五叶奇数层、精确资源少1字节拒绝、短读/短写/Interrupted、外层摘要重签后的header/node损坏、sidecar每一个bit的独立失败关闭、payload/长度损坏、范围预算、分层差异oracle/稀疏剪枝/精确节点与区间上限/固定报告摘要、算法缺失/重复/保留ID及root/file/sidecar固定golden。[ADR-0233](0233-paged-integrity-tree-reader.md)已增加固定槽分页reader：首次完整sidecar摘要与全树结构证明不减弱，后续range/scrub按页复用，动态deadline逐次传入；resident与paged oracle一致。[ADR-0234](0234-bounded-external-integrity-tree-builder.md)又以无seek逐层workspace、固定缓冲和单次payload扫描交付有界external builder，输出与resident oracle逐字节相同。验证边界见[分块完整性树验证记录](../INTEGRITY_TREE_VERIFICATION.md)。

副本generation V2已经完成兼容wire、精确sidecar namespace、注入算法注册表、父内存准入、受治理完整proof、发布读回和V1/V2链，并完成store边界的单次扫描builder、容量permit与staging capability；Engine也已统一接入seed、advance、serve、online refresh和promotion，详见[ADR-0228](0228-replica-generation-v2-integrity-integration.md)、[ADR-0229](0229-generation-v2-one-pass-build-admission.md)和[ADR-0230](0230-engine-generation-v2-writer-integration.md)。[ADR-0231](0231-persistent-generation-progressive-scrub.md)的持久游标、本地session、活动代协调、独立资源与daemon调度也已实现；物理HDD、双原生架构和完整故障矩阵通过前仍不改变默认production generation与scrub策略。

# ADR 0298：可扩展分区局部性的向量冷层布局

- 状态：Accepted；第1步SPI与portable centroid foundation已实现，format 1.3尚未实现
- 日期：2026-09-27
- 关联：ADR-0129、ADR-0296、ADR-0297、ADR-0299

## 问题与实测依据

分页向量 1.2 的共享量化模型已经把候选扫描字节降到 FP32 的约四分之一到三分之一，但仍要
顺序扫描租户全部量化码。更关键的是，FP32 authority 按资源 ID 排序；语义相近的候选在物理
页上通常离散。ADR-0297 的 100,000×64、top-25、8倍候选实测中，每次量化查询约命中199页并
形成196.7个extent。4/7-bit虽然把总source bytes降低63.47%/55.18%，warm P95仍回退4.49倍/
7.31倍。扩大gap只能用更多读取换少量seek，不能改变候选的物理分布，也不能减少全量码扫描。

HDD冷层需要同时解决两件事：查询只读取少数语义相关的连续码分区；这些分区的FP32 authority
也物理相邻。该能力不能写死为某一种量化算法，也不能破坏显式`VectorRerank`按ID定位、精确
最终评分、overlay或旧artifact兼容。

## 决策

### 独立的分区 SPI

在`index-api`增加与`SegmentedVectorQuantizer`并列的`VectorPartitioner` SPI和不可替换registry。
分页provider只理解以下对象安全生命周期，不解析算法私有模型：

1. `train_partition_model`从`ReplayableVectorSource`训练一次共享模型；输入shape、seed、metric、
   partition上限及内存预算均冻结。
2. `assign(vector)`返回规范的主partition ordinal和可选边界候选；构建阶段每条authority记录只
   有一个物理主分区，避免复制FP32权威数据。
3. `prepare_partition_query`只执行一次查询预处理；`probe`返回按稳定`(coarse_distance, ordinal)`
   排序的分区，数量由`nprobe`、请求budget和配置硬上限共同约束。
4. model identity包含provider ID、format、metric、dimension、seed和完整摘要；prepared query与
   assignment不能跨model使用。训练、打开、assign和probe各自声明peak/retained内存合同。

首个provider采用确定性、有界训练的球面coarse centroid（Cosine）和L2 centroid（L2）。训练样本
使用固定seed的流式priority sample，不按输入批次或线程调度变化；迭代次数、centroid数、空簇
修复和浮点累积顺序全部写入格式。它只是首个插件，不进入分页存储类型。

### Format 1.3 文件集合

启用分区局部性时，在1.2八文件基础上增加或升级以下逻辑文件：

- `vector.partition-model.bin`：partition provider模型，分section CRC和完整BLAKE3；
- `vector.partition-directory.bin`：每租户分区ordinal、记录数、量化码和FP32连续范围、页数；
- `vector.point-route.bin`：按`(tenant, resource_id)`排序的point locator B+tree，值为分区、FP32页
  fence和可选页内restart hint；
- 1.3版`vector.data.bin`与`vector.quant-data.bin`：按
  `(tenant, partition_ordinal, locality_tie, resource_id)`物理排序，两者使用相同分区边界。

`locality_tie`由partition provider给出固定宽度无语义排序key；provider未提供时使用resource ID。
同一分区的码页与FP32页各自连续，但不要求逐页一一对应。目录保存两个范围，查询不依赖文件名
推导offset。所有整数为little-endian、无宿主padding；x86-64和ARM64必须生成相同golden。

原1.0/1.1/1.2 reader保持不变。1.3配置显式包含partition provider、centroid目标、`nprobe`、
`max_partitions_per_tenant`、最大分区倾斜和point-route限制；未配置时preferred writer仍可生成
1.2，不偷偷改变已有物理排序。1.3 reader不得把缺失分区文件回退为1.2语义。

### 查询流程

量化KNN固定执行：

1. 验证租户、安全、snapshot、metric、partition/quantizer model identity和资源预算；
2. 查询partition model，选择至多`nprobe`个分区；若租户小于exact阈值，直接顺序精确扫描；
3. 按物理offset排序并合并所选量化码范围，只扫描这些分区，维护有界近似top候选；
4. 候选携带来源partition。按partition和FP32 offset排序后读取连续authority范围，逐候选精确
   FP32评分；不得把coarse或量化估计作为公开score；
5. overlay更新/插入以精确向量参与，删除遮蔽base；最后使用稳定`(score, resource_id)`排序；
6. 显式`VectorRerank`和其他通道候选通过point-route批量定位，再共用相同FP32 extent reader。

若候选页覆盖率或预计读取字节超过配置阈值，planner在读取量化码前选择exact scan；选择原因和
估算值进入低基数metrics。预算不足、deadline、模型不匹配、分区缺失或locator损坏一律稳定失败，
不得静默减少`nprobe`或候选数并返回低召回结果。

### External 构建与有界性

既有按ID去重的最终run仍是authority输入。1.3构建采用三段可重放流水线：

1. 顺序重放训练partition model和共享量化model；完整语料不进入内存。
2. 再次重放，为每条记录生成固定宽度`(tenant, partition, locality, id)`key，使用现有External
   sort形成locality run；由该run顺序发射FP32 data、quant data和partition directory。
3. 同时发射固定宽度`(tenant, id, partition, page locator)`记录到第二个受限External sort，生成
   point-route。最终文件全部强校验重开后才允许Store原子发布。

计划器在读取source前冻结：两个scratch namespace、run数/merge pass、partition模型、所有final
文件、页/目录/locator上界、memory、device capacity和workspace peak。locality run与locator run
不得同时保留不受治理的完整集合；final emit使用游标和单页缓冲。任一Error、panic、进程退出、
ENOSPC或readback失败都保持旧generation可见，新generation不可见且staging可协调回收。

### 完整性、scrub与恢复

Manifest继续绑定每个文件。`FullArtifact`额外证明：

- model摘要与meta/config一致；partition ordinal连续且全局/逐租户计数守恒；
- data和quant范围不重叠、无gap、覆盖各自文件；记录assignment重算等于所在分区；
- point-route每个ID恰好一次，locator实际页包含同tenant/ID，且所有data记录被反向覆盖；
- locality顺序、页fence、CRC、BLAKE3和watermark全部一致。

启动range-open只常驻有界根和模型，不全量加载point locator或partition目录。普通查询验证触及的
路径；管理scrub用分页visitor在显式budget下完成全量双向证明。

### 指标与自适应决策

新增独立指标：partition probe数、候选/跳过分区、码/FP32分区字节与extent、point-route节点、
候选页覆盖率、exact fallback原因、coarse/quant/exact各阶段CPU时间，以及build两次sort的run/pass/
scratch/final字节。禁止把logical bytes或理论bit数标为设备physical bytes。

配置只声明上限，不依据运行中短期延迟自动改写持久策略。默认激活必须由离线领域质量与目标设备
报告选择`centroids × nprobe × rerank_factor × page_bytes`，并把策略摘要绑定generation。

## 不采用的方案

- 继续增大gap：随机候选间距随数据规模增长，会趋向读取完整authority。
- 只缩小页：减少单页浪费但增加route、CRC和机械seek，ADR-0297已经观察到近一候选一extent。
- 复制一份按语义排序的FP32文件：查询简单但authority存储接近翻倍，备份/scrub/恢复成本同步翻倍。
- 用近似分数直接替代authority：改变公开score和排序合同，且不能满足精确证据链。
- 在HDD上随机图遍历：访问局部性不受控；图索引继续适用于热层或已被目标介质实测证明的场景。
- 将分区逻辑放进具体量化provider：阻断PQ/OPQ/SQ8等组合，也让存储无法独立演进格式。

## 实施顺序与硬门禁

1. SPI、portable centroid provider、golden、数值/内存/registry/fuzz；
2. point-route格式、range reader、批量locator、损坏与预算测试；
3. locality/locator双External sort、format 1.3 buffered/external逐字节oracle和故障矩阵；
4. partitioned quantized KNN、explicit rerank、overlay、scrub、Engine生命周期和E2E；
5. 合成质量曲线与百万级RSS；随后分别在原生x86-64/ARM64、独占物理HDD的cold/warm/mixed与
   前台+重建干扰下执行不少于30个平衡样本。

生产激活要求相对1.2精确基线同时满足：领域Recall/NDCG SLO、最终score逐bit精确、总source bytes
减少至少60%、FP32 extent数减少至少80%、P95/P99不回退、峰值内存/容量/故障恢复守恒、双原生
artifact互换。任一门禁失败保持显式opt-in；不得据此自动启用`io_uring`、Direct I/O或新SIMD。

## 结果

该设计把“量化算法”“coarse分区”“物理布局”“ID定位”和“authority评分”拆成独立可替换边界，
同时针对ADR-0297证实的全码扫描和离散精排根因。代价是新增模型、point locator、两次外排和1.3
格式复杂度；在完成实现与物理介质证据前，它只是一项已冻结的设计，不得标记为已交付能力。

## 实施快照（2026-09-27）

实施顺序第1步的基础部分已经落地：`index-api::partitioning`提供对象安全
`VectorPartitioner`/`VectorPartitionModel`、不可替换registry、类型安全且绑定模型摘要的prepared
query、固定16字节`LocalityKey`以及训练/打开内存合同。首个独立crate提供L2/Cosine确定性coarse
centroid、固定seed有界priority sample、固定迭代和空簇修复；模型工件使用规范little-endian格式、
header/payload CRC和外部可绑定的完整BLAKE3摘要。assign/probe扫描的全部centroid均计入候选预算，
`nprobe`非法、预算少1、模型错配、非有限数、零Cosine向量及工件损坏均失败关闭。固定工件摘要锁定
跨架构字节语义；实现和证据见[向量分区基础验证](../VECTOR_PARTITION_FOUNDATION_VERIFICATION.md)。

ADR-0303又补齐分页向量的规范`partitioning`配置、独立`VectorPartitionerRegistry`依赖注入及Engine
内置portable centroid注册。训练、probe、逐tenant分区与两个树节点上限全部进入config digest；旧配置
在`partitioning=None`时保持原JSON字段集合。当前版本硬闸仍只接受1.0～1.2，带分区配置的旧descriptor
和1.3 descriptor都失败关闭，禁止现有writer产生语义不完整的伪1.3制品。

这不表示format 1.3已经交付。point-route基础与独立生产构建内核已经落地，但partition directory、
locality External sort、同分区连续FP32/量化码、分区码扫描、FP32局部精排、overlay、完整scrub、完整
Engine生命周期、性能和原生双架构互换仍按上述第3～5步保持开放；point-route细节合同由
[ADR-0299](0299-vector-point-route-format.md)冻结，默认writer和查询路径不变。

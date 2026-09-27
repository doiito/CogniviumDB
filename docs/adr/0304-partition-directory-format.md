# ADR 0304：分区目录的有界可寻址格式

- 状态：Accepted；独立格式、计划、流式树、reader与structural scrub已实现，1.3组合尚未实现
- 日期：2026-09-28
- 关联：ADR-0298、ADR-0299、ADR-0302、ADR-0303

## 问题

format 1.3把FP32 authority和量化码按`(tenant, partition, locality, resource_id)`连续写入。
查询必须由`(tenant, partition ordinal)`精确得到两份文件中的连续字节范围、页数和记录数，不能扫描
全租户目录，也不能由文件名、页大小或两个文件的相对offset推断边界。目录还必须支持管理scrub验证
无gap、无重叠、计数守恒，并且不能在打开大索引时把全部租户×分区条目载入内存。

## 决策

新增独立`partition_directory`子系统。它是按下列复合键严格排序的不可变B+tree：

```text
(tenant UTF-8 bytes, partition_ordinal u32 numeric order)
```

只保存非空分区；ordinal必须小于模型的`partition_count`，同租户可有空ordinal，因此不得把“缺少某个
ordinal”解释为损坏。叶值`PartitionRange`固定包含：

- 该分区唯一authority记录数；
- FP32连续范围`offset/bytes/page_count/first_page_crc32`；
- 量化码连续范围`offset/bytes/page_count/first_page_crc32`。

两个范围都必须非空、checked后不越过各自文件，并从各自文件header之后开始。1.3 producer必须在
分区边界封页，因此一个物理页不能跨分区；first-page CRC使目录、页route和数据页形成局部绑定，
但不会替代数据页自身的header/payload CRC或Manifest BLAKE3。

## 文件与节点

文件和节点全部使用规范little-endian、无宿主padding。固定256字节文件header绑定：

- magic/version、最大node字节、树高、partition_count及两份数据header长度；
- entry/node/leaf/tenant/authority-record计数；
- 目录、FP32和量化码文件长度；
- root offset/bytes/CRC；
- partition model、quantization model、locality layout和完整nodes区四个BLAKE3摘要；
- header CRC与必须为零的保留区。

空目录只含header，全部计数/root为零、nodes摘要为空摘要，具有唯一字节表示。非空节点按后序连续
写入，root必须是EOF最后一个节点；child只能向前引用。最大node为16 KiB～4 MiB，树高上限8。

节点使用独立magic和双CRC。固定160字节prefix绑定kind/level/entry与restart数量、首末完整键摘要、
首末tenant长度与ordinal、payload CRC、header CRC和leaf-chain offset；完整首末tenant紧随prefix。
tenant按每16项restart做前缀压缩，ordinal始终以u32保存并按数值比较。内部条目保存完整child fence、
offset/bytes/level、子树目录条目数、子树authority记录数和child完整CRC。内部范围严格有序且不重叠。

该格式不复用point-route wire magic或错误码。两个树具有不同键和值语义，启发式格式探测会掩盖文件
错配；但实现应保持相同的共通算法约束，后续若抽取通用有序树内核，不能改变已经冻结的wire bytes。

## 构建、读取与scrub合同

后续流式writer只接受locality run顺序产生的分区汇总，不收集全量目录。shape pass先冻结最大tenant
字节、entry/tenant/record计数、最小fanout、树高、节点/final/readback上界及peak memory；少报必须在
私有staging内失败。writer每层最多保留一个未完成node，最终回填header/leaf chain，sync、重开和
structural scrub成功后才可供1.3组合producer复制。

reader只常驻已验证header/root locator。一次查询输入必须按ordinal严格递增且唯一，预付候选、内存、
I/O和deadline；共享node只读一次，物理offset顺序调度，整批成功后才返回。缺失ordinal表示该tenant
没有记录，不得扩大为全租户扫描。

structural scrub顺序覆盖所有nodes，验证后序归约、leaf chain、全局key、计数和摘要。组合scrub另外
按目录顺序验证FP32与量化范围分别从header到EOF无gap/无重叠，逐页记录数与CRC一致，并把FP32记录
反向同point-route visitor做merge equality。只有组合证明完成才能声明`FullArtifact`。

## 失败边界与激活

格式错配返回`INCOMPATIBLE_FORMAT`；损坏返回稳定的
`PAGED_VECTOR_PARTITION_DIRECTORY_CORRUPT`；计划、容量或内存上限返回
`PAGED_VECTOR_PARTITION_DIRECTORY_LIMIT`。所有整数使用checked arithmetic，损坏、预算不足、超时、
ENOSPC、短读或panic均不得产生可见generation。

key/range/node/header codec与跨架构golden已经冻结。正式shape先行计划保守计算fanout、树高、node/
final/readback和peak memory上界；canonical流式writer已实现后序树、leaf chain回填、双文件连续覆盖、
逐层有界内存、最终nodes区readback摘要及buffered/streamed逐字节一致。batch reader预付候选和内存，
共享node只读一次且同层按物理offset调度；structural scrub以顺序I/O验证后序归约、leaf chain、全局键、
双文件覆盖、计数和nodes摘要，二者均为all-or-error。locality producer、FP32/量化页交叉验证及format
1.3组合发布仍须完成；在它们全部交付前，ADR-0303的1.3版本硬闸保持关闭，不能用本独立子系统宣称
分区冷层可用。

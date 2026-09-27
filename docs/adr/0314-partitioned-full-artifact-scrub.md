# ADR 0314：分区五文件发布快照的FullArtifact证明

- 状态：Accepted foundation；五文件证明已由ADR-0315扩展为六文件证明
- 日期：2026-09-28
- 关联：ADR-0307、ADR-0308、ADR-0312、ADR-0313

## 背景

构建期readback只能证明私有staging中的五个final曾经自洽，不能证明Manifest原子发布后的range snapshot仍然
完整，也不能证明运行时registry/config与模型文件相符。尤其Point Route按`(tenant, resource_id)`排序，而FP32
authority按`(tenant, partition, locality, resource_id)`排序，二者不能用常量内存merge join。

## 决策

### 发布身份与文件集合

scrub调用方必须提供完整的预期`ArtifactManifestSeed`和冻结的`PartitionedGenerationPlan`。实现先拒绝任何Manifest
seed差异和非恰好五文件集合，再使用通用range scrub逐文件重算BLAKE3。文件名固定为partition model、FP32 data、
quantized data、Point Route和Partition Directory；不接受未声明的第六文件。

### 模型重开与assignment证明

模型文件按冻结计划受预算地重读，完整文件、body及私有artifact摘要全部复核。provider必须由
`VectorPartitionerRegistry`按文件内provider ID取得，且registry identity、capabilities、spec、inspect shape、
open-model identity/spec/shape和`verify()`全部一致。调用方在计划阶段给出模型resident memory硬上限；provider的
`open_model_memory`和实际`resident_memory_bytes`任一超过上限均失败关闭。

FP32 data顺序语义扫描期间逐record解码FP32，调用重开的模型重新计算assignment，并逐字节比较partition ordinal与
16-byte locality key。该过程与目录证明共用同一次FP32顺序扫描，不额外全扫FP32。

### Directory与双data的双向证明

Partition Directory执行完整structural scrub，其有序leaf visitor与FP32/quantized两个有界range cursor锁步：每个
directory record必须与两份data现场推导的tenant、partition、record count、offset、bytes、page count及首页CRC完全
相同。visitor结束后两个data cursor必须同时EOF，完整header/page CRC、解压、全局顺序、layout/page-region摘要和
总计数全部复核。因此不存在目录遗漏、额外range、重叠、gap或只覆盖单一representation的情况。

### Point Route与FP32的双向证明

Point Route先执行完整structural scrub，保证key严格唯一、有序、全node可达、leaf chain与nodes摘要正确。visitor把
有限条route记录放入固定容量batch，按FP32 page offset排序并在batch内合并同页读取；每个实际读取都扣减I/O预算。
页按正式codec解码并校验page bytes、header CRC、partition ordinal、页内record ordinal及tenant/resource ID。

这是精确反向命中而不是概率集合摘要。Point Route唯一key使两个不同route不能合法命中同一个FP32 record；再要求
route entry count等于完成语义扫描的FP32 record count，即由单射和等势得到双向覆盖。batch只降低局部重复读取，
不宣称全局顺序I/O；resource-ID顺序与locality顺序不一致时仍可能产生随机读，必须在物理HDD门禁中单独测量。

### 资源计划与失败语义

`PartitionedFullScrubPlan`在任何payload I/O前冻结hash buffer、route batch、模型resident上限及总体峰值。data cursor
的header、page-prefix和page读取字节可由冻结计划精确计算并一次预检；模型验证和私有artifact读取分别计费；tree
scrub及route页反查逐次计费并共享调用方绝对deadline。所有乘加使用checked算术。

scrub只读取已发布snapshot，不创建scratch、不修改Manifest。任一错误返回稳定错误且不产生部分`FullArtifact`
receipt。成功receipt明确记录五文件hash、两份data验证、目录/route结构报告、assignment数、反向route数和实际检查
字节；只有全部证明同时成功才设置`full_artifact=true`。

## 验收

- 空与非空五文件generation从发布后的range snapshot通过完整证明；
- Manifest seed、文件集合、模型文件、registry identity/spec/shape、任一assignment均可独立失败关闭；
- directory遗漏/额外/范围字段篡改，以及route key/locator/page/ordinal/CRC/partition任一漂移均被拒绝；
- I/O少1、candidate少1和过期deadline不返回部分成功；
- route batch容量不改变结果，跨架构golden不改变；
- strict Clippy、ARM64交叉检查、单文件3000行和正式文档门禁通过。

## 非目标与后续

本ADR本身不启用format 1.3发布；量化模型final与六文件扩展已由ADR-0315完成，partition query与Engine生命周期仍开放。物理HDD上的route随机读取
放大、百万级RSS、原生x86-64/ARM64互产互读仍是独立硬门禁；未取得这些证据前不得把本功能描述为性能认证完成。

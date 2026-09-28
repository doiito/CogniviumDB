# ADR 0323：Format 1.3 双曲向量精确基线

- 状态：Accepted
- 日期：2026-09-28
- 依赖：ADR-0288、ADR-0320、ADR-0321、ADR-0322

## 背景

首次正式发布只写format 1.3六文件代际。该格式的external producer要求分区模型和固定宽度候选编码，现有centroid与
RaBitQ provider只声明欧氏metric，因此Poincaré Ball和Lorentz Hyperboloid虽然已有精确距离、图索引和旧开发格式的
分页扫描能力，却不能由首次发布格式完整生产。把双曲坐标交给欧氏centroid或量化分数会改变候选集合，不能以最终FP32
重排修复已被漏掉的近邻。

## 决策

1. 新增独立、可注册的single-partition provider。它始终分配到partition 0、查询只probe该分区，并用确定性随机投影生成
   locality key。由于候选集合不做粗筛，provider不引入召回损失；locality key只改变盘上相邻顺序，不改变排名语义。
2. 新增独立、可注册的exact-FP32 segmented candidate provider。固定宽度code是canonical little-endian FP32坐标，候选扫描
   直接调用统一vector-metric精确距离；误差为零，随后仍经过现有FP32 authority重排。模型和page artifact均有长度、CRC、
   BLAKE3与reserved-byte验证。
3. `VectorPartitioningSpec`与`VectorQuantizationSpec`增加canonical `curvature_bits`，并提供统一的`metric_spec()`验证。
   欧氏metric只允许`1.0`位模式；双曲metric要求有限正曲率及有限倒数。曲率进入模型摘要、provider artifact和prepared-query
   绑定，禁止不同曲率之间复用查询或模型。
4. partitioner/quantizer capability按六种metric显式声明，不把“provider自行校验”当作可发现能力。通用registry、planner和
   runtime仍只依赖SPI，不硬编码provider ID。
5. 双曲format 1.3配置必须使用single-partition和exact-FP32 provider，并满足`partition_count = nprobe =
   max_partitions_per_tenant = 1`。ADR-0328完成1.3唯一格式切换后，最小双曲配置会自动选择该精确组合；
   高维L2/Cosine最小配置选择centroid与RaBitQ4，显式算法选择仍保持可扩展。

## 资源与性能边界

精确候选code为`dimension * 4`字节，并与FP32 authority并存，因此基线会增加接近一份未压缩向量空间；单分区查询还会扫描
该tenant的全部量化候选。它的目标是为层级/本体数据提供无召回损失、可恢复、可验证的首次发布能力，不冒充高压缩ANN。
所有构建内存、scratch、final bytes、候选数和I/O仍由现有external plan预准入；查询逐record消费candidate budget。

未来可增加支持双曲metric的多分区或切空间ANN provider，在领域金标集证明Recall/NDCG和双原生数值一致后替换本基线。
替换不改变六文件编排、Catalog、备份恢复和FP32 authority重排合同。

## 验收

- provider artifact损坏、spec/曲率/query错配、非法Poincaré/Lorentz坐标稳定失败关闭；
- Poincaré与Lorentz均通过external build、六文件发布、重开、候选扫描、精排、delta overlay和FullArtifact scrub；
- 结果与统一精确距离oracle一致，并验证实际扫描候选路径而非exact-scan-threshold旁路；
- 备份恢复继续复用通用六文件路径，不增加metric特例；
- strict Clippy、完整测试、架构/正式文档、文件行数和x86-64/ARM64门禁通过。

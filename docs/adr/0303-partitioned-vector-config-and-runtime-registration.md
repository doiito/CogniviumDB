# ADR 0303：分区向量配置、Runtime注册与1.3激活边界

> 兼容策略已由ADR-0320取代，生产入口切换由ADR-0328完成：首次正式发布只支持分页向量format 1.3。
> 本ADR保留的1.0～1.2硬闸仅记录开发顺序，不再描述当前实现或最终产品兼容要求。

- 状态：Accepted；配置与Runtime依赖注入阶段
- 日期：2026-09-28
- 关联：ADR-0296、ADR-0298、ADR-0302

## 问题

`VectorPartitioner` SPI与portable centroid实现已经存在，但分页向量Provider尚未拥有partitioner registry，
配置也无法规范表达模型训练、probe和文件结构上限。若直接在format 1.3 builder中写死provider或参数，
会破坏算法可替换性、配置摘要兼容和测试注入；若仅把descriptor版本提高到1.3，当前1.2 writer可能产生
文件集合与物理排序均错误、却被标记为1.3的制品。

## 决策

分页向量配置新增可选`partitioning`对象，字段全部进入规范JSON与config digest：

- `provider_id`：从不可替换registry解析的算法身份；
- `build_seed`、`partition_count`、`max_training_vectors`、`training_iterations`：直接组成
  `VectorPartitioningSpec`；
- `nprobe`：查询必须探测的分区数，不允许预算不足时静默缩小；
- `max_partitions_per_tenant`：构建时单tenant允许出现的分区ordinal上限；
- `maximum_partition_skew_permille`：最大分区相对理想均值的千分比硬门禁；
- `point_route_node_bytes`与`partition_directory_node_bytes`：两个可寻址树的独立节点上限。

参数使用整数而非浮点比例，保证跨语言规范化与跨架构摘要稳定。分区局部性当前只支持L2/Cosine；
`nprobe <= max_partitions_per_tenant <= partition_count`，节点大小保持16 KiB～4 MiB。启用partitioning必须
同时启用候选量化，因为1.3的查询路径以分区量化码筛选候选，再回到唯一FP32 authority精排。

`PagedVectorResources`新增`Arc<VectorPartitionerRegistry>`，与量化registry平行，具体算法crate不得成为
分页存储crate的依赖。数据库Runtime负责注册内置portable centroid provider；测试和嵌入式调用者可注入
其他实现，重复ID仍由registry失败关闭。

## 版本硬闸（历史阶段）

本阶段曾不提高`preferred_format`，Provider只接受1.0～1.2。带`partitioning`的配置可独立规范化和验证，
但与1.0～1.2 descriptor组合必须返回稳定的`UNSUPPORTED_INDEX_FORMAT`；1.3 descriptor也继续拒绝，直至
以下项目同时存在并通过门禁：partition model、partition-local FP32/量化数据、partition directory、
point-route、双向scrub、查询、备份恢复和完整原子producer。

这不是“先隐藏开启”的feature flag。唯一允许打开1.3的提交必须同时修改版本判定、能力、文件集合、
builder/open/query/scrub和E2E，不允许中间状态生成可发布的1.3 Manifest。

## 模块边界与门禁

- `config.rs`只负责规范配置、算法无关约束和SPI spec映射；
- `PagedVectorResources`只持有registry，不实例化具体实现；
- Engine启动组装负责具体内置provider注册；
- format 1.0～1.2在`partitioning=None`时规范JSON字节必须保持不变。

测试必须覆盖默认字段不进入旧配置JSON、完整round-trip、每个边界少1/多1、错误metric/provider、缺失
量化配置、旧format拒绝、registry可发现及重复注册。strict Clippy、ARM64交叉编译和正式文档检查保持
硬门禁。

## 结果

后续format 1.3组件获得了稳定、可扩展且可注入的配置与runtime入口。该过渡硬闸已经由ADR-0328移除，
当前只接受1.3且不再保持开发期旧格式字节兼容；明确的版本字段和fail-closed未知版本拒绝继续保留。

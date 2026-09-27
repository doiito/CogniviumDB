# ADR 0307：分区模型文件的Provider-Neutral强校验封装

- 状态：Accepted；模型envelope与独立workspace final阶段完成，format 1.3组合producer后续接线
- 日期：2026-09-28
- 关联：ADR-0298、ADR-0303、ADR-0304、ADR-0306

## 问题

`VectorPartitioner`返回provider私有模型artifact，但format 1.3的partition directory、point-route、查询
probe和重开恢复都必须绑定同一模型身份。仅把私有artifact裸写为文件并依赖Manifest摘要不足以表达provider、
版本、dimension、metric、训练参数和shape；错误registry实例仍可能尝试解释另一provider的字节。

同时，封装不能要求复制一份可能很大的模型payload，也不能把某个内置算法的私有header提升为数据库公共
格式。x86-64与ARM64必须产生逐字节相同的文件。

## 决策

新增独立`partition_model`模块和固定256字节little-endian header。header绑定：

- magic、envelope major/minor、header/file长度；
- provider ID、implementation字符串长度及provider format；
- dimension、L2/Cosine metric、build seed、partition count、训练上限与迭代数；
- training/sample计数、locality-key宽度、私有artifact长度与BLAKE3；
- 完整body BLAKE3及header CRC，所有reserved字节必须为零。

body按规范顺序为`provider_id UTF-8 || implementation UTF-8 || provider artifact`。字符串长度来自header且
仍通过typed `ProviderId`和identity验证；artifact摘要必须等于provider在
`VectorPartitionModelShape.model_digest`中声明的摘要。所有整数使用固定宽度little-endian，metric使用
封闭编号，未知编号失败关闭。

`PartitionModelFileEmitter`持有共享artifact，仅顺序写header和三个body片段，不构造完整文件副本；声明
精确最大长度且consume-once。`inspect_partition_model_file`对已受上层内存准入的完整字节返回借用
artifact slice，验证所有完整性层并重建identity/spec/shape，避免第二次payload复制。provider open前必须
先比较配置与registry identity，再用借用slice调用provider inspect/open。

partition directory和point-route中的`partition_model_digest`定义为完整规范模型文件的BLAKE3，而不是
私有artifact摘要；两者均保留：私有摘要用于provider模型身份，文件摘要用于跨文件组合身份。

## 激活与未完成边界

该封装本身不解除format 1.3硬闸。组合计划仍须计算模型resident/open内存、模型final文件、locality run、
双数据、两个树及final copy的生命周期并存峰值；重开路径还须完成registry错配、配置错配、文件损坏和
跨文件digest攻击矩阵。

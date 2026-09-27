# ADR 0306：可重放分区训练与Assignment Source

- 状态：Accepted；可重放factory、规范训练计划及profile/assignment/sort适配层完成，format 1.3 producer后续接线
- 日期：2026-09-28
- 关联：ADR-0298、ADR-0302、ADR-0303、ADR-0305

## 问题

format 1.3必须先从去重后的FP32 authority训练分区模型，再为每条记录产生partition ordinal与locality
key，最后进入locality External Sort。若为了训练而收集全量向量，会破坏外部构建的内存上界；若训练、
shape与assignment读取不同的逻辑来源，则可能把模型、冻结计划和最终记录绑定到不同快照。

现有最终merge run已是强校验、可重开的有序authority来源，并通过`OrderedCursorFactory`为量化模型提供
可重放cursor。分区路径必须复用同一抽象，而不是引入第二份缓存或绕过provider-neutral
`VectorPartitioner`/`VectorPartitionModel`合同。

## 决策

### 单一可重放authority

以公开`PartitionLocalityAuthorityFactory`作为内存与磁盘构建层共通端口，每次打开只保留一个当前record。
分区构建按以下顺序重开同一已验证authority来源：

1. partitioner训练；provider可按`ReplayableVectorSource`合同执行确定性多遍访问；
2. 常量空间profile，精确累计record、tenant/ID总字节及同record最大tuple；
3. assignment pass，每次只保留当前typed key/vector，调用已打开模型产生assignment并立即交给locality sort。

不创建全量assigned向量集合，不把训练样本或FP32 authority复制到临时内存。三次逻辑遍历必须绑定同一
snapshot、dimension、record count与模型摘要；最终组合producer还须把这些身份写入format 1.3 metadata。

### Shape与首读门禁

新增可增量`PartitionLocalityShapeAccumulator`，既可观察完整typed record，也可只观察已验证的tenant/ID；
两条路径共享同一checked累计公式。profile逐条验证typed ID、dimension、有限FP32和source顺序，finish后
必须与前置`DataPlan.record_count`一致。

assignment factory构造时验证模型自身、spec dimension/partition count、locality shape和identity完全一致。
打开source前由调用方提供共享`ResourceBudget`；模型的每次assignment必须在计算前扣减provider声明合同所需
的候选工作并检查同一deadline。预算不足可留下私有scratch，但不得生成可见generation；组合producer负责
失败清理。

### 所有权与可复用性

训练计划在首个visit前绑定provider identity、完整spec、精确vector count/elements及provider
`IndexMemoryEstimate`；执行时重建规范计划并逐字段相等，拒绝任何篡改。训练函数返回规范模型artifact并
立即执行inspect，要求训练count/dimension/partition/locality宽度与计划一致；调用方随后通过同一provider打开模型。assignment source
借用factory、model及预算，不拥有workspace、不发布文件，也不决定sort策略。它只完成
`OrderedRecordCursor -> PartitionLocalityRecordSource`适配，因此可同时用于buffered与external producer。

错误域区分训练/来源合同、损坏authority及容量限制；不得把typed ID解析失败或非有限向量静默跳过。

## 激活与未完成边界

本ADR实现后仍不解除format 1.3版本硬闸。只有模型artifact落盘、locality sort、双数据发射、partition
directory、point-route、跨文件full scrub、故障矩阵与发布恢复全部在一个冻结workspace计划内接线后，
分页冷层才可激活。物理HDD及原生x86-64/ARM64验证仍是发布硬门禁。

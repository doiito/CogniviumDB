# ADR 0317：自描述六文件查询打开

- 状态：Implemented
- 日期：2026-09-28
- 关联：ADR-0315、ADR-0316

## 问题

数据文件已有ReadPlan，但Partition Directory和Point Route reader仍要求调用方提供节点上限与identity；FP32精排也仍
持有BuildPlan。这会让重启代码复制构建期状态，且伪造的调用方参数可能掩盖跨文件不一致。

## 设计与决策

两个B+tree固定header分别提供类型化`FileHeader`，规范decoder自行验证magic/version、header CRC、reserved、节点上限、
identity和summary；旧`inspect`接口仅作为“自描述结果与预期值相等”的兼容包装。reader的`open_self_describing`只接受
source和metrics，并复核实际文件长度。

`PartitionBaseQueryKernel`改持FP32 `PartitionDataReadPlan`，新增自描述打开入口。组合根一次验证：

- partition/quantization model的dimension与metric；
- FP32/quantized representation、dimension、partition count、code width与两个model digest；
- directory声明的partition count、双data长度、双model digest与locality layout；
- Point Route声明的FP32长度、partition model digest与locality layout；
- 每个source的实际长度和自身header summary。

partition model文件摘要由已验证模型envelope显式传入，因为数据文件绑定的是完整模型文件摘要，而不是provider私有artifact
摘要。所有条件在查询对象发布前完成，任一不一致失败关闭。

## 验收

- directory和route从自身header重开后查询结果与显式plan路径一致；
- source少1字节失败，header逐bit矩阵仍通过；
- 六文件发布快照不使用data/directory/route BuildPlan完成base和overlay oracle E2E；
- strict Clippy、ARM64交叉、架构、正式文档及3000行门禁继续通过。

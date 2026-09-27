# ADR 0309：分区冷层固定宽向量码模型端口

- 状态：Accepted；先实现provider-neutral SPI与RaBitQ 4/7-bit适配，再接入format 1.3双文件producer
- 日期：2026-09-28
- 关联：ADR-0278、ADR-0294、ADR-0295、ADR-0296、ADR-0298、ADR-0308

## 问题

现有segmented quantization SPI以“共享模型 + 自带header/CRC/摘要的独立provider page artifact”为边界，适合
format 1.2按Resource ID组织的码页。format 1.3的数据页已经提供统一tenant/partition/fence/codec/CRC envelope，
若把一个向量编码成单向量provider page再嵌套，会为每条记录重复page header；若让存储层解析某个量化算法的
私有record，又破坏量化算法可替换性，并阻断PQ/OPQ/SQ8等后续实现。

分区builder还必须逐条读取已经按locality排序的FP32 authority，在常量页内存下同时生成固定宽候选码。查询端
应对一次query只做一次模型准备，随后直接扫描码record；近似结果仍只产生候选，公开结果必须回到FP32精排。

## 决策

### 独立、对象安全的code-model SPI

在`index-api::segmented_quantization`增加`FixedWidthVectorCodeModel`，并由已打开的
`SegmentedVectorQuantizationModel::fixed_width_codes()`可选暴露。端口声明并验证：

- provider identity、完整`VectorQuantizationSpec`及共享model digest；
- `code_bytes_per_vector`固定非零，包含算法估计所需的全部逐向量因子；
- `encode_memory()`的零retained上界；
- `encode_code(vector, caller_owned_output)`，输出长度必须精确，不由provider为每条记录返回新`Vec`；
- 复用模型级`prepare_query`，并由`estimate_code`校验prepared identity/model、code宽度和candidate budget。

旧provider page API不删除、不改wire；未实现固定宽端口的provider返回`None`，在format 1.3规划阶段失败关闭，
不得静默退回嵌套单向量page。

### 存储边界

`partition_data::QuantizedCandidate`的`representation_bytes`必须精确等于code-model声明。数据文件header的
representation model digest必须来自同一已打开模型；writer逐条从locality FP32 run调用code-model并把结果
交给通用page codec。存储层只校验固定宽度和外层完整性，不解释bitplane或误差因子。

FP32与量化工厂分别重开同一个强校验locality run，逻辑layout digest不包含representation bytes，因此两文件
必须得到相同layout digest、record/tenant/partition计数；量化内容或provider改变只改变representation model/
page-region摘要。组合计划在创建任何final前验证两边身份和资源上界。

### RaBitQ适配

Extended RaBitQ 4/7-bit每条code为bitplanes加三个little-endian有限FP32因子（add、rescale、error）。实现复用
现有normalize、FHT旋转、编码与portable/AVX2/NEON查询kernel；不会复制或重解释公式。编码采用调用方固定slice，
查询直接从slice解析因子并执行现有误差估计。原segmented page record与新code必须逐字节一致，作为回归oracle。

## 资源、安全与性能合同

- code width、padded dimension和所有乘加使用checked算术；模型/向量/输出错配在写入前拒绝；
- 编码峰值包含normalize、旋转、临时code工作区，retained为零并由上层组合计划纳入共享父预算；
- code扫描每条先扣candidate budget，prepared query错模型失败关闭；近似score不能越过FP32 authority；
- wire保持little-endian、架构无关；硬件kernel只能改变执行路径，不能改变code或估计结果；
- 是否采用压缩、SIMD或更大extent由双原生和持久介质数据决定，不从理论bit数推导默认收益。

## 验收与未完成边界

SPI与RaBitQ适配须覆盖1/多向量逐字节page-record oracle、错误宽度/模型/query/budget、encode内存、portable与
Auto估计逐bit差分、x86-64/ARM64 golden。随后才实现quantized locality factory、双数据计划和跨文件scrub。
本ADR本身不解除format 1.3版本硬闸，也不改变任何默认量化配置。

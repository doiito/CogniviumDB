# ADR 0312：分区双表示与目录的同代际组合流水线

- 状态：Accepted；四文件组合流水线与全workspace调用故障矩阵已实现
- 日期：2026-09-28
- 关联：ADR-0298、ADR-0299、ADR-0308、ADR-0309、ADR-0310、ADR-0311

## 问题

现有组合流水线能够从一个受治理复合 scratch 生成 FP32 authority 与 Point Route 两个 final，但 format
1.3 还要求量化候选数据和 Partition Directory 与它们处于同一 Store-owned generation。目录中的每个
`(tenant, partition)`记录必须同时绑定两份数据文件的连续范围、记录数、页数和首页 CRC，不能依据规划期
估算，也不能把全部分区范围留在内存。

量化页与 FP32 页的大小、压缩率和分页边界不同，不能假设两者逐页对应。workspace 接口也不允许在一个
final emitter 内隐式创建第二个文件；绕过 workspace 写路径型临时文件会破坏容量、故障恢复与租户隔离。

## 决策

### 模块边界

新增独立 generation 组合层，只协调既有四个可替换模块：

1. FP32/Point Route 组合流水线；
2. 通用量化 `PartitionDataRecordFactory` 与 page codec runtime；
3. 顺序 `PartitionDataRangeCursor`；
4. Partition Directory 的 seekable stream writer、reader 与 structural scrub。

组合层不解析具体量化算法，也不把某种 partition provider 写入存储代码。量化模型只通过固定宽表示端口和
规范摘要进入数据文件与目录 identity。

### 顺序双游标生成目录

FP32 与量化 final 均先完成完整语义 readback。随后两个 range cursor 各自从文件 header 开始按物理 offset
读取、解码并验证每一页，只保留当前页和当前 partition accumulator。游标为每个非空 partition 产生：

- tenant 与 partition ordinal；
- record count；
- 首页 offset、连续 bytes、page count与首页 header CRC；
- 完整游标结束时的数据文件计数、page digest与locality-layout digest证明。

组合 source 锁步推进两个游标，要求partition key、record count及最终全局layout完全一致，再构造一个
`PartitionDirectoryRecord`。任一边界漂移、提前 EOF、摘要不一致或尾随页均失败关闭。内存与partition总数
无关，只保留两份最大页、decoder session和目录writer当前叶。

这里选择重开final后的顺序语义扫描，而不是保存全量range或修改已冻结的FP32复合wire。机械盘代价是两个
数据文件各增加一次连续读；它不产生随机I/O，且同时为目录输入提供独立重放证明。后续只有物理HDD数据证明
额外扫描成为瓶颈时，才允许把规范range frame加入复合scratch；不得以tmpfs结果改变格式。

### Store-owned发布顺序

同一私有generation固定执行：

1. 复合scratch生成FP32 final与Point Route final并完成语义/结构readback；
2. 量化final写入并完成完整语义readback；
3. 双range cursor生成Partition Directory seekable scratch；
4. scratch完成结构scrub；
5. verified-copy为目录final，重开并再次scrub；
6. 删除目录scratch；全部四个final验证成功后才返回producer receipt。

Manifest原子发布仍由共通Store执行。任何错误、panic、进程退出、容量不足、摘要漂移或scratch删除失败都不
返回可发布结果，旧generation保持可见，新generation由Store启动协调回收。

### 计划与硬上限

规划期在消费source前冻结：

- 两份data精确bytes与page/record/tenant/partition shape；
- Point Route sort/tree严格上界；
- Partition Directory node/tree严格上界；
- 四个final的总bytes与固定file count；
- FP32复合/route阶段和directory scratch阶段的scratch峰值；
- `全部已存活final + directory scratch`等真实生命周期共存峰值；
- 双range cursor与directory writer同时存活的内存峰值。

总workspace不是各子计划的无依据相加，而取实际阶段最大值。目录生成阶段的保守内存上界为两份data计划
峰值与directory计划峰值之和；这覆盖两页解码记录、codec session、当前叶、内部child buffers和readback
buffer。所有乘加使用checked算术，计划漂移在任何workspace I/O前拒绝。

### 验证级别

本流水线完成后仍只声明四文件的`EmittedStructural`证据，不提前声明format 1.3 `FullArtifact`。后续完整
scrub必须从发布的四文件重新证明：

- directory对两份data的range/record/page/首页CRC双向覆盖；
- Point Route逐ID反向命中FP32 authority且所有FP32记录恰好被覆盖；
- partition/model/quantization/locality identity与Manifest、配置及模型文件一致。

## 验收

- 空输入和多tenant、多partition、FP32/量化不同分页边界均生成规范四文件；
- 两份data任一key、count、commit、页边界、CRC或摘要漂移均不能生成目录；
- directory scratch/final逐字节一致，二者structural scrub收据一致；
- workspace实际scratch/final/共存峰值不超过冻结计划，成功路径无scratch残留；
- 每个真实workspace调用覆盖error、panic、独立进程退出后的不可见性、重开协调与同generation重试；
- x86-64/ARM64交叉编译和wire golden通过，百万级RSS及物理HDD顺序扫描报告完成。

ADR-0313在本流水线外层增加partition model final，形成五文件同代际generation；本ADR冻结的四个派生文件合同保持不变。
完成本ADR不自动解除format 1.3硬闸；跨文件FullArtifact scrub、分区查询、Engine生命周期、双原生互产互读
和物理HDD门禁仍须独立关闭。

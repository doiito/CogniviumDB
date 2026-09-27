# ADR 0305：分区局部性Run与共享Artifact External Sort内核

- 状态：Accepted；locality wire/shape/cursor及共享排序内核已完成，1.3 producer后续接入
- 日期：2026-09-28
- 关联：ADR-0298、ADR-0301、ADR-0302、ADR-0304

## 问题

format 1.3必须把按ID去重后的authority记录重新排序为
`(tenant, partition_ordinal, locality_key, resource_id)`，随后仅以有界cursor发射FP32、量化码、分区
目录和point-route输入。现有point-route已经拥有Store-owned scratch上的外排实现，但直接复制并改名会
产生第二套spill/merge/容量/故障逻辑；把业务向量格式塞进通用External Sort crate又会反转依赖。

同时，排序run不能只把向量放在value、把复合键放在key：若key/value被错误配对而两者各自校验仍
有效，下游可能把正确向量发布到错误租户或分区。locality wire还必须让字节序与typed tuple顺序完全
一致，并保持FP32 authority逐bit不变。

## 决策

### 领域记录与规范顺序

新增独立`partition_locality`模块。类型化记录包含tenant、resource ID、source commit、
`VectorPartitionAssignment`和FP32向量。外排key使用：

```text
magic || escaped(tenant) || partition_ordinal_be || locality_key[16] || escaped(resource_id)
```

字符串每个原始字节编码为`0x01, byte`并以`0x00`结束；ordinal使用big-endian，所以字节比较精确等于
tenant原始字节、ordinal数值、16字节locality、resource ID原始字节的tuple比较。magic把该key域与
point-route及其他External Sort输入隔离。decoder限制总长度和单字段长度、验证UTF-8/typed ID，并通过
重新编码逐字节相等拒绝非规范表示。

value固定64字节header，随后为`dimension × f32 little-endian bits`和末尾CRC。header绑定magic/version、
header长度、dimension、source commit、完整canonical sort-key BLAKE3及保留零字段。CRC覆盖header和
全部向量bits；key摘要阻止有效key/value互换。decoder要求精确长度、有限浮点数、配置dimension和
assignment小于partition_count，并重算key摘要。量化码不进入run；下游从唯一FP32值调用已绑定的共享
量化模型，避免存两份可漂移输入。

### Shape先行

`PartitionLocalityShape`在读取排序源前冻结：记录数、tenant/ID总字节、同一记录的最大tuple字节及
dimension。External Sort `SourceShape`由精确公式生成：

- key总字节为每记录30字节固定部分，加tenant与ID总字节的两倍；
- value每记录为`68 + dimension × 4`字节；
- maximum key使用同一记录的最大tuple，不把两个独立最大值错误相加。

空shape的计数字段为零但仍绑定dimension；非空shape要求dimension、最大tuple与总字节自洽。sort policy固定
`DuplicatePolicy::Reject`与Raw run；重复完整tuple意味着同一authority ID重复，必须失败关闭。

### 共享排序内核边界

从`point_route::sort`抽取算法无关的`artifact_sort`私有模块，拥有spill、固定fan-in归并、run验证、
scratch峰值、成功回收和故障点。领域adapter只负责：

1. 从类型化source产生`SortRecord`；
2. 提供已冻结`SortPlan`和稳定错误前缀；
3. 把最终run包装成类型化、只读、可重开cursor。

共享内核不得解析partition、locator或向量；两个领域codec不得共享magic或静默互读。重构必须保持现有
point-route run和最终tree逐字节不变，并复跑其故障/多轮归并矩阵。

### 生命周期与1.3边界

locality最终run由一个cursor顺序发射FP32/量化数据及partition-directory汇总，同时产生point-route
typed records；后者进入第二sort。组合计划在首读authority前冻结两次sort、模型、最终文件、内存和
scratch生命周期峰值。locality run直到两份data和目录强校验完成才回收；point-route run完成tree
scrub后回收。任何失败不得发布部分1.3 generation。

本阶段已交付locality wire、精确shape、plan验证、verified run cursor、共享sort重构及locality typed
多run/多pass入口，但不解除ADR-0303的format 1.3硬闸。模型训练/assignment pass、双数据发射及组合
故障矩阵完成后才能进入下一激活阶段。

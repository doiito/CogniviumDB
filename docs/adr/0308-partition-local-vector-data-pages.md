# ADR 0308：分区局部向量双表示数据页

- 状态：Accepted；page/file wire、精确计划、流式writer、顺序语义readback及locality双表示source已实现，组合producer继续推进
- 日期：2026-09-28
- 关联：ADR-0298、ADR-0303、ADR-0304、ADR-0305、ADR-0307

## 问题

format 1.3需要把FP32 authority与量化候选码按
`(tenant, partition ordinal, locality key, resource ID)`连续落盘。纯HDD查询必须先以tenant/安全域和粗分区
裁剪，再用连续extent扫描量化码，最后只读取候选对应的FP32页精确重排。若沿用resource-ID主序文件，
每个partition会退化为大量随机读取；若让FP32和量化页强行采用相同物理页边界，又会因记录宽度不同浪费
空间或改变逻辑记录对齐。

数据writer还必须在单次顺序遍历中产生partition-directory范围和point-route locator，不能发布后再对完整
FP32文件做一次无界反向扫描。页格式必须独立于具体量化算法和压缩实现，并能在x86-64/ARM64互换。

## 决策

### 双文件、共同逻辑顺序、独立页边界

定义同一通用`partition_data`格式的两个representation：

- `Fp32Authority`：每条表示固定为`dimension × 4`字节little-endian FP32 bits；
- `QuantizedCandidate`：每条表示固定宽度由已验证量化模型声明，payload语义仍归该provider所有。

两个文件接收完全相同的typed locality顺序和record count，但各自按目标decoded payload独立封页。每个页只
属于一个tenant和partition，绝不跨边界；因此同一partition在每个文件中均为一个连续range，但两文件的
page count和offset可以不同。partition-directory显式保存两份range，不能用行号或相同页号推导另一文件。

### 文件与页身份

文件使用固定256字节little-endian header，绑定representation、dimension、固定representation bytes、
partition count、目标/最大页大小、record/page/tenant/非空partition计数、完整文件长度、partition model
文件摘要、representation model摘要、locality layout摘要及完整page-region BLAKE3。header CRC覆盖全部字段和
全零reserved；空文件有唯一表示。

解码身份还携带1～4096的最大解压倍率；它与decoded payload绝对上限同时生效，不能由调用方隐式选择。

page由固定前缀加tenant、首末完整`(locality key, resource ID)`fence组成，记录：

- header/page总长度、codec ID/version、partition ordinal、record count和first record ordinal；
- decoded/encoded payload长度、next page offset；
- decoded payload CRC、encoded payload CRC、header CRC。

decoded payload逐条编码`locality key[16] || resource_id_bytes:u32 || source_commit:u64 ||
representation[fixed] || resource_id UTF-8`。page CRC保护record边界和全部表示字节；decoder同时验证typed ID、
固定宽度、有限FP32、严格tuple顺序、header fence、partition边界及规范Raw回退。量化provider在页codec解压和
外层完整性验证后再解释representation bytes。

### 页大小、压缩与HDD顺序性

默认decoded payload保持64 KiB，可配置范围16 KiB～4 MiB以兼容现有页合同；交互HDD profile的推荐门禁为
16～64 KiB。若单条记录超过目标但不超过正式最大页计划，则独占一页。页先在有界decoded buffer中形成，
再通过共享`PageCodecRuntime`选择Raw/LZ4/Zstandard；codec最坏输出和session内存必须在首写前准入，只有压缩
后总读取成本确实下降时才采用压缩，否则规范回退Raw。任何解压都先验证声明尺寸和膨胀上限。

连续扫描层可在不改变逻辑页的情况下把相邻offset合并为256 KiB起的extent，并受I/O、内存与deadline预算
限制。页大小和extent大小是两个独立参数，不把4 MiB固定成一次HDD点读。

### 单遍派生索引

FP32 writer每完成一页即产生不可变`PartitionPageObservation`：tenant/partition、offset/bytes、record count、
首个页CRC及页内每条Resource ID的record ordinal。组合emitter用它：

1. 聚合当前tenant/partition连续页为`PartitionDirectoryRecord`的FP32 range；
2. 产生`PointRouteRecord`，locator绑定FP32 page offset/bytes、ordinal和page-header CRC；
3. 更新跨文件locality-layout digest。

量化writer产生相同partition边界观察但不产生point locator；组合层要求两份partition key集合和每个range
record count完全一致，再补齐directory的quant range。观察者错误使整个私有generation失败，不返回部分
summary。

### 计划与校验

`PartitionDataBuildShape`由可重放locality source、representation宽度、真实partition边界与同record ID
模拟同一封页/codec决策，得到精确page count、page-region bytes/digest及有界writer峰值；所有乘加使用
checked算术。writer逐条复核shape并在finish要求精确
record/tenant/partition计数。final写后按物理offset顺序完成header、全部page CRC、page-region摘要、全局tuple
顺序与partition连续性scrub；FP32再与point-route逐条反向交叉，两个文件与partition-directory进行record
count/range/首页CRC双向证明后才能标记`FullArtifact`。

## 激活与未完成边界

本ADR不宣称当前已具备format 1.3。通用wire、精确plan、双表示文件writer、顺序reader、locality-run FP32
adapter以及ADR-0309固定宽量化表示端口已经完成；ADR-0311/0312又完成双writer组合、directory/point-route
有界派生和全workspace调用故障矩阵。后续顺序为：模型final、发布后跨文件scrub、查询extent扫描和持久HDD
性能门禁。
在这些项目全部完成前，ADR-0303版本硬闸继续拒绝1.3发布。

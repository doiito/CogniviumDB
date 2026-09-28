# ADR 0327：Format 1.3 来源绑定的键形状投影

- 状态：Accepted
- 日期：2026-09-28
- 关联：ADR-0095、ADR-0321、ADR-0326

## 问题

Format 1.3 在读取构建来源前必须冻结内存、scratch、最终文件和同时占盘上界。现有保守计划只能从
`ExternalBuildSourceShape`得到记录数和输入内存字节，因而把每个tenant和Resource ID都按协议允许的4 KiB计算。
默认64 KiB Point Route节点在这个假设下只能证明很小的fanout；百万记录即使实际键只有几十字节，也会在准入阶段
被判定超过八层树高。把节点增大到4 MiB会放大最终route文件和HDD节点读取，不是合理修复。

Engine已经为External Provider执行受治理、常量空间的权威来源shape pass，并支持来源绑定的
`ExternalBuildProjection`。分页向量此前没有利用该机制，导致规划精度与实际数据形状脱节。

## 决策

### Provider-neutral 键边界

在通用`ExternalBuildProjection`中增加四个来源维度：tenant总字节、Resource ID总字节、最大tenant字节和最大
Resource ID字节。它们是所有`IndexDelta`来源共有的输入事实，不承载向量私有语义。通用校验要求：

- 空来源的四项必须全为零；非空来源的总量和最大值必须非零；
- 最大值不能超过对应总量，两项总字节不能超过已绑定的source bytes；
- Provider、config、snapshot、count、bytes及projection digest继续使用既有绑定规则。

已有全文和图分析profiler同时产生这些字段，避免SPI出现“只有向量才填写”的不确定合同。

### 分页向量 profiler

分页向量Provider提供常量空间profiler。每次观察只保留计数、键边界、规范编码上界和BLAKE3状态；不保留向量集合。
摘要覆盖影响向量制品的commit、tenant、Resource ID、操作类型和逐个FP32 bit。Projection的primary shape表示进入
首轮run之前的非Noop记录上界：记录数、规范run record payload总量、最大record和单批临时内存；auxiliary保持空。

Profiler内存合同覆盖一个向量的规范化scratch。Engine在既有权威shape pass中生成projection，不增加第三次全库扫描，
也不在容量准入前写临时文件。

### Projection-aware 计划

Format 1.3有projection时，所有前置上界必须来自同一份证明：

1. source spill/merge使用primary record/payload和真实键边界计算run与页包络；
2. locality sort使用tenant/Resource ID总字节与最大tuple；
3. Point Route和Partition Directory使用真实最大键长计算fanout、树高和内存；
4. FP32/quantized data使用键总量、最大键长和表示宽度计算最坏页面包络；
5. 模型训练仍按输入记录上界收费，不从键长度推导较弱的训练上界。

缺少projection时继续使用4 KiB键的保守计划并允许失败关闭；不得为通过规模测试静默采用经验平均长度。Projection
不是降低配置中的业务记录上限，只是把本次不可变来源的实际shape变成可复核证明。

### 构建期复核

Builder从`IndexDeltaSource::projection()`取得冻结证明，并用与profile pass相同的observer在真实消费过程中重算完整
projection。摘要、记录/字节、键边界或primary shape任一不同，构建失败且不得发布generation。Builder还必须用
projection-aware纯函数重算`ExternalBuildPlan`；调用方不能提交与projection不一致的较小计划。

所有实际chunk、workspace和final writer硬帽继续独立执行，因此伪造或过时projection不能造成未收费内存/磁盘增长。

## 验收

- 百万条固定短键在默认64 KiB route/directory节点下可在读取构建来源前得到有限计划；
- 无projection的同shape仍走4 KiB最坏键，不以测试特例绕过合同；
- projection字段少一、摘要变化、向量bit变化、键长度增长及profile/build来源顺序变化全部失败关闭且不发布；
- 空来源、Noop、Delete、重复更新及多tenant保持确定语义；
- Engine真实Provider构建证明profiler由受治理shape pass调用；
- strict Clippy、完整Provider测试、百万级RSS门禁以及x86-64/ARM64格式门禁保持通过。

## 结果

该设计消除“协议最大键长度乘以百万记录”造成的虚假拒绝，同时没有把平均值或测试常量写入生产计划。新增复杂度集中在
通用projection字段、独立向量profiler和纯计划函数，查询格式、六文件wire及算法SPI不受影响。

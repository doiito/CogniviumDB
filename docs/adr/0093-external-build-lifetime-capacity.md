# ADR-0093：External构建生命周期容量合同

- 状态：Accepted；按顺序实施
- 日期：2026-09-12
- 关联：ADR-0074、ADR-0083、ADR-0090、ADR-0092

## 问题

`ExternalBuildPlan`分别冻结scratch与final硬帽，Local Artifact Store却用两者之和做整段任务容量预留。这个和式只有在两个硬帽可能同时达到时才是必要上界；它没有表达spill、merge和final阶段的文件生命周期。ADR-0092的1m分页全文Raw单样本因此预留46.62 GiB，而实际scratch峰值为972.02 MiB、final为562.41 MiB、process storage write约2.19 GiB。该差异不允许直接按实测比例调低硬帽，因为偏斜文本、不同codec和失败点可能改变各阶段形状。

HDD设计要求`required_free`覆盖所有已接纳且可同时占盘任务的未完成输出与临时文件，并按物理设备共享预留；它不要求把生命周期互斥的两个最大值相加。容量优化必须继续在创建staging及消费source前完成，执行期越界失败关闭且不发布。

## 决策

通用`ExternalBuildPlan`新增`maximum_workspace_bytes`。三个容量字段职责分离：

- `maximum_scratch_bytes`：任意时刻仍被workspace拥有的scratch实际字节硬帽；
- `maximum_final_bytes`：全部final emitter声明与实际输出的累计硬帽；
- `maximum_workspace_bytes`：任意时刻`current scratch + cumulative declared final`的并发占盘硬帽，也是Store在同device identity上预留的任务字节数，不包含Manifest与紧急余量。

计划验证要求workspace上界不小于scratch或final单项，且不大于两者checked和。Store在创建staging前预留`maximum_workspace_bytes + Manifest envelope`；每次scratch/final写入前以emitter最大字节而非事后实际字节检查并发上界。错误、panic和成功均由同一RAII permit释放。Provider、Store和测试替身都不得把字段解释为累计I/O量。

第一步仅建立合同：既有Provider使用`scratch + final`，保持容量行为不变，并增加低于任一单项、算术溢出、scratch存在时final越界、final存在时scratch越界、容量拒绝不消费source及并发预留释放测试。

第二步由分页全文Provider声明阶段形状。只有能从冻结source/Analyzer输出合同证明以下上界时才能收紧：

```text
workspace_peak = max(
  initial_and_merge_scratch,
  data_run + directory_build_scratch,
  data_run + directory_run + declared_data_final,
  directory_run + declared_data_final + declared_directory_final,
  all_final
)
```

producer在每个source handle不再使用后尽早删除对应scratch；删除失败立即终止且不发布。计划器和builder用同一纯函数重算阶段上界，不能由调用方注入更小值。Analyzer输出形状必须由版本化SPI给出并在构建时复核；在该合同落地前保持现有膨胀上界，不按1m单一样本缩放。

## 指标与门禁

设备容量快照继续报告本次最后请求和全局峰值；External receipt另报告scratch与final事实。后续增加workspace计划上界与实际并发峰值，区分容量计划精度和累计写放大。

实现门禁包括：全工作区测试、strict Clippy、production build、正式文档中立性、每文件少于3,000行；x86-64与ARM64都执行相同checked整数和字节格式测试。第二步收紧后重跑clean-tree 1m与偏斜/长文本样本，要求结果、三文件字节、CRC、receipt和错误边界不变，且新的预留仍不低于观测并发峰值。物理HDD cold/warm 30样本及两种原生架构性能仍独立裁决；本ADR不授权默认压缩、`io_uring`、Direct I/O或新的SIMD实现。

## 不采用

- 不用实际输出大小事后补做准入；并发任务可能已经耗尽设备。
- 不把scratch和final取简单最大值；final写入时仍可能持有必要scratch。
- 不用历史平均值或百分位代替单任务硬上界。
- 不降低Manifest、旧generation、WAL/Outbox、备份和紧急余量的独立预留。

## 实施记录

- 2026-09-12：完成第一步。通用计划新增独立workspace上界，Local Store改用该值做设备预留，并在scratch/final每次写入前按emitter声明上界检查同时占盘量；低于单项、超过checked和及算术溢出均在staging前拒绝。
- 成功收据新增实际workspace并发峰值并进入Runtime最大值指标；定向测试覆盖scratch与final共存越界、无可见generation、staging清理、capacity permit归零，以及Store最后请求严格等于workspace计划加Manifest envelope。分页全文和分页向量本轮仍声明两个单项之和，容量行为尚未收紧；第二步保持开放。
- ADR-0094的100k×30报告为第二步提供了180个实际峰值样本：重复分布Raw计划4.72 GiB、实际均值116.01 MiB，约41.7倍；多样分布Raw计划5.03 GiB、实际均值183.58 MiB，约28.0倍。该证据确认优化价值，但样本最大值不是任意Analyzer的数学上界，不能直接作为新准入值；输出shape合同仍是收紧前提。
- 2026-09-13：ADR-0095完成第二步的通用profile/Projection SPI和分页全文生命周期计划。Engine权威shape pass生成Provider绑定证明，Runtime在容量准入前验证，builder在发布前重算摘要与展开上界；其他Provider未提供Projection时继续使用第一步保守计划。

# ADR 0302：PointRoute生产构建内核与组合计划

- 状态：Accepted；本ADR定义的独立内核随实现同步交付
- 日期：2026-09-28
- 关联：ADR-0298、ADR-0299、ADR-0300、ADR-0301

## 问题

PointRoute已有格式、流式writer、受治理External Sort和Store-owned seekable scratch，但测试中的组合
producer仍自行拼接这些部件。若format 1.3直接复制这段流程，容易遗漏空输入、外排final run与tree
scratch同时存活的容量、结构scrub、输入run回收和实际峰值收据，也会使第二外排逻辑散落进分页向量
Provider主文件。

此外，仅有`PointRouteBuildShape`不足以冻结External Sort：树计划只需要记录数和最大键长，排序计划还
需要tenant/Resource ID总字节。生产shape pass不得保存全量key，也不得以最大值乘记录数冒充精确输入
合同。

## 决策

新增独立`point_route/pipeline.rs`，它只负责一份PointRoute制品的计划与scratch构建，不理解partition
算法、量化算法或Engine状态。

前置shape使用常量空间`PointRoutePipelineShape`，精确累计记录数、tenant总字节、Resource ID总字节、
二者独立最大值及同一record上的tuple最大值。独立最大值用于树的最坏entry，tuple最大值用于排序器的
精确source合同，不能把两个可能来自不同record的最大值相加。它可确定性派生：

- PointRoute tree shape；
- tuple wire的精确key总字节和最大字节；
- 固定48字节value总量；
- 规范`SortPlan`和`PointRouteBuildPlan`。

`PointRoutePipelinePlan`同时冻结两份子计划、组合scratch峰值、文件数、final上界和操作内存。组合容量
按真实生命周期计算：排序阶段为`sort.maximum_scratch_bytes`；tree阶段为最终run与tree scratch之和；
final copy阶段为tree scratch与final tree之和。不得简单忽略input+output，也不得把所有互斥阶段全部
相加制造无界保守值。

排序策略固定要求`DuplicatePolicy::Reject`和Raw run。压缩run在通用reader公开等价的block framing和
PointRoute corruption矩阵前不能进入该内核。

## 构建状态机

`build_point_route_scratch`执行以下不可跳过的顺序：

1. 重算并核对完整pipeline plan，随后消费一次typed source；
2. 通过受治理workspace完成有界spill和固定fan-in归并；
3. 用最终run cursor驱动正式tree writer；空输入使用同一writer产生唯一256字节空树，不制造虚假run；
4. Store完成seekable scratch强摘要后，以range source打开并执行完整structural scrub；
5. scrub报告与writer summary逐字段一致后删除最终sort run；
6. 返回仍由workspace拥有的tree scratch及类型化收据。

调用者随后负责FP32双向merge equality、verified final copy、final重开验证及原子发布。内核返回的证明
明确命名为Structural，不得声明`FullArtifact`。任一错误保留在Store staging作用域，由已有失败原子性
协议统一回收；成功路径不得遗留sort scratch。

## 模块与性能边界

- `point_route/pipeline.rs`：shape、组合计划、生命周期编排和收据；
- `point_route/sort.rs`：opaque run spill/merge；
- `point_route/external.rs`：唯一tuple/value wire定义；
- `point_route/writer.rs`与`scrub.rs`：树格式写入与结构证明。

常驻工作集由一个sort chunk、fan-in readers/heap、每层一个tree frontier、单node解码与64 KiB readback
窗口界定。中间run只执行通用完整性扫描，最终run在tree cursor中逐条执行typed规范解码。所有I/O继续
经过`ArtifactBuildWorkspace`和`ArtifactByteSource`，内核不取得路径或裸文件。

## 门禁

- shape累加、wire公式、空输入和checked overflow必须有直接测试；
- 计划任一字段篡改必须在source首读和workspace I/O前拒绝；
- 强制多run、多pass时，实际scratch字节/条目不得超过组合计划；
- 成功后workspace中只保留一份已scrub的tree scratch；
- 10,000条持久工作区E2E必须完成scratch scrub、final copy、重开scrub、发布和查询；
- strict Clippy、x86-64测试、ARM64交叉编译、单文件3,000行及正式文档检查保持硬门禁。

## 结果与边界

format 1.3可以复用一个计划先行、失败关闭且可计量的生产内核，不再复制测试编排。该内核只关闭
PointRoute自身的构建边界；partition-local FP32数据、partition directory、assignment重算、FP32双向
证明和完整format 1.3原子producer仍是后续组合层职责。

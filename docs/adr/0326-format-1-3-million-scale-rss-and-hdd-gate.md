# ADR 0326：Format 1.3 百万规模 RSS 与持久介质门禁

- 状态：Accepted
- 日期：2026-09-28
- 依赖：ADR-0315、ADR-0319、ADR-0321、ADR-0325

## 背景

小数据功能、故障与格式变异门禁不能证明format 1.3在百万向量上仍保持External流式内存边界，也不能给出六文件构建、
FullArtifact打开和分区查询在真实持久介质上的I/O放大。历史paged-vector性能入口曾覆盖1.0～1.2精确/量化布局，
这些入口已随旧格式删除且其结果不得外推到1.3的双模型训练、locality sort、六文件派生、打开时完整scrub和partition query。

进程内读取`VmHWM`也不能作为独立case的RSS证据：高水位不会下降，会被先前测试和其他codec case污染。因此规模门禁必须
把构建和打开/查询放进独立子进程，并把逻辑内存账本、进程RSS、workspace、系统I/O和块设备I/O同时记录。

## 决策

新增独立、默认ignored的format 1.3 scale测试，分为两个不混淆的验证等级：

1. `persistent-scale`在非tmpfs路径运行，正式形状至少为1,000,000条、64维、256 partitions、100,000训练样本和30条
   查询。它关闭O(1)输入生成、受限External run/merge、六文件发布、重启FullArtifact open、查询正确性、资源归零和进程RSS
   上界；虚拟盘或缓存命中不产生物理HDD结论。
2. `physical-hdd-candidate`额外要求可追溯的rotational叶设备、独占主机、明确`cold|warm`缓存协议、非零叶设备sector计数、
   clean tree及正式形状。任一条件缺失时报告列出拒绝原因；显式请求认证时测试失败，禁止降级成“通过”。
3. 父测试只负责拓扑、子进程编排、报告聚合与认证裁决。build child使用生成式`IndexDeltaSource`，不构造全量`Vec`；先冻结
   `ExternalBuildPlan`，再执行正式Runtime内存准入和Store原子发布。query child从已发布Manifest重开，完成FullArtifact证明后
   运行固定查询集并复核自身精确命中、稳定结果摘要、候选/I/O预算和全部资源释放。
4. build/open-query各自从新进程基线开始记录wall、线程/进程CPU、minor/major fault、`VmRSS`、`VmHWM`、`/proc/self/io`；
   同时记录plan peak、Runtime实际peak、六文件字节、workspace peak/read/write/calls、DeviceIoGovernor服务/等待/容量及叶设备
   sectors。RSS硬闸使用显式绝对上限并要求Runtime实际peak不超过plan；不得以估算值替代进程HWM。
5. 默认正式配置验证当前生产默认算法，不在基准中私自降低partition/training形状。可通过环境变量缩小为smoke，但报告必须
   标记`smoke-only`且不能关闭百万门禁。压缩、partition或quantization变更必须生成新报告，旧结果不能继承。

## 正确性和性能不变量

- source shape用一个固定宽度代表记录的精确内存计数乘以数量，checked arithmetic失败关闭；生成器逐ordinal复现同一记录；
- receipt必须等于输入/输出记录数、产生真实多run/merge和恰好六个final，usage不超过冻结plan且scratch全部回收；
- 发布后Store无私有staging，Runtime、query memory和device capacity reservation归零；
- query向量取自已存在且唯一的记录，自身必须以FP32精确最高分进入结果；跨重开结果摘要一致；
- 报告保存原始样本而不仅是P50/P95/P99；单次百万build只能关闭容量/RSS合同，不能伪装成构建延迟分布。

## 模块边界

规模生成器、子进程协议、`/proc`采样、拓扑裁决和报告schema位于独立integration test文件，不进入生产provider。共通的
block topology、process I/O、distribution和报告写入继续复用`cognivium-testkit`；若后续多个系统需要进程隔离采样，再把
稳定部分下沉共通模块，当前不为单个调用提前扩张公共API。

## 验收与未覆盖项

- smoke先证明编排、schema、正确性和失败关闭；随后在本机持久卷运行正式百万形状并保存报告；
- 物理HDD cold/warm、构建与查询/备份干扰各自需要独立报告，至少30个查询样本；
- x86-64与ARM64分别生成原生报告，交叉编译不能替代RSS、CPU或介质测量；
- 门禁不主动drop全局page cache，不执行未授权的设备写缓存变更；无法控制缓存时必须标为uncontrolled并拒绝物理认证。

# ADR-0101：External构建耐久I/O长尾归因

- 状态：Accepted；实现与smoke完成，clean-tree复测待执行
- 日期：2026-09-13
- 关联：ADR-0048、ADR-0059、ADR-0083、ADR-0094、ADR-0100

## 问题

ADR-0100两轮clean-tree虚拟ext4开关消融均通过CPU单项门槛，但wall组合门禁失败。第二轮逐Provider阶段证据把最大长尾部分定位到`final_emit_verify_retire`，另一处长尾位于Provider返回后的Store Manifest发布区间；仍无法区分数据读写、文件同步、目录同步/rename、governor排队和宿主设备停顿。

在没有该证据前引入scratch压缩、额外SIMD、Direct I/O或`io_uring`都缺少因果依据。新增逐文件计时器也会重复生产路径已有的资源治理，增加热路径成本和指标分裂风险。

## 现有权威能力

`DeviceIoGovernor`已经按I/O class原子累计：

- data/metadata admission、完成、失败与取消次数；
- admitted/completed bytes；
- queue wait和service微秒；
- inflight及峰值。

本地Artifact Store的scratch/final流式读写、文件`sync_all`、Manifest写入、staging目录同步、rename和父目录同步都必须经过同一个governor。其service时间覆盖操作获得permit至显式完成的区间，metadata请求以零字节和独立调用数表达。该账本是通用生产能力，不新增分页全文专用Store接口。

## 决策

扩展ADR-0100的测试专用消融报告，不修改生产Store或governor：

1. 每个enabled/disabled构建使用独立governor，构建结束保存完整`DeviceIoSnapshot`；
2. 报告按样本保存实际使用class的data/metadata调用、完成字节、wait/service微秒，并生成service P50/P95/P99；
3. 每个enabled样本保留External wall、Provider total/六阶段和governor service，可按相同ordinal关联；
4. 硬断言两侧I/O class、data/metadata调用和完成字节逐对相同，所有失败/取消/排队拒绝为零，capacity与inflight归零；service时间是性能观测值，不加入输出身份相等；
5. 计算`outside_provider_micros = external_wall - provider_total`和`unaccounted_micros = external_wall - governor_service`时只做饱和减法，明确重叠边界，不能把两者相加冒充不重叠分解。

## 裁决规则

- ADR-0100原1% wall/CPU组合门禁保持不变，I/O归因不能将失败改写为通过；
- 若长尾伴随governor service增长且CPU稳定，优先在指定物理介质复测durability和队列，不做CPU/SIMD优化；
- 若wait增长，先验证并发class/workload调度；当前单任务wait应接近零；
- 若Provider的source/layout阶段增长而service稳定，再评估数据结构、批处理或已注册的跨架构SIMD算法；
- 只有物理HDD上data/metadata service分项、冷热状态、干扰和队列深度证据证明收益，才允许设计Direct I/O或`io_uring`候选；必须保留同步fallback和x86-64/ARM64同格式硬门禁。

本ADR只增强测试证据，不改变持久格式、durability、默认codec、I/O调度、公开SPI或生产计量开销。

## 实现结果

消融报告现逐侧保存完整`DeviceIoSnapshot`及service/wait分布，enabled侧以相同ordinal关联External wall、Provider total、final阶段和governor service。输出身份增加按I/O class去除时间字段后的结构账本，保证enabled/disabled逐次data/metadata调用、admitted/completed字节及错误计数完全相同；capacity、queue和inflight结束状态另行失败关闭。

持久ext4的2对smoke每次得到1,941个data请求、35个metadata请求和105,558,123 completed bytes，两侧身份相同且wait、失败、取消、拒绝、inflight与capacity残留均为零。该smoke只验证报告合同，不构成性能裁决；需从clean implementation revision执行默认30对并保留通过或失败报告。

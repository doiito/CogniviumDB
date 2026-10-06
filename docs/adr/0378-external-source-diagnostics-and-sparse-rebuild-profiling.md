# ADR 0378：外部构建源诊断与稀疏重建性能验证

- 状态：Accepted / design only
- 日期：2026-10-06
- 关联：ADR-0377；两轮真实模型、父预算、可扩展索引SPI

## 实证及本次计划

35319817通过主库494项、soak 66项及静态/交叉检查，真实模型65窗口却在第64窗口head 1495
构建第二个稀疏generation时超时。保存了before-sparse-build-64完整备份及失败库。
总试验191.02秒，不能把整个时间归因给本次构建，也不能从逻辑内存峰值推断RSS。
源码可见generation逐条embed，在线mutation已有embed_batch；先补充测量，再决定优化算法。

顺序：设计→有界通用观测与独立备份重建夹具→当前实现复现/阶段计数→据测量补充优化设计
→实现→同期限同父预算A/B及完整65窗口/恢复/质量回归。不得先调大60秒期限或缩小窗口数。

## 通用诊断模块

在index-runtime添加ObservedSource装饰器，完整转发IndexDeltaSource的shape/projection及所有typed pull。
每次pull以Instant计时；只累积调用数、成功产生记录数、错误数、deadline错误数、pull总时长/最大时长。
统计保存在构建栈上，不进行逐记录原子操作/日志/分配；在外层build成功或错误返回时一次合并既有
ExternalBuildMetrics。成功收据的source_records语义保持不变，失败前进度另计，不能充当已发布记录。
无正文、ID、向量、路径或任意provider错误消息，公开指标仅整数；没有last-error竞争覆盖语义。
工作预算、截止时间、错误码和迭代顺序原样转发，不预读、不重试，也不吞掉错误。

可通过失败前后的counter差分区分“source返回deadline”与“source已完成后构建失败”；
pull耗时包含该调用内部工作，不自动等于纯模型时间。构建总时间减pull时间仅是其余阶段合计。
采样额外成本须单独测量；在没有对照数据前不宣称零开销或性能提升。

## 固定快照复现夹具

新ignored真实模型测试要求显式离线资产、持久目录和绝对备份路径；读取并验证备份后，
使用已有seed_verified_snapshot创建独立副本，不原地打开或改写原失败证据。
复用68窗口计划和原RuntimeConfig，以相同provider/model/pipeline及4 GiB父池加载副本。
严格检查head 1495、旧稀疏generation及公开完整验证，然后调用公开build_index_generation。
输出本次构建耗时、外部build和推理池固定计数前后值，不输出业务数据；
失败副本保留，错误继续传播。成功仅表示重建专项，不代替激活/六前缀/完整两轮恢复。

## 门禁和模块边界

装饰器独立模块及单元测试覆盖generic/sparse/graph typed来源、None、源错误/期限错误、
shape/projection透传和无预读；指标覆盖失败进度不混入成功收据、计数饱和与并发聚合。
原index-runtime、API指标合同、完整主库、严格Clippy及ARM64交叉重验；各文件低于3,000行。
后续批量优化若采用，必须显式证明输入、输出、模型scratch与外排缓冲共存的父预算上界、
batch/单条数值一致性与deadline/错误路径；不可直接按模型最大batch值无条件预分配。

物理HDD、原生ARM64、长稳、完整profile和端到端检索预算仍为独立未关闭要求。

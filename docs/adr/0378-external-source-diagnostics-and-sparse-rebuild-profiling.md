# ADR 0378：外部构建源诊断与稀疏重建性能验证

- 状态：Partial / diagnostics and bounded batch source implemented; acceptance pending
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

装饰器独立模块及单元测试覆盖SPI现有generic/sparse来源（图由generic delta承载）、None、源错误/期限错误、
shape/projection透传和无预读；指标覆盖失败进度不混入成功收据、计数饱和与并发聚合。
原index-runtime、API指标合同、完整主库、严格Clippy及ARM64交叉重验；各文件低于3,000行。
后续批量优化若采用，必须显式证明输入、输出、模型scratch与外排缓冲共存的父预算上界、
batch/单条数值一致性与deadline/错误路径；不可直接按模型最大batch值无条件预分配。

物理HDD、原生ARM64、长稳、完整profile和端到端检索预算仍为独立未关闭要求。

## 测量后优化决定：有界流式批推理

同一备份复现：构建60.027秒失败，source pull 238次、完成237/256条、source deadline错误1次；
pull累计59.515秒（约99.15%构建时间），模型session获取238次且无排队/准入拒绝。
失败副本保留为adr-0378/real-model/.tmpTnneiW，首轮夹具JSON字节顺序断言错误单独保留。
优先优化generation的逐条推理，不先改外排、压缩、I/O backend或模型线程数。

新增learned_sparse/generation_source.rs：按模型允许的batch上限及不可变source shape生成有界计划，
每批最多B条，复用claim_search_text、身份/稀疏输出验证和现有embed_batch，不一次收集整个库。
计划以producer.estimate_memory（最大token padding）覆盖模型transient/output，
再叠加批内Claim引用、请求、文本、key/commit、结果容器及一条返回值的共存上界。
当前source仅预留maximum_record_bytes，未显式计入模型transient；本次必须修复这一准入缺口。
从模型最大batch向1选择满足generation子池硬上限的最大静态B，checked arithmetic溢出直接拒绝；
父池实际reserve失败仍失败关闭，不修改父池/模型预留，不把可用内存猜测作为准入成功。
预留覆盖整次源生命周期，provider外排按原规则另行向同一父池准入；两者不得互相借用未经预留的额度。

next_sparse先检查原绝对deadline；只有上一批完全消费后才构造下一批。全部输出的数量、身份、稀疏条目、
source_commit/key映射检查完成后才发布本批，错误不暴露半批，不重复消费输入或重新发起模型调用。
batch大小是内存与性能策略，不改变Claim文本、角色、pipeline/model、索引格式或workload数量。
保留scalar/batch差异验证：独立参考生产者要求相同顺序/条目，真实模型要求相同support及已有数值容差。

先用计数生产者验证N条只调用ceil(N/B)次、尾批、空源、不合格Claim、非法文本/身份/长度、预算及错误归还；
以同一备份、60秒/4 GiB进行新旧对比。只有固定快照和原65窗口都通过，才能关闭本次构建超时门禁。
独立模型质量、原生动态内存RSS及真实HDD吞吐仍不能由逻辑预留或一次时间对比替代。

# ADR 0381：受治理的文档稀疏值复用

- 状态：Partial / implemented; enabled fixed-backup and 65-window gates passed, full-combination and nonfunctional gates open
- 日期：2026-10-06
- 前置：ADR-0380同次构建阶段实测；查询工作预算和共享父内存约束不变

## 证据与选择

1a2060bb固定备份重建60.928秒失败，完成240/256条；31次forward中最后一次期限失败。
forward累计52.493秒，占source 58.079秒的约90.4%；postprocess 5.469秒，
preparation 0.111秒，admission 125微秒。输入248条（含失败批），有效/padded tokens为29,556/30,816。
因此不能期待只改分词、压缩、外排或后处理SIMD关闭主要成本。

当前在线apply/catch-up与generation会对相同文档文本再次推理。已有分页稀疏文档目录保存
key/commit/nnz/digest，实际权重位于term postings，且不保存原推理usage。
直接把它当作完整SparseEmbedding点读接口既不成立，也不能伪造token_count；
持久值投影/导出可另行设计，但不是这次未经验证的快捷路径。

本次选可选的、有界、进程内文档结果复用，复用共通BoundedCache的父预算、LRU、pin与并发装载治理。
不建立第二套缓存容器，不改索引/数据库格式，不增加全库常驻副本或新的磁盘兼容分支。
这减少已计算值的重复推理，不降低首次全冷模型推理成本；冷cache不能保证任意数据规模60秒完成。

## 模块及语义

新增独立backend-neutral learned-sparse-cache crate，只依赖common/index-api、摘要与序列化组件；
它提供SparseEmbeddingProducer装饰器和强类型配置/指标，不依赖Engine、存储、native adapter。
Engine runtime负责共享父池子域接线，原producer仍提供真实四阶段执行指标。
配置显式选择文档复用，默认关闭；仅在该producer允许重复使用文档投影的调用语义下启用。
先对固定离线推理生产者验收，不把任意有状态/随机/远程生产者自动视为可缓存。

实现前细化：SPI增加默认false的supports_document_reuse能力声明；只有显式承诺
同identity/limits下Document输出可按既有数值合同复用的producer才允许开启装饰器。
该声明不承诺不同batch的浮点逐bit一致；真实模型仍必须保持既有支持集和2e-4数值门槛。
装饰器关闭时直接委托且不分配cache；启用时在clone绑定identity与建立缓存控制对象之前
从同一child预留owner/控制对象额度，resident entries继续共享该child，不另增父预算。
模块指标区分有效文档命中/未命中/摘要碰撞/内部错误与共通cache的原始LRU统计，
后者的get_or_load内部lookup不能冒充业务命中。

仅Document参与复用，Query始终委托原producer，不破坏现有query原生调用证明和session公平准入。
实例绑定不可变完整model identity、pipeline和limits；不跨producer实例或重开保留值。
每次调用复核绑定，漂移失败关闭。key为域分离摘要(role、长度、UTF-8原文)，
命中还必须逐字节比较完整原文及完整输出identity/limits，摘要碰撞不能返回另一输入结果。
相同内容在不同Claim中的复用只得到相同输入的模型投影，不替代tenant ACL、authority或commit复核。
Cache不是事实来源；删除/状态变化不会重新暴露Claim，下一次文本变化自然miss。
保留完整embedding及原usage，不伪造新推理或token计数；输出仍是独立owned值。

批处理按原顺序返回，命中直接复核/克隆，miss保留相对顺序并调用原有有界embed_batch。
空/非法批或超长输入仍委托原producer的既有准入错误，不把cache变成绕过验证的入口。
错误不返回半批；完整模型批输出校验后才能进入cache。命中必须扣相同nnz工作额度并检查同一绝对deadline，
不能因免forward绕过预算。首次版本不增加single-flight等待队列；并发冷miss允许重复计算，
模型仍受原session池治理。共通cache的重复插入只保留一个受计费值，native调用不持cache锁。

## 内存、失败与失效

独立document_reuse配置至少含maximum_entries和memory_hard_bytes，零/零为关闭，半关闭或溢出拒绝。
配置在目录副作用前静态验证，child来自同一ResourceGovernor父池；不提高4 GiB父预算或3 GiB模型预留。
首个实验臂明确使用4,096项/64 MiB上限；这是可调上限，不预占整块值空间。
原始文本、identity字符串、entries的克隆容量、容器/控制对象以及共通LRU节点都在复制前预留。
装饰器estimate_memory增加有界批slot/索引/请求容器，底层模型全batch的transient/output估计仍保留；
cache resident与调用方输出同时计费，不将持久cache所有权错误缩减为一次调用的临时内存。

插入复用get_or_load，但loader只做已验证值的有界复制，不再次推理。cache容量不足/全部pin时
返回原已计算结果，不能把非权威cache的准入失败升级为业务失败或多调用一次模型。
不忽略模型、工作额度或deadline错误。内部cache操作失败需有固定计数并绕开复用，不能返回未验证值。
Debug和metrics只显示数量/字节，不显示原文、向量、tenant、摘要key或provider错误消息。
关闭/清理/运行时drop释放拥有的cache；外部短暂pin必须保留原reservation直到最后owner归还。

## 验证与默认策略决策

先测试计数producer的miss/hit、混合batch顺序、Document/Query隔离、全文不等/摘要碰撞、identity漂移、
非法输出、同deadline/nnz额度、单字节预算边界、父池竞争、LRU/pin/并发重复插入及最后owner归还。
对照关闭/启用两臂，验证所有公开输出和usage、namespace/authority/索引水位不变；
真实模型允许的既有single/batch数值容差不得放宽，支持集仍须一致。

固定快照A/B只允许document_reuse配置不同，其配置摘要明确不同，不能谎称同一完整配置；
数据、model/pipeline、provider、256条、60秒和4 GiB均不变。报告冷/暖命中、forward次数、
wall time和父池逻辑峰值；随后验证原65窗口/六前缀、两轮恢复及真实模型/HTTP与软件组合。
启用后仍须全冷/驱逐/关闭退化路径，不把warm-cache速度宣称为首次构建SLA。
默认启用/部署样例策略须在上述证据后另行决定；本设计不自行把生产profile改成可执行，execution_ready=false。
原生ARM64、物理HDD、RSS/P99、领域质量、覆盖引导fuzz与长稳继续是独立门禁。

## 实验偏差与后续准入

ADR-0382复核发现现有fixed_rebuild的两个独立进程各自调用Fixture::prepare，
模型副本的内容身份相同但bundle_root路径不同，完整运行配置并非只差document_reuse。
既有debug/production数据因此只算各自功能/期限pilot，不关闭本设计的严格配对重复性能门禁。
正式AB/BA需在同一对中复用同一已验证bundle路径，独立恢复数据库并验证除document_reuse外
的整个LearnedSparseRuntimeConfig严格相等；不得靠忽略摘要字段或重新签发旧计划掩盖差异。

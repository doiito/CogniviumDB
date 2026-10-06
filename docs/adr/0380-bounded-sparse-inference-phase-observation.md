# ADR 0380：有界稀疏推理阶段观测

- 状态：Partial / implemented; real-model observation passed, fixed-snapshot rebuild still fails
- 日期：2026-10-06
- 前置证据：ADR-0378/0379固定备份重建失败，不能从源总耗时推断原生模型或后处理占比

## 问题与约束

旧单条、批量及单调池化三次固定备份分别完成237、232、192/256条后超时；
最新最大一次source pull为6.525秒，但session池没有排队拒绝。
微内核30对CPU消融已证明部分形状的开销下降，却没有证明实际generation吞吐改善。
下一步须观测同次真实执行，不先调线程、模型精度、期限、batch上限或测试规模。
共享主机load/pressure仅作为环境证据，不凭一次load数值将失败归因给环境。

## 设计

推理adapter增加独立execution_metrics模块，阶段固定为admission、preparation、forward、postprocess。
admission覆盖session获取；preparation覆盖输入合法性、tokenizer和张量准备；
forward覆盖原生run以及紧随其后的原deadline检查；postprocess覆盖输出shape/mask、池化和embedding验证。
postprocess还包含原生输出张量释放（错误退出同样释放），避免将大张量清理遗漏成未知残差。
所有阶段保持现有错误码/重试语义和检查顺序，不增加模型调用，也不重置deadline。

每次batch拥有固定大小本地activity：阶段attempt/error/deadline计数、Duration总/最大时间、
有效输入条目数与token/padded-token数量。结束时一次合并到producer-owned饱和原子计数器；
不逐token/词汇取时或记录日志，不使用业务文本/ID/模型路径/provider错误消息作为label。
纳秒在本地累加后才转换导出单位，失败尝试同样保留已花费工作；并发快照明确为非原子汇总，
差分只用于固定夹具无其他模型调用的窗口。不能从阶段墙钟时间推断CPU利用率或RSS。

实现细化：admission单次可能不足1微秒，因此原子总量/最大值保留纳秒，snapshot时才转为微秒，
避免每批截断导致长期总耗时归零；纳秒u64饱和上界约584年，不发生回绕。
累计覆盖正常成功/错误返回；panic不是此指标的成功/错误完成事件，不新增catch-unwind改变运行语义。

现有session排队快照不改变其字段语义；execution快照作为独立嵌套字段经Engine metrics透传。
Producer的私有RuntimeSession可接受本地activity引用，公开SparseEmbeddingProducer SPI及模型identity不变。
完整metrics字段保持实现中立并使用整数，不新增外部遥测或网络调用。

固定备份夹具复用同一before/after metrics边界，先验证head/model/pipeline/父预算与generation期限；
输出阶段差分及总时间。原失败日志和备份不可改写；每轮新建副本，失败保留。

## 验证与决策规则

1. 纯计数/Duration测试覆盖纳秒累计、饱和、并发归并、未执行阶段为零及失败保留进度。
2. 可控生产者/错误夹具证明不预取、不重试、不改变输出/错误及资源归还；显式CPU消融测观测开销。
3. 真实模型单条/不等长batch/raw-logit oracle和固定备份按同60秒/4 GiB执行，记录四阶段差分。
4. 若preparation占主导，再设计分词复用/批组织；若forward占主导，再设计资源治理下的执行后端
   或身份精确绑定的已计算稀疏值复用；若postprocess仍占主导，再按kernel接口与双架构验证SIMD。
   各选择均需另行设计、正确性及独立消融，不能仅为当前夹具作硬编码缓存。
5. 固定备份通过仍须原65窗口/六前缀、第二轮恢复、完整软件组合及非功能门禁；
   原生ARM64/物理HDD/RSS/领域质量与长稳保持独立开放。

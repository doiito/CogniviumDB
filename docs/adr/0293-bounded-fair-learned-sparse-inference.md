# ADR 0293：learned-sparse 有界批量推理与公平 session pool

- 状态：Implemented（软件门禁）；真实模型与双原生性能门禁开放
- 日期：2026-09-25
- 关联：ADR-0279、0286、0291、ResourceGovernor、SparseEmbeddingProducer

## 问题

现有 Rust 推理 adapter 只持有一个受`Mutex`保护的原生 session。它满足线程安全，却把查询、在线同步、
追平和generation构建全部串行化；等待者数量没有adapter级硬上限，也没有先来先服务证明。SPI虽然包含
`maximum_batch_size`和batch memory shape，生产调用仍逐文本推理，无法利用一次tokenize/infer的批量路径。

简单增加线程或复制session并不充分：每个session的模型内存、加载I/O和原生线程都必须在启动前冻结；等待
队列必须有界、deadline必须覆盖排队时间，panic/unwind必须归还session，且同一批结果必须与请求顺序、模型
身份和逐项usage绑定。

## 决策

1. `SparseEmbeddingProducer`增加对象安全`embed_batch`。默认实现按顺序调用旧`embed`，保持已有producer源码
   与语义兼容；统一入口拒绝空批次和超过producer声明的批次。原生adapter覆盖为一次真实batch调用。
2. adapter配置增加`session_pool_size`和`maximum_session_waiters`，均有保守全局上限。默认pool size为1，
   保持旧部署行为；显式扩容时，启动在创建任何session前checked计算并预付全部模型resident reservation与
   全部加载I/O。不得延迟创建、请求时下载或超卖父内存。
3. session pool使用FIFO ticket队列。无既有等待者时允许空闲session快路；一旦排队，后到请求不能越过队首。
   队列满返回稳定、可重试背压；等待使用调用方同一绝对deadline，超时原子撤销自己的ticket并唤醒后继。
4. session lease在调用原生tokenizer/inference期间不持pool锁；成功、错误和Rust unwind均通过Drop归还。
   pool状态只保存有界session和ticket，提供configured/available/in-use/queued/峰值/acquisition/拒绝快照。
5. 原生batch先逐项验证角色、输入字节和token上限，再一次推理；输出数量必须等于请求数量。每项按原顺序
   构造usage、消费实际nnz候选预算并执行完整identity/ordinal/finite/strict-order验证。任一项失败丢弃整批。
6. Engine在线提交和restart catch-up按规范Claim顺序把连续eligible项切成不超过模型上限的批次；Delete作为
   顺序屏障。规划用`max_text_bytes × min(upserts,batch_limit)`和batch tensor shape保守覆盖瞬时文本与推理
   峰值，仍在第一次推理前从原有父池一次准入。External generation保持逐条source，以免重新引入全量文本。
7. Engine保留同一producer的具体只读句柄，仅用于把pool快照接入统一`/metrics`；registry仍是执行分派权威，
   不增加第二个session owner。禁用时指标字段为`null`，启用时在pool mutex内一次复制configured/available/
   in-use/queued、峰值、acquisition、deadline和queue拒绝累计值。指标不包含路径、文本、tenant或模型内容，
   读取不清零、不排队、不取得session，也不得把分时快照解释为跨字段事务或性能认证。

## 模块边界

- `index-api::sparse`：兼容的batch SPI与通用合同，不依赖具体推理runtime；
- `learned-sparse-fastembed/session_pool.rs`：泛型公平池、deadline、背压、快照和所有权；
- `learned-sparse-fastembed`：离线session批量构建与真实batch推理；
- `engine/indexes/learned_sparse.rs`：权威mutation的有界切批和内存规划，不拥有session实现；
- `engine::learned_sparse`与统一metrics：只保存同一具体producer的观测句柄并转换无敏感信息快照。

所有生产文件保持低于3,000行，只使用safe Rust。pool不是异步executor，不创建隐藏工作线程，也不声称可以
中断已经进入原生ONNX调用的单次推理；deadline覆盖准入、排队及推理前后，原生协作式取消仍是独立门禁。

## 验收

- SPI旧producer不改实现即可获得顺序batch；空批、超限批和部分失败失败关闭；
- 泛型pool验证FIFO、快路、queue hard cap、deadline撤销、panic归还和并发峰值不超过配置；
- adapter配置的0/越界/session总字节溢出在模型读取前拒绝，Debug不泄漏模型路径或内容；
- Engine mutation单批/跨batch/Delete屏障与逐条oracle完全相同，batch shape一字节不足发生在推理前；
- workspace全测试、strict Clippy、production build、架构/正式文档门禁和E2E通过。

真实模型吞吐/RSS、原生x86-64/ARM64、物理介质和长稳仍需独立报告；单元并发数据不得用于选择默认pool大小。

## 实现状态（2026-09-25）

对象安全batch SPI、兼容默认实现、离线预创建的有界session pool、FIFO ticket、同一绝对deadline、queue hard
cap、RAII归还和无业务标识快照均已实现；pool快照通过统一Engine metrics以可选字段公开。原生adapter一次提交整个batch并验证输出数量、顺序、usage与实际nnz；
Engine在线同步和重启追平把连续upsert切成有界batch，Delete保持屏障，完整瞬时峰值在首次推理前一次准入。

自动测试已覆盖旧producer兼容、空批/超限、FIFO不可越过、并发峰值、队列满、排队超时、panic归还、配置上下界、
batch内存公式、Engine跨batch/Delete顺序及一字节不足零推理。真实模型的并发吞吐、native allocation/RSS、原生
x86-64/ARM64和长稳仍是非功能门禁；进入原生调用后的协作式取消没有被软件测试冒充完成。

# ADR 0386：有界原生推理期限取消

- 状态：Partial / implemented; component and real-model functional gates passed，完整生产验收待完成
- 日期：2026-10-07
- 前置：ADR-0384真实pilot关闭臂60.173秒超时；forward增量59.275秒

## 需求与非目标

当前adapter只在Session::run返回后检查请求绝对deadline；过期原生工作仍占session和CPU。
需在原期限到达时向正在执行的原生run发出协作式取消，并在返回后正确释放会话/内存。
不得重置deadline、改模型/精度/线程/batch、扩大60秒/4 GiB，或将此安全修复宣称为吞吐优化。
ONNX Runtime提供跨线程RunOptionsSetTerminate；固定ort 2.0.0-rc.13提供安全RunOptions接口。
这是原生graph的协作取消，不保证打断当前单个kernel、native死锁或满足硬实时上限。
进程隔离/操作系统资源隔离、真实吞吐优化及全部生产验收仍须独立推进。

## 模块与所有权

新增adapter私有、后端无关的deadline_watchdog模块，以小型Cancellation接口隔离原生依赖。
每producer一个拥有生命周期的工作线程，不逐请求spawn；固定最多64个slot，实际可用数量
绑定已准入session_pool_size。条件变量等待最早绝对deadline，无固定频率轮询或无限队列。
线程栈显式512 KiB，连同固定表和控制对象预留64 KiB；从既有resident_memory_reservation_bytes
总额内划分576 KiB控制预算及其余模型预算，分别向同一memory准入，再启动线程。不能在总额之外叠加。
完整pool materialized bytes必须能装入划分后的模型预算，checked subtraction/架构转换在读模型前完成。
该逻辑上界不是OS RSS硬限制；模型/native allocator仍受原有独立预留与RSS验收边界约束。

每次native run创建独立RunOptions，登记的Arc只指向取消句柄，不引用Database、模型、输入或session。
只有成功登记才能进入run_with_options。完成/错误/unwind用RAII撤销登记；过期slot由worker取出后
在锁外取消。即使取消与完成竞争，晚到取消只影响该次独立RunOptions，绝不复用或清除后再复用。
slot归还使用指针身份核对，不能因slot重用把另一请求撤销。worker/drop中不记录原生错误正文。
创建失败、表满、锁中毒、工作线程故障须以稳定错误失败关闭；原生取消失败不能被当成成功。
producer销毁必须通知worker、join，再归还watchdog内存；不遗留detached线程或共享全局定时器。
unbounded仍有生命周期登记但不生成有限期限，不用Duration::MAX传入系统wait_timeout。

## 原生接线与错误边界

admission仍只计session获取，preparation包括分词/张量和该次RunOptions；forward包括登记、native run、
撤销和原deadline检查。session lease必须保持到native确实返回，不在发出取消时提前归还。
native错误若发生于请求已过期，返回原DEADLINE_EXCEEDED；非过期错误仍是脱敏SPARSE_RUNTIME。
绝对deadline在登记前、native返回后和既有后处理持续检查；失败不发布embedding或索引generation。
watchdog故障不能产生成功结果；成功数值/顺序/模型身份/索引格式保持不变，不新增外部网络调用。
execution快照增加固定大小cancellation字段，计登记、当前登记、取消尝试/失败及faulted，
通过既有Engine指标/配对收据透传；只统计控制动作，不把取消请求计为native已停止或RSS已回收。

## 验证与推进顺序

1. 先独立单元测试最早期限、新的更早登记唤醒、提前完成、表满、并发到期、slot ABA、unbounded、
   drop/join、取消错误与panic及父内存归还；有界同步协调代替依赖瞬时sleep的并发前提。
2. 原adapter/session/metrics组件、严格Clippy、格式/架构和原GCC14.2.0 ARM64交叉检查。
3. 原离线真实模型数值单条/batch/raw-logit oracle；新增短期限forward取消、同producer后续正常
   推理、session归还与原生终止计数。只在实际进入forward时证明取消，tokenizer先过期不能冒充。
4. 固定源码/实际Cargo产物绑定，持久盘真实pilot保持原门槛；超时仍保留为失败。
   正式30对、完整workspace/production/SDK/ABI/MCP、双原生/物理HDD/RSS/长稳仍开放。

参考接口：[官方RunOptions](https://onnxruntime.ai/docs/api/c/struct_ort_1_1_run_options.html)、
[固定Rust绑定](https://docs.rs/ort/2.0.0-rc.13/ort/session/struct.RunOptions.html)。

## 首轮实测后的预算修正设计

实现d9c721d2、入口95402d79：31项组件/1项隐私进程、Clippy/ARM64交叉/静态门禁通过；
真实模型3次取消后同session复用通过，数值oracle也通过，但Engine::open返回MEMORY_BUDGET_EXCEEDED。
原因是推理child硬上限与resident总额同为3 GiB，额外576 KiB被正确拒绝；不能扩大child或父池来修测试。
按上面的总额分割设计修正，新增精确总额、少1字节、模型物化无法装入及drop归零测试；
从而监控资源仍显式记账而非隐藏在未治理的进程分配中。旧失败日志保留，不记作完整真实模型通过。

预算修正a0c4d5e3下33项组件/1项隐私进程、Engine指标、严格Clippy/ARM64交叉/静态门禁，
以及三次原生取消/会话复用、真实数值/Engine生命周期和文档复用专项均已通过。
完整范围、产物绑定及未关闭门禁见[验证记录](../NATIVE_SPARSE_CANCELLATION_VERIFICATION.md)。

# ADR-0460：分页 I/O 类型错误边界统一

- 日期：2026-10-10；状态：设计批准执行，尚未实现/验收
- 前置：0459发现六处错误字符串化；原0453两项慢尾失败保持开放

## 计划、范围与语义

依次提交设计、六个真实边界的确定性反例、生产修正、受影响L2及结果。
不以延长期限、放宽资源帽、串行化或增加重试来掩盖错误。当前运行链均已
终止，开始新候选；验收启动后冻结HEAD、源码、文档和runner。

locator scratch writer、data/tree emitter、locator scratch reader及data/tree
range reader共六处将io::Error直接转为StableError::new(code, to_string())，
会丢失已有StableError的code/message/retryable，以及OS瞬态/容量分类。
统一调用已有common::io_errors::stable_io_error，不新增映射表或字符串解析。

包装的StableError逐字段保留，包括不可重试的损坏错误；Linux ENOSPC/EDQUOT
映射DEVICE_CAPACITY_IO/retryable；WouldBlock、TimedOut、WriteZero保留各边界
原fallback code并标可重试；权限/UnexpectedEof仍不可重试。成功、短写、
read/write调用次数、已消费预算和收据不变，不回滚已计费工作，不自行重试。
原ARTIFACT_WRITE、PAGED_RETENTION_STREAM_IO、ARTIFACT_RANGE_IO fallback不变。

只修改上述六个生产表达式。没有公共API、持久格式、依赖、同步屏障、WAL、
算法、资源策略或性能默认值改变。Engine已有runtime_error把retryable映射
Backpressure；HTTP已有503保留安全code、屏蔽内部message，因此这次修正
会纠正原来可能误报500的失败分类，但不修改HTTP合同或SDK协议。

## 模块与反例细节

cfg(test)共通fixture集中构造包装错误、原始OS错误、读源及短写writer。
六个文件分别增加小型子测试模块，调用各自真正的私有I/O转换函数，不扩展
生产可见性。每处逐字段断言独立预期，不通过被测mapper生成expected。
writer验证成功/短写及终止错误后的实际前缀；reader验证一次实际调用；
data/tree reader另外验证失败前的原128字节计费、read receipt及候选预算
不变。旧实现应产生六个确定失败，留存完整终态后才修改生产路径。

实际1秒scope expiry原测试增加精确IO_OPERATION_DEADLINE/retryable断言，
保留原resident/external、首次source replay、真实过期、全部debt/recovery/
父收据/内存归零断言。该加强不保证解决旧并发阶段到达性问题。
Engine直接消费者单测验证已保留的期限/限额/容量/永久错误映射及HTTP
classification，内部message不暴露合同继续使用已有response测试。

## 验证卡与证据失效

L0：diff、受改文件fmt、架构/正式文档检查。L1：六个反例先红后绿，common
现有mapper合同、Engine新增分类合同及原scope expiry精确行为。功能收敛
后一次L2：paged完整默认并发模块（116原case加新增6，不减少样本）、
Engine retention_runtime/retention_control及HTTP retention非ignored直接
消费者；普通daemon的HTTP build/switch与scrub真实进程合同（完整18项
inventory仍校验，不将只选执行项冒充18项完成）。编译与执行分别记时。

严格检查限paged/root及直接消费者，普通default检查、原ARM64 cross
及静态门禁；jobs2/incremental0/持久ext4 TMPDIR/8GiB保护。本轮无新SIMD/
布局/I/O策略，非功能双原生、物理HDD、长稳等不以交叉构建或此轮单测替代。

旧paged生产边界及本轮直接调用路径的成功证据需要更新；SDK/MCP代码及
协议未改，用差异证明复用0455–0458专项，不重复全SDK/18进程/production/
workspace。稳定批次L3仍须实际全链。0453原两个慢尾失败、公开独立catch-up/
reclaim及全产品生产认证仍开放，execution_ready=false，不合主线/发布。

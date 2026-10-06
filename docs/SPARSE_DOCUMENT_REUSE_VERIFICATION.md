# 受治理的文档稀疏值复用验证

日期：2026-10-06。状态：Partial；独立分支实现，尚未合入主线。

## 设计和实现边界

ADR-0380同次固定重建实测forward 52.493秒，占source约90.4%；60.928秒仍超时。
先行设计ade1c429及能力/所有权细化3fafd251之后实现ADR-0381。
新增独立learned-sparse-cache，依赖只有共通资源、index-api、摘要和序列化；
架构门禁禁止依赖具体模型后端/存储/Engine。配置、条目所有权、指标和批处理分别为独立模块。

SPI能力默认false，离线生产者显式允许Document复用；Query始终实际推理。
缓存冻结完整identity/limits，摘要命中仍比对完整原文和输出合同，漂移拒绝；
混合batch保留顺序，完整输出校验后才缓存，不伪造推理usage。
命中仍消费相同nnz工作额度，所有路径受同一绝对deadline；错误不退还已用工作。

复用共通BoundedCache，先从同一父池的独立child预留owner和所有条目的内存，再复制；
输入文本/模型字符串/entries/容器均计费，临时slots也计入producer estimate。
逻辑预留不等于RSS。容量不足/父池竞争/全部pin时返回已计算输出，不额外调用模型；
并发冷miss允许重复计算，不新增single-flight队列，也不在native推理时持cache锁。
默认关闭；实验臂4096项/64 MiB，不改变60秒generation期限、4 GiB父预算或3 GiB模型预留。
缓存不持久，cold/warm明确区分，不把暖命中解释为全冷SLA。

Engine的静态配置校验在创建数据库之前执行；完整规范配置摘要绑定该可选策略。
关闭默认字段也进入新源码规范配置，不能沿用旧soak计划摘要；A/B两臂身份不同且独立恢复。
固定夹具保持同一head1495/gen2源备份、provider完整配置、model/pipeline和256条数据。
65窗口启用臂复用全部原断言和六个提交前缀、两轮重开/backup restore，不另造缩水用例。

## 验证进度

实现前模块开发检查：17项cache测试、14项Engine/config专项通过；
初轮全workspace/all-target/all-feature严格Clippy通过（44.64秒）。
覆盖原始usage/顺序/Query隔离、能力/身份/limits漂移、拒绝非法整批、摘要碰撞、失败不重试、
同deadline/nnz额度、disabled零cache分配、单字节边界、父池竞争、LRU/pin、
并发冷miss、最后owner归还和公开指标/Debug脱敏。无全产品完成声明。

提交后门禁日志保存在target/verification/adr-0381/，source.txt/dirty.txt绑定受测源码。
计划依次重验组件/Engine/config/Clippy、真实模型混合batch数值与Engine生命周期、
固定备份关闭/启用两臂、原规模65窗口启用臂、真实模型关闭回归及ARM64交叉和静态门禁。
这些终态尚未取得；不把忽略测试、构建成功或单元假生产者结果记为真实模型通过。

## 尚未关闭

原始固定重建超时与完整主库501通过/1失败/5忽略仍保留，不能用单例通过覆盖组合失败。
新完整workspace/production/SDK/ABI/HTTP与SDK/daemon/MCP E2E须独立重验。
物理HDD、原生ARM64与双向互换、领域质量、RSS/P99、长稳/故障/安全门禁仍开放。
execution_ready=false；默认启用及生产配置建议须基于后续证据另行决定。

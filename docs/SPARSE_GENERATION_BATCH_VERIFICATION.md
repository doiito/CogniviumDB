# 稀疏 generation 流式批推理验证

日期：2026-10-06。状态：Partial；独立分支实现，尚未合入主线，完整组合与生产认证未关闭。

## 设计、实现和证据身份

先行设计 d569ba02，测量后优化设计 d3cb03d5，诊断实现 d55d3d24，
随后 9bac3905 实现受共享父预算约束的流式批推理。数据库 format 1.3、
模型/pipeline 身份、业务数量、60秒 generation 期限和4 GiB父预算保持不变。

构建源模块独立于外排和制品发布，只通过 provider-neutral producer SPI 推理；
按源形状和模型限制选择能被 generation 子池接纳的最大静态批量。
推理 transient/output、输入/键/请求/文档容器、身份克隆、对象文本临时副本以及下一次取数时
前一条结果的共存空间都在分配前计入；实际父池 reserve 失败仍拒绝，不猜测可用额度。
只有完整批次通过数量、身份、条目、输入字节及 snapshot 约束检查才交付第一条；
缓冲结果和 EOF 同样检查原绝对 deadline，失败清空缓冲且不得重试已消费输入。
这些是逻辑内存准入，不是原生分配或进程 RSS 认证。

## 原失败与诊断

日志位于开发工作树 target/verification/adr-0378/，原失败现场未覆盖。
固定备份来自 ADR-0377 第64窗口 head 1495，旧稀疏 generation 2。
rebuild-canonical.log：旧逐条源构建在60.027秒超时，238次源取数仅完成237/256条；
累计源耗时59.515秒，约占99.15%，推理池获取238次，无排队/容量拒绝。
失败并未发布 generation；source_pull_records 不混入成功收据。
首次夹具比较 JSON 序列化字节顺序失败另存 rebuild-before.log；
改为完整 JSON 值相等，没有忽略配置字段。失败副本均保留。

## 本次验证

受测软件源码 9bac3905；batch-source.txt/batch-dirty.txt 固定源码与原有 :memory:.ses。
早期模块路径编译失败保存于 generation-unit.log，修正显式模块路径后重新测试。

- batch-unit.log：12项通过，覆盖 scalar 对照、尾批、空源、eligible过滤、
  单条/双条预算边界、父池竞争、错误输出、溢出、工作额度和绝对期限。
- batch-runtime.log：20项通过、1项性能测试显式忽略，包含 projection 原对象透传、
  无预读、失败进度、纳秒累加和并发指标聚合。
- batch-clippy.log：全workspace/all-target/all-feature严格Clippy通过（22.85秒）。
- batch-fixed-rebuild.log：真实固定快照失败，构建60.679秒、源取数60.558秒、完成232/256条；
  模型session获取30次，无排队拒绝。父池峰值3,508,396,069 B，未突破4 GiB。
  批量调用次数下降但没有取得吞吐/期限通过，不能宣称性能收益。失败副本.tmpe8xGJ0保留。
- 顺序链于12:43:47 UTC退出101；后续真实模型Engine/65窗口、完整主库/soak、ARM64交叉
  和诊断CPU测量均未由该链执行。下一步按ADR-0379独立设计验证单调变换后移的池化内核。

## 开放边界

固定快照成功不替代完整两轮/六前缀及恢复验收；分支通过不等于主线合并通过。
全workspace/production/SDK/ABI/真实服务E2E新组合仍须重验。
物理HDD、原生ARM64与双向制品互换、领域质量、RSS/P99、长期故障/长稳及
完整 production profile 保持开放；execution_ready=false，不宣称全产品生产就绪。

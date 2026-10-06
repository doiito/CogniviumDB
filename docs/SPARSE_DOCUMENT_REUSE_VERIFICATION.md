# 受治理的文档稀疏值复用验证

日期：2026-10-06。状态：Partial；feat/soak-graph-maintenance分支实现3dcd1a97，尚未合入主线。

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

提交后门禁日志保存在target/verification/adr-0381/，source.txt固定为3dcd1a97，
dirty.txt只包含原有:memory:.ses。Rust 1.98.1、原GCC14.2.0与持久ext4测试根。

- components.log：index-api 43项、cache 17项、adapter 21项/隐私进程1项通过；1项CPU测试显式忽略。
- engine-config.log：14项通过；clippy.log全workspace/all-target/all-feature严格Clippy通过。
- real-reuse.log：真实模型混合batch/冷暖/清理退化、原始usage、同nnz额度与deadline通过；
  支持集不变、权重仍按原2e-4门槛，warm输出逐bit等于此前缓存值。
  Query实际forward不变。真实Engine跨tenant相同文本、状态upsert/delete、替换/回滚、
  FullArtifact、重开与backup restore均通过，专项15.69秒。
- fixed-disabled.log：关闭复用臂61.429秒超时，仅完成248/256条；保留失败副本
  real-model/.tmpGWjoGz。source 60.732秒，forward 54.185秒，postprocess 6.426秒。
- fixed-enabled.log：启用臂31.508秒成功，256条及generation3/commit1496、verify全部通过；
  同一head1495/gen2备份，60秒/4 GiB/模型内容/Provider/记录数不变。
  每臂Fixture创建独立bundle副本，因此除复用策略外，bundle_root部署路径也不同；
  完整配置摘要包含该路径，不能称为“仅缓存开关不同”的严格配对实验。
  recovery已推理128条并留下128项缓存；构建命中128条、实际模型输入128条，source30.413秒，
  forward27.087秒、postprocess3.228秒；关闭臂模型输入256条（包括最后失败批）。
  两臂forward批次均32，不把文档数减半写成调用次数下降。最终cache child逻辑用量903,325 B，
  启用臂父池峰值3,508,848,794 B，关闭臂3,508,396,069 B；均未提高4 GiB上限。
  这是一对共享Virtual Disk上的test/debug-profile功能/期限对照：关闭臂被超时截断，
  不计算精确吞吐倍率；不是全冷SLA、RSS或物理HDD性能认证。
  上述部署路径边界在ADR-0382复核Fixture代码后更正，原测试数据/失败记录不改写。

- rotation-enabled.log：原规模65窗口启用臂完整通过（538.91秒）；head752/772、1501/1521，
  两轮八槽、六个稀疏已提交前缀、base/delta、两轮重开与backup restore均通过。
- real-disabled.log：关闭复用的原真实模型数值/oracle/Engine生命周期专项通过（11.70秒）。
- arm64.log：固定GCC14.2.0 ARM64交叉通过（25.86秒），不代表原生ARM64执行；
  格式、架构/工具链、正式文档通过。

顺序链于14:34:43 UTC终态退出1，保留关闭臂固定重建失败，不把其他专项通过覆盖新完整组合
或所有部署配置。原始失败备份和默认disabled策略不变。
regression/记录同一软件源码的完整主库及普通soak回归：root-lib.log已通过，
504项通过/5项显式忽略，72.80秒，14:36:42 UTC退出0；包含旧compaction续页故障矩阵。
full-soak.log也已通过，66项通过/5项显式忽略，196.21秒；独立回归链14:39:59 UTC退出0。
忽略项中的真实模型启用臂已经由前述显式测试单独执行；不能说全部忽略项都已通过。
日志绑定的dirty仅文档/验收入口脚本续更和原有非源码文件，
产品和测试Rust源码仍为3dcd1a97；不是干净工作树性能认证。
后续脚本将复用专项和启用臂65窗口加入显式离线验收入口，原关闭臂门禁仍保留。

## 尚未关闭

后续ADR-0382的production优化pilot关闭/启用臂分别53.491/26.441秒通过；
独立记录在[产物绑定验收](ARTIFACT_BOUND_ACCEPTANCE_VERIFICATION.md)，不是严格单变量或重复性能认证。
新完整workspace在编译期间因磁盘容量主动中止、退出130，后续production/SDK/ABI/HTTP/E2E未运行。
上述更新不覆盖本记录的debug失败，不改变默认关闭策略或下列生产门禁。

原始关闭臂固定重建超时仍开放；旧源码完整主库501通过/1失败/5忽略的记录保留，
本源码完整主库已通过，不以本次通过回写旧记录。
新完整workspace/production/SDK/ABI/HTTP与SDK/daemon/MCP E2E须独立重验。
还须相同规模production-profile冷/暖与重复采样对照，再决定默认策略或进一步后端优化；
本轮test/debug-profile的单对结果不能替代真实发布制品的吞吐与尾延迟结论。
物理HDD、原生ARM64与双向互换、领域质量、RSS/P99、长稳/故障/安全门禁仍开放。
execution_ready=false；默认启用及生产配置建议须基于后续证据另行决定。

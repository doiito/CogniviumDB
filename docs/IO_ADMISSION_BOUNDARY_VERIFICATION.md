# I/O deadline与队列登记边界验证

日期：2026-10-06。状态：Partial；实现与本记录同批提交，新完整组合尚未通过。
先行设计`729bf651`（ADR-0375）；生产修复只改变共通Deadline的unbounded/unbounded闭区间比较。

## 反例与实现

日志根`target/verification/adr-0375/`；固定Rust 1.98.1及GCC 14.2.0，TMPDIR位于该持久目录。

- 既有完整workspace失败保留在`adr-0374/recheck/combined-workspace.log`：40通过/2失败/3忽略，
  两项顺序断言观察到1而期望2。隔离`before-isolated.log`42项通过不抵消该失败。
- `before-reflexivity.log`新增自反比较在原实现退出101；`before-unbounded-scheduler.log`
  真实Scheduler全部unbounded队首触发eligible的expect panic，退出101，不是只通过源码推测缺陷。
- Deadline修复保留finite比较、unbounded大于所有finite及有限窗口排除unbounded，
  仅令两个无期限端点相等。现有“业务请求/后台job不得用无期限替代期限”约束不变。
- io.rs的原测试移到独立io/tests.rs。公平测试共享原1s绝对deadline，common窗口测试共享一个Instant；
  FIFO/紧急/队列上限测试等待mutex内已登记且未admitted的workload，不再以原子名额计数充当登记屏障。
  新确定性并发测试在持锁时证明queued=1但waiters/index为空，随后解锁、登记、正常完成且资源归零。
  所有原请求期限、1ms真实超时、紧急先行与promotion、权重、公平次序、容量和锁中毒断言保留。

## 通过的专项

- `components.log`：common 64通过/3项性能忽略（12.11秒），resource-governor 44通过/3项性能忽略（0.11秒）；
  两组件文档测试0项。新Scheduler测试含全无期限及finite优先后继续无期限FIFO/公平两个子场景。
- `repeated-io.log`：29项I/O测试在默认并发下连续30轮通过，每轮3项性能显式忽略；不改变test-threads。
  这是重复正确性检查，不是新的870个独立测试或时延SLA认证。
- 全workspace/all-target/all-feature严格Clippy通过（43.99秒），固定GCC ARM64交叉通过（54.71秒），
  格式、架构/3,000行及正式文档通过。io.rs为695行，新测试文件368行。

## 未完成边界

新实现已单独重跑真实模型及完整workspace/production/SDK/ABI/E2E；旧`578ca85e`模型专项不移记为新组合通过。
实现提交`75d95455`后的完整顺序链已启动，`combined-source.txt`固定该源码，`combined-dirty.txt`仅记录用户原有`.gitignore`修改。
真实模型Engine/HTTP/33窗口已分别通过（20.25/26.91/259.11秒），09:14:26 UTC顺序链退出0。
33窗口保留head 728/748、八槽独立清单、三个提交前缀、base/delta、原库重开及backup/restore。
完整workspace/all-target/all-feature在10:19:00 UTC退出0；主库486项/0失败/5忽略（101.80秒），
660场既有Core故障矩阵13项通过（1058.16秒）。旧失败保留，不把本次通过转记给旧实现。
同一时刻进入production全目标/全特性构建，于11:17:31 UTC退出0；SDK于11:18:19、C ABI于11:22:47、SDK/daemon/MCP E2E分别于11:22:50/11:22:59/11:23:00 UTC退出0。
逐阶段起止及退出码写入`combined-stages.log`；该源码完整软件顺序链已通过，不代表非功能生产认证完成。
原生ARM64、物理HDD cold/warm/mixed、独立安全与长稳门禁仍开放。ADR-0361的重复时延失败未被关闭，
本次不增加I/O并发/容量/slack、不改变格式、压缩、SIMD或I/O backend默认策略，也不声称性能加速。

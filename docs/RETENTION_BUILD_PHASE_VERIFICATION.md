# Retention构建阶段诊断验证

- 日期：2026-10-08（日志UTC）
- 先行设计：9dfd5d33；首次实现b00ef04b；production检查修正d579c912
- 静态快照细化：先设计c6b51b97，再实现ecb01b5b
- 状态：原期限、默认并发与3轮重复、production CPU30对已完成；按4147e144计划随本批次合入，完整新组合尚未验收

## 实现与边界

共通testkit PhaseTimeline采用固定栈数组、静态阶段名、Copy快照及单调计时；
容量耗尽在闭包前拒绝，无文件I/O、动态增长、线程或资源策略。Engine独立测试
模块从原build_memory预约自身固定对象（小于4 KiB），观察实际I/O、source与
verification账户，None显式保留不可用。原8个边界保持实际余量、deadline一致性、
采集耗时及父池used/peak；不在输出时重新计算历史Deadline Debug。

操作错误原样返回，包括原错误String分配和retryable；观察满容量不会替换业务
结果。输出仅在结束/展开时读取已拥有的记录，输出失败不二次panic，不seal账本。
原10秒/512 MiB/I/O限额、预算耗尽反例、四表完整构建/最终FullArtifact及默认
并发不变；观察开销仍包括在原期限内。没有性能优化或期限失败根因修复的宣称。

## 原始失败与有效终态

证据分别保存在独立分支target/verification/adr-0404/，包括HEAD/源码SHA、
patch/新文件归档、Cargo JSON/实际程序SHA、命令、日志、阶段与runner终态。

| 证据 | 实际范围及结果 |
|---|---|
| checked.6ylJIG2X / 9dfd5d33加实现 | 共通4/实际账本4通过；CPU明确忽略；新CPU常量断言写法导致严格Clippy失败，07:25:19 UTC阶段及runner退出101，后续未执行 |
| rechecked.BhY2Ig2W | 捕获HEAD后提交仍在完成，fmt后HEAD漂移被守卫拒绝，07:28:25 UTC退出1；无编译/测试覆盖，不记产品测试失败或有效验收 |
| rechecked.SN0iS6fb / 36c68b18 | 共通4/账本4、原期限定向1、默认Retention37/1明确忽略、新废弃3及严格/交叉/静态/工具通过，07:36:47 UTC终态0 |
| owned.WrdFsNjt / ecb01b5b | 静态快照细化后全部重验；共通4/账本4、默认Retention37/1明确忽略、新废弃3、资源/内存/索引/幂等41、Catalog43/paged105/跨crate2/runtime12及严格/交叉/静态/工具通过，07:46:19 UTC终态0 |

账本4项与期限定向是默认Retention的子集，不重复相加；不同源码/不同轮次也
不相加制造更大完成量。每个终态后源码和实际程序SHA复核通过。
最终Engine SHA为2269a8276e279d22e97a87f8ea54e32befccd023500043364ee3a2a8bdcd23f5。

## 实际边界，不推导未证明的性能

最终轮原用例定向构建/最终验证累计876.060791毫秒，实际原期限剩余9.123915609秒；
默认并发同边界累计2.152504082秒、剩余7.847484618秒，完整默认回归11.35秒。
完整用例或全回归耗时不是10秒构建阶段成绩。两者都是实际326次data、382次
metadata，read137188/write9818字节，零unclassified；耗尽源剩余0的预期拒绝保留。
不由字节与wall猜测磁盘介质、fsync、调度负载或旧两次超时根因。

Rust1.98.1、GCC14.2.0、原musl链、jobs2、独占target/build-retention-0389.6njPHW、
持久ext4 TMPDIR及8 GiB容量保护不变；ARM64交叉不等于原生ARM64，Virtual Disk
不等于物理HDD。

## production CPU与默认并发重复

cpu.7vtP1fjB冻结ed4a1c29，代码仍为ecb01b5b，07:58:16 UTC终态0；源码、实际
debug/production程序及报告SHA终态复核通过。默认并发3轮同一debug程序均37通过/
1明确CPU忽略，分别6.15/6.68/6.08秒。production显式执行ignored CPU夹具成功，
实际程序SHA为f87c20d94ed725dd185764f841d9835fe74b3b5ea9408bde4b3bcb2e094ea3c2。
30对交替样本，每样本160000条观察，实际父池预约对象1912字节；平均增量
66.9627775 ns/条。无观察批次P50/P95为341500/365100 ns，有观察为
11033101/11200801 ns。相对简单调用方基线平均增加3120.4833%，95%区间
3097.6574%～3141.9551%，不是加速，也不是数据库端到端退化百分比。
两臂相同栈初始化，实际账本采集计入有观察臂，父池预约和延后输出均不计入两臂
计时；这是test-only诊断CPU分项，不是新增production observer。批次百分位
不能当单次调用P95；无文件/syscall/冷I/O测量，不关闭HDD、ARM64原生或SLA。

重复不增加独立测试覆盖，也不作为长期延迟SLA。旧ADR-0403两轮失败原样保留，新
通过绑定新源码；未合入，不代表公开控制面或完整软件链通过。主线ff9cc1b8的
完整workspace/ARM64交叉已通过，production及后续SDK/ABI/E2E独立运行记录。
shared lease、Ready恢复/历史预算/verified-prefix、有界隔离树、全部公开生命周期、
双原生/互换、物理HDD/断电、真实模型/质量/RSS/P99、重复性能、安全及24h/7d/30d
長稳仍未关闭；原始方案完整目标不变，execution_ready=false。

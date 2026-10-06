# 单调稀疏池化内核验证

日期：2026-10-06。状态：Partial，独立分支实现，非完整产品验收。

## 设计与实现顺序

ADR-0379设计8001631b，旧transform-first oracle/CPU夹具f3173d60，
产品内核f662c755。保留ADR-0378批量化后仍超时的证据，不以降低调用数宣称提速。
新内核利用有限实数上的单调性：先max(relu(logits))，仅对最后正词汇项计算log1p。
非有限值在masked行同样拒绝，输出有序、预算计费及内存公式不变；
增加输出块与返回前原deadline检查，不引入线程、模型/格式变更或特定ISA依赖。

## 数值和CPU消融

日志根为开发工作树target/verification/adr-0379/。
model-unit.log：18项通过、1项性能测试显式忽略；
包括2,048组有限随机bit形状、subnormal/极值/±0、135种NaN/Inf与mask组合，
新旧支持集和正权重逐bit一致，错误不消费候选额度。
这是本机数值证据，不能替代原生ARM64结果或真实模型质量测试。

pooling-before.log在旧产品内核上先验证夹具；随后pooling-after.log在f662c755对应产品源码上
执行相同production优化profile。30,522词、每形状30对、交替执行次序，全部输出逐bit一致。
两次均在提交前受控工作树执行，提交仅冻结受测源码；没有更改CPU样本或断言。

| tokens / 分布 | 新/旧耗时比P50 | 新/旧耗时比P95 |
|---|---:|---:|
| 1 / 混合 | 0.6264 | 0.8868 |
| 16 / 混合 | 0.2474 | 0.3505 |
| 128 / 混合 | 0.2140 | 0.2698 |
| 128 / 稀疏 | 0.2283 | 0.2641 |
| 128 / 全负 | 0.2282 | 0.2398 |
| 128 / 全masked | 0.9648 | 1.1510 |

比值逐配对排序，不等于分别算两个分布分位数后相除。全masked路径本就无log1p，
不宣称该路径加速；共享主机噪声及单次实验不构成SLA。
此实验无storage I/O、原生模型forward或RSS计量，不是HDD和真实模型性能证明。

## 真实链路与剩余门禁

受测源码source.txt固定f662c755；dirty.txt仅保留原有:memory:.ses。
全workspace/all-target/all-feature严格Clippy已通过（9.29秒）。
fixed-rebuild.log：原60秒/4 GiB的固定备份重建仍失败，构建60.891秒、source累计56.024秒、
完成192/256条，最大一次pull为6.525秒，session获取25次、无排队拒绝。
父池峰值3,508,396,069 B，失败副本adr-0378/real-model/.tmpblFxeG保留。
顺序链于12:54:34 UTC退出101；后续阶段未执行，不再标运行中。
这些单次共享主机结果不能解释耗时差异来源，也不证明真实模型路径已加速。
按独立链补验真实模型Engine/单条-batch及raw-logit oracle、主库/soak、ARM64交叉、
格式/架构/正式文档和诊断CPU开销；independent-stages.log不抵消固定快照失败。
原65窗口/六前缀及新组合仍待验收，下一步须对tokenize/native/postprocess分阶段测量。

独立真实模型Engine专项于12:59:55 UTC退出0（43.60秒）：单条/不等长batch、角色与独立raw-logit
oracle通过，公开Engine的build/activate、tenant隔离、delta/upsert/delete、替代generation/rollback、
FullArtifact、重开/catch-up及backup restore全部通过；不是256条固定重建或两轮验收通过。
独立主库回归于13:03:06 UTC退出101（174.34秒）：501通过/1失败/5忽略。
唯一失败为既有compaction发布故障矩阵的streaming续页DeadlineExceeded（query_page_maintenance_tests.rs:88），
配置仍为10,000 ms；保留日志，不将真实模型专项通过移记为主库通过。
同原10,000 ms期限隔离复核通过（7.38秒），不覆盖完整主库失败。
remaining-stages.log独立补验于13:09:16 UTC退出0：完整soak 66通过/0失败/3忽略（227.92秒），
固定GCC 14.2.0的ARM64交叉通过（24.68秒），格式/架构/正式文档通过。
source-observer-cpu.log在production优化profile完成30对×每臂1,000,000次空源调用；
观察器增加耗时的配对P50/P95为35.048/37.530 ns/次，不是零成本，也不是真实构建/HDD/RSS证明。
交叉不等于原生ARM64执行，忽略的真实65窗口和固定快照不能由普通soak成绩覆盖。
ADR-0380阶段观测已先行设计，尚未实现。

新完整workspace/production/SDK/ABI/E2E组合、双原生互换、物理HDD、领域质量、
RSS/P99、长期fuzz/长稳和完整profile仍开放，execution_ready=false。

# ADR-0098：Projection驱动的External Run内存整形

- 状态：Accepted；实现与clean-tree默认规模容量复测完成
- 日期：2026-09-13
- 关联：ADR-0081、ADR-0083、ADR-0093、ADR-0095、ADR-0097

## 问题与目标

分页全文External构建当前把32 MiB同时作为策略上限和每次构建固定的`run_memory_bytes`。该值对大输出减少spill与HDD归并有效，但对已由Projection证明为低输出的构建仍进入内存、scratch及同设备容量计划。ADR-0097的20k Delete/Noop workload只有1,341,280 B实际workspace，冻结计划却为37,455,200 B，即27.92倍；其中主要固定项就是未使用的32 MiB run额度。

本轮只收紧存在有效、source-bound Projection的计划。没有Projection的兼容路径保持32 MiB；大输出、无法整段装入策略上限的阶段也保持32 MiB。目标不是普遍减小排序缓冲，而是在数学证明某阶段全部charge可装入更小缓冲时，消除空闲额度，并且不增加该阶段初始run数、归并趟数或HDD seek。

## 冻结算法

沿用构建器实际使用的charge公式：

```text
primary_charge = 2 * primary_payload
               + source_input_bytes
               + 200 * primary_records

auxiliary_charge = 2 * auxiliary_payload
                 + 168 * auxiliary_records
```

以上均使用checked算术。Projection已证明单文档主批次峰值`primary_batch`；辅助单记录charge为`2 * auxiliary_record_bytes + 168`。分别只在对应record数非零时计入阶段候选。令：

```text
required = max(non-empty primary_charge,
               non-empty auxiliary_charge,
               primary_batch,
               auxiliary_single_record_charge,
               1)

effective_run_memory = min(policy_run_memory, required)
```

`1`只服务完全空输出，使`ExternalBuildPlan`仍保持非零、可验证的run合同。若任一非空阶段总charge不大于32 MiB，所选buffer至少等于该阶段的总charge，因此该阶段仍最多生成一个初始run；若任一阶段更大，所选值保持32 MiB。算法不得以平均记录、样本比例或实际构建后的值反向放宽计划。

所有后续run-count、scratch、workspace和build-memory公式必须使用同一个`effective_run_memory`。原策略对象保持不变，避免把单次Projection选择写回共享Provider策略。builder在首次source I/O前以相同纯函数重算完整计划，任何`run_memory_bytes`篡改继续失败关闭。

## 正确性、HDD与资源约束

- 减少buffer只允许发生在阶段整体charge可装入时，所以不得增加spill run、merge pass、scratch读写或文件数；大构建完全保持现有HDD友好的32 MiB行为。
- Projection仍绑定Provider、规范化配置、snapshot、source shape与delta摘要；主/目录实际record和payload复核保持不变。
- 最终三文件格式、排序、run-chain和查询结果不依赖chunk边界。本轮不修改持久格式、codec、CRC、fan-in或默认压缩。
- build内存继续从共享Index父池预留，selected plan中的`memory.peak_bytes`必须由有效run额度重算，错误、拒绝和unwind后归零。
- 全部运算只依赖固定宽度整数及checked算术，x86-64与ARM64结果必须一致；不增加架构特定实现。

## 模块边界

选择逻辑放入分页全文External planner的独立纯函数；chunk、directory spiller、Store、Runtime和Engine只消费冻结计划，不感知Projection整形细节。通用`index-api`合同不增加Provider特定字段。所有文件继续受3,000行硬门禁约束。

## 验证与裁决

实现前先增加planner单元测试，至少覆盖：完全空输出、Delete/Noop低输出、仅辅助输出、单批次大于总量字段不一致的失败关闭、超过32 MiB保持默认，以及算术溢出。Provider测试必须证明profiled计划的run内存缩小、初始run/merge不增加、篡改仍在source读取前拒绝。

完成目标crate测试、全工作区测试、strict Clippy、production build、架构/正式文档及E2E后，在`${PERSISTENT_DIR}`用与ADR-0097相同的production对抗矩阵生成clean-tree报告。必须满足：

1. 四类artifact bytes、run-chain digest、查询digest和双并发receipt与ADR-0097逐项相同；
2. hot、unique、multilingual的run memory、run/pass和workspace计划不回归；
3. Delete/Noop不增加实际spill/merge，计划/实际workspace降至15倍以内；
4. 所有计划覆盖实际workspace，Runtime、查询池、容量预留和scratch生命周期归零；
5. 报告明确当前介质仍是持久虚拟ext4，不将其表述为物理HDD、cold-cache或原生ARM64证据。

若低输出计划没有达到目标，保留报告并分析固定final envelope、run格式或source shape中的下一项安全上界；不得通过删除资源合同或降低校验强度通过门禁。

## 实施记录

- planner把主、辅助阶段charge与单批/单记录硬帽拆为checked纯函数；只有有效Projection走整形，兼容计划和超过32 MiB的阶段保持原策略。整段charge不超过所选buffer时run上界精确为1，其他情况保留原保守公式。
- 单元与Provider测试覆盖空输出1 B合同、低输出整段容纳、仅辅助阶段、大输出保持32 MiB、单批越界、算术溢出以及run/pass不增加。分页全文33项测试、全工作区测试与strict Clippy、production全目标构建、架构/正式文档和E2E通过。
- clean-tree提交`259d712`在`${PERSISTENT_DIR}`以四类20k、双10k复测。hot、unique、multilingual的完整计划和实测run/pass均不变；Delete/Noop的run buffer由33,554,432降至13,000,000 B，workspace计划由37,455,200降至16,900,512 B（-54.88%），实际仍为1,341,280 B、1 run/1 pass，计划/实际由27.92倍降至12.60倍。
- 四类artifact bytes、run-chain、查询摘要和双并发artifact/receipt与ADR-0097逐项相同；所有计划覆盖实际workspace，容量峰值等于所需重叠值，全部资源结束归零。原始报告为`docs/performance-reports/2026-09-13-paged-fulltext-run-memory-adversarial.json`，SHA-256 `aa9c7567c6d596e31745b8c4795662819532d12cdba4c669ff4ebb44d1641690`。介质仍为持久虚拟ext4，不关闭物理HDD、cold-cache或原生ARM64门禁。

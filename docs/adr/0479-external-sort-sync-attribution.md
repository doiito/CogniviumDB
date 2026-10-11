# ADR-0479：外排run同步的独立归因

- 日期：2026-10-11；状态：工具L1/L2及实际六臂归因通过，下一优化另行设计
- 基线dacaa8e4；承接0478外排数值拒绝，不修改已完成原30对

## 计划和问题

0478外排32组/每run2条的两臂都有1555次metadata，最终八文件合批未有
显著收益。源码中ExternalSorter的每个初始/合并run执行sync_all和完整
校验；当前fan_in=16，因此每表16个初始run加1个合并run，共68次run
同步。这是待实测的解释，不先断言全部耗时由同步造成，也不授权删同步。

先用已归档f71ed3ef的实际普通production程序，在全新持久目录执行一次
三case/各一对的独立诊断，strace仅跟踪自有进程树fsync/fdatasync；不
附加其他进程、不采环境或payload。保持原30秒请求、输入/cap/并发，
六臂完整验收继续使用0478原工具。此诊断不是另一轮正式性能样本，不
覆盖或挑选原180臂，也不用受ptrace扰动的wall判性能改善。

## 复用与准确性边界

不改Rust生产或测试源码、不重编译。复用0478 fixture/actor/series、
原有严格parse_sync状态机/64MiB trace帽、完整series校验、实际Cargo
artifact选择器和默认特性profile检查。新工具只做私有目录归因及闭合
诊断summary，保存原strace/series/程序SHA、源码和runner身份。

strace跟踪整个parent树，private目录中也有parent复制同步和actor打开/
验证/报告同步，因此“目录归因”不能冒充build精确时间窗。单独标记
scratch_run集合：仅规范`.cognivium-sort-*/run-二十位数字.cgs`，位于
各臂独立根之内；输入baseline必须没有此类run，复制不会产生这些同步。
这些文件由构建排序阶段创建/完整验证/消费/删除；同期没有其他自有写者。
它们的完成调用数和总耗时可作为排序同步线索，不将全部目录同步或其他
间隙命名CPU时间，不用调用耗时之和减build wall。保留各TID与并发边界，
同一TID不能重叠；跨TID允许Batched最终同步，但报告sum不是elapsed。
不把TGID误当libtest执行线程TID，不按PID强行丢弃测试线程的真实调用。

新离线工具接受完整smoke系列、显式绝对private root、strace和实际程序
证据；拒绝不规范路径/样本漂移/运行失败/不完整sync/重复完成/TID重叠/
任何sync错误。严格复核每case/每臂规范run数0/0/68、四owner及每表17个
run的独立workspace形状；越界其他路径明确另计，不默默丢弃。各臂八个
final文件sync须存在，不修改原耐久语义。baseline未知或有run时拒绝。
保留时间范围与所有目录类别计数，performance_certification=false。

## 验证、权限和下一步

L1工具反例：错误series/模式/路径、缺run/错误格式/错误返回/重叠/重复/
baseline污染及实际artifact漂移。L2一次新工具及直接复用trace/series
工具模块，加静态L0；Rust/全部实际程序未变，复用0478 strict/default/
原cross，不重复Engine/SDK/26E2E/workspace/production构建。一次诊断须
保存实际terminal；ptrace权限失败单列且证明产品未启动后，只续未执行
阶段，不重试原已完成正式测量。源码/runner冻结直到handle终态。

若实测证实run同步主导，后续另设计有界run发布/合并优化，明确来源可
重放、临时owner恢复、最终耐久与原预算，先红反例再真实故障验证，不能
仅把sync_all改成flush或取消。若不主导，继续实际阶段归因而不是盲目
采用SIMD/io_uring。原三期限失败/慢尾、默认裁决、目标HDD/双原生/规模/
混合尾延迟及原全L3/N保持开放。原工具链/jobs2/8GiB/持久TMPDIR保持，
不专门清盘/上云/合主线/发布，execution_ready=false，完整目标不缩减。

## 实际裁决

7b1f6956实现严格工具；冻结同一提交后在已归档f71ed3ef普通production程序
执行。六臂完整正确，外排每臂实际得到4个规范workspace及各17个run同步，
共68次；Immediate/Batched4 run同步累计12.629215/14.451492秒，对应受
ptrace扰动的build wall 19.839533/21.262028秒。空/驻留均为零run同步。
因此“run同步是该强制小run外排的主要成本”得到路径级证据，仍不能从共享
虚拟盘单样本给出无扰动收益百分比。详情见
[归因记录](../RETENTION_EXTERNAL_SYNC_ATTRIBUTION.md)。

现行共通合同及ADR-0115/0118要求每组输出同步后才删输入，不能直接删除。
后续ADR-0480已设计并实现plan-bound、默认保持Durable的可扩展scratch
durability策略；
只有明确可从固定authority全量重建、崩溃不续中间merge且最终authority另行
完整同步/验证的调用方才可选择Recomputable。owner/root仍必须耐久以便
先证后删；默认共享排序消费者、格式和故障矩阵不随Retention候选静默变化。
该实现的软件L1/L2通过不替代新的正式A/B或目标硬件门禁。

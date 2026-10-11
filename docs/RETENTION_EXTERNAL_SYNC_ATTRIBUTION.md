# Retention外排run同步归因

- 日期：2026-10-11；状态：诊断基础设施及一次实际六臂归因完成
- 先行设计37c3e0f3：[ADR-0479](adr/0479-external-sort-sync-attribution.md)
- 工具实现7b1f69561e8ae282c96b29eccb6d714c03078b7d
- 实际产品仍为f71ed3ef，程序SHA256 `c302ab788c5b22b874c099b6d280e1254597bc7e17d60ef0dd1f31dbd1257dc9`

## 结论

外排小run场景的主要可优化线索已定位为共通External Sort的逐run同步，
不是最终八文件合批能够消除的成本。实际每个外排臂有4个独立workspace，
每表16个初始run加1个合并run，共68次规范run fsync；空表和驻留关系均
没有run同步。所有六臂原Engine构建、Ready/Manifest、八文件、查询见证、
原I/O账本和同key重放仍由0478完整校验，诊断没有修改生产程序。

| case/arm | build wall上下文(ms) | private目录sync数 | run sync数 | run sync累计(ms) | run最大(ms) |
|---|---:|---:|---:|---:|---:|
| empty / Immediate | 2629.192 | 45 | 0 | 0 | 0 |
| empty / Batched4 | 1768.445 | 45 | 0 | 0 | 0 |
| resident / Immediate | 2971.746 | 45 | 0 | 0 | 0 |
| resident / Batched4 | 1969.883 | 45 | 0 | 0 | 0 |
| external / Immediate | 19839.533 | 137 | 68 | 12629.215 | 269.648 |
| external / Batched4 | 21262.028 | 137 | 68 | 14451.492 | 495.657 |

本次strace运行时系统I/O PSI很高，且trace本身有观察开销。调用耗时之和
不是并行阶段elapsed；build wall也不含parent复制，却含真实公开API其余阶段。
这些数值只能证明路径/数量和成本量级，不能替代0478的30对、宣称无扰动
加速比例或批准默认策略。Batched4最终文件同步跨4个TID，run仍在actor单
TID逐个同步，符合实现边界。

外排每臂其余private同步为4次owner、12次scratch directory、8次final
artifact、7次store/scratch目录和38次其他；共137。全trace697次，其中
243次位于六个actor private目录之外，主要属于baseline构建/复制等setup，
明确另计而未塞进build。baseline有界检查54项，无run/workspace/symlink。

## 工具与验证

新工具复用严格fsync/fdatasync解析、0478完整series裁决和实际Cargo程序
选择器；额外拒绝非规范private root、baseline污染、错误/未完成/重复同步、
同TID重叠、run/owner/final缺失、fan-in或样本漂移。按路径精确归属，不把
libtest TGID误当actor线程TID；private之外的调用保留统计。

证据目录`target/verification/adr-0479-l2-diagnostic`，handle42895于
09:01:11 UTC确认终态0（runner终态08:59:11）：新增工具9、复用严格同步
解析12、配对工具10项通过；architecture/formal-docs及相对f71ed3ef的全部
Rust/manifest源码差异为空。实际诊断144.059秒，六臂11帧完整，correlate
通过。没有重编译、重跑180臂、全Engine/SDK/26E2E或workspace。

- 完整trace SHA256：`084c064ad071a5c8b8ff9c0fe68b06a4a2bdc92e716d36cfb21a450e1ce2d253`
- 完整series SHA256：`99031099585b993321def28cf8ccf8779a88fdf0f2d421a521cdd574c0727eda`
- 归因JSON SHA256：`c9854bfc116c420a4b3b4a551d9d3d87894f60bbe9a9338319ced947538fc533`

未获准的沙箱ptrace探测明确失败，产品未启动；随后仅对自有进程树获准跟踪
fsync/fdatasync。没有附加其他进程、采集payload或环境。所有源文件均低于
3000行，main工作树用户`.gitignore`未修改。

## 优化边界

现行共通External Sort的Durable合同要求每组输出同步、完整验证后才删输入，
并由故障矩阵覆盖RunFileSynced切点；本单元不能据临时文件名直接删fsync。
但进程退出时系统从不恢复中间merge，而是先证后删整个私有workspace并从
固定authority重建，因此可继续设计显式、plan-bound的Recomputable策略：
默认/其他消费者保持Durable；owner/root仍耐久；run完整写/flush/校验保持；
最终八文件/Manifest/Ready仍按原同步、FullArtifact和WAL边界发布。必须补
错误/unwind/Exit/TERM/KILL、延迟写错误、清理和重建证明，再做同输入真实
A/B；未通过前Retention默认仍不变。

上述软件候选现已由[ADR-0480](adr/0480-plan-bound-recomputable-sort-runs.md)
和[专项验证](RETENTION_RECOMPUTABLE_RUNS_VERIFICATION.md)交付，但尚未执行
新的正式30对或目标硬件认证；因此本归因记录的性能边界和默认不变结论
继续有效。

物理HDD、独占主机、原生x64/ARM64、规模/混合尾延迟、旧三期限失败及原
全部L3/N保持开放。未专门清盘、上云、合主线或发布，execution_ready=false。

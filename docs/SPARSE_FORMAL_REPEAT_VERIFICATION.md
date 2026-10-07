# 稀疏重建正式 30 对采样与独立耗时审计

- 日期：2026-10-07
- 受测源码：`c9f652ff93fb2084710b965c916910c57aed3b74`
- 结论：采样完整、功能/资源合同通过；60 秒构建 wall 门禁失败，不能标记整组性能通过
- 关联：ADR-0384、ADR-0386；后续验收判定修正 ADR-0388

## 终态与完整样本

正式 AB/BA 30 对从 00:23:17 UTC 到 01:35:43 UTC，launcher/entry 退出 0。
模型测试运行 4,186.81 s；序列包含 header、provenance、60 个 arm 和最终 summary。
原 summary 的 complete/all_passed 均为 true、failed_arms=0、production_certified=false。
**此 all_passed 只检查了旧实现的功能、阶段和资源条件，没有检查已记录的完整 build 耗时。**

独立审计逐项复核了 30 对顺序/唯一身份、同一 series/config、单变量 document reuse、
每臂 restore/open/source_verify/build/result_verify/close、head 1495→1496、256 条输入/输出、
gen3 构建验证路径、模型/session 归还和关闭后 memory/I/O/capacity/queued 归零。
每个启用臂均命中 128 条，实际模型输入由 256 减至 128；没有原生取消尝试。

| 全部样本（不排除超标） | 关闭复用 | 恢复填充复用 |
|---|---:|---:|
| 样本数 | 30 | 30 |
| build P50，s | 52.572510 | 25.854394 |
| build P95，s | 60.435449 | 26.442649 |
| 最大值，s | 65.493688 | 39.701350 |
| 超过 60 s | 2 | 0 |

分位数为 nearest-rank，30 个样本不足以认证生产 P99。逐对启用/关闭耗时比均值为 0.491369，
只是这个恢复填充缓存场景的描述性结果，不证明全冷性能或取消机制提升吞吐。

## 反例与原因边界

零基 pair16/disabled 为 60.435449489 s，pair18/disabled 为 65.493688123 s；即使没有 API 错误，
二者也必须计入原 60 秒性能目标的失败分母。原报告不修改，独立审计显式标记
`sixty_second_build_gate_passed=false`；首次严格审计的失败输出亦保留。

pair16 的 external/source pull 分别为 60.399073/58.864313 s，pair18 为 65.451458/54.289122 s。
代码审查确认源预算只在 projection/source 推进中检查，external publish 还有后续工作；旧
ArmReceipt::passed 只要求计时存在，不比较耗时上限。由现有计数只能定位到额外时间不都在
source pull 内，不能进一步断言是某个 fsync、设备、线程调度或算法。

后续先修正验收判定：功能成功与耗时达标分别记录，超标仍完成结果/关闭验证、保留样本和现场，
整组不通过。再细化 source/sort/final/publish/reopen/commit 的预算和阶段观测，保持 60 秒/4 GiB，
不在已耐久提交后伪造回滚或把成功事务改成“未发生”。此验收修正本身不是性能优化或 SLA 通过。

后续进展：ADR-0388已以61f861ae实现双门禁，确定性旧反例、新配对专项/完整soak与质量检查通过，
见[验收修正验证](PAIRED_WALL_ACCEPTANCE_VERIFICATION.md)。未重跑新版真实模型采样，不覆盖本报告的性能失败。

## 证据与限制

独立分支目录：
`target/verification/adr-0386/formal.O8C83l/`，系列 `reports/sparse-pair-cg60jfe6/`。
保存 launch/artifact/provenance、全部 receipts、summary、entry/launcher result、命令、介质、容量、
`strict-audit-failure.log` 和 `independent-audit-v2.json`。初次空 audit 输出不是有效通过证据。
旧 runner 按旧 all_passed 自动清理了私有测试 workspace/bundle，原始报告仍完整；
不能声称上述超标样本的数据库现场也被保留。

实际 production 优化测试产物 SHA256：
`867417f7357b56c64c9a3b49e2e78bad21ae990a4acddf404cbaaa49f23f3136`。
Rust1.98.1、固定 GCC14.2.0；tracked clean，保留未归属 `:memory:.ses`，未读取其内容。
模型/数据/备份/报告在持久 ext4，编译/编译临时文件在 tmpfs；共享 Virtual Disk 未证明物理 HDD。
容量保护最低 10,587,688,960 B，高于 8 GiB。最大逻辑 memory peak 3,508,848,794 B，不是 RSS。

既有失败 pilot 原样保留。本次不关闭新完整组合、原生 ARM64/互换、物理 HDD、RSS/质量/P99、
安全与 24h/7d/30d 长稳门禁。全产品仍未生产认证。

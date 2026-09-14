# ADR-0154：Retention 制品备份与 Deletion Ledger 恢复闭环

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0008、0058、0144、0150～0153

## 问题

一致备份已经固定 WAL、recovery pack、Storage snapshot 和 Index Catalog 所引用的索引制品，但 Retention
Catalog 使用同一个通用 ArtifactStore 保存独立 generation。若只备份 Catalog 事件而遗漏其不可变八文件，
恢复后的权威对象和 Deletion Ledger 虽然存在，active Retention runtime 却只能失败关闭，后续删除调度也
无法继续。这不满足“备份恢复后相同删除身份并重建 pending 工作”的要求。

## 决策

### 1. Catalog 驱动的制品集合

备份在既有 commit guard 内固定 State、WAL、Storage backup lease、Index Catalog 和 Retention Catalog。对
Retention Catalog 中每个未 `Reclaimed` 且带 artifact binding 的 generation，使用固定的 Retention
ArtifactKey 和 Catalog 中的 Manifest digest 创建只读 export view。正常集合是 `Ready`、`Active`、
`Retired`；若一个已产出不可变制品的 `Ready` generation 后来转为 `Failed`，仍保留其Catalog绑定制品，
避免备份生成悬空引用。

不得扫描 artifact 根目录猜测活跃集合；没有Catalog artifact binding的staging/orphan不进入一致备份，
`Reclaimed` 制品也不得复活。未知、缺失或摘要不匹配的 Catalog 引用使整个备份失败，不降级为仅备份
WAL/Catalog。

### 2. 复用通用发布和完整性合同

Retention 与其他不可变索引制品共享 `LocalArtifactStore::export_view`、逐文件长度/BLAKE3证明、
`BackupPlan` 限额、bulk I/O governor、目标端写入、fsync、原子 Manifest 发布和最终恢复校验。数据库备份层
只负责从两个 Catalog 枚举引用，不增加私有复制循环、codec、CRC 或文件名规则。

导出路径仍位于规范 `index-artifacts/` namespace，因此恢复端无需格式转换。Manifest seed 会再次证明
ArtifactKey、provider、descriptor/config digest 和文件集合，Retention runtime 打开时再执行页级 CRC、
codec、关系完整性和 authority binding 校验。

### 3. Deletion 恢复语义

Deletion Intent 已随同一 Storage snapshot 和 WAL 进入备份。恢复测试必须同时证明：

1. deletion ID、target digest、source commit 和七域初始状态逐字节等价；
2. active Retention generation 从备份制品重开，而不是退化为 unavailable；
3. 已逻辑删除的 Artifact/Chunk/Claim 不重新出现在 current authority；
4. 未完成的六个物理域仍为 pending，恢复不能把本机 cache/lease 等运行时事实伪造成 proof。

本 ADR 不把“备份包含 ledger”解释成 `backups` 域已经 acknowledged。完整 backup inventory、备份到期删除
确认和 restore-before-read deletion manifest 仍由后续 proof provider 实现。

## 模块与资源边界

- `engine/backup.rs`：Catalog 枚举与通用 artifact export helper；
- `index-artifact-local`：安全路径、Manifest/文件强校验和只读 lease；
- `backup-local`：有界复制、CRC/强摘要复核、故障原子发布；
- `retention_runtime`：恢复后的完整制品打开、catch-up 和查询证明。

枚举数量受 Catalog 现有 generation hard limit约束；每个 export view 受文件数、单文件字节和 generation
总字节限制；复制保持流式，不把制品载入内存。HDD、SIMD CRC/压缩和异步 I/O 的启用仍由共通 capability
与实测门禁决定，不在此层分叉持久格式。

## 硬门禁

1. active Retention + Deletion Intent 的备份在新目录恢复后保持同一 ID/digest/commit/obligations；
2. 恢复后的 runtime 为 Active，generation/head正确，剩余 due 集合与源库一致；
3. 缺文件、Manifest/文件摘要损坏、错误 generation 或 Catalog binding 时备份/恢复失败关闭；
4. reader lease 与备份并发时，export view 固定同一不可变 generation；
5. 备份故障注入、真实服务 E2E、正式文档、3,000行、x86-64与ARM64质量门禁保持通过；
6. 性能数字只来自持久工作盘或指定物理HDD，`/tmp`/tmpfs不作为吞吐或延迟证据。

## 不采用

- 不递归复制整个 artifact 根目录；
- 不因 Retention 制品缺失而生成“部分成功”备份；
- 不把 Catalog JSON、单层 CRC 或文件存在性当作完整制品证明；
- 不在备份层复制 Retention 页codec、压缩或SIMD实现。

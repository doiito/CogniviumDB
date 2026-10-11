# Retention可重算排序run验证

- 日期：2026-10-11
- ADR：[ADR-0480](adr/0480-plan-bound-recomputable-sort-runs.md)
- 设计提交：`7c5af3e0`
- 实现提交：`ac667381`
- 结论：软件正确性L1/L2通过；默认保持Durable，非功能与发布门禁开放

## 已实现边界

通用External Sort新增`ScratchRunDurability`策略SPI。`Durable`是缺省值，
仍同步每个完整run；`Recomputable`只跳过中间run的`sync_all`，不跳过完整
writer finish/flush、受治理写入、CRC/BLAKE3/fence、重开全文件验证、owner
文件同步/rename、workspace/root目录同步、最终Artifact文件/Manifest发布、
FullArtifact重开或Ready WAL耐久。

该非默认策略同时进入SortPlan摘要、运行期精确I/O收据及Retention external
run-chain摘要。默认字段从规范JSON省略，因此既有Durable计划摘要不变；
默认external digest继续使用原始字节序列。只有Recomputable才追加独立
domain、表身份、策略tag和实际`recomputable_run_sync_skips`，既防止把新
执行语义伪装成旧摘要，也不制造开发期兼容reader。

Retention物理工厂要求显式`RetentionBuildSourceRecovery::FixedAuthorityRestart`。
缺少该能力时，在source扫描和workspace I/O之前拒绝；Engine只在既有固定
head/source digest、可重扫authority和全量重建合同上声明该能力。projection
migration仍强制Durable。serve、verify、backup共享的显式开关是
`--retention-build-recomputable-sort-runs`，环境变量为
`COGNIVIUM_RETENTION_BUILD_RECOMPUTABLE_SORT_RUNS`，遗漏时为false，并与最终
文件同步参与者策略正交。

## 正确性与故障证据

| 范围 | 结果 | 关键断言 |
|---|---:|---|
| External Sort核心 | 47/47 | 默认编码/摘要、精确sync/skip、完整重开验证、内存与scratch归零 |
| External Sort fault矩阵 | 4/4 | 原Durable/reconcile矩阵不变；Recomputable新增12个Error、12个panic、12个独立exit切点 |
| Retention Paged | 129/129 | 能力前置拒绝、四表真实构建、默认摘要等于旧算法、策略/skip摘要绑定 |
| Engine直接消费者 | 5/5 | projection拒绝、组合策略、配置边界、migration收据拒绝非零skip |
| cogniviumd CLI | 3/3 | 默认false、显式flag、与1～8最终同步参与者独立、三命令同一env |

真实多run表对照产生逐字节相同的`.tree/.data`最终制品。Durable收据满足
`file_sync_calls == runs_created + 1`且skip为0；Recomputable满足
`file_sync_calls == 1`、`skip == runs_created`、`runs_verified == runs_created`，
其中保留的一次文件同步是owner标记，不是run同步。resident/empty路径没有
run，两个计数均为0。故障后reconcile只验证并删除私有workspace，再从同一
固定authority从头构建；`RunFileSynced`在Recomputable路径明确不触发。

完整fault测试还保留原owner-last成员清理矩阵。新增Recomputable边界为
workspace/root、owner temporary/written/file-synced/installed/directory-synced，
以及run created/written/verified/before-remove/removed；跳过的run sync不以
虚假fault事件替代。每个Error、panic和exit场景都证明清理后可在同一根重试，
结果有序、父内存归零且namespace为空。

## 工具链与门禁

本轮使用规定工具链：Rust/Cargo 1.98.1、`/usr/local/gcc-14.2.0`，ARM64通过
`/base-devp/rust-builder-linux-musl-14.2.0`及原
`scripts/check-arm64-cross.sh`。构建与测试使用持久`/dev/sdd1` ext4下的
target/TMPDIR，不把`/tmp` tmpfs结果当磁盘证据。

- 三个受影响crate的全target、全feature测试编译通过；
- 三个受影响crate的`clippy --all-targets --all-features -D warnings`通过；
- 原ARM64 musl全工作区交叉检查通过；
- architecture、formal-docs、格式及diff检查通过；
- 修改文件最大1,648行，全部低于3,000行规则；未修改用户主工作区
  `.gitignore`。

四表原30秒测试曾在共享盘`/proc/pressure/io full avg10`约72%时一次并发、
一次隔离失败；不改原deadline、记录数、fan-in或帽。压力降至约1.3%后同一
二进制同一参数隔离重跑1.02秒通过。该现场说明I/O型门禁必须串行并记录
系统压力，不说明Recomputable有性能收益，也不关闭历史期限失败。

## 当前裁决与开放门禁

后续ADR-0481已经交付独立性能A/B基础设施及6个debug smoke actor；它实际
证明68次metadata差分，但系列I/O PSI越过5%且不是production 30对，离线
裁决仍为numeric/default false，见
[配对记录](RETENTION_RECOMPUTABLE_PAIRED_VERIFICATION.md)。因此仍不能根据
逻辑sync或单样本推导P95、RSS或HDD收益，也不能把0479的strace累计耗时直接
相减。生产默认继续是Durable；0478的Batched最终同步数值失败保持原结论。

默认资格需要另一个先行设计冻结普通production程序、Immediate最终发布、
30对交替顺序、source/artifact/收据身份、RSS/process-I/O和skip见证，再比较
Durable Immediate与Recomputable Immediate。目标物理HDD、原生x86-64与
ARM64、双向互产互读、规模/RSS/P99、混合前台干扰、设备断电、完整最终
发布故障、安全/fuzz/长稳及全L3/N仍是硬门禁。以上完成前
`execution_ready=false`，显式开关只用于受控验证。

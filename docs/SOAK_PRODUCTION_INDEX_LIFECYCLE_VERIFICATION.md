# Production Complete索引生命周期首槽验证记录

## 范围与结论

本记录验证[ADR-0352](adr/0352-production-index-lifecycle-rotation.md)的第一批实现：版本化八槽注册表、分页全文首槽、
build/activate/reclaim三提交状态机、任意已提交前缀重开、精确请求幂等，以及Production Complete第四窗口的精确head合同。

该首槽的软件实现与自动化门禁已完成，但完整索引轮转仍为`Partial`。Claim分页向量、Claim图、graph analytics、
Resource scalar、Memory全文、Memory temporal和真实learned-sparse七个槽尚未取得同等级的长稳执行证据；真实supervisor
完整轮转、索引专属故障矩阵、物理HDD/NVMe、原生ARM64及24h/7d/30d也仍开放。因此profile继续在控制目录发布前失败关闭。

## 模块与轮转合同

- `workload/indexes/registry.rs`冻结八个唯一、连续且有界的槽，选择公式只依赖窗口sequence和不可变cadence；
  溢出、非到期窗口、重复ID和未知配置均失败关闭。
- `workload/indexes/executor.rs`只使用公开、provider-neutral的Database API，不访问私有builder、页格式或Engine状态；
  registry、执行器和模块入口分别保持244、539和4行。
- 非Smoke计划的最小窗口数同时受认证时长、所有operation cadence及`index_every_windows * 8`约束；默认完整轮转至少32个窗口。
- 首槽固定为`claim-fulltext`与分页全文provider，配置由`WorkloadPlan`派生并绑定文档、候选、I/O、内存、页大小和压缩上限。
- learned-sparse槽在没有已验证、模型摘要绑定的runtime配置时显式失败，不能使用测试producer或空向量冒充生产能力。

## 三提交、重放与恢复

每次到期生命周期精确消费相邻的`IndexBuild`、`IndexActivate`、`IndexReclaim`计划提交。执行器对每个API立即使用同一
idempotency key重放，并核对ID、generation、commit sequence、trace和`idempotent_replay`。最终状态还要求：

- catalog只有一个目标active generation，provider和规范JSON配置逐字段相等；
- 不残留Retired逻辑债务，首轮零回收仍产生明确的耐久事务；
- 持久制品存在且`Database::verify`返回`FullArtifact`语义scrub；
- runtime/catalog generation一致，watermark精确等于reclaim计划序位，状态为Healthy；
- 后续strict retrieval无degradation，重开后结果和完整verify不变。

独立恢复测试分别在build、activate和reclaim已经提交后关闭Database，重开并执行完整生命周期；三种前缀都只补齐或重放
计划内事务，并精确收敛到窗口最终head。

## 精确请求幂等

索引build、activate、rollback和reclaim现在为请求生成domain-separated BLAKE3摘要，摘要绑定operation、逻辑index ID及
规范序列化请求。摘要与管理响应写入同一Integration WAL记录并由恢复重建：

- 同tenant、key和完全相同请求在进程内及重启后返回原事务并标记重放；
- 同key改变provider config、generation、CAS前代、rollback目标或reclaim policy返回typed Conflict；
- 漂移拒绝不推进head，也不产生新的catalog、audit或outbox事实；
- WAL恢复拒绝重复耐久key、非64字符小写十六进制摘要及“有摘要无响应”的损坏状态；
- 旧的无摘要operation不能被索引管理接口误当作精确请求重放。

HTTP测试进一步证明build和activate的首次、同请求重放及请求漂移409，并核对失败后head不变。OpenAPI同步声明分页全文、
分页稀疏provider和`claim-sparse`逻辑索引，并把同key请求漂移列入四个管理端点的409合同。

## Production Complete第四窗口

默认前四个窗口在仓库持久工作目录真实执行全部已接通业务和Memory模块。第四窗口额外构建分页全文generation 2、激活并
提交reclaim：

- 四个窗口最终精确head为91，不接受范围或“至少”判断；
- active generation为2，provider和持久artifact绑定正确；
- current/historical/strict hybrid retrieval、完整verify及关闭重开后再次检索/verify均通过；
- 一次三提交生命周期只增加一个`index_operation`和一个maintenance latency样本，三个稳定事务事实进入窗口oracle。

该测试直接使用持久工作区Database执行器；由于完整profile仍有未实现槽，真实root supervisor按照失败关闭合同仍拒绝发布
Production Complete认证控制目录。这是正确的未完成状态，不把组件集成测试表述成完整profile E2E。

## 已执行门禁

- `cargo test --locked --offline --workspace --all-targets --all-features -- --test-threads=1`；主库472项通过，
  `cognivium-soak` 23项通过，既有660场Core Durable故障矩阵无回归。
- `cargo clippy --locked --offline --workspace --all-targets --all-features -- -D warnings`。
- 使用Rust 1.98.1及`/usr/local/gcc-14.2.0`执行全workspace、all-target、all-feature production build。
- `./scripts/check-arm64-cross.sh`使用`/base-devp/rust-builder-linux-musl-14.2.0`的GCC 14.2.0完成ARM64交叉检查。
- `./scripts/check-architecture.sh`与`./scripts/check-formal-docs.sh`；正式源码和文档单文件不超过3,000行。
- `./scripts/check-client-sdk.sh`完成Rust、Go、Java 8、Python和TypeScript合同、边界及可复现包门禁。
- 在仓库持久工作目录设置`TMPDIR`后执行`./scripts/test-e2e.sh`，以及索引管理HTTP定向测试和四窗口集成测试。

## 未关闭硬门禁

- 其余七个槽的真实执行、各自typed查询oracle、FullArtifact或内存索引证明、部分提交恢复和完整轮转E2E。
- 每个槽的WAL sync/publication不确定性、进程exit/TERM/KILL、并发reader lease与物理quarantine/purge债务矩阵。
- 非tmpfs持久盘上的build/open/query/scrub/reclaim调用、逻辑/物理I/O、RSS、scratch和空间峰值报告；指定物理HDD/NVMe
  cold/warm与前台查询、写入、checkpoint、backup干扰。
- 原生x86-64/ARM64完整轮转和制品互读；交叉编译不等于原生运行证据。
- 24h/7d/30d长稳、真实near-full/ENOSPC、硬件断电及完整retention协同。

本切片没有改变索引磁盘格式或默认查询算法，也没有用理论压缩比、tmpfs吞吐或单槽短测替代完整性能认证。

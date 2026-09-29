# Format 1.3 单一生产路径验证

日期：2026-09-28
状态：开发期单格式切换完成；正式发布非功能认证仍开放

## 已关闭的合同

- 分页向量Provider的唯一常量、首选格式、capability、build、open和scrub入口均为1.3；旧版本及未知版本在
  artifact/workspace I/O前失败关闭。
- 生产树已删除1.0～1.2的metadata、directory、page-route、data、旧量化reader/writer/query与对应旧性能入口，
  不是用条件编译保留死分支。
- 只保留External builder。正式路径从受治理的可重放authority执行profile、外排与merge，恰好产生六个最终文件，
  再从Store range完成FullArtifact reopen/scrub后发布Index。
- `Engine::build_index_generation`使用Provider首选1.3，不需要测试专用版本旁路。KNN、rerank、delta overlay、重启和
  数据库backup/restore都走同一公共入口。
- 最小配置在摘要前补齐完整算法与资源上限；高维L2/Cosine选择RaBitQ4/centroid，低维、双曲和metric-neutral路径
  选择exact-FP32/single。单侧显式算法有相容补全测试，完整显式配置保持原值。
- Point Route的locator下界使用1.3分区数据header大小，构建、读取与scrub一致。

## 自动化证据

本次切换后的针对性验证：

```text
cargo test -p cognivium-index-vector-paged --lib --all-features
142 passed; 0 failed

cargo test --lib engine::paged_vector_tests --all-features
6 passed; 0 failed

cargo test -p cognivium-index-vector-paged --all-features --all-targets
142 unit passed; format 1.3 fault matrix 4 passed;
mutation gate 1 passed; persistent scale gate 1 ignored by explicit design
```

单侧显式算法补全又增加独立单元测试，证明64维显式exact候选不会自动配centroid，显式single分区也不会自动配
RaBitQ4。后续工作区级命令作为本记录的最终门禁：

```text
cargo check --workspace --all-targets --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
./scripts/check-architecture.sh
./scripts/check-formal-docs.sh
```

提交`073874e`后，本次变更直接影响的`cognivium-index-api`与`cognivium-index-vector-paged`又使用GCC 10.3
ARM64 sysroot通过`aarch64-unknown-linux-gnu --all-targets --all-features`交叉检查。GitHub原生x86-64/ARM64 job
在执行任何step前被账户计费/额度状态拒绝，云测试主机则是x86-64且磁盘型号为`LOGICAL VOLUME`；两者均不能形成
缺失的原生ARM64或物理HDD认证，故下列门禁状态不变。

既有独立证据继续适用：2,034-case格式变异、真实Provider/Store故障矩阵、备份恢复、双曲精确基线以及2,000×64
持久卷scale smoke。它们验证正确性与资源编排，不外推成生产规模或物理介质性能结论。

## 尚未关闭的发布门禁

- 默认1,000,000×64 x86-64 production单次RSS/workspace报告已通过；受治理run reader已将scratch read calls
  减少99.8177%且最终文件/内存峰值不变；长期构建分布仍开放；
- 可证明为旋转介质的物理HDD cold、warm、mixed以及查询/构建/备份干扰矩阵；
- 原生x86-64和原生ARM64分别生产并互读相同artifact，包含SIMD对拍和性能证据；
- 真实领域金标的Recall@K、NDCG与精确FP32对照；合成self-hit不替代质量认证；
- 长期coverage-guided fuzz、sanitizer与持续故障注入。

因此可以准确陈述“开发树只使用最新format 1.3”，但在上述证据关闭前不得陈述“CogniviumDB已完成首次正式发布认证”。

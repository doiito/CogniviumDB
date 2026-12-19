# 受管副本晋升验证记录

- 日期：2026-09-17
- 规格：[ADR-0226](adr/0226-externally-fenced-managed-replica-promotion.md)
- 状态：本地x86-64持久ext4功能与质量门禁已覆盖；部署级外部栅栏、物理HDD认证、逐发布边界独立进程退出矩阵和当前提交原生ARM64仍开放

## 验证范围

本记录只证明受外部authority授权的人工晋升内核。它不证明CLI能够关闭远端旧主，不证明自动故障检测、自动选主、quorum、共识、同步复制或零RPO。

验证环境为`x86_64-unknown-linux-gnu`、Rust 1.94.1，工作树位于`${TEST_BLOCK_DEVICE}`上的持久ext4。测试fixture通过`tempdir_in(current_dir)`创建在`${PERSISTENT_DIR}`，没有用`/tmp`或tmpfs作为存储性能证据。该宿主未完成独占、设备型号、cache protocol和另一原生架构声明，因此本记录不能认证物理HDD性能或双架构发布门禁。

## 协议与模块证据

- `replication-api/promotion.rs`定义版本化challenge、authorization、record和object-safe `PromotionAuthority`；摘要绑定旧generation/receiver、新seed、authority、decision、单调fence token、授权窗口和外部证据。
- `replication-local/promotion_control.rs`以受治理的create-new、文件sync、no-replace rename和目录sync发布不可变`PROMOTION.json`；重开、备份和source state均执行绑定复核。
- `engine/replication/install/promotion.rs`独立承担路径规范化、CURRENT完整证明、seed生成/复用、authority调用、私有目标构建、可写source初始化、二次授权/CURRENT fence、完整回读和原子发布。
- 稳定目标锁永不unlink，打开后校验路径与descriptor身份；crash workspace只有在名称、真实目录、owner marker和精确成员均通过时才删除，未知或特殊成员失败关闭。
- seed与目标分别在同父目录私有workspace中构建，最终使用no-replace rename；输出已继续写入后，相同promotion record仍可完整验证并返回幂等成功。
- `cognivium-replica-admin promote`要求显式`--confirm-old-primary-fenced`，但文档明确该参数只是受信操作者断言；部署可通过同一SPI替换为签名、KMS、共享lease或仲裁服务。

## 自动化场景

API与本地控制测试覆盖：

- 每个隔离身份字段改变都会改变规范摘要；
- 相同旧/new lineage、head不一致、过期授权、challenge篡改和零fence token失败关闭；
- promotion record首次发布、幂等重开、冲突、损坏、source绑定和备份可见性；
- 并发目标锁拒绝、合法crash workspace回收、伪造owner workspace保留并报错。

Engine集成测试在持久工作盘创建真实源库、备份、旧lineage package和三代受管副本，并验证：

1. CURRENT head=3完整校验后生成不可变seed及可写新主；
2. 新主的seed/source/audit均绑定同一晋升决策；
3. 同一请求首次重试以及新主继续写入后的重试都幂等成功；
4. 新主首个package为head=4并从新seed摘要连续；
5. 晋升备份可直接重开，`PROMOTION.json`、source identity和head保持一致；
6. 新副本从新seed播种后拒绝旧lineage head=4包，接受新lineage head=4包；
7. authority拒绝、路径重叠、不完整既有目标和损坏seed均不会发布目标。

独立进程E2E通过正式CLI执行旧主backup/source、受管seed、安装到head=2、verify、人工晋升、新主写入/导包和新副本播种；旧lineage分叉head=3安装返回`REPLICA_SOURCE_MISMATCH`，新lineage head=3安装成功。

## 本次质量门禁

以下命令必须在提交前全部成功：

```bash
cargo fmt --all -- --check
cargo test --workspace --all-targets --all-features -- --test-threads=4
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo build --workspace --all-targets --all-features --profile production --locked
./scripts/check-formal-docs.sh
./scripts/check-architecture.sh
git diff --check
```

本次执行结果：上述七项全部以退出码0完成；workspace全量测试包含主库339项通过/5项显式opt-in忽略、复制本地crate 66项通过、复制API 16项通过及所有独立进程E2E，未出现失败。production locked build使用独立优化profile完成。被忽略项均要求显式持久性能报告、双原生互换fixture或旧版本writer，不以“未运行”计为已认证。

定向持久盘门禁还包括：

```bash
cargo test --all-features engine::replication::promotion_tests::managed_replica_promotion_reseeds_writable_source_and_new_replica -- --exact --nocapture
cargo test --all-features engine::replication::promotion_tests::managed_replica_promotion_rejects_unfenced_or_overlapping_target_before_publication -- --exact --nocapture
cargo test --all-features --test replica_admin_process backup_seed_package_install_verify_and_replay_are_process_safe -- --exact --nocapture
```

三项定向门禁与其后workspace全量模式中的相同场景均通过。

## 开放硬门禁

- 由真实部署authority提供的旧主存储/网络/写租约隔离证明与长期failover drill；
- seed、目标、`PROMOTION.json`、rename和父目录sync全部耐久边界的Error、panic和独立`exit`矩阵；
- 独占物理HDD cold/warm 30对、前台P95/P99干扰、断电、真实ENOSPC和介质错误；
- 当前提交在原生x86-64与ARM64上的相同fixture生成、逐字节规范摘要比较和双向消费；
- 自动故障检测、选主、quorum、共识、同步复制和跨主机legal-hold/backup引用协调。

开放项保持需求追踪状态为`Partial`，不得用本地绿色测试或人工确认参数将其改写为已完成。

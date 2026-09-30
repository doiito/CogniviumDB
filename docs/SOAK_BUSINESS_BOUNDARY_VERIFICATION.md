# Core Durable 业务持久边界故障恢复验证记录

日期：2026-10-01
状态：ADR-0349 软件故障恢复矩阵完成；完整 production 长稳认证仍为 Partial

## 结论

`core-durable@1.0` 的真实 supervisor/worker 路径已经覆盖部分 ingest、checkpoint、backup、restore 的业务完成边界，
以及它们所经过的 WAL、Storage、recovery pack、WAL retention、备份发布、恢复发布和外层稳定代际发布边界。
每个正式矩阵点均覆盖可返回 Error、panic/unwind、独立进程 `Exit(86)`、外部 SIGTERM 和外部 SIGKILL；故障后的
attempt 2 使用同一耐久请求和业务身份在原目录恢复。660 个正式进程场景全部通过。

本结论证明用户态进程故障后的软件恢复，不证明硬件断电、控制器写缓存丢失、文件系统崩溃、真实 ENOSPC、物理 HDD
性能或原生双架构长时间稳定性。完整 production profile 与 24 小时、7 天、30 天认证仍为开放门禁。

## 实现合同

- `durable_generation` 为 backup/restore 提供共通确定性 staging 状态机。最终 `window-*` 只验证、不覆盖、不删除；
  私有 `.window-*.staging` 只有在受限遍历证明名称、深度、路径、成员和文件类型全部合法后才允许清理。
- staging 构建完成后先完整验证，再以 Linux `renameat2(RENAME_NOREPLACE)` 发布，同步父目录，并从最终路径再次完整验证。
  已完整恢复的 staging 在 rename 前只执行一次全量验证，避免无意义的重复全量 hash 扫描；最终路径复核仍保留。
- `worker_fault` 只在测试或显式 `fault-injection` feature 下编译。默认构建既不接受 `--soak-fault-*` 参数，也不把
  `cognivium-testkit` 链入普通依赖图。
- pause rendezvous 先以 0600 私有 pending 文件写入有界 marker，完成文件 sync、no-replace hard-link 发布和父目录 sync
  后才停驻。测试端通过 `/proc` 同时证明 marker PID 是 supervisor 的直接子进程和进程组首领，才向该进程组发送信号。
- 测试驱动使用 RAII 回收 supervisor；只有再次通过 `/proc` 身份检查的直接子进程组才会在失败清理时收到 SIGKILL。
- 每次失败必须留下一个连续 diagnostic 而无成功 event；恢复后恰有一个 attempt 2 成功 event，最终 head 为 2，
  ingest/checkpoint/verify/backup/restore 计数分别为 2/1/1/1/1。
- backup 与 restore 最终 Manifest 的 commit、文件数、字节数和摘要必须一致，两个根均无 staging 残留。
- 所有新增生产 Rust 文件和测试驱动均低于 3,000 行；业务编排、发布状态机、故障适配与进程矩阵分属独立模块。

实现提交：`8a842ea test: recover durable soak business boundaries`。

## 覆盖矩阵

业务完成边界共有 5 个 case：

- `ingest_committed` occurrence 1 和 2；
- `checkpoint_completed`、`backup_completed`、`restore_completed` occurrence 1。

它们乘以 5 种故障动作，共 25 个进程恢复场景。

下层首 occurrence 共有 93 个边界：

| 域 | 边界数 |
| --- | ---: |
| ingest WAL append | 10 |
| checkpoint Storage publication | 9 |
| checkpoint recovery-pack publication | 14 |
| checkpoint WAL retention | 14 |
| backup publisher | 16 |
| backup outer generation | 7 |
| restore publisher | 16 |
| restore outer generation | 7 |
| 合计 | 93 |

93 个边界乘以 5 种动作，共 465 个进程恢复场景。

可重复边界另有 34 个 case：10 个 ingest WAL 点使用 occurrence 2；backup/restore 各自对目录创建/同步和
文件创建/复制/同步/验证，按真实产物形状动态选择中间与最后 occurrence。34 个 case 乘以 5 种动作，共 170 个场景。

正式矩阵合计 `25 + 465 + 170 = 660` 个进程恢复场景。测试还单独执行 1 个真实进程组 SIGTERM rendezvous
恢复冒烟和 1 个无关 PID 拒绝负例。外层稳定代际另外以 7 个点 × Error/panic 做 14 个模块级注入用例，并覆盖
损坏最终代际保留、staging symlink 保留拒绝及已完成 staging 单次预发布验证。

## 自动化证据

全部根目录位于 workspace 的 `target/soak-business-fault-e2e`，不使用 `/tmp` 或 tmpfs 作为性能或持久性证据。

```text
cargo test --locked --test soak_business_fault_process --features fault-injection -- --test-threads=1
13 passed; 0 failed
660 formal process recovery cases plus rendezvous smoke and wrong-PID negative

cargo test --locked --workspace --all-targets --all-features
passed; no failures
soak_business_fault_process: 13 passed in 1091.31s

cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
passed

cargo build --locked --workspace --all-targets --all-features --profile production
passed in 6m 47s

./scripts/check-arm64-cross.sh
passed in 39.26s; aarch64-linux-musl GCC 14.2.0

./scripts/check-architecture.sh
ARCHITECTURE PASS

./scripts/check-formal-docs.sh
FORMAL REFERENCE PASS
```

默认产品隔离另经以下检查确认：

```text
cargo tree -e normal -i cognivium-testkit --no-default-features
no normal dependency path

cargo run --locked --bin cognivium-soak -- worker --help
no --soak-fault-* option
```

## 仍开放的发布门禁

- 完整 production profile 的 Memory、GraphRAG、索引 build/activate/catch-up/reclaim、retention、容量拒绝、
  credential 轮换和受控 fault cadence；
- 真实 near-full/ENOSPC、硬件断电、设备写缓存丢失和文件系统崩溃注入；
- 可证明为独占真实旋转介质的 HDD cold/warm/mixed、前台/维护干扰和 leaf 物理计数；
- 当前提交在原生 x86-64 与 ARM64 上使用同一计划的恢复、互操作、资源和性能验证；交叉编译不替代原生运行；
- 24 小时、7 天和 30 天长稳，以及制品签名和跨报告正式认证发布。

# Storage 操作级容量清单验证记录

本记录验证 ADR-0074 的操作级单遍 capacity/generation inventory。它不改变 Manifest、Base、Run、CRC、压缩、SIMD 或 I/O backend，也不增加持久 space ledger。磁盘 namespace 仍是每次新维护操作的权威来源。

## 实现边界

- 设计提交 `982b386`；生产实现和可复现 benchmark 提交 `8c84028`。
- `OutputInventory` 在 storage maintenance mutex 内以一次 64-entry 流式 fold 扫描 root 与 quarantine，同时折叠受管 bytes、entries 及活动/orphan/staged Base/Run 的最大 generation。
- 每个 Base/Run 在创建 staged sink 前按 `current + maximum file + max Manifest` bytes、`current + staged/link + Manifest temporary` entries 准入。编码完成后，实际 bytes 不超过 token 才推进一个物理文件，并在此后执行 hard-link；旧文件未实际回收前不提前扣减。
- freeze、每次 compaction iteration、global checkpoint、history augmentation 与 range checkpoint 各使用一份 inventory。失败或 crash 直接丢弃，下一操作从实际 namespace 重建；maintenance metrics 仍重新读取磁盘，不用旧 inventory 冒充观测。
- `/metrics` 暴露 `storage_output_inventory_scans_total`、`storage_output_inventory_admissions_total` 与 `storage_output_inventory_reused_admissions_total`；计数只用于观测，不参与准入。

## 正确性与故障门禁

storage-local 针对性套件为 109 passed、12 ignored。新增覆盖 root+quarantine bytes/entries/staged generation oracle、130 个 future orphan、byte/entry exact boundary 与 `+1` 拒绝、按实际小文件推进、encoded output 超 token 不变、unknown/symlink/generation overflow fail-closed，并要求 metadata reservation 静止归零。

生产组合计数测试证明：4 次 freeze 与 3 次 compaction 只建立 7 份 inventory、每份 Run+Manifest 两次 admission；至少 4 个 Base 的 global checkpoint 只扫描一次；history augmentation 只扫描一次；带 preparation freeze 的 range checkpoint 是两个独立原子维护步骤，因此扫描两次而不是按其五个输出/Manifest admission 扫描。既有 publication Error/unwind/独立进程 exit、reader lease、orphan、quarantine、backup、旧格式与 HTTP E2E 门禁不删除。

2026-09-11 对实现提交 `8c84028` 加本记录候选文档执行完整 `./scripts/verify.sh`：固定 gate-tool 自测、fmt、严格 Clippy、workspace all-target tests、locked production build、架构/3,000 行/safe-core/正式文档、Storage/WAL/recovery-pack/backup 的故障与独立进程矩阵、实际旧 writer 兼容以及六轮 HTTP E2E 全部通过。该结果来自本地 x86-64，不代替原生 ARM64 job。

GitHub Actions [run 34552444684](https://github.com/doiito/CogniviumDB/actions/runs/34552444684) 对提交 `660d446` 的 `quality-x86-64`、`quality-arm64` 与 `audit` 均在任何 step 启动前结束，三个 job 的 annotation 一致报告近期账户付款失败或 spending limit 需要提高；跨架构 portable job 因上游未运行而 skipped。该红灯是外部 billing 阻塞，不解释成源码测试失败，也不把原生 ARM64 或跨架构互换门禁降级为通过。

## 持久 ext4 production A/B

- 原始报告：[2026-09-11-storage-operation-capacity-inventory-ab.json](performance-reports/2026-09-11-storage-operation-capacity-inventory-ab.json)。
- SHA-256：`eaad5e023dc9d16cd0ddbd68a3932ef663c6293337aea846f6c57e2089c60232`。
- 实现 revision：`8c84028892c18ee7ffae0675d998546f3334e290`。
- x86-64 production profile；数据和报告位于 `/dev/sdd1` 映射的 ext4 持久工作盘，设备报告为 Virtual Disk/ROTA=1，宿主不独占。
- 0/64/4,096 个初始零字节受管文件，1/16/128 次 admission，每 case 30 对交替样本。两臂创建相同输出并核对最终 entry 数；setup、cleanup、正确性枚举和目录 sync 排除在计时外。

| 初始条目 | 准入 | repeated / inventory P50 | 配对均值变化 | 95% 区间 | repeated / inventory metadata operations |
|---:|---:|---:|---:|---:|---:|
| 0 | 1 | 44.0 / 46.9 µs | +6.61% | -1.59%～+15.48% | 90 / 90 |
| 0 | 16 | 251.5 / 87.6 µs | -63.29% | -66.99%～-59.15% | 5,040 / 90 |
| 0 | 128 | 8.384 / 0.563 ms | -93.12% | -93.64%～-92.52% | 257,280 / 90 |
| 64 | 1 | 136.7 / 142.3 µs | +3.20% | -5.06%～+12.32% | 2,040 / 2,040 |
| 64 | 16 | 1.260 / 0.195 ms | -85.43% | -87.26%～-83.69% | 36,240 / 2,040 |
| 64 | 128 | 16.236 / 0.661 ms | -95.52% | -95.89%～-95.10% | 506,880 / 2,040 |
| 4,096 | 1 | 5.559 / 5.362 ms | -2.92% | -7.36%～+1.77% | 124,890 / 124,890 |
| 4,096 | 16 | 69.091 / 5.669 ms | -91.73% | -92.12%～-91.18% | 2,001,840 / 124,890 |
| 4,096 | 128 | 553.847 / 6.247 ms | -98.87% | -98.92%～-98.81% | 16,231,680 / 124,890 |

inventory arm 总计 270 个操作只执行 270 次扫描，13,050 次 admission 中 12,780 次复用。4,096-entry × 16/128 的区间上界小于零，满足预定门槛；单 admission 两臂扫描和 metadata operation 相同，区间跨零。所有 case 的 process physical read bytes 都为零，说明页面/dentry 已热；结果不能描述为物理 HDD cold-cache 提速，也不能替代维护干扰 P95/P99、设备队列、ENOSPC/介质错误和原生 ARM64 认证。

## 复现

```bash
export COGNIVIUM_CAPACITY_INVENTORY_ROOT=/persistent-volume/cognivium-capacity-inventory
export COGNIVIUM_CAPACITY_INVENTORY_REPORT=$PWD/docs/performance-reports/new-capacity-inventory.json
cargo test --locked --offline --profile production -p cognivium-storage-local \
  lifecycle::inventory_bench::persistent_operation_capacity_inventory_ab -- \
  --ignored --exact --nocapture
```

根目录必须预先存在且位于非 tmpfs/ramfs，报告必须尚不存在。真实物理 HDD 的 cold/warm、并发查询+checkpoint、24h/7d/30d 回收债务和原生 x86-64/ARM64 性能仍是外部发布硬门禁。

# 外排序 HDD Codec 验证记录

状态：production 工具、持久盘 regression 与证据语义完成；物理 HDD、完整 Engine 与原生 ARM64
认证未完成。

日期：2026-09-13

## 工具与正确性

ADR-0122 的 opt-in integration test 在生产 external-sort 路径执行 Raw、Adaptive LZ4 fast 和
Adaptive Zstandard level 1。四类输入各有 30 组轮换三臂，共 360 个完整样本；每个样本包含
sorter/session 准入、512 条逆序记录生成与 push、强制 multi-run/multi-pass、spill/merge、全部
run 重开验证、最终顺序消费、`fsync` 和 workspace 清理。每次均校验三臂输出 count/digest
一致、严格 key 顺序、codec/CRC 收据、main/session 预算归零、scratch 为空及 governor 无失败/
在途请求。

非 ignored 合同测试另覆盖四种 deterministic fixed-size 分布互异、block stat checked delta/
倒退拒绝和 percentile 边界。strict Clippy、external-sort 的 32 项 unit、Error/unwind/独立 exit
故障矩阵、orphan reconcile、架构与正式文档门禁均通过。

## 本次持久虚拟盘 smoke

原始报告按 case 无损归档，入口为
[external-sort-codec-index.json](performance-reports/2026-09-13-external-sort-codec-persistent-smoke/external-sort-codec-index.json)，
SHA-256 `c89ad1b2387197334d38eb214395b6eb35c7d193a5af934fdb3aa8394a1a6429`。报告绑定干净的
相关实现提交 `763be074f6cb063007428b73b0ae8df90034b45e`，`implementation_status` 为空。

环境为 x86-64、Linux 6.18 WSL2；scratch 与报告位于 `/dev/sdd1` 的 ext4 `/dev-data`，没有
使用 `/tmp`、tmpfs 或 ramfs。设备模型为 `Virtual Disk`，宿主不独占，cache 是 fixture 后 warm，
也没有声明 leaf block devices。因此报告按设计标记 `persistent_regression_only`、
`production_hdd_certified=false`；所有 device stat 与 sector 降幅均为 JSON `null`，没有用 0
冒充已观测值。

参数为 512 × 256-byte value、64 KiB run memory、16 KiB block。每种 arm 每 workload 30 个
样本；完整测试耗时 81.41 s。累计 logical scratch write 及相对 Raw 降幅如下：

| workload | Raw bytes | LZ4 bytes / reduction | Zstd bytes / reduction |
|---|---:|---:|---:|
| repeated | 12,833,400 | 743,220 / 94.21% | 725,880 / 94.34% |
| correlated | 12,833,400 | 2,767,560 / 78.43% | 1,219,650 / 90.50% |
| high entropy | 12,833,400 | 12,833,400 / 0% | 12,833,400 / 0% |
| knowledge-like | 12,833,400 | 823,980 / 93.58% | 603,480 / 95.30% |

这证明 Adaptive 的收益筛选在高熵输入不增加持久 logical bytes，并能在本小型可压缩输入上显著
减少 run bytes；不证明块设备 physical bytes、seek、HDD queue/service 或完整迁移耗时。

本轮 wall 波动也明确拒绝性能外推：LZ4 的 high-entropy 配对均值回归 11.16%、95% 区间上界
23.96%；Zstd 分别为 10.70% 和 25.65%。多种可压缩 case 的区间上界也超过 5%，小样本与共享
虚拟盘的 `fsync` 噪声主导。Raw/LZ4/Zstd 的 P50 大致为 218～244 ms，P95 为 287～428 ms；
不能据此改变 Raw 默认、降低完整性或启用额外 SIMD/`io_uring`/Direct I/O。

## 未关闭门禁

- 在与 scratch mount sysfs 拓扑完全一致的明确 leaf devices 上采集逐 arm sector/I/O/io-ms/
  weighted-io-ms；所有叶设备必须是真实 rotational model，宿主独占；
- 使用足以超过 page cache 的规模完成 cold 与 warm 30 对，保留 cache 编排证明、CPU/RSS/cgroup、
  P50/P95/P99 与 paired CI；
- 完整 Engine epoch-2 migration 覆盖 source rescan、Storage publication、锁持有时间、前台
  query+ingest 及 compaction/backup 干扰、队列深度 1/2/4 和恢复 RTO；
- 同一提交在原生 Linux x86-64 与 ARM64 执行格式 producer/consumer、portable/auto/hardware CRC、
  correctness、故障矩阵及相同物理 HDD workload。

上述门禁完成前，候选只能显式用于实验，生产默认保持 Raw。

# 备份目标设备容量准入验证记录

## 结论

ADR-0105 已实现并通过本地生产门禁。备份在创建目标根目录前，按目标文件系统 allocation unit、精确 Manifest 编码长度和每个 namespace object 的 64 KiB 元数据包络计算上界；随后在目标 device identity 的共享容量账本中一次性预留该上界及非零紧急余量。成功、普通错误和 unwind 均释放完整 permit。容量不足是可重试背压，不产生目标 namespace，也不改变源数据库 commit、Storage、WAL、索引水位或 ready 状态。

本结论关闭的是备份目标容量的软件准入与持久虚拟 ext4 上的准入成本门禁。它不关闭物理机械盘、原生 ARM64、near-full 实盘行为、完整备份 RTO 或混合负载性能门禁。

## 实现绑定

- 设计提交：`291f21a`。
- 实现提交：`67afee3cb188fbf94a0f065fc85b074624e66ece`。
- 原始报告：[`performance-reports/2026-09-13-backup-capacity-admission-ab.json`](performance-reports/2026-09-13-backup-capacity-admission-ab.json)。
- 报告 SHA-256：`ca7bf119390c8392f7e23703e374402256838cf79cd349c07082d0241e8f994c`。
- 报告生成时除用户已有 `.gitignore` 外工作树干净；该文件未进入实现或报告提交。

## 容量合同

文件系统观测使用普通服务身份可分配的 `f_bavail × f_frsize`，并把 `f_frsize` 作为 allocation unit。两项均使用 checked arithmetic；系统调用失败、零 allocation unit 或溢出均失败关闭。

对冻结后的 source 集合，准入请求为：

```text
payload upper  = sum(round_up(source length, allocation unit))
manifest upper = round_up(exact provisional manifest length, allocation unit)
objects        = source files + created directories + backup root + manifest
metadata upper = objects * 64 KiB
requested      = payload upper + manifest upper + metadata upper
```

默认紧急余量为 1 GiB，可通过 `--backup-capacity-emergency-reserve-bytes` 或 `COGNIVIUM_BACKUP_CAPACITY_EMERGENCY_RESERVE_BYTES` 显式配置，但不得为零。目标已存在仍优先返回冲突；容量拒绝只发生在来源长度、路径与 Manifest shape 已验证之后、任何目标目录创建之前。

备份使用目标设备的既有共享 `DeviceIoGovernor`，不创建私有账本。跨设备备份只增加目标容量计数；同设备备份会与 WAL 和 External 作业竞争同一 ledger。permit 持有到复制、文件同步、回读、嵌入方恢复验证、Manifest 发布及父目录最终同步全部完成。失败后已物化但未完成的备份继续由下一次真实可用空间观测反映，不根据估算写入比例缩小 permit。

## 正确性、故障与集成证据

- 纯计划器覆盖 allocation unit 1、4,096、65,536，零字节文件、多小文件、目录/Manifest 边界和全部 checked overflow。
- backup-local 的确定性逻辑满盘 owner 证明拒绝前不创建目标根、不读取或修改 source；释放 owner 后相同计划可成功发布并验证。
- success、每个注入错误和 unwind 后 `reserved_bytes=0`；报告的 23,040 次准入也全部释放，峰值为 75,890,688 B。
- Engine 同设备拒绝保持 commit、Storage、WAL、索引和 ready 水位；跨设备 resolver 证明 source capacity 计数不受污染。
- publication fault、备份独立进程、完整 E2E、workspace all-target、strict Clippy、production all-target、Rust/Go/Java SDK、C/C++ ABI、架构和正式文档门禁全部通过。

## 持久路径 A/B

报告在 `/dev-data` 的 `/dev/sdd1` ext4 上运行，而非 `/tmp`、`/dev/shm` 或 tmpfs。环境为 x86-64 WSL2 `Virtual Disk`，allocation unit 为 4,096 B。每个 shape 做 30 对交替样本，每个 arm 每样本 256 次；raw arm 计算相同容量计划并直接观测文件系统，governed arm另增加 Bulk metadata admission、共享 capacity reservation 与立即 RAII 释放。

| shape | 请求上界 | raw P95 wall/CPU | governed P95 wall/CPU | P95 wall/CPU 倍率 |
| --- | ---: | ---: | ---: | ---: |
| 1 × 1 MiB | 1,314,816 B | 899/907 ns | 1,100/1,112 ns | 1.224/1.226 |
| 16 × 4 KiB | 1,511,424 B | 943/965 ns | 1,132/1,141 ns | 1.200/1.182 |
| 1,024 × 256 B | 75,890,688 B | 3,015/3,029 ns | 3,231/3,240 ns | 1.072/1.070 |

全部 case 同时满足 governed P95 小于 50 µs且相对 raw 不超过 4 倍。进程计时区间内 physical read/write bytes 均为 0，说明该报告只度量 resident shape 计算、`statvfs` 与软件账本成本，不宣称度量 payload copy、fsync、readback 或设备服务时间。

## 保持开放的硬门禁

- 在指定物理 HDD 上分别运行同盘/跨盘、cold/warm、队列深度 1/2/4、near-emergency、前台 query+ingest、External build 与 checkpoint 干扰，保存实际块设备读写、队列、fsync、P95/P99 和失败债务。
- 在原生 x86-64 与 ARM64 上运行相同格式、容量、故障、E2E 和性能矩阵，并做跨架构备份逐字节及恢复结果互换。
- 保留现有完整 copy+sync+readback 备份报告；本准入消融不能替代 RPO/RTO、ENOSPC 写回、断电和长期回收验证。
- 新压缩算法、自有 SIMD、Direct I/O、`io_uring`、reflink 或 sendfile 只有在目标介质消融证明收益且不破坏恢复/限额合同后才能启用。当前容量热路径不足以支持新增这些复杂度。

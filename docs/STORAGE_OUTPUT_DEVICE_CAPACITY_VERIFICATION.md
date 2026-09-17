# Storage 输出设备容量准入验证记录

## 结论

ADR-0106 已实现并通过本地生产门禁。freeze、compaction、global/history/range checkpoint 共用操作级逻辑清单和同一设备容量账本：操作开始时持有 Manifest guard，每个 Base/Run 在创建 staged name 前重新观察文件系统并取得独立 permit，完成同步、无覆盖发布、重开校验和 Manifest binding 后才释放。批量导入仍通过普通 prepare、WAL、publish 和阈值 freeze，没有无准入的文件旁路。

本结论关闭 Storage 输出的软件容量准入，以及持久虚拟 ext4 上 `statvfs`、计划与共享账本的固定成本门禁。它不关闭物理机械盘、原生 ARM64、near-full 实盘写回、完整 checkpoint/compaction 延迟或混合负载性能门禁。

## 实现绑定

- 设计提交：`273453148099b5d11baca7dbfb9b0ff01236fee5`。
- 实现提交：`cd3de04e48cf48f8424ffd89061856c0ba349106`。
- 原始报告：[`performance-reports/2026-09-13-storage-output-capacity-admission-ab.json`](performance-reports/2026-09-13-storage-output-capacity-admission-ab.json)。
- 报告 SHA-256：`e2e8b458b2a95944eca789ac58d33a8e0a863b025ac0f2078d3309d7d081a807`。
- 报告生成时除用户已有 `.gitignore` 外工作树干净；该文件未进入实现或报告提交。

## 双层容量合同

既有 `OutputInventory` 继续约束数据库自身的目录 bytes、entries、generation 和单文件上界；新增设备合同读取普通服务身份可用的 `f_bavail × f_frsize`，以 `f_frsize` 为 allocation unit。两层必须同时成功，均使用 checked arithmetic。

操作期 Manifest guard 为：

```text
round_up(max_manifest_bytes, allocation_unit) + 1 × 64 KiB
```

每个输出文件的 permit 为：

```text
round_up(maximum_file_bytes, allocation_unit) + 2 × 64 KiB
```

`maximum_file_bytes`按文件角色选择：Base使用`max_base_segment_bytes`，其他Run使用其生产路径的完整编码上界。near-full workspace复核曾捕获Base误用16 GiB通用Columnar上限、从而在默认1 GiB Base仍可写时假性拒绝；角色计划拆分后，公式精确测试和真实query/checkpoint fixture均通过。该修正没有用当前输入长度、压缩率或可用空间反推上界。

两个文件 namespace 包络覆盖 temporary name 与 no-replace final hard-link 共存窗口。Manifest guard 与操作同寿命；文件 permit 跨越 staged write/sync、link、unlink、目录同步、受限重开、CRC/强摘要/shape 校验和 binding。完整 permit 释放后，下一文件的新鲜 `f_bavail` 接管已经物化的真实占用，因此无需一次预留全部最大分段，也不根据逻辑写入比例做不安全的缩减。

`--storage-capacity-emergency-reserve-bytes` / `COGNIVIUM_STORAGE_CAPACITY_EMERGENCY_RESERVE_BYTES` 默认 1 GiB且不得为零。容量不足返回可重试 `DEVICE_CAPACITY`；显式维护直接背压，WAL 已耐久后的可选自动 freeze 失败保留已提交状态并记录错误，释放竞争额度后可重试维护。

## 正确性、故障与集成证据

- 纯计划器覆盖 4,096/65,536 allocation unit、Manifest/file namespace 差异、零值和 rounding/add overflow。
- 同一共享 governor 的确定性 owner 证明 checkpoint 在第一项 namespace mutation 前拒绝；业务 head、Base/Run、delta 和 ready 不变，释放 owner 后原操作成功。
- 自动 freeze 的容量拒绝不回滚已耐久提交；显式 flush 在释放 owner 后成功。
- 多 Base checkpoint 只取得一个 Manifest guard，每个实际输出取得一个 file admission；单个 admission 不能重复推进 inventory。
- publication 普通错误和 unwind、成功及拒绝路径最终 `reserved_bytes=0`；Engine 把错误映射为可重试 Backpressure。
- 配置零值在数据库目录创建前拒绝；CLI/env、启动日志和 Engine metrics 已贯通。
- 库级全特性测试、strict Clippy、架构和正式文档门禁通过；完整 publication fault、workspace、production、SDK/ABI 与进程 E2E 结果随本记录的最终提交一并复核。

## 持久路径 A/B

报告在 `/dev-data` 的 `/dev/sdd1` ext4 上运行，而不是 `/tmp`、`/dev/shm` 或 tmpfs。环境为 x86-64 WSL2 `Virtual Disk`，allocation unit 为 4,096 B。1、16、128 个顺序输出分别执行 30 对交替样本，每个 arm 每样本 128 次；结果按一次文件系统观测与容量计划归一。raw arm执行相同 plan 和直接文件系统观测，governed arm另增加 Maintenance metadata admission、共享 reservation 与 RAII 释放。

| 输出文件数 | raw P95 wall/CPU | governed P95 wall/CPU | P95 wall/CPU 倍率 |
| ---: | ---: | ---: | ---: |
| 1 | 927/935 ns | 1,202/1,210 ns | 1.297/1.294 |
| 16 | 836/837 ns | 1,039/1,040 ns | 1.243/1.243 |
| 128 | 848/848 ns | 1,122/1,123 ns | 1.323/1.324 |

全部 case 同时满足 governed P95 小于 50 µs且相对 raw 不超过 4 倍。568,320 次 capacity admission 全部释放，静止 `reserved_bytes=0`，峰值 2,293,760 B与同时持有的一个 1,114,112 B Manifest guard和一个 1,179,648 B file permit精确一致。计时区间 physical read/write bytes 均为0，所以报告只证明 warm metadata与软件账本开销，不声称包含 payload写入、fsync、reopen或设备服务时间。

## 保持开放的硬门禁

- 在指定物理 HDD 上分别运行 freeze cascade、compaction、global/range checkpoint 的 cold/warm、队列深度1/2/4、near-emergency和前台 query+ingest干扰，保存实际块设备读写、await/队列、fsync、P95/P99、写放大和 retired 债务。
- 在原生 x86-64 与 ARM64 上执行相同容量公式、故障、格式互换、完整 E2E 和性能矩阵；当前单机 x86-64 结果不能替代 ARM64 硬门禁。
- 用真实 ENOSPC、设备写回错误和断电环境验证 admission 之后的 I/O 不确定性与恢复；逻辑满盘 owner只证明前置拒绝语义。
- 索引generation增长已由ADR-0107接入同一设备账本；其他未纳管输出仍须进入全局`required_free`规划。新压缩默认、自有SIMD、Direct I/O或`io_uring`只有在目标介质消融证明收益且不破坏可移植格式、资源和恢复合同后才能启用。

# 索引 generation 设备容量准入验证记录

## 结论

ADR-0107 已实现并通过本地生产门禁。内存文件集合、流式 producer 与 External workspace 三条索引 generation 发布路径共用 allocation-unit 感知的容量计划器和按 device identity 共享的容量账本。准入发生在 temporary generation namespace 创建以及 producer/source 消费之前，permit 持有到内容与 Manifest 同步、原子 rename、父目录同步和失败清理完成。

旧 generation 的已物化 extent 已由文件系统 `f_bavail` 扣除，因此 reader pin 不重复建立长期 reservation，也不把查询热路径变成 `statvfs` 路径；旧 generation 被 pin 时，新 shadow generation 的全部新增上界在发布前预留。软件容量准入及持久虚拟 ext4 上的固定成本门禁已关闭；物理机械盘、原生 ARM64、真实 near-full/ENOSPC、完整写入与混合负载门禁继续开放。

## 实现绑定

- 设计提交：`0ffcf67219af4cda6f50abaa6a5fcf93e4fabeaa`。
- 实现提交：`405b8c28644bafcf4206024e1770509ee987d000`。
- 原始报告：[`performance-reports/2026-09-13-index-generation-capacity-admission-ab.json`](performance-reports/2026-09-13-index-generation-capacity-admission-ab.json)。
- 报告 SHA-256：`bbce3a19e860affc6c081985023cdbadbbfaab0c04fc1400d0977108aac5f122`。
- 报告生成时除用户已有 `.gitignore` 外实现源码干净；该文件未进入实现或报告提交。

## 容量合同

buffered 路径按每个已知文件的实际长度分别上取整，并使用精确 Manifest 长度。streaming 路径按 producer 的 generation 最大逻辑字节与文件数计算最坏分散 slack。External 路径沿用 scratch 与 final 同时占盘的 workspace 生命周期上界，最大同时存活文件数为 `maximum_scratch_entries + final_file_count`。三者均另计 Manifest 与每个 namespace object 64 KiB 包络：

```text
buffered_payload = Σ round_up(actual_file_bytes, allocation_unit)
distributed_upper(total, n)
    = round_up(total, allocation_unit) + (n - 1) × (allocation_unit - 1)
requested = payload_allocated_upper + manifest_allocated_upper
          + namespace_objects × 64 KiB
```

所有 count、转换、上取整、乘法和加法均 checked；零 allocation unit、零文件与 overflow 失败关闭。容量判定继续使用共享账本的 `available >= device_reserved + requested + emergency_reserve`，默认紧急余量 1 GiB。`DEVICE_CAPACITY` 在 Engine 层保持可重试 Backpressure。

Store 快照和 Engine metrics 分别归因 buffered、streaming、external admissions，另有 rejection、最后及最大请求；只有 `resource_governor.device_io.capacity.reserved_bytes` 是当前共享保留真值，静止时必须为零。

## 正确性、故障与集成证据

- 纯计划器覆盖 4,096/65,536 B allocation unit、空文件、1/3/4,096 文件、Manifest、分散 slack 及所有零值/overflow 边界。
- buffered 容量拒绝不创建 generation namespace；释放共享满盘 owner 后同 generation 成功重试。
- streaming 容量拒绝发生在 producer `produce` 调用前；释放 owner 后 producer 只消费一次并完成发布。
- External 容量拒绝发生在 staging 和 source 消费前；成功、拒绝、普通故障与 unwind 后共享 reservation 均归零。
- Engine 持有旧 generation reader lease 时，新 generation 容量拒绝保持 Catalog、active generation、WAL、Storage head、ready 和旧索引校验不变；释放 owner 后同一幂等键构建、激活成功，旧 lease 继续有效。
- 全工作区 all-target/all-feature 测试、strict Clippy、架构与正式文档门禁通过；最大 Rust 源文件 2,803 行，低于 3,000 行硬门禁。

## 持久路径 A/B

报告在 `/dev-data` 的 `/dev/sdd1` ext4 上运行，不使用 `/tmp`、`/dev/shm`、tmpfs 或 ramfs。环境为 x86-64 WSL2 `Virtual Disk`，allocation unit 为 4,096 B。buffered、streaming、external 各覆盖 1/16/128/4,096 文件；每个 case 执行 30 对交替样本，每个 arm 每样本 128 次。raw arm执行相同文件系统观测与容量计划，governed arm增加 Maintenance metadata admission、共享 reservation、专项原子指标与 RAII 释放。

| 路径 | 文件数 | raw P95 wall/CPU | governed P95 wall/CPU | P95 wall/CPU 倍率 |
| --- | ---: | ---: | ---: | ---: |
| buffered | 1 | 0.922/0.936 µs | 1.075/1.091 µs | 1.166/1.166 |
| buffered | 16 | 0.899/0.913 µs | 1.161/1.175 µs | 1.291/1.287 |
| buffered | 128 | 0.989/1.004 µs | 1.148/1.163 µs | 1.161/1.158 |
| buffered | 4,096 | 2.329/2.343 µs | 2.633/2.649 µs | 1.131/1.131 |
| streaming | 1 | 0.891/0.905 µs | 1.122/1.180 µs | 1.259/1.304 |
| streaming | 16 | 0.939/0.953 µs | 1.114/1.129 µs | 1.186/1.185 |
| streaming | 128 | 0.945/0.959 µs | 1.121/1.135 µs | 1.186/1.184 |
| streaming | 4,096 | 0.953/0.967 µs | 1.124/1.137 µs | 1.179/1.176 |
| external | 1 | 0.933/0.947 µs | 1.100/1.115 µs | 1.179/1.177 |
| external | 16 | 0.890/0.904 µs | 1.115/1.129 µs | 1.253/1.249 |
| external | 128 | 0.940/0.954 µs | 1.061/1.076 µs | 1.129/1.128 |
| external | 4,096 | 0.944/0.958 µs | 1.100/1.113 µs | 1.165/1.162 |

全部 case 通过 governed P95 小于 50 µs且相对 raw 不超过4倍的门槛。每类15,360次、合计46,080次capacity admission全部释放，0拒绝，静止`reserved_bytes=0`；最大请求和峰值保留均为4,584,497,153 B。计时区间physical read/write bytes均为0，因此报告只认证warm metadata、公式和软件账本开销。

## 保持开放的硬门禁

- 在指定物理 HDD 上执行旧 generation pinned/unpinned、三条发布路径、cold/warm、队列深度1/2/4、near-emergency及 query+ingest+rebuild+backup 干扰，保存实际块设备读写、await/队列、fsync、P95/P99、写放大与 retained/quarantine 债务。
- 在原生 x86-64 与 ARM64 上执行相同公式、故障、格式互换、完整 E2E 和性能矩阵；本次 x86-64 虚拟盘结果不替代 ARM64 门禁。
- 用真实 ENOSPC、写回错误与断电环境验证准入后的设备不确定性；逻辑满盘 owner 只证明前置拒绝和原子性。
- 新压缩默认、自有 SIMD、Direct I/O、mmap 或 `io_uring` 仅在目标介质消融证明净收益且不破坏可移植格式、资源与恢复合同时启用。

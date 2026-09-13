# 恢复包命名空间流式治理验证记录

## 结论

ADR-0109 已实现并通过软件正确性、故障、集成和持久虚拟 ext4 的 warm-directory 性能门禁。恢复包 publisher 不再为全部 pack id 建树，而以常数状态折叠最大 id；目录扫描每 64 项释放一次 metadata 调度额度。reader 的 no-follow/open/identity/length 验证，以及 reconcile 的验证、删除和目录同步，统一使用调用方拥有的 device governor。

reconcile 现在先完整证明命名空间，再开始删除。未知名称、符号链接、目录或其他特殊项在第一遍即失败且零删除；第二遍仍逐项复核。该边界不改变恢复包字节、WAL anchor 或现有恢复权威。

软件门禁已关闭，但本次报告的目录页处于缓存中，计时区间没有物理读写。目标物理 HDD cold/warm、reconcile 删除与 fsync、checkpoint/restart 混合负载和原生 ARM64 性能门禁仍开放。

## 实现绑定

- 设计提交：`6163979`。
- 实现提交：`63392534b266450741dd77588b185595f0515a73`。
- 原始报告：[`performance-reports/2026-09-13-recovery-pack-namespace-streaming-ab.json`](performance-reports/2026-09-13-recovery-pack-namespace-streaming-ab.json)。
- 报告 SHA-256：`724cfc8f165fa19213c58ef2ffb3e04a8800e7b01b5b8418105374a5e41814ef`。
- 报告生成时除用户已有 `.gitignore` 外实现源码干净；该文件未进入实现或报告提交。

## 设计与资源合同

publisher inventory 只维护已见条目数和最大规范 pack id：

```text
state = { entries, maximum_pack_id }
next_id = checked_add(maximum_pack_id, 1)
scan_quantum = at most 64 directory entries per metadata permit
```

temporary 条目计入目录容量但不推进 id。目录打开单独准入；每个量子只执行顺序枚举、类型验证、255-byte encoded-name 限制和规范名称解析，不嵌套取得同一 governor 的 permit。空终止量子也被明确计数，因此条目数恰为 64 的倍数时量子数为 `entries / 64 + 1`。

reader 在一个 metadata operation 内比较路径侧与 handle 侧 regular-file 身份，并取得可信长度；payload 仍由有界顺序 reader 分块治理。reconcile 第一遍验证全部类型、名称、数量与 active pack，第二遍按 64 项量子删除非 active 的规范 pack/temporary；合法删除失败形成精确 pending 债务，成功删除后同步目录。

Engine 暴露 inventory passes/entries/quanta、reconcile validation/mutation passes/entries/quanta、verified opens 和 namespace admission failures。`IO_*` 准入错误保持可重试 Backpressure，静止时 device inflight operation/bytes 必须归零。

## 正确性、故障与集成证据

- 66 项含 id gap 和 temporary 的用例证明 next id 为最大 final id 加一，量子计数精确且不依赖连续 id。
- device operation 上限为 1 时无嵌套准入死锁；占用唯一 metadata slot 后 inventory 在任何目录读取前返回可重试 `IO_ADMISSION_TIMEOUT`，释放后可重试。
- 合法 managed 文件先创建、未知文件后创建的 reconcile 用例证明第一遍失败时两者均未删除，mutation pass 计数保持零。
- recovery pack 的 Raw/Zstandard/LZ4 固定字节、CRC、descriptor、损坏矩阵和全部 publication Error/Panic 路径继续通过。
- Engine 容量背压用例同时验证 inventory/open/reconcile 指标、旧 WAL retention anchor 不变和释放额度后 checkpoint 可重试。
- workspace all-target/all-feature 测试通过，包括 148 项 Engine 测试、独立进程 checkpoint/publication/WAL 退出矩阵、备份与客户端集成；strict Clippy、架构、正式文档中立性和 3,000 行门禁通过。新增 `namespace.rs` 与 benchmark 分别为 509 行和 233 行。

## 持久路径 A/B

报告在 `/dev-data` 的 `/dev/sdd1` ext4 上运行，不使用 `/tmp`、`/dev/shm`、tmpfs 或 ramfs。环境为 x86-64 WSL2 Virtual Disk。测试实际创建 64、4,096、65,536 个规范空文件；每个 case 预热后执行 30 对交错样本，比较旧 `BTreeSet` inventory 与新 O(1) fold/64-entry metadata 量子。

| 目录项 | raw P95 wall/CPU | governed P95 wall/CPU | governed/raw P95 wall/CPU | 算法状态模型降低 |
| ---: | ---: | ---: | ---: | ---: |
| 64 | 18.0/19.8 µs | 19.7/23.5 µs | 1.094/1.187 | 小目录不声明降低 |
| 4,096 | 1.267/1.271 ms | 1.058/1.060 ms | 0.834/0.834 | 98.438% |
| 65,536 | 21.408/21.400 ms | 17.126/17.129 ms | 0.800/0.800 | 99.902% |

90 次被计量 inventory 共处理 2,090,880 个条目和 32,760 个扫描量子。包括每 case 两次预热在内，device governor 完成 35,040 次 Maintenance metadata admission，零失败、零超时、静止 inflight 为零。4,096/65,536 项均超过至少 95% 状态降低门槛；各 case 的 wall/CPU P95 均通过小目录 5 倍、大目录 2 倍门槛。

计时区间的 process physical read/write bytes 均为零，说明报告认证的是缓存驻留目录上的解析、集合消除与软件调度成本，不是盘片寻道、冷目录或 HDD 队列性能。算法状态是保守公式（旧树每项 64 bytes、新实现 4 KiB 上界），不是 allocator/RSS 实测值。

复现必须使用新的空持久目录和不存在的报告路径：

```bash
mkdir /dev-data/ai-test/project_report/td_agent/CogniviumDB-verify-tmp/recovery-namespace-0109
COGNIVIUM_RECOVERY_NAMESPACE_ROOT=/dev-data/ai-test/project_report/td_agent/CogniviumDB-verify-tmp/recovery-namespace-0109 \
COGNIVIUM_RECOVERY_NAMESPACE_REPORT=/dev-data/ai-test/project_report/td_agent/CogniviumDB/docs/performance-reports/2026-09-13-recovery-pack-namespace-streaming-ab.json \
cargo test --release -p cognivium-recovery-pack-local \
  namespace::bench::persistent_recovery_namespace_streaming_ab -- \
  --ignored --exact --nocapture
```

## 保持开放的硬门禁

- 指定物理 HDD 执行 cold/warm 64/4,096/65,536 项 inventory、checkpoint、restart、verify 和 reconcile，覆盖 queue depth 1/2/4 与 query/ingest/index rebuild/backup 干扰，保存设备 read/write、await、队列、fsync 与 P95/P99。
- 对 reconcile 两遍读取、批量 unlink、部分失败债务和最终目录 fsync 做独立物理盘消融，不能用 publisher 的集合消除收益抵消删除路径回归。
- 原生 x86-64 与 ARM64 执行相同名称解析、排序无关 fold、故障矩阵、格式互换、E2E 与性能矩阵。
- SIMD 不适用于目录枚举控制流；`io_uring`、Direct I/O、mmap 或批量目录系统调用只有在目标介质独立 A/B 证明尾延迟净收益且保持准入、取消、错误和耐久合同后才可采用。

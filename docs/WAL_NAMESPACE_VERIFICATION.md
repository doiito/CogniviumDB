# WAL 命名空间流式治理验证记录

## 结论

ADR-0110 已实现并通过软件正确性、故障、集成和持久虚拟 ext4 的 warm-directory 性能门禁。WAL open、rotation、retention 与 recovery 不再为全部 segment id 建树，而以常数状态折叠条目数、segment 数和最大 id；目录扫描每 64 项释放一次 metadata 调度额度。Manifest/segment verified open、目录创建、存在性、rename、remove 和目录同步均使用调用方的 device governor。

reconcile 采用“先完整验证、后执行变更”的两遍协议。第一遍遇到未知名称、符号链接、目录或特殊项时零删除；第二遍只删除不在已验证 Manifest 中的规范孤儿 segment 和规范 Manifest temporary，并分别记录成功和 pending 债务。Manifest sealed id 已严格有序，因此活动 membership 使用二分查找，不建立第二个集合。

软件门禁已关闭，但本次计时期间目录页处于缓存中且 physical read/write bytes 为零。目标物理 HDD cold/warm、reconcile 删除与 fsync、混合负载以及当前提交的原生 ARM64 门禁仍开放。

## 实现绑定

- 设计提交：`922bc7f`。
- 实现提交：`8a986acf1e5eeaf4ec4d46e4a5d9e99df753921f`。
- 原始报告：[`performance-reports/2026-09-13-wal-namespace-streaming-ab.json`](performance-reports/2026-09-13-wal-namespace-streaming-ab.json)。
- 报告 SHA-256：`a04d675925de17e50b4f48142a7545904f0fceb69ab23012203133f587cd4967`。
- 报告生成时除用户已有 `.gitignore` 外实现源码干净；该文件未进入实现或报告提交。

## 设计与资源合同

publisher inventory 只维护：

```text
state = { entries, segment_count, maximum_segment_id, initialization_only }
next_id = checked_add(max(maximum_segment_id, active_id), 1)
scan_quantum = at most 64 directory entries per metadata permit
```

同名文件在单目录内唯一，因此无需集合去重。Manifest 和规范 temporary 计入目录容量但不推进 id。bootstrap 模式只用于缺 Manifest 的安全初始化：未知普通文件将 `initialization_only` 置为 false；已有 Manifest 的 open、verify、rotation、retention 和 reconcile 使用 strict 模式，任何未知、非 UTF-8、超长名称、符号链接、目录或特殊项均失败关闭。

目录打开单独准入；每个量子完成顺序枚举、类型检查、255 encoded-byte 名称限制、规范解析和必要的空初始化长度判断。verified open 在一次 metadata admission 内比较路径侧和 handle 侧 regular-file 身份，并返回可信长度，避免 Manifest 和 segment 再做未治理的 metadata 调用。

`WalNamespaceSnapshot` 经 WAL 和 Engine 指标暴露 inventory passes/entries/quanta、verified opens、reconcile validation/mutation passes/entries/quanta、temporary 删除和 admission failures。准入错误保留稳定可重试 `IO_*` code，结构错误为 `WAL_CORRUPT`；静止时 device inflight operation/bytes 必须为零。

## 正确性、故障与集成证据

- 67 项用例覆盖 65 个带 gap 的 segment、Manifest 和 temporary，证明 next id 取全目录最大 id 加一、64 项量子边界精确且显式状态不随条目数增长。
- device operation 上限为 1 时无嵌套准入死锁；唯一 metadata slot 被占用后，在文件系统调用前返回可重试 `IO_ADMISSION_TIMEOUT`，释放后可重试且无 permit 泄漏。
- reconcile 在未知项存在时完成 validation failure 且 mutation pass 为零；清除未知项后仅删除孤儿 segment 和 temporary，活动 segment 内容保持逐字节不变。
- 已有 Manifest 下的未知普通文件、symlink/非 regular、segment 长度、frame CRC、digest chain、Manifest coverage 与旧格式 fixture 均继续失败关闭或兼容读取。
- rotation、retention、checkpoint、backup/restart、全部 WAL publication Error/Panic/独立进程 exit 与六条 Engine commit 路径保持通过；Engine 容量拒绝用例同时校验 WAL namespace 指标和同一幂等键可重试。
- workspace all-target/all-feature 测试通过，包括 148 项 Engine 测试、真实 HTTP 与独立进程恢复矩阵；strict Clippy、架构、正式文档中立性和 3,000 行门禁通过。新增 `namespace.rs` 与 benchmark 分别为 661 行和 253 行。

## 持久路径 A/B

报告在 `/dev-data` 的 `/dev/sdd1` ext4 上运行，不使用 `/tmp`、`/dev/shm`、tmpfs 或 ramfs。环境为 x86-64 WSL2 Virtual Disk。测试实际创建 64、4,096、65,536 个规范空 segment；每个 case 预热后执行 30 对交错样本，比较旧 `BTreeSet` inventory 与新 O(1) fold/64-entry metadata 量子。

| 目录项 | raw P95 wall/CPU | governed P95 wall/CPU | governed/raw P95 wall/CPU | 算法状态模型降低 |
| ---: | ---: | ---: | ---: | ---: |
| 64 | 18.7/20.6 µs | 18.1/21.2 µs | 0.968/1.029 | 小目录不声明降低 |
| 4,096 | 1.001/1.003 ms | 0.801/0.803 ms | 0.801/0.801 | 98.438% |
| 65,536 | 18.482/18.485 ms | 12.722/12.727 ms | 0.688/0.688 | 99.902% |

包含每 case 两次预热在内，96 次受治理 inventory 共处理 2,230,272 个条目和 34,944 个扫描量子。device governor 完成 35,136 次 Maintenance metadata admission，零失败、零超时，静止 inflight operation/bytes 为零。各 case 的 wall/CPU P95 均通过小目录 5 倍、大目录 2 倍门槛；4,096/65,536 项超过至少 95% 的状态降低门槛。

计时区间 process physical read/write bytes 均为零，所以报告认证的是缓存驻留目录上的解析、集合消除和软件调度成本，不是盘片寻道、冷目录或 HDD 队列性能。算法状态是保守公式（旧树每项 64 bytes、新实现 4 KiB 上界），不是 allocator 或进程 RSS 实测值。

复现必须使用新的空持久目录和不存在的报告路径：

```bash
mkdir /dev-data/ai-test/project_report/td_agent/CogniviumDB-verify-tmp/wal-namespace-0110-new
COGNIVIUM_WAL_NAMESPACE_ROOT=/dev-data/ai-test/project_report/td_agent/CogniviumDB-verify-tmp/wal-namespace-0110-new \
COGNIVIUM_WAL_NAMESPACE_REPORT=/dev-data/ai-test/project_report/td_agent/CogniviumDB/docs/performance-reports/2026-09-13-wal-namespace-streaming-ab-new.json \
cargo test --release -p cognivium-wal \
  namespace::bench::persistent_wal_namespace_streaming_ab -- \
  --ignored --exact --nocapture
```

## 保持开放的硬门禁

- 指定物理 HDD 执行 cold/warm 64/4,096/65,536 项 inventory、open/verify、rotation、retention 与 reconcile，覆盖 queue depth 1/2/4 和 query/ingest/index rebuild/backup 干扰，保存设备 read/write、await、队列、fsync、P95/P99 与债务收敛时间。
- 独立验证 reconcile 两遍读取、批量 unlink、部分失败债务和目录最终 fsync；不能用 inventory 的集合消除收益掩盖删除路径回归。
- 当前提交在原生 x86-64 与 ARM64 执行相同名称解析、排序无关 fold、旧/新 WAL 格式、CRC auto/portable、故障矩阵、备份互换和完整 E2E。
- SIMD 不适用于目录枚举控制流；`io_uring`、Direct I/O、mmap 或批量目录系统调用只有在目标介质独立 A/B 证明尾延迟净收益且保持准入、取消、错误和耐久合同时才可采用。

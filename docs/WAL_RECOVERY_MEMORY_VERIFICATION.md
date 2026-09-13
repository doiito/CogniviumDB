# WAL 恢复内存父级治理验证记录

## 结论

ADR-0111 已实现并通过软件正确性、故障、集成和持久虚拟 ext4 warm-file 性能门禁。WAL scan 在创建每段 reader buffer 前取得 64 KiB 加包络的 reservation，在 header/sequence/长度验证后、payload 分配和读取前取得逐 frame reservation；payload 与 collecting `Vec` 均使用 fallible allocation。reservation 随不可复制的 `RecoveredFrame` 移动，streaming callback 返回或 collecting frame 被消费/drop 时才释放。

Database 从进程 retained-memory 父池派生默认 128 MiB、最大 1 GiB 的 WAL 恢复 child。首遍 proof、二遍 pack+tail replay、verify、backup 目标验证和 checkpoint 复核共用同一 capability；子池与 codec、索引、memtable 等 owner 竞争。配置不相容在数据库目录创建前失败，额度拒绝保持 WAL 字节与 namespace 不变，释放竞争 owner 后可重试。

软件门禁已关闭；本次计时期间输入处于 page cache，physical read/write bytes 均为零。结果证明 warm traversal 的治理开销和 ownership accounting，不是物理 HDD、cold cache、全进程 RSS 或 ARM64 认证。

## 实现绑定

- 设计提交：`6dca83a`。
- 实现提交：`d06961b035f22ab590e2b6600656cb6fd2b200f9`。
- 原始报告：[`performance-reports/2026-09-13-wal-recovery-memory-ab.json`](performance-reports/2026-09-13-wal-recovery-memory-ab.json)。
- 报告 SHA-256：`2b570ae25202919447c8fe1d1148a8895900ef5beecd929748b626e941e32161`。
- 报告生成时除用户已有 `.gitignore` 外实现源码干净；该文件未进入实现或报告提交。

## 资源与错误合同

每个 segment 的 reader charge 为 65,600 bytes；每个 frame charge 为 payload 加 384 bytes 的 frame、collection spare 与 allocator 包络。准入次序固定为：完整 header CRC/sequence/长度检查，checked charge，父子 reservation，payload `try_reserve_exact`，读取 payload/marker，CRC，再交付 visitor。预算拒绝为可重试 `MEMORY_BUDGET_EXCEEDED`；allocator 拒绝为可重试 `MEMORY_ALLOCATION_FAILED`；格式与 CRC 损坏仍分类为不可重试 corruption。

`RecoveredFrame` 有意不实现 `Clone`，否则调用方可复制 payload 而 reservation 仍只有一个 owner。显式 collecting API 的 reservation 覆盖 payload 和几何增长 spare，并在 push 前 `try_reserve`；达到 hard limit 时整个局部 collection 展开释放。独立 WAL API 使用配置值建立 standalone budget，生产 Engine 必须走显式 resources 入口，能力 limit 与配置不一致会失败关闭。

指标公开 reader/frame admissions、delivered frames、rejections、allocation failures、最大 frame request 以及 memory used/peak/limit。计量是保守 allocation ownership，不等同 allocator RSS/cgroup；JSON 解码后的 `Vec<DurableRecord>`、Engine `State` 与 Manifest 工作集不在本 ADR 的覆盖范围。恢复证明表和 canonical scratch 已由 ADR-0112 的独立 child 接续治理，见[恢复证明内存验证](RECOVERY_PROOF_MEMORY_VERIFICATION.md)。

## 正确性、故障与集成证据

- 三个 400-byte frame 的精确小预算证明 streaming 峰值只保留 reader+单 frame；同额度 collecting 在第二个保留 frame 前拒绝并释放，足额 collecting 在 inspection drop 前持续计费。
- parent/child 竞争、reservation drop、visitor error/unwind、CRC/marker/digest 损坏、尾修复、旧格式、rotation、retention 和 namespace 门禁保持通过。
- Engine 以 64 KiB child 重开时返回可重试内存背压，WAL bytes 不变；恢复默认额度后同库成功重开且 parent used 归零。超过 512 MiB 进程父级的 768 MiB child 配置在目录创建前拒绝。
- 首遍 proof 与二遍 recovery、checkpoint pack、verify、backup/restart、真实 HTTP 和独立进程 publication/WAL exit 矩阵均通过。
- `cargo test --workspace --all-targets --all-features`、strict Clippy、release build、架构/正式文档中立性、diff whitespace 和 3,000 行门禁通过。新增模块主文件 187 行、基准 269 行；`engine.rs` 为 901 行。

`BufReader` 可在已准入的前一 frame 读取中预取后续物理字节。因此拒绝保证是目标 frame 未分配、未解码、未交付且 namespace 未变，不把 device completed bytes 误写为目标 frame 零物理预读。

## 持久路径 A/B

报告在 `/dev-data` 的 `/dev/sdd1` ext4 上运行，不使用 `/tmp`、`/dev/shm`、tmpfs 或 ramfs。环境为 x86-64 WSL2 Virtual Disk。每个 case 实际创建并 `sync_all` WAL v2 文件，执行两次预热和 30 对交错样本；raw arm 是 test-only、未计内存的相同 decoder/CRC/`BufReader`/device governor，governed arm 增加父级 reader 与逐 frame ownership reservation。

| payload / frames | raw P95 wall/CPU | governed P95 wall/CPU | governed/raw P95 wall/CPU | governed peak |
| ---: | ---: | ---: | ---: | ---: |
| 128 B / 8,192 | 0.727/0.733 ms | 0.660/0.670 ms | 0.907/0.914 | 66,112 B |
| 4 KiB / 4,096 | 2.018/2.020 ms | 2.203/2.205 ms | 1.092/1.092 | 70,080 B |
| 64 KiB / 256 | 1.570/1.573 ms | 1.659/1.661 ms | 1.056/1.056 | 131,520 B |
| 1 MiB / 16 | 1.096/1.099 ms | 1.162/1.165 ms | 1.060/1.060 | 1,114,560 B |

四组 accounting、wall 和 CPU 门槛全部通过。合计 401,920 次 frame admission 与 delivery、128 次 reader admission，零拒绝、零 allocation failure；每组 used 最终为零，peak 精确等于一个 reader charge 加一个最大 frame charge。device governor 完成 36,480 次 maintenance data admission、约 3.32 GB completed bytes，静止 inflight operation/bytes 为零。

128 B case 的 raw P95 包含两项同位长尾，使 governed/raw P95 小于 1，而 paired bootstrap 均值显示 governed 固定成本约增加 55%；两者并不矛盾，故报告同时保留全部原始样本、P95 和配对区间，不能只引用有利比值。4 KiB、64 KiB 与 1 MiB 的 P95 比值分别低于 1.2、1.1、1.1 门槛。

计时区间 process physical I/O 为零，说明文件已驻留 page cache。报告不能回答 seek、冷读、盘片队列、fsync、尾修复或混合负载 RTO。

复现必须使用新的空持久目录和不存在的报告路径：

```bash
mkdir /dev-data/ai-test/project_report/td_agent/CogniviumDB-verify-tmp/wal-recovery-memory-0111-new
COGNIVIUM_WAL_RECOVERY_MEMORY_ROOT=/dev-data/ai-test/project_report/td_agent/CogniviumDB-verify-tmp/wal-recovery-memory-0111-new \
COGNIVIUM_WAL_RECOVERY_MEMORY_REPORT=/dev-data/ai-test/project_report/td_agent/CogniviumDB/docs/performance-reports/2026-09-13-wal-recovery-memory-ab-new.json \
cargo test --release -p cognivium-wal \
  recovery_memory::bench::persistent_wal_recovery_memory_ab -- \
  --ignored --exact --nocapture
```

## 保持开放的硬门禁

- 指定物理 HDD 执行 cold/warm、1/64/上限 segment、尾修复、CRC portable/auto、queue depth 1/2/4，以及 query/ingest/index rebuild/backup 干扰；保存设备 read/write、await、队列、P95/P99、RTO 与 cgroup/RSS。
- 在超内存 WAL 上完成 Engine `State`、`Vec<DurableRecord>` 和 Manifest owner 的父级治理，并与已治理的 WAL frame/proof child 组合验证 cgroup/RSS；当前 frame O(1) 与 proof 分页峰值仍不能代表完整恢复工作集。
- 当前提交在原生 x86-64 与 ARM64 执行相同字节、CRC、预算边界、旧格式、故障、backup interchange 和完整 E2E。
- CRC 继续复用 runtime-dispatched 共通内核；本改动没有自写 SIMD。只有目标介质独立 A/B 同时证明吞吐/尾延迟收益并保持 admission、取消、错误和耐久语义，才评估 `io_uring`、Direct I/O 或 mmap。

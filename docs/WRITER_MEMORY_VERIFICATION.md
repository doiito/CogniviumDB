# Columnar writer 内存治理与发射验证

日期：2026-09-11
范围：[ADR-0070](adr/0070-governed-streaming-columnar-writer-memory.md)

## 已实现契约

- `EncodeMemoryPool` 的 buffered/scratch 子域与 row-group cache、source、lazy decode 和 codec session 竞争同一个进程父预算；公开 used/peak/limit/rejections。
- encoder 在采用行及分配 group/目录容量前准入，按 `max_decoded_row_group_bytes` 与行数双边界切组。额度不足返回可重试 `COLUMNAR_ENCODE_MEMORY`。
- Base、Run、freeze、全局/局部 checkpoint、compaction、history 共用的 Base writer，以及旧格式打开时的转换 writer 都显式注入数据库 pool。Engine 在创建数据库目录前验证单 writer 最坏需求。
- authority 列以所有权移动进入 parts；Raw payload 不创建逐页副本集合，压缩只保留当前页；大 group 使用完整短写处理的 vectored emission，小 group 最多合并 128 KiB。
- 生产 staged sink 的写入和摘要回读经过当前 workload 的设备准入器。任一编码、I/O 或发布前错误都不安装 Manifest；staging owner Drop 清理未发布文件。

调用方最终返回行、响应缓冲和仍由上游 reservation 覆盖的输入不伪装成 writer 独占内存。当前数字是 allocation ownership estimate，不是 allocator RSS/cgroup 观测。

## 正确性与失败门禁

- common memory 测试覆盖父/子 grow、局部拒绝回滚、溢出、过量 shrink、unwind 和 Drop。
- Columnar 测试覆盖 buffered/scratch 竞争、decoded-byte 切组、构造前拒绝、finish scratch 拒绝、terminal 状态、错误后 used 归零，以及 Raw/adaptive、filter、非零 region、旧格式与随机 MVCC 的 canonical 对拍。
- Delta 与 LocalStorage 测试覆盖 Run envelope/compaction、Base/Run 文件 sink 字节恒等、staging 清理、checkpoint/residual/range/history/reopen 和发布故障语义。
- Engine 资源测试覆盖 writer 容量不足在目录创建前失败，checkpoint 后 buffered/scratch used 均为零、peak 非零且不超过父级历史 peak。
- 所有修改文件均低于 3,000 行；`format_v3.rs` 为 1,820 行，writer A/B 独立放在子模块中。

## 持久文件 A/B 裁决

命令使用 `--locked --offline --profile production`，测试根和 `TMPDIR` 均在 `/dev/sdd1` ext4 持久卷，不使用 `/tmp`。数据为 1,024 行 × 4 KiB payload，filter 开启；Raw/adaptive × 可压缩/随机四种 case 各执行 30 对交替样本，计时包含 authority/filter/page 编码、group CRC、文件发射和 `sync_all`，逐文件校验完全相同的长度与 BLAKE3。

纯 vectored 首轮报告 [governed-streaming-writer-ab.json](performance-reports/2026-09-11-governed-streaming-writer-ab.json)，SHA-256 `0f5d2a52b43ea605114528f272260c1bc434d842e3a7badba6631078a485fc7a`。65,354-byte adaptive 可压缩 case 的配对均值回归约 38.2%，95% 区间约 +12.7%～+64.9%，因此该策略被否决。

最终有界混合报告 [governed-streaming-writer-hybrid-ab.json](performance-reports/2026-09-11-governed-streaming-writer-hybrid-ab.json)，SHA-256 `c830ca9cf949e76e7978379ef25aba5e4fda9b8cacbcfc96fbf6c7a137685a5e`，实现提交 `3da07d235afb83a563623e17fe007681a303ec18`：

| case | bytes | 策略 | 旧/新 P50 | 旧/新 P95 | 配对均值与 95% 区间 |
|---|---:|---|---:|---:|---:|
| Raw / repeated | 4,248,906 | vectored | 69.44 / 62.53 ms | 86.95 / 79.38 ms | -3.5%，[-11.6%, +6.2%] |
| Raw / random | 4,248,906 | vectored | 64.77 / 63.76 ms | 83.90 / 84.67 ms | +0.3%，[-8.5%, +10.6%] |
| Adaptive / repeated | 65,354 | ≤128 KiB 合并 | 24.30 / 18.84 ms | 63.01 / 34.53 ms | -8.0%，[-19.1%, +1.8%] |
| Adaptive / random | 4,248,906 | vectored | 71.97 / 71.25 ms | 106.69 / 96.90 ms | -2.4%，[-11.1%, +6.5%] |

每个 case 两种模式的进程写调用总数均为 30；大块各为 127,549,440 physical write bytes，小块各为 1,966,080 bytes。大块删除 4,248,906-byte 完整 block owner；小块最多保留 65,354 bytes，本实现硬限 128 KiB。

## 全量回归结果

2026-09-11 在最终实现工作树执行 `./scripts/verify.sh`，严格格式与全 feature Clippy、全部 workspace 单元/集成测试、locked production build、依赖方向/safe-core/单文件 3,000 行门禁、正式文档扫描、发布/WAL/恢复包/备份故障矩阵、固定旧 writer 兼容和六组真实 HTTP E2E 全部通过。备份进程测试还在默认并发模式连续执行 50 轮；同一测试进程内的外部探针派生与源锁断言显式串行，避免把 `fork` 到 `exec` 的描述符继承窗口误判为生产锁泄漏，生产锁语义未放宽。

## 未关闭的外部门禁

本机为 x86-64、WSL2 Virtual Disk，`lsblk` 虽报告 `ROTA=1`，仍不是独占物理机械盘。未执行全局 cache drop，进程计数也不是设备完成延迟或介质写放大。上述结果只能裁决用户态复制与持久文件行为，不能声明冷 HDD SLA。

原生 ARM64 同质量/格式互换门禁由 CI 承担，本机没有原生 ARM64 执行证据。发布前仍需在目标 x86-64 与 ARM64 主机、真实 HDD 上执行 cold/warm、并发前台读写、维护干扰、P95/P99、设备队列和长期债务验证；未通过前不启用 io_uring、Direct I/O 或更改默认压缩/页/extent。

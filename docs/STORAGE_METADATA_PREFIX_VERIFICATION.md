# Row-group Metadata Prefix 连续读取验证记录

本记录验证 ADR-0084 的 Columnar v3 minor-1 连续 metadata prefix、minor-0 兼容读取以及持久文件系统上的组件级开销。结论是新格式在所有测试组合中把无 membership row group 的 source call 从每组 6 次降为 3 次，并每组消除 32 字节重复 page-header 读取；查询结果、跳过的 payload 声明和解析后的 metadata 字节完全一致。

## 实现与正确性

- 实现修订为 `bb33f3d6874c29d0c60d8e98f156a580346aba7b`。minor-1 header CRC 绑定精确 prefix 长度，reader 在一次有父内存预算的 tail read 后独立复算 prefix shape；minor-0 保留独立兼容解析。
- 自动化测试覆盖新旧格式的 full/deferred 读取、Raw/LZ4/Zstandard、伪造的零/减一/加一长度、未知 minor、CRC、父预算拒绝、短读重试、精确释放和 Engine restart 指标。
- fixed compatibility fixture 由测试专用转换器从 canonical minor-1 bytes 生成，并重算全部受影响的 header/footer/block/directory/content 校验；它不绕过生产 reader。
- x86-64 `auto` 本次选择 PCLMULQDQ CRC kernel；跨进程 `auto`/`portable` 文件互换测试验证相同格式字节。磁盘 CRC 仍为 CRC-32/ISO-HDLC，压缩 registry 和 payload page 格式均未改变。

## 持久 ext4 A/B

- 原始报告：[2026-09-12-coalesced-metadata-open.json](performance-reports/2026-09-12-coalesced-metadata-open.json)。
- SHA-256：`45b5ba0eb26802788d58fe16d9b7822f0b086924befde6de0215c897d861173b`。
- 数据和报告位于 `/dev/sdd1` 的 ext4 持久路径，不在 `/tmp`、`/dev/shm` 或 tmpfs；设备报告为 Virtual Disk、ROTA=1，宿主不独占，未 drop cache，因此只记为 warm-cache 虚拟持久盘证据。
- 每项 30 对交替样本。每个样本批量执行 fresh file open 与 manifest-bound deferred `SegmentReader` open，再折算为单次耗时；1/16/128 groups 分别执行 128/32/4 次，以降低微秒级计时噪声。
- 非计时代表性打开核对 source calls/bytes、row range、末行 payload、Manifest digest/CRC、legacy/coalesced group、metadata bytes 以及 skipped pages/bytes。

变化为 `minor1 / minor0 - 1`；负值表示 minor-1 更快。

| codec | groups | minor0/minor1 calls | minor0/minor1 bytes | P50 minor0/minor1 | P95 minor0/minor1 | 配对均值变化 | 95% 区间 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Raw | 1 | 10/7 | 1,402/1,370 | 6.30/5.84 µs | 11.14/10.53 µs | -5.63% | -10.06%～+0.20% |
| Raw | 16 | 100/52 | 20,212/19,700 | 59.97/51.21 µs | 71.65/54.29 µs | -16.23% | -18.93%～-14.29% |
| Raw | 128 | 772/388 | 160,660/156,564 | 0.461/0.408 ms | 0.518/0.501 ms | -9.74% | -12.33%～-7.00% |
| LZ4 | 1 | 10/7 | 1,402/1,370 | 6.26/5.79 µs | 7.66/8.46 µs | -6.34% | -10.67%～-1.71% |
| LZ4 | 16 | 100/52 | 20,212/19,700 | 60.53/51.51 µs | 89.06/81.88 µs | -16.11% | -18.60%～-14.13% |
| LZ4 | 128 | 772/388 | 160,660/156,564 | 0.456/0.396 ms | 0.481/0.411 ms | -13.44% | -14.20%～-12.71% |
| Zstandard | 1 | 10/7 | 1,402/1,370 | 6.29/5.80 µs | 7.20/6.10 µs | -8.30% | -9.81%～-6.83% |
| Zstandard | 16 | 100/52 | 20,212/19,700 | 60.24/50.54 µs | 65.48/52.53 µs | -17.01% | -18.56%～-15.96% |
| Zstandard | 128 | 772/388 | 160,660/156,564 | 0.459/0.400 ms | 0.495/0.418 ms | -13.00% | -13.81%～-12.15% |

确定性门槛全部通过：文件级固定开销为 4 次调用，故总调用精确等于 minor-0 的 `4 + 6g` 与 minor-1 的 `4 + 3g`；读取字节差精确为 `32g`。三种 codec 的 authority metadata 布局相同，压缩只作用于未在 open 阶段读取的 payload body，因此调用和 metadata bytes 应当相同。8/9 个场景的配对均值 95% 区间上界小于零；Raw/1 group 均值改善 5.63%，区间上界 +0.20%，不作显著时延改善声明。

## 裁决与未关闭门禁

本轮证明格式和 blocking positioned backend 已消除重复 page header 与一半 group metadata 调用，且没有结果、校验、内存治理或兼容性回归。收益来自更合理的连续布局，不需要引入第二套 CRC、codec、架构 intrinsic、`io_uring` 或 Direct I/O。

process physical read bytes 全为零，说明数据来自 warm page cache；Virtual Disk 也不能代表机械寻道。因此本报告不关闭物理 HDD cold/warm、1,024-group、filter on、32/64 KiB page、长 metadata、完整 Database reopen、超内存、维护干扰、原生 ARM64、P99 或长稳门禁。后续 I/O backend 只能在相同 canonical bytes、内存预算、取消、deadline 和 durability 语义下以物理 HDD 证据裁决，portable blocking backend 必须保留。

## 复现

```bash
export COGNIVIUM_METADATA_PREFIX_ROOT=/persistent-volume/cognivium-metadata-prefix
export COGNIVIUM_METADATA_PREFIX_REPORT=$PWD/docs/performance-reports/new-metadata-prefix.json
cargo test --locked --offline --profile production -p cognivium-storage-columnar \
  format_v3::metadata_bench::persistent_minor0_minor1_metadata_open_ab \
  -- --ignored --exact --nocapture
```

root 与报告父目录必须位于非 `/tmp`、`/dev/shm`、tmpfs/ramfs 的持久文件系统，目标报告必须不存在。

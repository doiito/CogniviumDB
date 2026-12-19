# Observation 隔离区 TTL 验证记录

## 2026-09-15 首版持久文件系统基线（未通过性能门禁）

源版本：`f7484b79adfe1d03eaa75992cb1e4330dc59ce49`。

证据文件：
`performance-reports/2026-09-15-observation-quarantine-ttl-persistent-x86_64.json`。

测试根位于 `${PERSISTENT_DIR}`，文件系统为 ext4；采集到的块设备为 `ROTA=1` 的 Virtual Disk。工作目录不在 `/tmp`、
`/dev/shm`、tmpfs 或 ramfs，benchmark 会在运行前拒绝这些文件系统。该环境可以证明真实持久文件写入和崩溃边界，
但不能证明物理 HDD 寻道、转速、CMR/SMR、控制器缓存或 RAID 表现。

固定 workload 为 3,000 条到期 observation、每页 100 条、连续 30 页。结果全部扫描并回收 3,000 条，
`concurrent_skips=0`，说明功能结果正确。摄取耗时 48,832 ms，完整运行期间进程写入 31,551,488 bytes；页延迟为：

| 指标 | 结果 |
| --- | ---: |
| P50 | 1,675,441 us |
| P95 | 3,783,931 us |
| P99 | 4,958,055 us |

采样的 source/backend/device physical read 均为零，表明读取命中 warm 路径；不能用这次数据声称 schedule 的
物理 HDD 冷读延迟。每页对 100 条候选分别提交一个事务，造成 100 次串行 authority/WAL/publication/state 同步，
这是当前主要性能缺陷。因此首版仅通过正确性门禁，明确未通过生产性能门禁。

ADR-0189 规定用有界原子 batch 降低提交放大，然后以完全相同的 workload 和报告字段复测。基线 JSON 保留且不
覆盖；优化结果必须写入新文件并绑定新源码 revision。真实物理 HDD、百万级数据、冷缓存、前台混合负载、长期
债务及原生 ARM64 仍是未完成发布证据。

## 2026-09-16 原子批量优化复测（通过持久软件性能门禁）

源版本：`f0dae0ac5a0942f0238b5f94f69374bb2d78d14d`。

证据文件：
`performance-reports/2026-09-16-observation-quarantine-ttl-atomic-batch-persistent-x86_64.json`。

复测保持相同 `${PERSISTENT_DIR}` 根、3,000 条、100 条/页和 30 页。全部扫描并回收 3,000 条，跳过数为零；每页只提交
一个最多 256 条的有界 batch。相对首版结果为：

| 指标 | 首版 | 原子 batch | 改善 |
| --- | ---: | ---: | ---: |
| P50 | 1,675,441 us | 22,519 us | 98.66% |
| P95 | 3,783,931 us | 47,299 us | 98.75% |
| P99 | 4,958,055 us | 222,265 us | 95.52% |
| 完整运行进程写入 | 31,551,488 B | 16,998,400 B | 46.12% |

首个页为 222,265 us，后续页进入约 20～47 ms 区间。优化远超 ADR-0189 规定的 10% P95 合入门槛，同时保留
相同 observation 结果、authority validation bytes 和请求界限。两次运行的摄取时间分别为 48,832 ms 与
58,560 ms；进程 I/O 统计覆盖 open、摄取、维护与 verify，不能把 46.12% 全部标成维护写入。摄取发生在被比较
的页延迟计时前且源码未改 ingest 算法，因此该跨运行耗时波动不能归因于 batch，也不能用作摄取回归结论。

功能门禁覆盖：策略边界与旧格式、schedule key/payload 损坏、租户与 cursor、promotion 竞态、混合 stale batch、
全批 state prevalidation、audit/outbox envelope、checkpoint、backup/restore、reopen、verify、API pre-body 授权、
全 workspace all-features 故障/进程退出矩阵、Clippy `-D warnings` 和文件 3,000 行架构检查。x86-64 musl
全 targets 通过；ARM64 musl 核心库交叉检查通过，但不替代原生执行。

本次 source/backend/device physical read 仍为零，块设备仍报告 Virtual Disk。因此结论只关闭“逐项 durable
commit 放大”这一持久软件缺陷；物理 HDD cold/warm、百万级、多租户/前台干扰、24h/7d/30d 债务、真实设备
fsync/断电以及原生 x86-64/ARM64 性能仍保持发布硬门禁。没有这些证据，不新增手写 SIMD，不启用 `io_uring`
或 Direct I/O，也不改变默认压缩策略。

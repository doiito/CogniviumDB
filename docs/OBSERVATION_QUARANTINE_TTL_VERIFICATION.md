# Observation 隔离区 TTL 验证记录

## 2026-09-15 首版持久文件系统基线（未通过性能门禁）

源版本：`f7484b79adfe1d03eaa75992cb1e4330dc59ce49`。

证据文件：
`performance-reports/2026-09-15-observation-quarantine-ttl-persistent-x86_64.json`。

测试根位于 `/dev-data`，文件系统为 ext4；采集到的块设备为 `ROTA=1` 的 Virtual Disk。工作目录不在 `/tmp`、
`/dev/shm`、tmpfs 或 ramfs，benchmark 会在运行前拒绝这些文件系统。该环境可以证明真实持久文件写入和崩溃边界，
但不能证明物理 HDD 寻道、转速、CMR/SMR、控制器缓存或 RAID 表现。

固定 workload 为 3,000 条到期 observation、每页 100 条、连续 30 页。结果全部扫描并回收 3,000 条，
`concurrent_skips=0`，说明功能结果正确。摄取耗时 48,832 ms，维护阶段进程写入 31,551,488 bytes；页延迟为：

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

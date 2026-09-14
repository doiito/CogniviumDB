# Typed 字段 Extent 持久盘验证

## 目标

本门禁验证 Columnar 3.2 typed pack v2 的窄字段路径确实减少 positioned-file 后端读取，而不仅是减少逻辑解码。对照臂读取整个 pack 并调用生产完整 decoder；候选臂调用生产 `SegmentReader::read_typed_physical_column`，只读取 header、独立校验目录和一个固定宽度字段 extent。

## 工作负载

- 单 row group，256 个物理 Put row；
- 1 个 unsigned 字段与 8 个 512-byte UTF-8 字段；
- 每个样本每臂 16 次，30 对奇偶交替次序；
- 计时包含 positioned read、CRC/强摘要与生产 decode，不包含 fixture 构建、`sync_all`、reader open、指标提取和 oracle 断言；
- 每次候选读取验证 row count 和首值；每个样本核对 source calls/bytes 恒定。

报告保存 wall、当前线程 CPU、进程 read syscall/physical read bytes、source calls/bytes、P50/P95/P99、paired bootstrap 95% 区间和后端字节下降比例。warm cache 下 `read_bytes` 可以为零，只能说明本次没有可观察的物理介质读取，不能据此宣称物理 HDD 延迟收益。

## 运行

root 和 report 父目录必须位于持久、非 tmpfs/ramfs 文件系统，report 必须尚不存在：

```bash
COGNIVIUM_TYPED_EXTENT_ROOT=/dev-data/ai-test/project_report/td_agent/CogniviumDB-verify-tmp \
COGNIVIUM_TYPED_EXTENT_REPORT=$PWD/docs/performance-reports/new-typed-extent.json \
cargo test --locked --offline --profile production -p cognivium-storage-columnar \
  format_v3::typed_extent_bench::persistent_typed_extent_ab -- --ignored --exact --nocapture
```

普通测试跳过该 opt-in 基准不表示性能通过。当前共享虚拟化持久盘的报告只形成软件回归证据；生产硬门禁仍要求独占物理 HDD cold/warm、队列深度与混合 checkpoint 干扰矩阵，以及 x86-64/ARM64 两侧原生运行。

## 判定

- 功能硬门禁：两臂结果一致，candidate source bytes 必须小于 full-pack 的八分之一；
- 回归观察：candidate wall/CPU 的 paired 95% 区间、P95/P99 和 syscall 数不得出现无法解释的恶化；
- 物理认证：必须另有设备拓扑证明、独占证明、cache 协议和块设备计数；本组件 warm A/B 不关闭该门禁。

## 当前证据（2026-09-14，x86-64）

报告：[2026-09-14-typed-selective-extent-persistent-x86_64.json](performance-reports/2026-09-14-typed-selective-extent-persistent-x86_64.json)

- 环境为 `/dev/sdd1` 上 ext4；设备报告 `ROTA=1`，但型号为虚拟磁盘且宿主不独占，因此只认定为持久文件软件回归。
- segment 1,188,031 B，typed pack 128,968 B。每个 16 次批次，whole-pack 读取 2,063,488 B/16 calls，selected-extent 读取 50,112 B/48 calls；实际 source bytes 减少 97.57%。
- whole-pack wall P50/P95/P99 为 4.943/5.170/5.217 ms；selected-extent 为 0.254/0.273/0.276 ms。selected 相对 wall 平均变化为 -94.84%，paired bootstrap 95% 区间为 -94.91% 至 -94.77%。这些都是 16 次操作的批次时间。
- 两臂进程 `read_bytes` 均为 0，说明页已在 OS cache，不能把 wall 改善解释为实测物理 HDD 延迟。selected 每操作需要 header、目录尾部、目标 extent 三次 positioned read；后续 cold HDD 门禁必须确认 syscall 增加没有伤害 P95/P99。
- 当前线程 `schedstat` 在该短批次上大量为 0，CPU 分布精度不足；报告保留原始值，但本轮不依据 CPU 百分比关闭性能门禁。

结论：字段裁剪的正确性、实际后端字节下降和 warm wall 回归通过；物理 HDD cold/warm、QD/干扰矩阵与原生 ARM64 仍开放。

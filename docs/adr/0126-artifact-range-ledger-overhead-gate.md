# ADR-0126：Range I/O 总账本热路径开销门禁

- 状态：Implemented；物理 HDD 与原生双架构性能仍开放
- 日期：2026-09-13
- 关联：ADR-0101、0102、0124、0125

## 问题

ADR-0125 为 LocalArtifactStore range source 增加进程级单调总账本。正确性需要 relaxed、饱和原子
计数，但成功读取通常没有 interrupt、short-progress 或 failure；若仍对零增量执行 CAS，会在 warm
cache、高并发和非 HDD 部署中制造无意义的 cache-line 写竞争。真实 HDD 上这部分通常远小于寻道，
但不能用介质慢来豁免软件热路径验证。

## 决策

### 成功快路

所有本次涉及的饱和原子累加 helper 对 `amount == 0` 立即返回；非零值继续使用 relaxed
`fetch_update` 饱和到 `u64::MAX`，不允许 wrapping。正常完整 backend call 只更新有意义的
calls/bytes，异常字段不写 cache line。该优化同时应用于 Storage file source、Artifact source 本地
usage 和 Store range 总账本，保持同一计数语义。

不使用 SIMD：原子计数是共享一致性问题，不是适合向量化的数据并行 kernel。不引入 unsafe、按 CPU
架构分叉或平台专属计数。也不先上分片近似值，因为当前总账本要求进程快照单调、无丢失且故障分类
可精确对账。

### 增量消融

新增默认 ignored 的 test-only A/B，报告路径必须位于持久文件系统且不存在：

- 同一个已打开、完整预热的 8 MiB 文件；
- 32 KiB 与 1 MiB 两种读取；每样本固定读取 32 MiB；
- 每组 30 对，样本内 baseline/candidate 顺序交替；
- baseline 仅执行 ADR-0124 共通 `read_exact_at`；candidate 执行完全相同读取，并增加一次 logical
  call 和该收据的 Store ledger 更新；
- 两臂 offset、输出、checksum 和 backend 收据一致；报告 wall、严格当前线程 schedstat、进程 I/O、
  环境与最终账本。

这是总账本的增量开销消融，不包含 governor、Provider、codec/CRC 或 Engine。预热后
`read_storage_bytes == 0` 时只能评价 warm 软件成本，不能宣称 HDD 性能。

### 裁决阈值

预先固定门槛：配对 mean wall 95% 区间上界在 32 KiB 不超过 +5%，在 1 MiB 不超过 +3%。若
schedstat 每个样本均非零，CPU 区间采用相同阈值；若内核分辨率产生零 delta，CPU 相对区间必须明确
记为 unavailable，不能换时钟或零分母计算。任一可用门禁失败则不接受当前热路径，先评估分片精确
账本或低频聚合设计；不能因物理 HDD 可能掩盖开销而放行。

共享主机、Virtual Disk 或 page cache 只影响证据适用范围，不允许删除失败样本。报告绑定精确源码
提交，原始样本进入版本库。

## 正确性与并发门禁

1. 零增量不改变任一 counter，`u64::MAX` 饱和仍通过；
2. 多线程成功/失败更新的 calls/bytes/failures 精确，无回绕；
3. A/B 两臂 checksum 和 backend calls/bytes 完全一致；candidate ledger 等于全部样本工作量；
4. process I/O 与 mount/cache/exclusivity 明示，不将 syscall 解释为 leaf I/O；
5. workspace all-features、strict Clippy、production E2E、正式文档、架构和 3,000 行门禁不回归。

## 不采用

- 不对已知零值执行原子 read-modify-write；
- 不用 wall-only 单样本或 `/tmp`/tmpfs 裁决；
- 不以 thread-local 近似计数替换故障和资源守恒证据；
- 不用 SIMD、unsafe 或架构专属 intrinsic 优化共享计数；
- 不把本消融当成物理 HDD、`io_uring` 或 Direct I/O 认证。

## 实现与裁决

实现提交 `dde595f` 增加零增量快路、八线程精确守恒测试和默认 ignored 的持久 A/B。完整证据见
[Index Artifact Range I/O 验证记录](../ARTIFACT_RANGE_IO_VERIFICATION.md)。

32 KiB candidate 配对 mean wall 为 -0.240%，95% 上界 +1.727%，通过 +5% 门槛；1 MiB 为
-1.329%、上界 +0.755%，通过 +3% 门槛。两组各 30 对、每臂每组 960 MiB，checksum、backend
calls/bytes 完全相同；31,680 次候选账本更新无 error/interrupt/short-progress。schedstat 零分辨率
按设计保留为 CPU 区间 unavailable。物理读取为零且设备为非独占 Virtual Disk，因此结果只关闭
warm 软件增量开销门禁。

ADR-0127 的绑定提交复测进一步把 `${PERSISTENT_DIR}` mount 分区解析到 leaf `sdd`，并在计时外保存 suite
block stat。两组 wall 95% 上界仍为 +1.887%/+1.837%；leaf 与进程 physical read bytes 都为零，
且 Virtual model/非独占宿主被显式拒绝，所以不会扩大本 ADR 的适用范围。

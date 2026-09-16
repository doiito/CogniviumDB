# ADR-0204：跨层稳定 I/O 错误与可重试容量语义

- 状态：Accepted（已实现）
- 日期：2026-09-16
- 关联：ADR-0059、0083、0104～0108、0200

## 问题

外部构建的 writer 由 Provider emitter、字节/摘要/上界 adapter、设备 governor 和文件系统组成。底层 `write`、`flush` 或 `sync` 返回
ENOSPC/EDQUOT 后，如果任一层只保留错误字符串并重新创建默认 `StableError`，上层虽能阻止发布，却会丢失可重试容量语义；调度器可能
把暂时空间不足当成永久格式或介质损坏。相反，把所有 I/O 错误都标记为可重试会掩盖权限、非法路径和数据损坏。

short write 不是失败：`Write::write` 返回已提交前缀后，`write_all` 必须继续剩余部分，byte bound、摘要和设备收据只能累计实际提交字节。
后续 ENOSPC 仍必须保留此前缀的准确账本并让整个未发布 namespace 失败关闭。

## 决策

1. `cognivium-common` 提供唯一 `stable_io_error(default_code, io::Error)` 映射。若 `io::Error` source 已包含 `StableError`，原样恢复；
   Linux x86-64/ARM64 的 ENOSPC 与 EDQUOT 映射为可重试 `DEVICE_CAPACITY_IO`；WouldBlock、TimedOut 和 WriteZero 保留调用方 code 但标记
   可重试；权限、非法输入、损坏和未知错误默认不可重试。
2. resource governor、LocalArtifactStore 和 graph v2 的 run/final/control/range 路径复用该函数，不复制 errno 分支。错误 message 保留
   原 OS 文本用于诊断，但控制流只依赖稳定 code/retryable。
3. `BoundedWriter` 仅在 inner writer 返回 `Ok(n)` 后 checked 累计 `n`；不能先按请求长度计费。任意 short progress 由标准 `write_all`
   继续，零进展失败关闭。
4. 外部 workspace 测试 emitter 必须先真实写入非空前缀，再返回可重试 ENOSPC；scratch 与 final 两阶段均验证 partial path、staging、
   generation 和 capacity permit 的清理。该软件注入证明失败原子性，但不能替代真实 near-full 文件系统、延迟分配写回或断电门禁。

## 架构与平台

errno 判定集中在 common，Linux ENOSPC=28、EDQUOT=122 对 x86-64 与 ARM64 ABI 相同；非 Linux 不猜测数字，只使用稳定标准
`ErrorKind`。持久格式、CRC、压缩和 Manifest 字节均不变化。错误适配不授权启用 `io_uring` 或 Direct I/O；新 backend 必须产生相同
stable error、partial-progress 和 publication 语义。

## 验证门禁

- common mapper 覆盖嵌套 StableError、ENOSPC、EDQUOT、timeout/write-zero 和 permission denied。
- BoundedWriter 覆盖 1-byte short progress、部分成功后 ENOSPC、maximum exact/overrun，账本只含 committed bytes。
- LocalArtifactStore 的 scratch/final partial-write ENOSPC 均不发布、不留 staging，设备容量 reservation 归零。
- graph external build 与六文件 producer 回归、严格 clippy、双架构编译/golden 不变；真实物理设备 ENOSPC/写回/断电仍单列硬门禁。

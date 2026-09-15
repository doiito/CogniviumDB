# Typed Scan 有界续扫验证

更新：2026-09-15

## 已实现合同

- `SegmentReader` 的独立 typed/schema range visitor 以已校验 row-group `max_id` 执行 exclusive
  lower-bound；每次只处理一个 group，支持完整 ID 边界提前停止，不改变既有原子扫描 API。
- `LocalTypedSnapshot::scan_page` 在 Base、Run 和持久 delta lower-bound cursor 之间维护 K+1 个全局
  最小 ResourceID。重复物理版本原位合并 fallback，较大单调 source 可提前停止。
- `TypedScanContinuation` 不公开构造和序列化，绑定 contract version、snapshot、规范 Manifest
  fingerprint/generation、typed projection/predicate registry digest及完整 selection/predicate 摘要。
- token 不匹配在 source I/O 前返回 `INVALID_TYPED_CONTINUATION`；合法空结果页仍可携带 `next`，
  `next=None` 才表示所有候选 source 穷尽。
- K+1 slots、实际 ResourceID allocation、point-batch scratch、authority materialization、projector、
  结果和 continuation 均使用 checked 算术与共享 metadata 父内存；成功所有权随结果/token，失败与
  drop 释放。

## 功能与非功能证据

- Columnar：114 项单元测试与 CRC interchange 2 项通过，其中 range 定向覆盖完整 group 跳过、
  typed match、schema fallback、summary prune、exclusive boundary 和 lookahead stop。
- LocalStorage：150 项单元测试通过（15 项显式持久性能用例按默认忽略），新增测试覆盖全局 Top-K
  后到小 ID、重复 fallback、Base/Run/delta/MVCC、Delete 空页、串页与原子 oracle 等价、旧 snapshot
  跨维护 pin、新 inventory/query/snapshot 的 I/O 前拒绝和内存归零。
- `cargo test --workspace --all-targets --all-features` 在允许 loopback socket 的执行环境通过；沙箱内
  客户端 HTTP 测试会因监听权限失败，已以同一命令在非沙箱环境复核。
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`、production 全目标构建、正式
  文档门禁与架构门禁通过。最大 Rust 文件 2,821 行。

## 持久介质门禁

仓库提供 Raw、adaptive LZ4-fast、adaptive Zstandard level 1 的 4,096-row、64-row-group、
128-candidate page、30 对交替 A/B。入口拒绝 `/tmp`、`/dev/shm`、tmpfs 和 ramfs，报告 CRC kernel、
mount、source calls/bytes、process I/O、整组跳过、source early-stop和paired latency区间。

实现 revision `8f5271f3e3599743f1ee117c85a97b8a953b8859` 的报告保存在
[`2026-09-15-typed-continuation-persistent-x86_64.json`](performance-reports/2026-09-15-typed-continuation-persistent-x86_64.json)，
SHA-256 为 `058b2214122b75d012449cb437f95abe9b246a5e4533f1f7ed457a77e4a59026`。环境为
`/dev/sdd1` ext4 Virtual Disk、x86-64、warm cache；CRC auto 选择 `x86_pclmulqdq`。

| codec | 原子全扫 source calls/次 | 第二页 calls/次 | 原子 source bytes/次 | 第二页 bytes/次 | paired wall 变化95%区间 |
|---|---:|---:|---:|---:|---:|
| Raw | 448 | 19 | 1,409,024 | 47,360 | -95.84% ～ -95.61% |
| adaptive LZ4-fast | 448 | 19 | 397,874 | 15,761 | -95.78% ～ -95.59% |
| adaptive Zstandard level 1 | 448 | 19 | 381,670 | 15,134 | -95.57% ～ -94.82% |

每个第二页精确跳过2组/128行并产生1次source early-stop；30样本的process physical read bytes均为0，
证明数据来自warm page cache。原子基线返回全部4,096行，而续扫返回所需128-candidate窗口，本对照回答的
是“取得后续页是否仍全量重扫”，不是等工作量的codec microbenchmark。压缩显著减少读字节，但跨codec
没有配对随机化，不能由本报告改变默认codec。

虚拟持久盘结果只能证明算法、逻辑I/O和warm回归；物理HDD cold/warm、QD/维护干扰及原生
x86-64/ARM64仍是发布硬门禁。现有硬件CRC已有收益证据；没有证据支持增加自有SIMD、`io_uring`或
Direct I/O。

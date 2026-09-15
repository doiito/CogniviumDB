# Engine Typed 分页与全局顺序验证

日期：2026-09-15
设计：[ADR-0177](adr/0177-engine-typed-paged-authority-ordering.md)

## 实现合同

- Engine 在一个固定 `LocalTypedSnapshot` 上逐页消费存储 continuation；只有 `next=None` 才结束，
  空结果页不会提前截断查询。
- 每页最多保留 256 个候选，并为 K+1 lookahead、最大 ResourceID、point batch、authority、projector、
  结果及 continuation 分别做 checked admission。读取下一页前释放上一页的结果 permit。
- `COUNT` 只累计数量且不投影；无显式 `ORDER BY` 时维护全局最小 `SKIP+LIMIT` 个逻辑 ID；显式排序
  按 256 行分块进行可失败内存增长，并继续受 `max_sort_rows` 限制。
- 物理 authority 键的摘要顺序不被当成逻辑 ID 顺序。存储 token 保持进程内私有，不进入 HTTP、SDK
  或 FFI 返回合同。
- 跨页收据对实际工作量做饱和求和，对 admission、retained、result 和 projector memory 做并发峰值，
  未知 backend 证据保持未知。Engine trace 公开页数、cursor 跳过、lookahead、early-stop 和 token 峰值。

## 正确性与工程门禁

回归用 300 个逻辑 ID 强制形成多页，并在无显式排序的 `SKIP 271 LIMIT 7` 上验证全局结果为
271～277；旧的“先取物理前缀再排序”在摘要物理键下不具备该保证。另有单元测试覆盖 Top-N 后到小
ID、淘汰行不投影、COUNT 不物化、排序上限、收据饱和、codec work 合并和 backend unknown 传播。

以下门禁在实现提交上通过：

```text
cargo test --workspace --all-targets --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo build --profile production --workspace --all-targets --all-features
./scripts/check-formal-docs.sh
./scripts/check-architecture.sh
```

全量测试包含进程故障矩阵、HTTP/E2E、备份恢复和重启；架构门禁确认最大 Rust 文件为 2,821 行，
新增编排已拆成 `plan` 与 `result` 模块。

## 持久介质 A/B

报告绑定 clean revision `40ca6179e6b4a221683da210449b5c1329302fb6`，位于
[原始报告](performance-reports/2026-09-15-engine-typed-pagination-persistent-x86_64.json)，SHA-256 为
`51d24b997016e2df60f8996d8c3dcd79a09ec729d01ade4a59bef47119f15249`。配置为 4,096 个资源、
8 个租户、4 KiB payload、128-row group、三种 codec、七类 workload，每臂 30 个交替样本。每次
查询均与内存 authority baseline 对拍完整 JSON digest、snapshot 和实际算子。

环境是 `/dev/sdd1` ext4、x86-64 WSL2、warm cache、非独占 `Virtual Disk`；CRC auto 选择
`x86_pclmulqdq`。本轮没有 cache eviction、leaf block 统计或物理读证据，所以报告 verdict 是
`persistent_regression_only`，不是物理 HDD 或原生 x86-64/ARM64 发布认证。

| codec | base current 页/续页 | mixed current 页/续页 | 候选 retained 峰值 | token retained 峰值 | Base 空间相对 Raw |
|---|---:|---:|---:|---:|---:|
| Raw | 2 / 1 | 4 / 3 | 31,008 B | 305 B | 基线 |
| LZ4 fast | 2 / 1 | 4 / 3 | 31,008 B | 305 B | -37.47% |
| Zstandard level 1 | 2 / 1 | 4 / 3 | 31,008 B | 305 B | -42.46% |

所有大租户样本均实际跨页，窗口峰值为 257，页链满足 `continuation_pages + 1 = pages`，没有触发
typed admission fallback。mixed 数据的 cursor 累计跳过已消费 file groups/rows，并跳过 delta
边界版本；结果与 baseline 始终一致。

同机 warm 内存 authority baseline 的 P50 约 0.24～0.54 ms，typed 文件权威路径约
7.3～22.5 ms，明显更慢。它们不是等介质实现，不能据此声称分页加速；本证据证明的是大候选查询
不会因一次性候选集合而失去 typed 路径、内存峰值保持有界且语义正确。报告保留了这项不利结果，
因此不改变默认 codec，也不启用新增 SIMD、`io_uring` 或 Direct I/O。

## 未关闭门禁

- 独占物理 HDD 的 cold/warm/mixed、QD 1/2/4、维护干扰和 leaf-device I/O；
- 当前提交在原生 Linux x86-64 与 ARM64 上的完整功能、格式互换、HTTP E2E 和性能；
- 大 `SKIP`/大投影结果的进程级 Engine result-memory 父池，以及任意排序的受治理外排；
- 页中故障 partial receipt、wire continuation和长期稳定性。索引失败后二级typed路由及小pack读取合并已由
  [后续验证](INDEX_FAILURE_TYPED_PACK_VERIFICATION.md)关闭本地实现/回归项，物理HDD与双原生门禁仍开放。

这些项目继续保持发布硬门禁，不能由本机 warm 虚拟盘结果降级。

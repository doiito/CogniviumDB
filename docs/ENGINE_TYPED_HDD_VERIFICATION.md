# Engine Typed Authority Scan 持久介质验证记录

日期：2026-09-15
设计：[ADR-0172](adr/0172-engine-typed-scan-hdd-certification.md)、
[ADR-0173](adr/0173-schema-identity-filtered-typed-fallback.md)

## 已实现门禁

专项工具由 `engine/authority/bench` 下的 config、workload、sample、report 四个模块组成，正常 CI
只运行纯合同测试，完整介质矩阵默认 ignored。入口脚本为
`scripts/bench-engine-typed-hdd.sh`，强制 production profile；scratch root 与新报告由调用方显式
提供。工具拒绝 `/tmp`、`/dev/shm`、tmpfs、ramfs、已有报告，以及数据/report 不同 mount。

每种 Raw、Adaptive LZ4 fast、Adaptive Zstandard level 1 都创建独立数据库，使用相同 canonical
数据摘要。固定 workload 覆盖 16 租户、1/16 tenant 选择性、可压缩和高熵 UTF-8 payload、Base
current/historical、checkpoint 后 update/delete/new、mixed current/historical、COUNT 与 ordered ID
projection。每个 case 先 warm-up 对拍，然后执行 30 对 typed/authority baseline，逐对轮换先后次序；
snapshot、实际 authority operator、row JSON digest 必须相同，typed 不允许 degraded/fallback 路由。

报告保留全部原始 wall/current-thread schedstat/RSS 样本、query trace、请求级 candidate/authority/
closure resident/source/backend 收据、`/proc/self/io` 差分和可选 leaf block stat 差分。物理认证还
要求 mount 自动发现 leaf 与声明集合精确相等、全部物理旋转介质、独占宿主、明确 cache protocol、
完整 HDD recording/RPM/controller/RAID/write-cache/power 声明和相关 clean tree。缺证据时只能生成
`persistent_regression_only`，不会把 unavailable 写为零。

## 本机 production smoke

执行配置为 256 logical resources、128 B payload、16 tenants、三 codec、七 case、每臂 30 样本，
合计 1,260 个正式测量执行；另有每 case 两次 warm-up。全部结果摘要、snapshot、operator 和 typed
收据断言通过。CRC policy 为 auto，实际 backend 为 `x86_pclmulqdq`。

环境是 x86-64 WSL2、Linux 6.18，数据位于 `/dev/sdd1` ext4 的 `/dev-data`；设备型号为
`Virtual Disk`，没有 cache eviction、leaf 声明或独占宿主。因此本轮明确不是物理 HDD、cold-cache
或原生双架构认证，报告 verdict 为 `persistent_regression_only`。

mixed-current compressible COUNT 在 ADR-0173 前后均执行 30 对交替样本。两次的
logical data digest 相同；它们比较持久 typed 路径和仍常驻内存的 authority 执行器，
不能外推到超内存数据集。实现后结果如下：

| codec | Base bytes | authority P50/P95 | typed P50/P95/P99 | typed P95 相对实现前 | authority source |
|---|---:|---:|---:|---:|---:|
| Raw | 550,347 | 11.5/19.8 µs | 338.5/392.4/407.6 µs | -44.3% | 4 calls / 159,513 B |
| LZ4 fast | 192,350 | 12.6/29.5 µs | 346.3/412.1/465.2 µs | -48.7% | 4 calls / 52,374 B |
| Zstandard level 1 | 161,770 | 14.6/26.3 µs | 376.1/426.9/434.8 µs | -64.7% | 4 calls / 46,787 B |

三种 codec 的 candidate source 仍为 14 次/65,811 B，因为 fallback group 必须先读受校验
authority header 才能安全分类。但候选从 671 降至 55，fallback 从 655 降至 39，
unique 候选从 667 降至 51，authority point-batch ID 从 524 降至 12。收据明确记录
512 个 file 行和 104 个 delta 行由 schema identity 剪枝；39 个目标源 delta 候选仍作为
fallback，因此 update/delete 的 MVCC 补集没有被破坏。

Raw/LZ4/Zstandard 的 typed P95 相对实现前分别下降 44.3%/48.7%/64.7%，Raw
authority source bytes 下降 72.1%。然而新路径 P95 仍是本轮内存 baseline 的约 14～21 倍，
且本机无物理读证据。因此本轮只证明算法与 warm 回归改善，不启用默认 typed
路由、压缩、新 SIMD、`io_uring` 或 Direct I/O。

## 已执行验证

```text
cargo test --all-features engine::authority::bench --no-fail-fast
  7 passed; 1 ignored
cargo clippy --workspace --all-targets --all-features -- -D warnings
  PASS
COGNIVIUM_AUTHORITY_RECORDS=256 COGNIVIUM_AUTHORITY_PAYLOAD_BYTES=128 \
  ./scripts/bench-engine-typed-hdd.sh
  production ignored harness PASS; 1,260 measured executions after schema pruning
```

原始 JSON 约 4 MiB，保存在执行机的新报告路径，不纳入源码仓库；正式 runner 必须将原始报告作为
不可覆盖构建 artifact 保存。这里的摘要只记录本次实现 smoke，不关闭任何物理认证门禁。

## 开放项

- 设计可校验 group schema-summary，评估能否在读 authority header 前跳过无目标 group；
- 100k/1m、0.5×/2×/10×/50× memory、128 B/4 KiB/64 KiB、1/4/16/64 source；
- 独占物理 HDD 的 warm/cold/mixed、queue depth 1/2/4、前台与 checkpoint/compaction/backup 干扰；
- portable/auto/hardware CRC 分进程对照与 native x86-64/native ARM64 全矩阵；
- 24 小时、7 天、30 天长稳和维护债务证明；
- 只有完成独立 backend 的取消/短 I/O/故障证明并达到端到端阈值后，才评估 `io_uring` 或
  Direct I/O。

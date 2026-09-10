# Source 与延迟读取内存验证记录

日期：2026-09-11
范围：[ADR-0069](adr/0069-parent-governed-source-and-lazy-extent-memory.md)

## 验证结论

文件型 Columnar source buffer、lazy metadata 临时列、lazy decoded extent 和单页 decode scratch 已接入数据库 Columnar 父预算。非 resident source 在分配和 `read_exact_at` 前取得额度；resident memory source 直接借用，不重复计费。lazy extent 的字节与不可复制 reservation 同 owner，错误、unwind、替换、reader/lazy row 最后 owner 释放都归还额度。

本结论不覆盖调用方最终 `PhysicalRow`/payload、eager parse 的完整中间列、writer encode scratch、Engine State/索引或操作系统页缓存。它们仍在需求追踪表中保持未完成，不能用本记录宣称全进程 RSS 已封顶。

## 正确性与失败门禁

- `ReadMemoryPool` 的 source/lazy-extent/lazy-decode 三个子域竞争同一个父池；并发失败不越界，unwind 后每层 used 精确归零。
- 文件 source 先校验 offset/length，再 admission；额度不足时 source 调用数与字节不变，返回可重试 `COLUMNAR_READ_MEMORY`，释放竞争 token 后同一请求成功。
- resident slice 不产生 source-buffer reservation；source error 释放 token，v2/v3、Raw/adaptive 的持久字节与结果语义不变。
- lazy metadata、decoded extent 或 page scratch 的额度不足都早于 payload I/O；失败不安装半个 extent、不把资源压力标成 corruption，重试可成功。
- extent cache hit 不重复读取或 reserve；换页先释放旧单槽 owner，外部 lazy row pin 延长计费，最后 owner drop 后归零。
- Engine 在创建数据库目录前验证父池至少可容纳单个 `max_row_group_bytes` source buffer；指标映射到 LocalStorage、Engine JSON 和 `/metrics`。

本机 `cargo test --workspace --all-targets --offline` 通过。其中 `cognivium-storage-columnar` 为 54 passed/1 ignored，`cognivium-storage-local` 为 80 passed/8 ignored，Engine library 为 90 passed/4 ignored；ignored 项都是需要显式持久报告路径的手工性能实验。`cargo clippy --workspace --all-targets --offline -- -D warnings`、production build、架构与正式文档门禁也通过。

故障/集成门禁在允许回环 socket 的环境重跑并通过：publication/storage/recovery-pack/WAL Error、panic/unwind 与独立进程 exit 矩阵；固定旧 writer 的无修改拒绝；默认、adaptive、portable CRC、portable+adaptive、成员过滤、成员过滤+portable+adaptive 共六组完整 HTTP E2E。首次沙箱内进程测试因回环 bind 返回 `EPERM`，该次没有被计为产品失败或通过；沙箱外同一门禁成功。

## 持久介质性能证据

报告：[2026-09-11-governed-source-lazy-memory.json](performance-reports/2026-09-11-governed-source-lazy-memory.json)
SHA-256：`d79702b0746f51eb325c089d1391c74e54f1f169dac6cd3b823619e1cfa9d7ee`

基准使用 production profile，数据根与 `TMPDIR` 均在 `/dev/sdd1` ext4；20 个配置各执行 30 个交替样本，每个样本 128 次点查，并逐结果/文件摘要对拍。设备报告旋转属性，但型号为 WSL2 Virtual Disk；所有 physical read 增量为 0，所以证据等级是“持久文件路径、暖 OS 缓存未知”，不是冷 HDD。

| 16 source、4 KiB、1-byte cache | planned P50 | P95 | P99 | source peak | lazy extent peak | lazy decode peak |
|---|---:|---:|---:|---:|---:|---:|
| Raw Put | 43.1 µs | 52.0 µs | 61.4 µs | 265,870 B | 32,768 B | 32,768 B |
| Raw Delete | 40.4 µs | 49.7 µs | 59.1 µs | 265,870 B | 0 B | 2,106 B |
| Adaptive Put | 43.3 µs | 48.8 µs | 56.9 µs | 4,502 B | 32,768 B | 32,768 B |
| Adaptive Delete | 39.8 µs | 46.0 µs | 63.5 µs | 4,502 B | 0 B | 2,106 B |

全部 planned case 的三个新增域最终 used 为 0、rejections 为 0。报告与上一轮不是相邻的治理开关 A/B，不能从跨进程 P95 差异推断精确开销；它证明正确性、峰值与选择性路径仍成立。

## 架构与外部门禁

本机为 x86-64。CI 明确包含原生 Linux x86-64 与 ARM64 同级 quality job，并在两个方向交换 portable CRC backup；只有两套原生 job 与互换消费者都通过，才满足跨架构硬门禁。本机结果不能替代尚未取得的 ARM64 run。

物理 HDD cold-cache、独占设备、并发交互/维护 P99、cgroup RSS、长稳和真实 ENOSPC/断电仍需专用环境。io_uring、Direct I/O 或新的 SIMD/压缩内核必须先在两架构和目标介质上证明收益、短读/取消/同步语义与 portable fallback，当前不默认启用。

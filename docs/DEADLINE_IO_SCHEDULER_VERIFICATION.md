# Deadline 设备 I/O 调度器验证记录

- 日期：2026-09-14
- 设计：ADR-0164
- 设计提交：`d1aeb5c`；有界索引修订：`1df3826`
- 实现提交：`cca40c6`

## 验证对象

基线是原按 class 加权槽、同 class workload 轮转的实现：每次选择扫描全部 waiter，并临时重建每个 workload 的最早 ticket。候选维持相同 class 槽和同 workload FIFO，增加“最早 absolute deadline + 可配置 slack 窗口 + eligible workload 轮转”，并用四个 class 独立的 `workload -> ordered ticket set` 只索引当前队列。

索引节点缓存 FIFO head deadline。enqueue 为 `O(log W + log D)`，任意 timeout/cancel 为 `O(log D)` 精确删除，正常选择为 `O(W)` 且不扫描其他 class 或同 workload 深队列。只有缓存的最早 deadline 已过期时才进入清理 pass；这避免持续满载时 tombstone 累积，也避免无超时热路径重复回查 authoritative waiter 树。

## 正确性与资源门禁

- deadline 0 ms strict 模式会让较近期限的 workload head 越过普通轮转候选；60 s 窗口会恢复普通轮转，默认值为 5 ms；
- 同 workload 的后继即使 deadline 更短也不能越过 FIFO head；中部 timeout 删除不改变队首；过期 head 只计一次 timeout；
- class 权重、空 class 跳过、maintenance/bulk 最终服务及无竞争原子快路径保持原语义；
- 真实双线程排队用例证明 urgent workload 首先获得 permit，`deadline_promoted_total=1`，结束后 queued/inflight 归零；
- 100,000 ticket 的单 workload 用例只形成一个 workload head 域；benchmark 在计时前逐次断言候选与基线的 128 项选择 trace 完全相同；
- slack 范围 0..=60,000 ms 启动前验证，旧 JSON 缺字段使用 5 ms；CLI/env 映射和 snapshot 字段均有回归测试；
- `io.rs` 为 824 行、`io/scheduler.rs` 为 472 行，benchmark 另为 150 行，均低于 3,000 行门禁，调度实现未进入 Engine。

resource-governor 29 个非 ignored 测试全部通过。workspace all-target/all-feature 测试全部通过，根库结果为 211 passed、2 ignored；外排序故障/进程退出矩阵、CRC auto/portable 文件互换、CLI 和 HTTP 合同也在同次回归中通过。workspace strict Clippy、production build、架构、文件行数、正式文档和 `git diff --check` 均通过。

## 三轮 production CPU 消融

三个报告均使用 production profile、固定 4,096 waiter、每样本 128 次选择、每 case 30 对交替次序。所有 waiter deadline 相同，因此两臂输出相同；计时状态常驻内存，不执行文件 I/O。报告与构建产物位于 `${TEST_BLOCK_DEVICE}` 的 `${PERSISTENT_DIR}` 持久 ext4，不使用 `/tmp` 或 tmpfs。

| 实现 | workload | 基线 P95 | 候选 P95 | 配对均值变化 | 95% 区间 | 裁决 |
|---|---:|---:|---:|---:|---:|---|
| 首个 indexed 原型 | 4,096 | 21.823 ms | 44.101 ms | +105.18% | +103.35%～+106.84% | 拒绝：每 head 回查 waiter |
| head deadline cache + eager prune | 4,096 | 22.005 ms | 46.337 ms | +100.30% | +98.19%～+102.53% | 拒绝：每次重复清理 pass |
| head cache + expiry-triggered prune | 1 | 2.245 ms | 16.5 µs | -99.35% | -99.38%～-99.32% | 通过软件门禁 |
| head cache + expiry-triggered prune | 64 | 6.466 ms | 41.9 µs | -99.39% | -99.43%～-99.36% | 通过软件门禁 |
| head cache + expiry-triggered prune | 4,096 | 43.547 ms | 2.806 ms | -95.01% | -95.50%～-94.32% | 通过软件门禁 |

原始报告：

- `performance-reports/2026-09-14-deadline-indexed-device-io-scheduler.json`：首个不利原型；
- `performance-reports/2026-09-14-deadline-indexed-device-io-scheduler-final.json`：仍不利的 eager-prune 中间实现；文件名来自当轮候选，后续结果没有覆盖它；
- `performance-reports/2026-09-14-deadline-indexed-device-io-scheduler-head-cache.json`：最终 expiry-triggered 实现。

## 结论与开放门禁

最终候选同时关闭了同 class deadline 语义缺口、总 waiter 重扫和索引长期增长风险，因此保留实现。两次不利原型及原始样本继续归档，不能只引用最终有利数字。

当前机器是 x86_64，块设备链报告 `ROTA=1`，但型号为 Virtual Disk、宿主不独占，而且本消融没有物理读写。它只证明软件选择复杂度和 CPU 开销，不证明真实 HDD seek、吞吐、cold-cache 或端到端 P99 改善。原生 ARM64、两架构格式/E2E、独占物理 HDD queue depth 1/2/4、query+checkpoint/backup 干扰、deadline miss、24h/7d/30d 债务仍是硬门禁。

提交`e8d3bb5`推送后触发GitHub Actions run `34840954128`。`quality-x86-64`、`quality-arm64`和`audit`均在执行任何step前被GitHub账户付款失败或spending limit拒绝，portable互换job随之跳过；该结果不是代码测试失败，但也不能关闭本提交的远端audit或双原生门禁。恢复runner额度后必须在同一提交或包含它的后继提交重新取得实际step结果。

CRC 继续使用跨架构 IEEE 格式、portable authority、运行时 auto/hardware capability 派发与启动自检；Raw/LZ4/Zstandard 继续使用版本化 codec 和父内存准入，默认保持 Raw。本次没有新增手写 SIMD、`io_uring` 或 Direct I/O，也不能用调度 CPU 收益授权这些独立候选。

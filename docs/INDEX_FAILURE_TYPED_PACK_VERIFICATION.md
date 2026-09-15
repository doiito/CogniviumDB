# 索引故障路由与 Typed Pack 合并读取验证

日期：2026-09-15  
设计：[ADR-0181](adr/0181-index-failure-to-typed-authority-route.md)、[ADR-0182](adr/0182-adaptive-typed-pack-read-coalescing.md)、[ADR-0183](adr/0183-causal-typed-pack-read-ab.md)

## 结论

无关系 Resource 查询的健康索引仍是第一路径；只有可降级的 index access failure 才进入编译阶段已经固定的
storage snapshot，并以有界页、typed predicate、批量 point winner 和 authority 复核完成查询。该路径不会
回到常驻全量集合，且不会在持有 index/state lock 时执行文件 I/O。deadline、损坏、合同和资源上限继续
失败关闭，不能以 fallback 掩盖。

对不超过 64 KiB 且满足配置读取上限的 typed projection pack，生产 reader 在 source-memory 准入之后执行
一次 positioned read；更大的 pack 保持 header、directory tail、目标 value extent 三段读取。策略选择位于
独立 `typed/read_strategy.rs`，持久格式、codec registry、CRC runtime dispatch、`ByteSource` 和 positioned-I/O
后端彼此解耦。

## 正确性、完整性与资源

- 300 个目标租户资源和一个跨租户资源强制多页；健康 exact index 与注入失败后的 typed authority 返回相同
  行，退化算子为 `AuthorityResourceScan`，原因稳定为 `INDEX_ACCESS_FAILED`，扫描行数严格为 300；
- 注入 `DEADLINE_EXCEEDED` 不降级，查询结果父池在成功和错误后均归零；
- 64 KiB 精确边界合并，64 KiB+1 和配置上限+1保持 fragmented；非 resident source 的内存拒绝发生在
  第一次 I/O 前，成功 owner drop 后父子预算归零；
- coalesced 与 fragmented 返回逐项相同的 typed column；小 pack 分别产生 1 次和 3 次 pack read；
- SelectiveV2 校验 directory 和目标 entry 的独立 encoded/decoded CRC、identity、offset/length与膨胀上限。
  读取到但未请求的 extent 不进入逻辑信任域，其损坏不影响健康字段，并由目标字段读取或全文件 `verify`
  发现；LegacyV1 仍校验完整 pack 外层 CRC；
- Engine trace 逐页汇总 pack calls/bytes、coalesced/fragmented groups 和额外读取字节，并与 source/backend
  收据守恒。

实现文件均低于 3,000 行：`engine.rs` 1,033 行、`engine/query.rs` 2,443 行、typed `read.rs` 580 行、
策略模块 163 行；新增因果基准独立成文件，没有继续扩大核心 reader。

## Engine 持久盘前后证据

两份 production-profile 报告均使用 `/dev/sdd1` ext4，而非 `/tmp`/tmpfs；配置为 4,096 行、1 KiB payload、
16 tenants、128-row group、Raw/LZ4 fast/Zstandard level 1、七类 workload、每臂 30 个交替样本。每次 typed
查询与 resident authority oracle 对拍结果摘要、行数、snapshot 和分页收据。

- fragmented 基线绑定 `ee587e23dd9217ed0ba4c6b2f09aa7b807d6b7d6`：
  [原始报告](performance-reports/2026-09-15-index-failure-typed-route/x86-64-persistent-ext4.json)，
  SHA-256 `2524909a55e0465852585d3b3ba32ec06ca6ecbe35161d7444ccc38f1167a569`；
- coalesced 报告绑定 `4b88462b353c9ed71f92e1c0584cb236517d57a6`：
  [原始报告](performance-reports/2026-09-15-index-failure-typed-route/x86-64-persistent-ext4-coalesced.json)，
  SHA-256 `44529547424226c01f0490a91e271030fe374cbaff596f98df83be906254b4b9`。

每 32-group Base 查询的 candidate source/backend 调用由 160 降至 96；72/76-group mixed 查询由
360/380 降至 216/228，均为 40% 下降。对应请求字节由 560,321 B 增至 938,401 B（+67.48%）；每组
一次 statistics、一次 typed pack、一次 authority metadata，32 个 pack 全部命中 coalesced 且无 fragmented。
Raw 的七个 P95 中六个下降，例如历史 Base 从 3.667 ms 降至 3.297 ms、mixed current 从 10.668 ms
降至 9.155 ms；高熵 Base 从 3.741 ms 增至 3.824 ms。两次运行的 authority baseline 明显漂移，因此这些
跨运行绝对值只作端到端观察，不作为因果证明。

## 同进程因果 A/B

[因果原始报告](performance-reports/2026-09-15-index-failure-typed-route/x86-64-persistent-ext4-causal-ab.json)
绑定 clean revision `0194e75e6dc1bf55142ea2599ff77bb5f35e7167`，SHA-256 为
`63846b4e2df848a6cc4ded2c04f98e81629243f82463103d6a061f930e578698`。同一 3,220-byte pack、同一持久
文件和两个生产 reader 执行 30 对奇偶交替样本，每样本 512 次：

| 指标 | fragmented | coalesced |
|---|---:|---:|
| source calls / sample | 1,536 | 512 |
| source bytes / sample | 727,040 B | 1,648,640 B |
| wall P50 | 4.511 ms | 4.292 ms |
| wall P95 | 4.667 ms | 4.673 ms |
| wall P99 | 4.919 ms | 4.736 ms |

调用下降 66.67%，字节增加 126.76%。逐对 wall 相对变化均值为 -4.657%，bootstrap 95% 区间
为 -5.603%～-3.608%，满足 ADR-0183 上界小于 0 的保留门槛。独立 P95 受单样本长尾影响略高 0.12%；
线程 CPU 区间跨零，故不声称 CPU 加速。

## CRC、压缩和硬件边界

三份报告中 auto CRC 均选择 `x86_pclmulqdq`，格式保持 CRC-32/ISO-HDLC，portable kernel 和 ARM64
hardware dispatch 使用相同规范字节。typed pack 合并没有改变 Raw/LZ4/Zstandard 的持久编码；Zstandard
在部分 mixed 查询仍出现不利 P95，默认压缩继续为 Raw，LZ4只保留为显式候选。没有证据支持在本路径新增
手写 SIMD；现有 CRC runtime dispatch 已覆盖可证明收益。

环境是 x86-64 WSL2、warm cache、非独占 `Virtual Disk`，没有 leaf-device physical read、控制器、RPM、
录磁方式、RAID、写缓存或电源策略声明。报告状态只能是 `persistent_regression_only`，不能声称物理 HDD
认证，也不授权启用 `io_uring` 或 Direct I/O。

## 已执行门禁与开放项

已通过相关 Columnar/LocalStorage/Engine 测试、主库 246 个测试（238 passed、8 ignored）、严格 Clippy、
架构和正式文档检查；因果基准另增加一个默认 ignored 测试。默认忽略性能测试不等于性能通过，只有上述
显式报告运行形成证据。

仍开放且保持发布阻断：

- 独占真实 CMR/SMR HDD 的 cold/warm、QD 1/2/4、checkpoint/compaction混合干扰、P95/P99及leaf I/O；
- 当前提交在原生 Linux x86-64 和 ARM64 上的完整 workspace、格式互换、HTTP E2E 和性能矩阵；
- 索引失败后的页中 source error partial receipt、磁盘满、取消/unwind与长期并发稳定性；
- 跨 statistics/typed/authority 区域的新格式布局；在真实证据前不扩大64 KiB阈值。

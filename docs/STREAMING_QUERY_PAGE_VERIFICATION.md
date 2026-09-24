# 逻辑顺序流式查询分页验证记录

- 设计：[ADR-0274](adr/0274-logical-order-streaming-query-pages.md)、[ADR-0275](adr/0275-advisory-ordered-index-degradation.md)、[ADR-0276](adr/0276-pluggable-ordered-identity-provider-registry.md)
- 日期：2026-09-24
- 工具：`cognivium-query-page-bench`、`scripts/bench-query-page-hdd.sh`
- 环境：原生x86-64进程，`/dev/sdd1`上的持久ext4；没有使用`/tmp`或tmpfs

## 合同与实现边界

`index-ordered`以算法无关SPI隔离Engine；完整`id@version`、对象安全Provider和最多64项的不可替换注册表允许
Runtime注入其他实现，daemon可显式选择，未知key在创建数据库目录前失败。Engine只传共享预算、head及fallible
身份流，并在rebuild、empty和每次apply后复核目录自报身份与水位。当前内置provider使用共享预算下的不可变AVL；键为
`(domain, tenant, logical_id)`，提交只允许连续水位并在私有root全部成功后原子切换。固定root为O(1)，exclusive
lower-bound为O(log N)，旧会话不观察后续身份。目录只给候选顺序，固定authority snapshot仍复核物理/逻辑身份、
历史closure、system/valid time、删除/状态、全部predicate与projection。

流式页每次最多取`min(256, page剩余行, LIMIT剩余行, scan预算+1)`个逻辑ID。ID临时空间在目录读取前按
4,096-byte ID上限从query-result父池保守准入；Local authority使用caller-order批量点查，Storage可按物理位置
聚类读取，结果仍按逻辑ID处理。跨页累计`SKIP/LIMIT/max_scan_rows`与首请求绝对deadline；未完成页不计算第二遍
总数，`total_rows`为null。会话只保留BoundQuery、计划摘要、固定目录/authority能力、两代cursor包络和累计计数，
不保留全量结果。

目录是advisory index，而不是数据库可用性的前置条件。在线容量拒绝或连续水位缺口只增加
`ordered_identity_sync_failures_total`，不降低readiness且不阻断其他索引追平；新显式streaming返回可重试
`ORDERED_IDENTITY_STALE`，`auto`在任何候选读取前回退materialized。启动重建遇到可重试容量拒绝时安装受
同一父池治理的空目录并增加`ordered_identity_startup_degradations_total`；普通查询保持精确，提高预算重启后
从authority重建到head。`ordered_identity_available`只有在目录水位精确等于当前authority commit时为true。
`ordered_identity_provider_id/version`来自实际安装目录；低预算降级必须调用所选同一Provider的empty入口。

自动化覆盖Resource/Claim、谓词、SKIP/LIMIT、当前/历史closure、重开重建、会话期间后续写入、tenant fence、
并发重放、TTL、绝对deadline、累计扫描拒绝、失败收据、wire失败回滚、不合格显式拒绝和auto回退。额外故障
矩阵覆盖checkpoint与compaction各9个Storage发布点的Error/Panic，共36个场景；每个场景都证明已签发会话仍按
故障前目录root和authority snapshot逐值完成。低目录预算测试同时证明提交与其他索引继续推进、低预算重启不
阻止开库、普通查询精确，以及提高预算重启后streaming恢复。Provider专项测试覆盖完整key解析、重复不替换、
未知/空注册表、注入实现的启动/提交/streaming/metrics、低预算同Provider降级，以及错误身份和rebuild/empty
水位失败关闭。8对256源行测试证明会话query-result驻留差值不
超过4 KiB；目录拥有独立父池和水位/entries/used/peak/limit指标，并公开availability与两个无高基数失败计数。

## 自动化与生产门禁

- `cargo test --locked --workspace --all-targets --all-features`：退出码0；包含有序目录、Engine分页、存储、WAL、
  复制、备份、修复和进程故障矩阵。需要显式持久介质报告的手工性能项保持ignored，不计作认证通过。
- `cargo clippy --locked --workspace --all-targets --all-features -- -D warnings`、全workspace production profile构建、
  `cargo fmt --check`、架构/3,000行、正式文档中立性和Rust 1.98.1固定门禁均通过。
- 完整HTTP E2E通过真实production服务验证三页streaming：逻辑ID顺序、两次opaque capability轮换、未完成页
  `total_rows=null`、完成页精确总数及累计authority batch；既有长流程和source-pressure E2E同时通过。
- Rust、Go、Java 8 SDK E2E及C11/C++17 ABI、动态/静态链接、ASan/UBSan门禁通过。

## 持久ext4 A/B

10,000个Resource由真实写入口逐项写入并checkpoint，形成28,138,302-byte数据库；构建耗时
166,542,970,989 ns。每臂30样本交替运行，page size为256。首页报告SHA-256为
`6868b97f676cba60f6fde2c249181247e1a19f450d9be5bf34455e1889cd15c7`；同一封存数据集的完整40页报告
SHA-256为`6474e0abdcf8def894ed061ec726f4c891b32a5bd597d7ef6578a5d45af657e8`。

| 范围/指标 | materialized | streaming | 结果 |
|---|---:|---:|---:|
| 首页P95 wall | 82.613 ms | 9.891 ms | -88.03% |
| 首页结果池驻留 | 28,678,112 B | 850,168 B | -97.04% |
| 首页process read calls | 237 | 14 | -94.09% |
| 完整40页P95 wall | 86.394 ms | 41.230 ms | -52.28% |
| 完整40页结果池峰值 | 28,678,432 B | 850,744 B | -97.03% |
| 完整语义/输出 | 10,000行 | 10,000行 | 逐值相等 |
| 流式authority工作 | 不适用 | 10,000 IDs / 40 batches | 每页1批 |

原始报告分别位于
[`2026-09-24-query-page-10k-x86-64-persistent-ext4.json`](performance-reports/2026-09-24-query-page-10k-x86-64-persistent-ext4.json)
和
[`2026-09-24-query-page-full-10k-x86-64-persistent-ext4.json`](performance-reports/2026-09-24-query-page-full-10k-x86-64-persistent-ext4.json)。
1,000行×10样本的生产smoke也独立保留，未覆盖上述正式矩阵。

## 性能技术裁决

保留256-ID批量点查：它在不预取越过当前输出页的前提下，把10,000次逻辑点查归并为40个caller-order batch，
同时满足内存、扫描预算和重试确定性。当前不新增自有SIMD：热路径主要是AVL字符串比较、JSON authority解码与
投影，底层页CRC继续使用已有portable/硬件自检分派；没有证据表明新增向量内核能改善端到端瓶颈。当前也不启用
`io_uring`或Direct I/O：两份报告的Linux `read_bytes`均为0，说明本轮是持久文件系统warm-cache证据，不能据此
证明异步块I/O收益；贸然启用只会扩大平台和取消语义表面。

## 未关闭门禁

该设备路径虽是持久ext4，但本报告没有证明底层为独占物理机械盘，也没有受控cold-cache、混合写/maintenance、
长稳或尾延迟干扰证据，因此`physical_hdd_certified=false`。当前提交尚无原生ARM64运行结果。物理HDD cold/warm
30对、原生ARM64同语义/内存/批量门禁和跨架构互换仍保持开放；在这些结果完成前，不启用io_uring、Direct I/O
或新的SIMD策略，也不把本机结果外推为机械盘SLA。

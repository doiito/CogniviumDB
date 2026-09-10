# WAL 故障原子性与磁盘成本验证

本文为 ADR-0054 的 v1 格式历史基线，绑定下列源码和报告，不代表当前 writer 格式。后续 header CRC/sequence、Manifest v2 和原子旧格式切换见 [ADR-0055](adr/0055-checksummed-wal-v2-and-atomic-legacy-cutover.md) 与 [WAL v2 验证](WAL_V2_VERIFICATION.md)。

状态：ADR-0054 实现、本地全量门禁及 30 样本已完成；源码 `11e07f2c94954725534c8e4efbfcae70429ae1da`，设计提交 `9baa2b2` 与锁协议补充 `933a9de`。产品仍为 Production Preview，不等于整个产品生产认证。

## 实现边界

共通 sticky I/O attempt、流式摘要和完整 vectored write 与 provider 分离；WAL 拆为配置/模型、帧、文件、Manifest、扫描恢复、追加、轮转和故障适配，单文件保持数百行。Engine 六个实际 append 位置统一准入，WAL health 不依赖被隔离/中毒的 mutex；FORMAT 最后发布，LOCK 为保留 inode 的内核锁。旧 PID 锁版本须停止后离线升级，不认证混合进程运行。

frame v1/Manifest v1 不变，IEEE CRC 共通 auto/portable/hardware、列式 Raw/adaptive 与过滤 Off/On 保持原边界。本轮不启用 io_uring/Direct I/O、不改变默认 Raw/Off、不用 CRC32C 替代 IEEE。sealed 恢复同时做 CRC/流式 BLAKE3，去掉全段临时副本及重复读取；返回全部历史 payload 的 Engine 恢复接口仍占内存，未完成全进程 governor。

## 故障与功能证据

- WAL：10 追加、13 轮转、9 初始化、7 恢复位置，各 Error/unwind，共 78 个组合；另含 sync 隔离。所有实例失败后拒绝追加/sync/维护且文件不变；旧 health 句柄不会被重开解封。
- 恢复/格式：18 种非法 Manifest、实际帧数/连续序号、缺失目录/Manifest/current/sealed、非法路径、损坏 CRC/marker/flags、各字节不完整尾部、容量/计数拒绝与只读校验不改文件。新默认 vectored 与故障分片编码逐字节一致，短读/短写/Interrupted 有独立 oracle。
- Engine：六类入口 × 四个追加位置，验证旧业务 head/权威读取、后续 WAL 和维护拒绝，以及重开原键的首次成功/幂等重放；轮转失败单列验证上一提交成功与下一 key 未占用。
- 进程：39 个 exit(86) 位置，轮转另跑 13 个模拟旧 Manifest 分支；12 组真实 HTTP 在 Raw/adaptive、Off/On、部分/完整帧之间验证 503 非重试、ready/live、旧资源可读和重开幂等。32 线程只允许一个锁持有者；独立进程持锁时修改 PID 诊断不绕过锁，强杀后重新获取。
- feature：默认 dependency graph 不启用注入，两个 probe 必须显式 feature，独立 target 不混入部署制品；两个原生 quality 和双向多段 WAL/v5 backup 是最终提交硬门禁。

外部持久目录 `CogniviumDB-verify-tmp/wal-verify-r1.log` 保存本地完整 `scripts/verify.sh`：默认 368 passed、0 failed、13 opt-in ignored；隔离 feature/process suite 重复部分测试后累计 419 passed、0 failed、14 ignored，不是 419 个独立测试。完整六组 HTTP E2E、fmt、默认/全 feature clippy、locked production build、默认注入排除、源文件 3000 行/依赖方向和正式文档门禁全部通过。WAL 单元最终为 15 项，Engine `wal_` 过滤最终为 14 项，独立 WAL 进程为 3 项；包含以前已有测试，不能加总宣称新增独立功能数。

第一次沙箱 HTTP 监听被拒绝，获准后的相同命令通过；后续全量运行还验证了真实 Raw/adaptive、Off/On Base 夹具。实现提交的 [CI run 34430554605](https://github.com/doiito/CogniviumDB/actions/runs/34430554605) 已全部成功：`quality-x86-64`、`quality-arm64`、`audit`、`portable-x86-64-to-arm64`、`portable-arm64-to-x86-64`。归档文档提交仍须通过同一最终门禁。

## 30 样本实测

原始报告：[WAL durable I/O cost](performance-reports/2026-09-10-wal-durable-io-cost.json)，SHA-256 `ba8854f8241ecbf695fdad88b1471a8dcd8ab02381f82f1bab830dda6a0f12b7`。测试源码为上述干净提交；在全部本地磁盘测试结束后独立运行 83.54 秒，使用默认 feature 的实际库、production 优化，CRC auto 实际选择 `x86_pclmulqdq`。命令：

```sh
TMPDIR=/dev-data/ai-test/project_report/td_agent/CogniviumDB-verify-tmp \
COGNIVIUM_WAL_BENCH_REPORT=/dev-data/ai-test/project_report/td_agent/CogniviumDB-verify-tmp/wal-durable-io-cost-r1.json \
cargo test --locked --offline --profile production -p cognivium-wal --test performance wal_durable_io_cost -- --ignored --nocapture
```

以下追加分位数为 **每样本 16 次 strict 追加的批次耗时**，不是单个事务的分位数。对照为同 CRC/字节/一次 sync_data 的三次写；新实现同时包含序号/容量/健康准入，因此不能把全部差异只归因于 writev。

| Payload | 旧 P50 / P95（ms/批） | 新 P50 / P95（ms/批） | 配对平均变化及 95% 区间 |
|---|---:|---:|---:|
| 128 B | 383.584 / 462.356 | 374.690 / 500.613 | -0.66% [-7.96%, +6.02%] |
| 4 KiB | 367.850 / 551.665 | 351.412 / 744.164 | +1.60% [-9.39%, +13.16%] |
| 64 KiB | 307.710 / 392.663 | 284.921 / 472.527 | -4.50% [-17.04%, +8.87%] |

所有均值区间跨零，**不支持宣称显著提速**；三组新路径样本 P95 均更高，4 KiB 组尤其需要尾延迟复测。不能只引用较好的 P50。两条路径的每笔 strict 同步与累计写出相同，减少调用次数并没有证明降低物理写量。安全隔离/恢复协议必须保留；本轮不据此提高稳定吞吐承诺或启用新 I/O 后端。

| 一个操作/样本 | 64 KiB sealed frame P50 / P95（ms） | 1 MiB sealed frame P50 / P95（ms） |
|---|---:|---:|
| 轮转并追加 4 KiB 新帧 | 75.995 / 132.827 | 48.432 / 127.295 |
| 完整重开（含恢复同步） | 1.391 / 6.664 | 1.952 / 10.878 |
| 只读 WAL verifier | 0.076 / 0.126 | 0.395 / 0.818 |

轮转样本受共享虚拟介质波动影响，不能把较大段的较小 P50 解释为规模增长反而更快。open 与 verifier 耐久契约不同，不能拿二者相减声称恢复算法收益；默认 64 MiB 段、多个大 sealed 段、冷缓存和维护并发仍需专门测量。

介质为 `/dev/sdd1` ext4、Virtual Disk/ROTA=1。30 样本每组的 `/proc/self/io` read/write 合计（bytes）：128 B 追加旧/新均 0/1966080；4 KiB 旧 20480/3932160、新 4096/3932160；64 KiB 旧/新均 0/33423360。64 KiB 轮转 167936/368640，1 MiB 轮转 0/368640；两组 open/verify 均为 0/0。这是进程存储计数，非目标文件独占读量或设备级物理放大。OS 缓存由创建与验证预热，不能声称 HDD 冷读认证。

## 性能协议与未完成项

以默认 feature 的实际 WAL library 运行 production-profile integration test；128 B/4 KiB/64 KiB 每样本 16 次 strict append，与三次写+一次 sync_data 的同字节基线交替顺序。另对单个 64 KiB/1 MiB sealed frame 测轮转+4 KiB 新帧、恢复同步 open 和只读 verify；后两者耐久契约不同，不把差值称作算法提速。每组 30 样本、正确性检查在计时外，保存源码 SHA、原始分位数、配对区间、进程 I/O 和介质信息。

目录位于持久介质，但 OS cache 经创建/验证预热；Virtual Disk/ROTA=1 不证明物理 HDD。测试 harness 为 unwind，部署 binary 为 abort。未验证真实断电、ENOSPC/延迟写回、冷 HDD、并发维护 P99、设备级 QoS、WAL 保留/回收、全进程内存或长期混合负载。这些仍是独立未完成门禁。

兼容 v1 envelope 的 CRC 只覆盖 payload，长度字段没有独立 header CRC；长度位损坏若表现为物理不完整尾部，不能仅凭 v1 字节区分它与未完成追加。本轮没有给 v1 增添不存在的检测能力；带校验头的新帧格式、明确兼容策略与设备故障模型需要后续独立设计和门禁。

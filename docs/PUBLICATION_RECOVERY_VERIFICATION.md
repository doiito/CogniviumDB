# 发布隔离与恢复屏障验证记录

日期：2026-09-10。设计先于实现：[ADR-0053](adr/0053-publication-uncertainty-fencing-and-recovery-seal.md)，设计提交 `5a5ba3d`；实现 `cb14fa3`；CI 缓存独立性修正与实测代码 `30d241bf54d34b73dd4b248b6888dcff8b464115`。本记录不将产品整体从 Production Preview 升级为完成。

## 实现边界

统一 checkpoint/range checkpoint/freeze/compaction/history 的不可逆发布边界：预先完成可预见 CAS、计数、摘要与回收容量预留，capability 覆盖活动指针替换、目录同步和完整内存安装。替换尝试之后任何错误、遗漏 complete 或 unwind 设置第一失败阶段；没有进程内解除隔离接口。前四个 Manifest 暂存/文件同步注入位置发生错误时，尚未尝试替换，不隔离；rename 尝试即使返回失败也保守隔离。

隔离阻止后续 storage/Engine mutation、维护、备份和回收；只读 owned snapshot 保留。健康接口与错误协议区分永久待恢复状态（503、`STORAGE_RECOVERY_REQUIRED`、retryable=false）与临时背压。业务成功后的可选 freeze 失败不撤销该成功；下一次 WAL 准入失败。恢复先校验可见完整集合、同步 Manifest 与目录，再协调 orphan。同步失败不执行该次启动回收。

故障控制器每实例独立、可指定第 N 次事件、一次性触发；仅 unit-test 或显式 fault feature 存在。默认依赖图不包含 fault feature，probe 有 required-features，额外构建固定在 `target/fault-injection`。门禁自测覆盖健康/污染/命令错误；CI 提前 fetch locked 依赖以免离线图检查依赖缓存命中。

## 自动化证据

`publication-verify-r2.log` 是外部持久目录的本地完整脚本记录，Rust 实现为 `cb14fa3`（`30d241b` 不修改 Rust）：

- 默认 workspace：344 passed、0 failed、12 个 opt-in ignored；ignored 不计入性能通过。
- 额外 fault-feature 与 process suite 使脚本累计 362 passed；其中共通/存储过滤测试有重复执行，不是 362 个独立功能。
- 五种发布 × 九个错误位置 × Raw/adaptive × Off/On：180 个组合；另有 20 个 unwind 组合、实际历史新增的旧 reader/重开分支、计数溢出、启动 seal 与孤儿回收先后顺序。
- Engine 测试区分真实 prepare 维护失败与已提交后的自动 freeze 失败，核对 WAL 字节、逻辑 head、readiness、资源回读、后续写/备份/索引维护拒绝，以及重开后原成功键幂等。后续同一测试还核对被拒绝键在重开后首次真正提交、再次请求才幂等，不提前占用序号或幂等键。
- 独立 probe 进程：五种发布 × 五个 exit 位置 × 两种压缩 × 两种过滤共 100 组；每组验证当前目录项分支及复制 fixture 后恢复旧 Manifest 的模型分支。
- 四组真实 loopback HTTP 服务：首次创建 201、随后 ready 503/live 200/read 200、下一写 503 非重试、进程终止后重开幂等。独立测试还覆盖无 TCP 的 HTTP router 错误体。
- 原有六组完整 HTTP E2E、fmt、默认与 all-feature clippy、locked production build、架构/3000 行/正式文档门禁全部通过。

原始日志位于工作目录之外的 `CogniviumDB-verify-tmp`。初次本地 HTTP 测试错误地期待创建返回 200，已修正为既有 API 的 201；初次远端门禁自测失败不能记为通过，修正后以 [30d241b CI](https://github.com/doiito/CogniviumDB/actions/runs/34424672367) 与最终提交的五个 CI job 结果为准。

## 30 样本成本

原始报告：[publication recovery cost](performance-reports/2026-09-10-publication-recovery-cost.json)。运行命令：

```sh
TMPDIR=/dev-data/ai-test/project_report/td_agent/CogniviumDB-verify-tmp \
COGNIVIUM_RECOVERY_BENCH_REPORT=/dev-data/ai-test/project_report/td_agent/CogniviumDB-verify-tmp/publication-recovery-cost-r1.json \
cargo test --locked --offline --profile production --lib publication_recovery_cost -- --ignored
```

代码 SHA 与环境保存在 JSON；默认 features、生产优化，但测试 harness 使用 unwind，与部署 abort 二进制有区别。x86-64、ext4、/dev/sdd1 虚拟磁盘；非独占、OS 热缓存、每次 open 新 decoded cache。全部样本过程块读取和写出计数增量为 0，不能称为物理 HDD 读/写性能；fsync 延迟依然真实计入系统调用。

| 测量 | P50 | P95 | 口径 |
|---|---:|---:|---|
| 旧 mutex-only 准入 | 8.374 ns/次 | 见原始批次 | 30 批 × 1,000,000，无竞争 |
| 实际健康 Engine commit gate | 10.474 ns/次 | 见原始批次 | 同操作数、交替顺序；约多 2.1 ns/次 |
| 空 Manifest 完整重开 | 0.553 ms | 5.630 ms | 校验、seal、启动协调；不含 Drop |
| 1024 × 4 KiB Base 完整重开 | 3.180 ms | 8.530 ms | Raw/Off，fixture 与查询 oracle 不计时 |
| 空 Manifest 独立文件/目录同步 | 0.540 ms | 5.701 ms | 包含 open/close；不是相减得到的回归 |
| 4 MiB Base fixture 独立同步 | 0.533 ms | 5.845 ms | 仅同步 Manifest/目录，不重同步 Base |

准入配对平均相对变化为 +24.56%，bootstrap 95% 区间 [+23.74%, +25.13%]；绝对增量很小，但不能仅报道百分比或据此推算完整事务吞吐。重开没有跳过 seal 的不安全生产开关，独立同步分项与 full open 不作为因果 A/B 相减。

## 未完成的生产硬门禁

新快照捕获在 Manifest 发布持有 state 写锁时可能等待同步；已捕获 reader 不持有该锁。这一轮 CPU/open 样本未量化维护下并发点查 P99；真实 HDD/NVMe、超缓存规模、受控 ARM64 性能、长期债务/长稳仍待验。默认 Raw、过滤 Off 和 positioned I/O 不变，未因本次实验开启 io_uring 或新 SIMD 路径。

exit 绕过 Rust Drop，但不是硬件断电；旧 namespace 恢复是人工模型。逐设备 ENOSPC、延迟写回错误、真实电源切断、WAL 自身与各类 index artifact 的全部发布协议，以及完整产品功能矩阵仍不能用这些测试替代。

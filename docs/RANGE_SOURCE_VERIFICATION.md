# 每范围持久来源预算：实现与验证

日期：2026-09-10（Asia/Shanghai）。先行设计提交 `9309912`；实现及基准代码为 `8f620405cb03ab759a500743bd5af0be77ff4722`，对应 [ADR-0051](adr/0051-bounded-range-sources-and-coverage-preserving-coalescing.md)。本子项不构成完整生产认证，不改变 Raw、过滤 off 或 positioned I/O 默认策略。

## 实现与功能门禁

默认每个完整 ResourceID 的持久 Run 区间覆盖数 soft=4、hard=8。范围来源于实际验证过的 reader，包含 Delete 和所有历史；Base 与唯一活跃 memtable 各另计至多一个来源。硬上限不等于设备 seek、过滤页或行组读取次数上限。

共通闭区间扫描借用端点；memtable 边界复用共享 AVL 的无分配首尾 entry；纯 source 规划与 I/O 执行分开。时间连续的跨层归并保留全部版本，不晋升 level；同层 compaction 的原契约不变。选择同时检查输出范围 hull、输入 bytes/rows 和候选预算，同样达到 soft 时优先小输入；实际发布和重开再验证 hard。不可维护时冻结不能发布超限 view，已确认提交仍留在受硬限额约束的 memtable；后续候选不足在 WAL 前背压。

本地全量验证：317 项通过、0 失败、10 个 opt-in 基准默认忽略；另单独执行下述 Raw/adaptive 两次 opt-in 基准。fmt、全工作区 clippy、locked production build、3000 行/依赖方向/safe-core/正式文档门禁和六组 HTTP E2E 通过。日志位于持久测试目录 `CogniviumDB-verify-tmp/range-source-verify-r3.log`。初次基准字段拼写错误以及 E2E 首次创建误传 `expected_version=0` 的失败日志分别保留，未修改生产 CAS 语义来迁就测试。

新增证据包括闭区间离散点暴力 oracle、AVL 首尾随机旋转/删除对拍、跨最高层/空 coverage 桥接/非法 gap 或倒序拒绝、Raw/adaptive × Off/On 全历史/删除/重建/type/schema、并发读者与旧 pin、真实多层连续归并、12 个不相交文件峰值为 1、冻结拒绝时 Manifest/文件不变、收紧配置在 orphan 协调前失败、WAL/head/幂等不变与 checkpoint 后同 key 重试。每组 HTTP E2E 还包含受限 source 背压、启用归并后的真实写入、备份及当前/历史回读。

首次[实现 CI](https://github.com/doiito/CogniviumDB/actions/runs/34384493967) 的 ARM64 单测和 production build 成功，但新 E2E 因 runner 缺失 `rg` 失败；旧静态脚本的 `if rg` 还会把扫描失败当作无匹配，不能把那一步历史绿色解释为确实完成了扫描。ADR-0051 已追加工具失效设计：共通 gate helper 校验依赖，仅扫描 exit=1 代表干净，发现违规、I/O 错误或命令缺失均阻断；源码枚举错误也同步检查。真实门禁与模拟 0/1/2/127 状态的独立回归都进入本地 verify 和原生 CI，runner 显式安装扫描工具；WAL E2E 清单改用系统 find。最终双架构 quality、audit 和双向备份须以修复后提交的实际 workflow 为准，不用本地成功替代。这次修复不改数据库或性能代码，以上基准 SHA 不变。

## 性能实验口径

[Raw 原始报告](performance-reports/2026-09-10-range-source-raw.json)与[adaptive 原始报告](performance-reports/2026-09-10-range-source-adaptive.json)各 1116 行，绑定上述实现 SHA。production、x86-64、非独占 WSL2 宿主；数据和报告位于 `/dev-data`、ext4 `/dev/sdd1`，Virtual Disk/ROTA=1，非 tmpfs。查询 oracle 预热 OS cache；所有查询测量窗口 `physical_read_bytes=0`，不是真实 HDD 冷读或服务 SLO。没有采集 RSS/cgroup 或硬件计数器，不作为全进程预算证明。

两臂采用相同当前查询算法和完整逻辑历史，但独立文件集合、独立 cache；不是新旧二进制对照。高 source 臂显式 soft=32/hard=64；有界臂为默认范围值 4/8。两臂均显式 `compaction_fan_in=32`、`l0_hard_runs=32`，避免普通同层晋升掩盖范围政策的成本；因此诊断基线不是此前的全默认生产配置。过滤 off、decoded cache 1 B、row group 16 行、4 KiB 可压缩 payload，规划上限 256。

- 重叠工作负载：先建立 66 行的一个 Base，再以 16 次提交生成同一组 65 个键的完整版本（最终包含 Delete），不回收旧版本。高 source 臂最终 16 Run、峰值 16；有界臂 4 Run、峰值 4。再放入相同 memtable 更新。
- 稀疏工作负载：16 次提交各写独立完整 ID，两臂最终都是 16 Run、峰值 1、零归并，不误把全局文件数作为同范围来源数。
- 每种压缩分别测 latest、old、Base、组内 missing、memtable delta、Delete，以及稀疏 hit/gap-miss。每 case 30 对 × 128 次，轮换执行顺序，逐查询核对完整预期行；记录原始批次样本、P50/P95/P99 和配对 bootstrap 区间。
- 每工作负载每臂只形成一次文件集合，提交交替执行，记录所有 publish+flush/checkpoint 同步和维护耗时；这不是 30 次独立构建分布。没有 WAL/HTTP、长期 debt、超缓存或后台并发维护负载。

## 读收益与回归

下表每次请求的实际 ByteSource 读取，P95 单位 µs，高 source → 有界：

| 请求 | P95 | 读取次数 | 读取字节 |
| --- | --- | --- | --- |
| Raw / missing | 15.8 → 3.2 | 17 → 5 | 8568 → 2062 |
| adaptive / missing | 12.6 → 3.1 | 17 → 5 | 8568 → 2062 |
| Raw / latest | 4.4 → 4.1 | 2 → 2 | 33272 → 33186 |
| Raw / old | 4.1 → 4.4 | 2 → 2.125 | 33272 → 33195.5 |
| adaptive / old | 7.9 → 8.2 | 2 → 2.125 | 574 → 496.5625 |
| Raw / Base | 2.4 → 2.0 | 2 → 2 | 8289 → 8289 |
| Raw / Delete | 1.1 → 1.0 | 1 → 1 | 504 → 418 |
| Raw / memtable | 0.2 → 0.2 | 0 → 0 | 0 → 0 |

Raw missing 配对平均相对变化 -75.58%，95% 区间 [-75.97%, -75.26%]；adaptive 为 -75.09%，区间 [-75.30%, -74.88%]。来源上限不依赖过滤缓存，但不能将这些暖 OS 数字换算为机械盘延迟。

Raw old 的平均耗时 **+1.54%**，区间 [+0.26%, +2.98%]，P95 +7.3%；两种压缩的历史请求平均实际读取都增加 6.25%。因此合并 source 并不保证减少每种查询的行组访问。adaptive old 平均 -0.33%，区间跨零 [-1.00%, +0.35%]，仍保留其 P95 回归。

稀疏 mixed 请求两臂实际读取完全相同；Raw P95 都为 1.4 µs，均值 +1.48%（区间 [-2.68%, +5.70%]）；adaptive P95 都为 3.0 µs，均值 +0.62%（区间 [-1.31%, +2.47%]）。不能从跨零区间声明收益或所有 CPU 成本已经消除。

## 写入和维护的全部已采集成本

重叠工作负载包含 Base 形成和 16 次 Run 提交，保留全部提交耗时，不将维护移出计时：

| 指标 | Raw 高 source → 有界 | adaptive 高 source → 有界 |
| --- | --- | --- |
| 文件形成总时间 | 1.441 → 3.894 s（2.70×） | 1.326 → 2.891 s（2.18×） |
| 最终活动文件 bytes | 4635247 → 4609233 | 119032 → 92830 |
| 进程 `write_bytes` 增量 | 4788224 → 14561280（3.04×） | 262144 → 471040（1.80×） |
| pressure 归并次数 | 0 → 12 | 0 → 12 |
| 归并输入 / 输出 encoded bytes | 0 → 9772042 / 9752732 | 0 → 212247 / 192728 |
| 归并累计耗时 | 0 → 1.342 s | 0 → 0.971 s |

有界臂各评估 120 个候选，未耗尽规划预算，也未触发冻结拒绝。输入/输出是逻辑文件 byte 量；`/proc/self/io.write_bytes` 是进程存储层计量，不等于介质实际写放大、RAID 写量或 NAND 写入。额外合并、深度打开、同步、Manifest/回收共同产生形成成本，不能只报告最终文件略小。

稀疏工作负载没有归并，Raw 两臂 `write_bytes` 均 241664、adaptive 均 176128。一次形成时间分别 1.389→1.289 s、1.544→1.382 s；样本数不足，不把该波动归因为加速。

## 复现与剩余门禁

仓库根目录执行，root/report 父目录必须持久、report 必须不存在。另一次将 compression 改为 adaptive，使用新的报告路径：

```bash
cargo test --offline --profile production -p cognivium-storage-local persistent_range_sources_ab --no-run
TMPDIR=/dev-data/ai-test/project_report/td_agent/CogniviumDB-verify-tmp \
COGNIVIUM_SOURCE_BENCH_ROOT=/dev-data/ai-test/project_report/td_agent/CogniviumDB-verify-tmp \
COGNIVIUM_SOURCE_BENCH_REPORT=/dev-data/ai-test/project_report/td_agent/CogniviumDB-verify-tmp/new-range-report.json \
COGNIVIUM_SOURCE_BENCH_COMPRESSION=raw \
cargo test --offline --profile production -p cognivium-storage-local \
  read_view::source_bench::persistent_range_sources_ab -- --exact --ignored --nocapture
```

本次实现的是可验证来源资源上限及配套归并/背压，不是“不付写放大代价”的全面性能优化。来源范围较宽时保守多计、历史组读取回归、维护阻塞和大 Run 字节上限均需继续细化。局部 checkpoint 的范围×提交覆盖账本、全进程内存/读写账本、分级目录与专用冷索引、受控双架构性能、真实 HDD 冷热混合/超缓存/长稳债务仍待完成。原分区过滤默认 off 的命中、零预算和打开成本回归也仍有效。SDK/C ABI、HA/复制/分片及其他完整功能继续按需求矩阵推进。

# 分区成员过滤实现与验证记录

日期：2026-09-09。设计先行提交 `86701e7`，实现与基准代码提交 `2f906cebfd594bbc8e2f6288417115129aa79dd0`。本记录不是全功能生产认证，也不改变默认 `off`、Raw 压缩和 positioned I/O。

## 实现边界

独立 `membership` crate 提供版本化算法注册、完整键 fingerprint、canonical little-endian envelope 和 `blocked-bloom-12`。Columnar v3 可选列按 row group 独立加载，不保留全库键集合。打开时验证所有权威 ID（包括 Delete、历史版本和 type/schema 变化）均被过滤器接受；运行时读取核对 CRC 与已验证内容摘要。未知算法、旧格式和预算不足不产生空集证明。

`common::cache` 在 loader 前预留值、在途读取、外部 pin 和树目录保守开销，失败与 unwind 释放 reservation；I/O 不持有缓存锁。共享 `ReadCachePool` 保留旧类型别名，所有 Base/Run/旧快照共享两个独立限额子域。完整 decoded group 命中优先于过滤；查询的完整键 hash 在多个来源间按需复用。所有新增 Rust 文件均小于 3000 行，产品代码未新增 unsafe。

本地冻结提交验证：303 项测试通过，9 个 opt-in 基准默认忽略；另实际运行下述 14 组基准（重复执行两个 opt-in 测试函数），不把 ignored 当作已执行。fmt、全工作区 clippy、production build、架构和正式文档门禁，以及六组 HTTP E2E 通过。日志位于持久测试目录 `CogniviumDB-verify-tmp/verify-filters-host.log`，先前编译错误与受限端口失败日志单独保留。开启过滤的 E2E 检查重启后实际 partition/probe/read_calls 非零，以及 cache used/peak/limit 关系。

## 可重复性能实验

12 份点查报告：Raw/adaptive ×（1/4/16 Run 的 warm；16 Run 的 cold/cached/bypass）。每个配置包括 latest、old、Base、组内 missing、memtable delta、Delete 六种请求，每种 30 对样本 × 128 次，交替 Off/On 顺序，并逐次与独立预期行对拍。两臂读取相同带过滤持久文件、使用相同目录路由算法和显式预算；结果 digest 必须相同。

- warm：decoded cache 1 byte，过滤 cache 16 MiB，oracle 查询预热。
- cold：同预算，每次计时前只清空本实验自己的过滤 cache。计时包含重新读取、校验和装载，不含清空动作；**不是冷 OS cache**。
- cached：decoded cache 64 MiB、256 groups，足以容纳活动集合；按相同查询序列预热，不是强制将全部行加载到两臂缓存。过滤可避免某些组加载，因此两臂的驻留集合不一定相同，不能把该结果解释为“所有组都精确 cache-hit”的纯 CPU 对照。该路径优先精确缓存另有独立单元测试。
- bypass：decoded cache 1 byte，过滤 cache 0；写入带过滤文件，但查询因预算不足回到权威读取。两项 cache 限额分别声明并相加规划；Off 臂保留同样配置但不用过滤预算，不声称实际驻留量相同。

文件位于 `/dev-data` 的 ext4、`/dev/sdd1` Virtual Disk（ROTA=1），非 tmpfs。所有点查测量窗口 `/proc/self/io.read_bytes` 增量为 0；主机非独占，无硬件计数器。这些微秒结果是暖 OS cache 的文件访问/CPU 组件结果，不是 HDD seek、冷设备吞吐或服务 SLO。报告包含全部环境信息和原始样本，未删除不利结果。

## 主要结果及不利结果

下表均为 16 Run + 1 Base，每查询的实际 source 读取；P95 单位 µs。

| 配置/请求 | P95 Off → On | source calls Off → On | source bytes Off → On |
| --- | --- | --- | --- |
| Raw warm / missing | 12.5 → 3.0 | 17 → 0 | 8568 → 0 |
| adaptive warm / missing | 12.5 → 2.9 | 17 → 0 | 8568 → 0 |
| Raw cold filter / missing | 12.8 → 9.9 | 17 → 17 | 8568 → 1632 |
| Raw cold filter / latest | 4.4 → 5.0 | 2 → 3 | 33272 → 33368 |
| Raw cold filter / Delete | 1.1 → 1.5 | 1 → 2 | 504 → 600 |
| Raw warm / latest | 4.5 → 6.2 | 2 → 2 | 33272 → 33272 |
| Raw bypass / missing | 16.9 → 17.9 | 17 → 17 | 8568 → 8568 |

Raw warm missing 的配对均值相对变化 -77.31%，bootstrap 95% 区间 [-77.61%, -76.99%]。Raw warm latest 则为 +6.76%，区间 [+2.34%, +12.67%]；Delete 为 +16.76%，区间 [+13.71%, +20.02%]，不能只展示负查询收益。Raw cold Delete 为 +46.02%，区间 [+43.33%, +48.72%]。零过滤预算仍有 bypass 计量/分支开销：Raw missing +6.65%（区间 [+5.07%, +8.72%]），adaptive +5.58%（区间 [+4.35%, +7.18%]）。禁用加速的生产回滚应选择 `point-filter=off`，不能假定“开启但 cache=0”没有 CPU 成本。

1/4 Run 的 Raw warm missing P95 分别 1.5→0.4、3.6→0.8 µs；对应读取 2→0、5→0。所有 delta case 两臂均零 source 读取、零过滤 probe。16 Run fixture 有 85 个持久分区共 8160 bytes；warm missing 后实际过滤缓存估计 48528 bytes，远小于 16 MiB 上限。实验的 absent namespace 无 false positive 不构成普遍 FPR 保证；算法单元测试对 0/1/7/41/1000/10000 个键分别使用 50000 个独立 absent 查询并要求 FPR <2%，还有独立 bytewise bit oracle。对抗性/偏斜分布、大规模 block 分布报告仍需补充。

## 构建与深度打开成本

另有 Raw/adaptive 各 30 对样本：1024 个唯一键、一个 1024-row group、每行 4096-byte payload，包含文件 fsync；打开紧随写入，OS cache 为热。只测单段编码和完整深度校验，不是完整 Engine 恢复、Manifest 发布或长期写入吞吐。

新增过滤列为 1568 bytes，加 descriptor 后文件增加 1616 bytes。Raw 文件 4231066→4232682 bytes；adaptive 44196→45812 bytes。构建报告的新增最大过滤 scratch 为 3136 bytes，打开完成的过滤 cache used 为 0（没有常驻全部过滤内容）。

Raw build 配对均值 +2.59%，区间 [-5.97%, +10.75%]，不足以认定收益或无回归；Raw deep-open +2.86%，区间 [-1.51%, +8.01%]。adaptive build +8.71%，区间 [-6.93%, +29.75%]，fsync 波动大，保留包括 175 ms 的慢样本；adaptive deep-open +5.52%，区间 [+0.47%, +12.64%]。不能用压缩后文件更小掩盖过滤覆盖验证的 CPU 成本。

## 复现与报告索引

在仓库根目录，先构建 production 测试程序；所有 root 和 report 父目录必须真实持久且 report 不存在。以下为一例；其他组合替换 compression/runs/cold/row-cache/cache，构建测试改用 `persistent_partition_filter_build_ab` 和 `COGNIVIUM_FILTER_BUILD_REPORT`。

```bash
cargo test --offline --profile production -p cognivium-storage-local persistent_partition_filter --no-run
TMPDIR=/dev-data/ai-test/project_report/td_agent/CogniviumDB-verify-tmp \
COGNIVIUM_FILTER_BENCH_ROOT=/dev-data/ai-test/project_report/td_agent/CogniviumDB-verify-tmp \
COGNIVIUM_FILTER_BENCH_REPORT=/dev-data/ai-test/project_report/td_agent/CogniviumDB-verify-tmp/new-filter-report.json \
COGNIVIUM_FILTER_BENCH_COMPRESSION=raw COGNIVIUM_FILTER_BENCH_RUNS=16 \
COGNIVIUM_FILTER_BENCH_COLD=0 COGNIVIUM_FILTER_BENCH_ROW_CACHE=1 COGNIVIUM_FILTER_BENCH_CACHE=16777216 \
cargo test --offline --profile production -p cognivium-storage-local \
  read_view::filter_bench::persistent_partition_filter_ab -- --exact --ignored --nocapture
```

每份点查 JSON 为 819 行，构建 JSON 为 208 行。文件名统一为 `performance-reports/2026-09-09-filter-{raw|adaptive}-{warm-r1|warm-r4|warm-r16|cold-r16|cached-r16|bypass-r16}.json`，构建报告为 `2026-09-09-filter-build-{raw|adaptive}.json`。重点原始数据：[Raw warm](performance-reports/2026-09-09-filter-raw-warm-r16.json)、[Raw cold](performance-reports/2026-09-09-filter-raw-cold-r16.json)、[adaptive warm](performance-reports/2026-09-09-filter-adaptive-warm-r16.json)、[预算 bypass](performance-reports/2026-09-09-filter-raw-bypass-r16.json)、[Raw build](performance-reports/2026-09-09-filter-build-raw.json)、[adaptive build](performance-reports/2026-09-09-filter-build-adaptive.json)。

## 决策与剩余门禁

过滤正确性和可扩展接口已接入，但**未通过全面性能启用门槛，保持默认 off**。下一轮先设计再处理命中/空预算路径开销、缓存策略和大规模构建验证成本；旧 ADR-0049 的热 cache 回归仍单独追踪。本轮不能替代每范围 source cap、分级权威目录、局部 checkpoint、全进程内存与 I/O 治理。

双架构原生 CI、包含过滤文件的双向备份互读配置已提交，结果以该提交的实际 workflow 为准，未完成前不得宣称通过。ARM64 性能、真实 HDD 冷热混合、超过缓存的数据规模和长期维护债务仍待认证；SDK/C ABI、HA/复制/分片及其他完整需求的缺口继续按需求追踪表推进，不因本存储子项缩小总目标。

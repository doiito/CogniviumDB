# 自适应压缩探测器验证记录

日期：2026-09-11。设计：[ADR-0079](adr/0079-versioned-adaptive-compression-probe.md)。SPI/接入提交 `37582c2186a9ba65c0a51c229438cf8a595e5802`；高熵路径优化提交 `422b0f5fc4870f4ab7d81fd3ef131512a0793666`；完整 writer CPU 门禁提交 `41bcdda1f4229658c57d71c850049a060d8462f3`。

## 已实现契约

- 共通 `page-codec` foundation 提供 object-safe `CompressionProbe`、稳定 `CompressionProbeKey { id, version }` 和最多 256 项的注册表；内置 sampled-correlation 为 `(1,1)`，扩展 ID 从 1024 开始。零身份、保留区扩展、重复身份、非法名称、超容量和 runtime 共享后注册均 fail closed。
- Columnar 与 recovery pack writer 都只通过注册表调用探测器，配置携带版本化 key；旧 recovery 配置缺字段时稳定选择 `(1,1)`。未知 key 在文件、目录、Engine 数据根或 codec session 产生前失败。
- reader 不读取也不信任探测结果；持久格式仍由实际 codec/version、encoded/decoded length 和双 CRC 决定。探测器返回 true 后仍必须达到调用方节省门槛，否则逐 byte 回退 Raw；返回 false 也不能跳过 CRC、MVCC、权限或恢复校验。
- 内置实现每页至多观察 256 byte、比较首尾两个 512-byte correlation window，并最多验证每窗口 8 个候选；不执行 I/O、不分配 heap、没有 `unsafe`、手写 SIMD 或架构专用格式。x86-64/ARM64 使用相同整数与 byte 比较语义。
- Columnar 与 recovery pack usage 均记录 probe calls/input bytes、prescreen reject、codec attempt/accept/fallback/failure，并检查 `probe_calls = rejected + attempts`。Raw 策略不调用 probe。

## 正确性、兼容与全量门禁

本机 x86-64 覆盖 0/127/128 byte、完整 byte alphabet、period 64/251、每四 byte 噪声 mixed、16 个种子的 16/32/64 KiB 随机页、首尾窗口、8 候选上限、重复与 8 线程确定性。真实 Columnar 和 recovery pack 测试覆盖两个 codec 的 accepted/rejected/fallback 计账、扩展动态分派、未知 key 的 mutation-before-failure、旧配置默认值、损坏拒绝以及既有 Raw/Zstandard/LZ4 digest 不变。

`TMPDIR=/dev-data/ai-test/project_report/td_agent/.cognivium-test-tmp ./scripts/verify.sh` 已在允许本地回环 socket 的执行边界以退出码 0 通过：format、workspace Clippy/tests、locked production build、Rust/Go/Java 8 SDK、C11/C++17 ABI 与 ASan/UBSan/LSan=0、发布/WAL/备份/恢复故障注入、实际旧 writer，以及 Raw/Zstandard/LZ4 × auto/portable CRC 的八组服务 E2E。架构门禁同时确认跨语言源码文件均不超过 3000 行、依赖方向和 safe-core 边界成立；正式文档引用门禁通过。

原生 x86-64/ARM64 CI 已配置为阻断矩阵，但提交 `393e6f8` 的 [CI run 34597277535](https://github.com/doiito/CogniviumDB/actions/runs/34597277535) 没有执行产品步骤：`quality-x86-64`、`quality-arm64`、`audit` 均为 `steps=[]`、`runner_id=0`，check-run 注解明确指出账户近期付款失败或 spending limit 需要提高；跨架构 consumer 随之 skipped。这是外部 runner/计费阻断，不是产品测试失败，也不能记为通过。不能用本机固定决策、cross compile 或 QEMU 代替原生 ARM64 结论。目标物理 HDD 的 cold/warm、超内存、维护干扰和长期稳定性也仍为开放门禁。

## Probe-only CPU 对照

原始报告：[compression-probe-cpu.json](performance-reports/2026-09-11-compression-probe-cpu.json)，SHA-256 `08372641837a7b07d045677db375941ce9a575b6eff212ed2eb6825046f68f74`，实现/benchmark revision `d1866b6fe7db8b1cbca60be5d2999e5e87b32a4a`。production profile；16/32/64 KiB × repeated/periodic251/mixed/random；每策略 30 个交替配对样本，每样本 512 次；输入 resident，不含 codec、分配、CRC 或 I/O。

新探测器对 repeated、periodic251、mixed 均为 true，对 random 均为 false；旧策略只识别 repeated。随机页新路径 P50 为约 498/517/515 ns/页，旧路径约 172/172/234 ns/页；相对值较高，但绝对增加约 0.28～0.35 µs/页，因此必须由完整 writer 门禁裁决。mixed 因消除 stride aliasing，P50 从约 170～235 ns/页降至 69～73 ns/页。

第一版带 1 KiB anchor table 的原型曾使 16 KiB/LZ4 随机完整 writer 均值回归约 23.9%，已按硬门禁拒绝且没有作为成功报告保存。最终实现移除该表和逐 anchor hash 后才生成本记录的三份报告。

## 完整 writer CPU 门禁

原始报告：[compression-probe-writer-cpu-ab.json](performance-reports/2026-09-11-compression-probe-writer-cpu-ab.json)，SHA-256 `160eba2d826241d93d98c28e20dfb78e0b96af701aafc795280ddd8280ba3fa9`，实现 revision `41bcdda1f4229658c57d71c850049a060d8462f3`。计时从 512 × 4 KiB resident rows 到完整 immutable group parts，包含 probe、被选择的 LZ4/Zstandard、authority/payload/page/group CRC 和分配，不含序列化写、I/O 或 fsync。每 case 30 对轮换样本。

随机页的两个策略均生成与旧策略相同的 Raw bytes，codec calls 为 0。结果如下，正数表示新探测器较慢：

| 页 | codec | 新路径 P50 | 均值变化 | 95% 区间 |
|---:|---|---:|---:|---:|
| 16 KiB | LZ4 | 1.905 ms | +3.37% | +2.02%～+4.92% |
| 16 KiB | Zstandard | 1.846 ms | +2.00% | +1.33%～+2.67% |
| 32 KiB | LZ4 | 1.838 ms | +1.91% | +1.00%～+2.78% |
| 32 KiB | Zstandard | 1.827 ms | +2.97% | +1.80%～+4.31% |
| 64 KiB | LZ4 | 1.780 ms | -0.07% | -1.09%～+0.79% |
| 64 KiB | Zstandard | 1.777 ms | +1.10% | -0.08%～+2.75% |

六项均满足均值不超过 5%、95% 上界不超过 10% 的硬门禁。该结论是本机 resident CPU 路径，不是 ARM64 或 HDD 延迟认证。

## 持久文件容量与全路径对照

原始报告：[compression-probe-persistent-ab.json](performance-reports/2026-09-11-compression-probe-persistent-ab.json)，SHA-256 `82c479ca91a8f44cb07e81d3992e04725aadb35fd9a6ec76dd90c4e1875cb34e`，实现 revision `41bcdda1f4229658c57d71c850049a060d8462f3`。环境为 x86-64、Linux/WSL2、`/dev/sdd1` ext4、`ROTA=1 Virtual Disk`。每 case 30 对轮换 fresh file，写计时包含完整 group 构造、bounded vectored write 与 `sync_all`，随后立即重开、读取、CRC 和解码。

| 页 | 旧策略 Raw | period=251 LZ4 / Zstandard | mixed LZ4 / Zstandard |
|---:|---:|---:|---:|
| 16 KiB | 2,125,497 B | 70,073 / 63,033 B | 1,791,328 / 1,340,388 B |
| 32 KiB | 2,122,425 B | 50,233 / 42,617 B | 1,647,612 / 1,311,288 B |
| 64 KiB | 2,120,889 B | 40,313 / 32,409 B | 1,563,448 / 1,247,284 B |

period=251 文件减少 96.7%～98.5%，mixed 减少 15.7%～41.2%。16 KiB mixed LZ4 有 124 页接受、4 页因实际节省不足回退；其他结构化 case 的 32/64/128 页全部接受。随机 case 的文件 bytes、canonical digest 和 physical write bytes 与旧策略相同，全部页 prescreen reject、codec calls 为 0。

结构化 case 主动执行 codec，不能期待 CPU 或 write+sync 时延都低于旧策略的“误判 Raw”；共享虚拟盘的配对区间也有明显抖动。本报告只接受容量、持久格式、计账和重开正确性结论，不宣称稳定时延改善。所有 immediate reopen 的 process physical read bytes 为 0，主机非独占，所以更不能称为物理 HDD cold-read 证据。

## 裁决与复现

sampled-correlation `(1,1)` 作为两个 writer 的稳定内置探测器接受；它修复已复现的假阴性并通过随机完整 writer CPU 门禁。Raw 继续为默认压缩策略；本证据不授权 `auto` 压缩、io_uring、Direct I/O、自定义 SIMD、字典或更高压缩等级。

```bash
COGNIVIUM_COMPRESSION_PROBE_REPORT=$PWD/docs/performance-reports/probe-cpu.json \
  cargo test --profile production -p cognivium-page-codec --test probe_performance \
  sampled_compression_probe_ab --locked --offline -- --ignored --exact --nocapture

COGNIVIUM_COMPRESSION_PROBE_WRITER_CPU_REPORT=$PWD/docs/performance-reports/probe-writer-cpu.json \
  cargo test --profile production -p cognivium-storage-columnar \
  format_v3::hdd_codec_bench::writer_cpu_probe_policy_ab --locked --offline \
  -- --ignored --exact --nocapture

COGNIVIUM_LZ4_HDD_ROOT=/dev-data/cognivium-bench \
COGNIVIUM_COMPRESSION_PROBE_HDD_REPORT=$PWD/docs/performance-reports/probe-persistent.json \
  cargo test --profile production -p cognivium-storage-columnar \
  format_v3::hdd_codec_bench::persistent_probe_policy_ab --locked --offline \
  -- --ignored --exact --nocapture
```

报告路径必须预先不存在；报告 helper 拒绝 `/tmp`、`/dev/shm`、tmpfs 和 ramfs。持久文件测试根还必须是已存在的持久目录，复现者需准确标注虚拟/物理设备、cache、独占性和实际 I/O 计数。

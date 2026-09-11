# LZ4 页 Codec 验证记录

日期：2026-09-11。设计：[ADR-0078](adr/0078-safe-lz4-page-codec-and-hdd-gates.md)。实现提交 `7d085807d65507dbb42030530aab91ba427bd2d6`；独立 CPU benchmark 提交 `9eb743ac0534c7c375c52768d287e990fe68dd22`；持久 codec A/B 提交 `9b0d5775fe39197e90401489346214046a078142`。

## 已实现契约

- 共通 `page-codec` 注册表内置稳定 `(id=3, version=1)`，算法模块不依赖 storage、Engine 或 CLI；具体策略由 Columnar/recovery pack 适配层选择。
- 使用独立 block、无大小前缀和字典；decoded length 来自有界外层目录。encoder 复用 large table，16 KiB 表及对象本体计入父级 session 预算；decoder 固定计费。
- 最大输出用 checked arithmetic 计算；encode/decode 只写调用方初始化后的有界 slice，长度必须精确匹配。依赖精确锁定并关闭默认 feature，只启用 `std`、`safe-encode`、`safe-decode`、`checked-decode`；架构脚本阻止依赖扩散和 feature 漂移。
- Columnar v3 writer、eager/lazy reader、Base、Run、checkpoint、verify、backup/reopen 和 usage 已接入。Recovery pack 明确映射格式 codec `2`，descriptor 必须与每个非 Raw 页一致；旧 reader 遇到未知值稳定拒绝。
- CLI 只显式提供 `adaptive-lz4-fast`；Columnar 至少节省 12.5%、recovery pack 达配置 byte threshold 时才接受，否则持久化 Raw。默认仍为 Raw。

## 正确性与故障证据

本机 x86-64 已通过：

- 0/1/12/13/127/128/4 KiB/16 KiB/32 KiB/65,535/65,536 字节，重复/中等/随机输入，复用 session 与重复编码 byte-identical；
- 错误 decoded length、截断流、encoded/decoded CRC、膨胀限制、未知 ID/version、descriptor/页 codec 错绑，错误后输出无 stale bytes；
- LZ4 Columnar 固定摘要 `1ec1529cae5bc1a106d473b22e5338162b1756c1702610fc9df382d43b5df547`；LZ4 recovery pack 固定摘要 `7f9b812426bc8b282e39dcd760a60eed9e237f66ed792383a3674c52b9f4e196`；
- 既有 recovery pack Raw/Zstandard 摘要分别固定为 `72a8007f02c8d6b53f59d4a54a20df484b526fa760e23434f42603898dc23d8e` 和 `39f34990208c0f6670c3dc0936f7238ac7bdec912a6f7a4f6658cfea44fea1e4`，Columnar Zstandard golden 也保持不变；
- auto/portable CRC 生成文件逐 byte 相同；两种 CRC × LZ4 payload/recovery pack 的 production HTTP、range checkpoint、full checkpoint、backup、verify、停服重开和 source-pressure E2E 均在 `/dev-data` 持久测试根通过；
- 完整 `scripts/verify.sh` 在持久 `/dev-data` 测试根以退出码 0 通过：workspace format/Clippy/tests、locked production build、Rust/Go/Java 8 SDK、C ABI 与 sanitizer、发布/WAL/备份/恢复故障注入、旧 writer 兼容，以及 Raw/Zstandard/LZ4 × auto/portable CRC 的八组服务 E2E。架构与正式文档门禁通过，所有新增源码文件少于 3000 行。

原生 ARM64 job 和跨架构 backup consumer 已进入 CI 阻断矩阵，但当前尚无本提交的远端成功记录，因此本节不能宣称双原生门禁完成。本机 `aarch64-unknown-linux-musl` 诊断检查也因没有目标 C 编译器而停在依赖的 NEON 头文件编译前置阶段，尚未进入项目 crate 编译；该环境问题不能记作产品通过或产品失败。固定 digest 与 cross compile 只能提前发现问题，不能替代原生执行。

## CPU-resident 三算法对照

原始报告：[lz4-codec-cpu.json](performance-reports/2026-09-11-lz4-codec-cpu.json)，SHA-256 `b767fbdea3795ffc0697d706923fac6b6da34b9fb114a87c9cfa798e6a4a3342`。production profile；16/32/64 KiB × repeated/periodic251/random；每算法 30 个轮换顺序样本，每样本 64 次；计时包含有界输出分配、session contract 检查和生产 CRC 语义，不含 I/O。

32 KiB repeated 页的 Raw/LZ4/Zstandard encoded bytes 为 32,768/204/84；encode P50 为 59.2/130.4/147.7 µs，decode P50 为 51.1/108.9/85.2 µs（均为 64 次）。LZ4 encode 比 Zstandard 快约 11.7%，但 decode 慢约 27.8%，且 Zstandard 文件更小。16 KiB 方向相似；64 KiB repeated 上 LZ4 encode 和 decode 都未胜过 Zstandard。直接压缩 random 会使 LZ4/Zstandard 分别约膨胀 0.4%/0.03%，生产 adaptive prescreen 不会写这些结果。

结论只用于解释 CPU 权衡：本机没有证据表明 LZ4 全面替代低等级 Zstandard，更不能从该报告推断 HDD 延迟。

## 持久文件 30 对 A/B

主报告：[lz4-persistent-codec-ab.json](performance-reports/2026-09-11-lz4-persistent-codec-ab.json)，SHA-256 `4b2b0615a496fa865a7581eef790419749477ef01c6f09a884aca32a1a907202`。辅助 writer 发射报告：[lz4-writer-persistent.json](performance-reports/2026-09-11-lz4-writer-persistent.json)，SHA-256 `4e2ec5ac2c0f8f98a573e2b282c0c8e7e6e3b8f4ce2611e83b96340ac825cb0e`。

环境为 x86-64、Linux 6.18.33.2 WSL2、`/dev/sdd1` ext4、`ROTA=1 Virtual Disk`。主报告对 16/32/64 KiB 页、repeated/mixed/random、Raw/LZ4/Zstandard 各采 30 个按样本轮换顺序的 fresh-file 样本。每文件 512×4 KiB payload；写计时包含 authority/payload encode、全部页/列/group CRC、bounded vectored write 和 `sync_all`；随后立即重开、读取和权威解码。未 drop cache，主机不独占。

| 页 | 策略 | repeated 文件 | encode/write/sync vs Raw，均值与 95% CI | warm reopen/decode vs Raw，均值与 95% CI |
|---:|---|---:|---:|---:|
| 16 KiB | LZ4 | 46,137 B | -49.98%（-58.18%～-40.62%） | -40.93%（-46.94%～-34.28%） |
| 16 KiB | Zstandard | 39,097 B | -46.28%（-57.58%～-32.20%） | -41.78%（-48.69%～-34.71%） |
| 32 KiB | LZ4 | 38,329 B | -46.36%（-56.74%～-34.26%） | -44.61%（-49.04%～-40.14%） |
| 32 KiB | Zstandard | 30,649 B | -46.00%（-56.91%～-31.92%） | -43.32%（-49.32%～-36.10%） |
| 64 KiB | LZ4 | 34,361 B | -46.69%（-56.16%～-35.16%） | -37.72%（-44.83%～-30.32%） |
| 64 KiB | Zstandard | 26,425 B | -53.23%（-61.07%～-43.33%） | -44.82%（-51.32%～-38.05%） |

对应 Raw 文件为 2,125,497/2,122,425/2,120,889 B。LZ4 的文件减少约 97.8%/98.2%/98.4%，30 个文件累计 process physical write bytes 从约 63.7 MiB 降到 1.41/1.17/1.05 MiB。mixed 与 random 被 prescreen 全部拒绝，三个策略的持久文件逐 byte 相同；LZ4 写/读配对区间均跨零，没有证明 fallback 路径稳定提速或回归。所有 read physical bytes 为零，所以 warm reopen 改善主要是少量字节复制/校验/解码的综合效果，不是 HDD 寻道或冷读结果。

## 裁决和未完成门禁

LZ4 作为显式、可回滚候选保留，Raw 继续为默认。当前数据证明：可压缩输入能显著降低持久字节，LZ4 小页 encode 有时低于 Zstandard；同时也证明其 decode 和压缩比并非全面占优。未完成以下任一项前，不进入 `auto`：

- 原生 x86-64/ARM64 全门禁和双向备份互换成功；
- 独占目标物理 HDD 的 controlled cold/warm、超过内存数据、point/scan、checkpoint/backup 干扰 P95/P99；
- 1/2/4 GiB、并发和 24h/7d/30d 债务/RSS/写放大证据；
- 目标数据分布对 prescreen 假阴性、CPU 与空间收益的复核。

io_uring、Direct I/O、自定义 SIMD、字典和整数编码仍是独立设计/证据项，不因本轮 LZ4 结果自动启用。

## 复现

```bash
mkdir -p /dev-data/cognivium-bench
COGNIVIUM_LZ4_CPU_REPORT=$PWD/docs/performance-reports/lz4-cpu.json \
  cargo test --profile production -p cognivium-page-codec --test performance \
  raw_lz4_zstd_cpu_ab --locked --offline -- --ignored --exact --nocapture

COGNIVIUM_LZ4_HDD_ROOT=/dev-data/cognivium-bench \
COGNIVIUM_LZ4_HDD_REPORT=$PWD/docs/performance-reports/lz4-persistent.json \
  cargo test --profile production -p cognivium-storage-columnar \
  format_v3::hdd_codec_bench::persistent_codec_ab --locked --offline \
  -- --ignored --exact --nocapture
```

两个输出文件必须预先不存在；benchmark 会拒绝 `/tmp`、`/dev/shm`、tmpfs 和 ramfs。复现实验仍须根据环境准确标注虚拟盘/物理盘与 cache 状态。

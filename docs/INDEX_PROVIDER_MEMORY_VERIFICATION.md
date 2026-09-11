# 索引 Provider 内存治理验证记录

## 范围与结论

本记录验证 ADR-0081 的 Provider 解码、构建、增量变更与所有权治理。实现版本为 `a945e5dc505d1faf2bd4708ebd3f745bafb4b7b8`，原始报告为 [`performance-reports/2026-09-11-index-provider-memory.json`](performance-reports/2026-09-11-index-provider-memory.json)，SHA-256 为 `ee5b31ccd0d4160213bbb127d2651c3c6b3496f1f534e8bfbe3817b7cd1f1cef`。

结论分为两层：内存正确性、所有权和 Engine 失败语义已经接通；本机 x86-64 的 build 与 warm open 性能门禁通过。单条 apply 的 3% 尾延迟门禁只在 BM25 与 ANN 关闭，memory、scalar、graph 仍保持开放。原生 ARM64、物理 HDD cold/warm、超内存重开、查询与重建干扰和长稳也没有由本记录关闭。因此这不是完整进程内存或全产品生产认证。

## 已实现边界

- `index-api::memory` 提供架构稳定的 checked charge primitive；`IndexProvider` 必须声明 build/open peak 与 retained，`Index` 报告实际常驻 ownership，`MutableIndex` 在变更前声明绝对 peak/retained。Analyzer 和向量候选算法的子合同由上层组合。
- 独立 `index-runtime` 在调用 Provider 分配前向调用方注入的父级子池准入。build artifact buffer、decoded handle 和 apply 临时峰值均由不可复制 reservation 持有；外层 `Arc` clone 不重复收费，最后 owner 释放。
- 五个内置 Provider 都缓存最近一次成功构建、打开或结构变更的精确保守 charge。运行时前后合同检查为 O(1) 原子读取；纯 Noop 只校验并推进水位。BM25、ANN 和图索引把不可变 base 与 overlay charge 分离，apply 估计不重复扫描 base 或旧 overlay。
- 图制品新写格式包含固定大小、little-endian、架构无关的 rows/topology shape 前缀。open estimate 为 O(1) 前缀读取；正式解码逐字段消费声明，并在相应字符串、数组或集合分配前拒绝低报。旧格式保持完整 shape 扫描和读取兼容。
- Engine 的启动 fallback、active generation open、在线 build/publish/reopen、activate/rollback、catch-up 和提交后 apply 均经过同一 runtime。启动内存压力返回可重试 `INDEX_MEMORY` 并保留健康 active artifact；在线预发布拒绝不写 artifact/Catalog，发布后的未引用孤儿按明确 memory reason 处理。
- 配置 `--index-provider-memory-bytes` / `COGNIVIUM_INDEX_PROVIDER_MEMORY_BYTES` 默认 2 GiB，必须非零且不超过进程父池。指标暴露 used/peak/limit、build/open/apply admissions、rejections 与 contract violations。

## 正确性与故障证据

合同测试覆盖五个 Provider 的 build/open/apply 声明不低于实际 ownership、替换/删除/Noop、水位与结构限制；图格式覆盖新格式 round-trip、旧格式兼容、截短、尾随字节、计数伪造和 shape 低报。runtime spy 覆盖准入先于 create/open/apply、父池竞争、低报合同违规、artifact buffer 持有、ephemeral 丢弃、Arc 最后 owner 释放和拒绝零泄漏。

Engine 测试覆盖配置在目录创建前失败、运行中 charge 可见、Database 最后 owner 释放、在线拒绝先于 publish/Catalog，以及启动内存压力保留 active artifact 并可重试。2026-09-12 的本地发布门禁已通过 workspace 全目标 fmt/Clippy/test、locked offline production build、3,000 行/依赖/安全核心架构检查、正式文档中性检查、Rust/Go/Java 8 SDK、C ABI 符号白名单与 shared/static/ASan/UBSan、发布/WAL/backup/checkpoint 故障和独立进程 crash 矩阵、实际旧 writer 拒绝新格式，以及八组 Raw/Zstandard/LZ4/portable CRC/分区过滤 HTTP E2E。所有功能/E2E 临时目录也显式位于 `/dev-data` 持久 ext4，未用 `/tmp` 形成介质结论；性能报告本身只绑定上述实现版本。

## x86-64 持久文件系统性能

环境为 `/dev/sdd1` 上 ext4，设备报告 `ROTA=1 Virtual Disk`，共享宿主、warm page cache。它不是 `/tmp`、tmpfs 或 ramfs，也不是经认证的物理 HDD。每个 Provider 使用 256 个多租户文档；build/open 各 30 组交替样本，单条已有文档 replacement apply 各 300 组交替样本。正数表示 governed 较慢。

| Provider | estimator P95 / 256 条 | 父子 reservation P95 | build raw / governed P95 | build 95% 上界 | warm open raw / governed P95 | open 95% 上界 |
|---|---:|---:|---:|---:|---:|---:|
| memory | 9.575 µs | 62.18 ns | 777.9 / 811.6 µs | +2.54% | 不持久化 | 不适用 |
| scalar | 5.209 µs | 69.38 ns | 1.118 / 1.098 ms | +2.27% | 不持久化 | 不适用 |
| BM25 | 6.269 µs | 62.52 ns | 1.896 / 1.875 ms | +1.42% | 1.250 / 1.227 ms | +1.39% |
| ANN | 6.684 µs | 59.81 ns | 5.770 / 5.957 ms | +1.89% | 666.1 / 675.2 µs | +1.73% |
| graph | 5.966 µs | 59.47 ns | 448.3 / 454.1 µs | +1.91% | 261.6 / 253.0 µs | +1.80% |

线性 estimator 折合每条 delta P95 为 20.35～37.40 ns；它没有执行 tokenizer、distance、排序或二级结构构建。父子 reservation 固定成本均低于 70 ns。build 的 P95 回退均不超过 5%，且配对均值 95% 区间上界均小于 5%；三个持久 Provider 的 warm open 同样通过。图 open estimator 经 shape 前缀从前一实现的约 18.2 µs 降为 0.6 µs，95% 区间上界从约 9.1% 收敛到 1.8%。

| Provider | 单条 apply raw / governed P95 | P95 变化 | 配对均值 95% 区间 | 3% 门禁 |
|---|---:|---:|---:|---|
| memory | 11.2 / 11.9 µs | +6.25% | +0.44%～+4.47% | 未通过 |
| scalar | 23.4 / 23.8 µs | +1.71% | -0.41%～+5.52% | 未通过：区间仍支持大于 3% |
| BM25 | 291.2 / 292.1 µs | +0.31% | +0.03%～+2.01% | 通过 |
| ANN | 36.3 / 35.8 µs | -1.38% | +0.30%～+2.09% | 通过 |
| graph | 12.2 / 12.3 µs | +0.82% | +0.11%～+4.44% | 未通过：区间仍支持大于 3% |

所有 case 的 contract violation、rejection 均为零，结束时 child used 均为零；build/open/apply admissions 与样本数一致。图新前缀只增加 144 bytes artifact。进程 physical read bytes 为零，持久 Provider 只记录到 61,440～131,072 bytes 写入，因此结果仅证明 warm 用户态成本和持久路径，不证明物理寻道或 cold-start。

## 保留门禁与优化决策

- memory/scalar/graph 单条 apply 尾部仍须在独占 runner 上复测并 profile；不得用增加批量大小掩盖单操作固定成本。若目标工作负载以批提交为主，应另报 batch 分布，不能替换本表。
- 原生 ARM64 必须运行相同合同、固定 fixture charge、production build 和 HTTP E2E；QEMU/cross compile 只能诊断。
- 物理 HDD 必须提供设备身份、cold/warm、超过 page cache 的数据集、query+rebuild 干扰、P95/P99、fault/RSS/物理 I/O 和长稳结果。
- 当前数据把剩余 apply 差异定位在内存准入固定成本；图 open 的线性 header scan 已由格式级摘要消除。没有证据表明 CRC、压缩、SIMD、io_uring 或 Direct I/O 是本问题瓶颈，因此不为本项启用这些技术。

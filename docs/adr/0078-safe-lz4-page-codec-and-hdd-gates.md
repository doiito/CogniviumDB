# ADR 0078：安全 LZ4 页 Codec 与 HDD 启用门禁

- 状态：Implemented for explicit opt-in；本机 x86-64 功能与持久工作盘验证完成，物理 HDD/原生 ARM64 性能认证待完成
- 日期：2026-09-11
- 关联：ADR-0031、0048、0058、0066、0067；HDD 压缩、跨架构格式与资源治理

## 问题与目标

现有 Raw 默认策略不消耗压缩 CPU，但会把完整 payload 交给持久介质；可选的低等级 Zstandard 能减少字节，却可能让低延迟点查和摄取受 CPU 影响。HDD 是否受益不能只由压缩比或内存微基准判断，需要一个偏低延迟的独立候选，在相同页、CRC、内存预算和真实读取路径下与 Raw/Zstandard 对照。

本决策增加可选的 LZ4 fast block 页 codec，目标是降低可压缩 payload 的存储量与 HDD 读取字节，同时限制 encode/decode 固定成本。它不承诺切换默认算法，不改变 I/O backend，不引入手写 SIMD，也不把持久虚拟盘结果称为物理 HDD 认证。

## 模块与持久格式

算法仅位于共通 `page-codec` crate，通过 ADR-0066 的 `PageCodec`、`PageEncoder`、`PageDecoder` 和 `PageCodecRegistry` 接入。列式存储、恢复包、Engine 和 CLI 只使用稳定 key 或策略枚举，不直接依赖算法类型。

分配内置身份 `LZ4 fast block=(id 3, version 1)`。编码是单个独立 LZ4 block，不携带大小前缀、字典、frame header、架构标记或运行时参数；解码长度继续以外层权威页目录为准。相同输入与策略必须在 Linux x86-64、Linux ARM64 上产生相同 canonical bytes。版本 1 的字节语义冻结后，任何会改变输出的算法升级必须使用新 version，不能复用 `(3,1)`。

Columnar v3 页目录可直接保存完整 `(3,1)`。新增 `AdaptiveLz4Fast` 策略只决定是否尝试及是否接受编码结果：继续复用不可压缩预筛选、页上限和至少节省 12.5% 的门槛；未达门槛写 Raw。现有 `Raw`、`AdaptiveZstdLevel1` 和通用 `Adaptive { id, version }` 行为与字节保持不变。

Recovery pack v1 的 codec 字段原先只定义 Raw 与 Zstandard，不能依赖运行时注册表扩大旧 parser 的接受集合。因此若接入 LZ4，必须以新的稳定字段值 `2` 显式扩展同一版本的受控枚举，并证明旧字段的 golden bytes 不变；不认识该字段的旧 reader 必须稳定拒绝，不能回退为 Raw。备份/恢复兼容矩阵必须把“新 writer → 旧 reader 拒绝”和“新 reader → 旧 Raw/Zstandard 接受”作为门禁。若实现审计发现 v1 兼容策略不允许增加枚举，则本轮只接入 Columnar，并另建 recovery pack 格式 ADR，不能临时绕过。

## 安全实现与内存上限

实现固定使用 `lz4_flex 0.14.0`，关闭默认 feature，只显式启用 `std`、`safe-encode`、`safe-decode` 与 `checked-decode`。依赖必须精确锁定在 `Cargo.lock`，纳入 license、advisory、来源和双架构构建门禁。产品 crate 继续 `unsafe_code = forbid`；若依赖 feature 图启用了未审计的 unsafe 路径，架构检查必须失败。

编码器持有可复用的 large compression table，使 64 KiB 上边界不会在调用中由 small table 隐式升级。session 创建时声明并预留保守固定内存上限，`retained_memory_bytes()` 计入 ADR-0067 父预算；不得把内部表藏在未计费堆内存中。解码器无长期增长状态，只声明固定 bookkeeping 上限。

`maximum_encoded_bytes(decoded_len)` 使用算法库的 checked 最大输出函数；转换、分配和 `isize` 边界在调用前验证。encode 把调用方输出缓冲初始化到精确上限，写完后截断到实际长度。decode 只把输出初始化到权威 `decoded_len`，并要求返回值精确相等；短输出、长输出、尾随无效输入、损坏 offset、整数溢出和库错误均失败。

外层保护保持不变：先校验 encoded CRC，再解压，最后校验 decoded CRC。Raw 仍只扫描一次相同字节。页尺寸、最大膨胀比、父预算和 deadline 均在可能分配大缓冲或执行 codec 前检查。错误必须映射为稳定的格式/损坏错误，不得 panic、静默回退或发布部分文件。

## SIMD、确定性与可移植性

版本 1 只使用安全编码/解码 API。允许算法库内部使用安全的字宽操作，但这不构成“SIMD 已启用”的声明。不得在 storage、Engine 或 codec 实现中添加架构 intrinsic、全局 `target-cpu=native` 或依赖 CPU 型号的持久输出。

若 profile 证明压缩表匹配或复制是 CPU 瓶颈，后续 SIMD backend 必须另建独立 ADR：保留 portable authority，使用 runtime capability dispatch，覆盖非对齐、短输入、tail、损坏流与随机差分，并让 x86-64/ARM64 互相读取固定 fixture。无法证明端到端收益时不启用。

跨架构硬门禁包括：两端对同一固定语料生成相同 LZ4 block、列式文件和备份 digest；两端分别用 portable/auto CRC 读取对方输出；两端运行 production build、全 workspace test、损坏测试与 HTTP E2E。cross compile 或 QEMU 仅作诊断，不能替代原生 ARM64 runner。

## 验证矩阵

### 正确性与故障

- 空、1 字节、阈值两侧、4/16/32/64 KiB、全重复、中等压缩率和固定 seed 随机输入；输出不超过声明上限，重复编码 byte-identical。
- 复用同一 encoder/decoder session 处理不同长度和内容，证明没有 stale bytes、表状态或无界容量增长。
- 截断、bit flip、伪造 encoded/decoded 长度、CRC、codec ID/version、膨胀比和最大页边界；eager/lazy 两路稳定拒绝。
- Raw/Zstandard/LZ4 混合页、全部 fallback、全部 accepted、跨 row group 和跨 extent；usage 中 `attempts = accepted + fallbacks + failures` 等不变量成立。
- Base、Run、checkpoint、reopen、verify、backup/readback、recovery pack 与进程退出重开；旧 Raw/Zstandard fixture 的 bytes/digest 不变。
- C/SDK/HTTP 可见行为不因持久 codec 改变，取消、deadline、内存不足和 I/O 故障均释放 session 与父预算。

### 持久盘性能

component benchmark 必须在 `${PERSISTENT_DIR}` 下的持久文件系统运行，禁止把 `/tmp`、tmpfs 或纯内存输入结果写成 HDD 结论。固定 seed、production profile、locked dependency，按 Raw/LZ4/Zstandard 交替随机次序至少采集 30 个配对样本，保留原始样本而非仅保存均值。

矩阵至少覆盖：16/32/64 KiB 页；高/中/不可压缩数据；构建、顺序 scan、随机 point、稀疏 batch；warm 与可审计 cold/over-cache；1/4/16/64 source；前台读与持续 publish/checkpoint/backup 干扰。报告 encoded bytes、source/page/extent calls 与 bytes、codec/CRC calls 与 bytes、吞吐、P50/P95/P99、95% 配对置信区间、CPU time、RSS/受管峰值、minor/major fault 和 `/proc/self/io`。

环境必须记录架构、CPU、kernel、编译器、内存、filesystem、mount、块设备链、ROTA、scheduler、虚拟化和 cache 状态。`ROTA=1` 的虚拟持久盘只能称为“ROTA=1 持久工作盘”；只有记录型号、转速、CMR/SMR、控制器、RAID 和持久化设置的独占目标设备才能称为物理 HDD。不能在共享机器上未经授权 drop cache。

## 启用裁决

完成正确性矩阵后可以通过显式配置使用 `adaptive-lz4-fast`，但生产默认继续为 Raw。进入 `auto` 或成为默认值必须同时满足：

1. x86-64 与 ARM64 原生 correctness、格式互换、sanitizer 和 E2E 全通过；
2. 各自目标物理 HDD 上，指定主 workload 的端到端吞吐或关键 P95 至少改善 10%，95% 区间不跨零；
3. 任一 Tier 1 核心 workload 的 P95 回退不超过 3%、P99 回退不超过 5%；
4. 峰值 RSS、受管内存和物理写放大不增加超过 10%，且维护债务无长期增长；
5. 不可压缩、小页、queue depth 1 和低负载路径没有显著固定成本回退；
6. 24 小时初验通过；7 天候选和 30 天长稳仍是生产认证门禁。

一侧架构或介质不达标时，只能按明确平台 profile 选择，不能强制另一侧跟随。当前持久工作盘数据只能决定是否保留显式候选，不能授权默认切换。

## 与 I/O 后端的关系

LZ4 只改变页编码。blocking positioned I/O 仍是权威默认；io_uring、预取与 Direct I/O 有独立的队列、buffer lifetime、取消、short completion、durability 和故障恢复证明。只有目标 HDD 的实际读取字节、P95/P99、CPU、queue wait 和维护干扰共同改善时，才分别启用这些 backend。不得用压缩收益推断异步 I/O 收益，也不得同时改变 codec 与 I/O backend 后归因给其中一项。

## 实现与当前裁决

`page-codec` 已实现 `(3,1)`、large table 会话、checked 最大输出、精确解码长度和固定内存账本；Columnar v3、recovery pack、Engine 资源预检、CLI、usage 指标及 auto/portable CRC E2E 已接入。Columnar 和 recovery pack 各有固定 digest，既有 Raw/Zstandard digest 保持不变；恢复包还拒绝 descriptor 与非 Raw 页 codec 错绑。架构门禁要求依赖只存在于共通 codec crate，并冻结安全 feature 集合。

[验证记录](../LZ4_CODEC_VERIFICATION.md)保存本机正确性和三份 30 样本报告。x86-64 `${TEST_BLOCK_DEVICE}` ext4 的 fresh-file+`fsync` 对照中，可压缩 2 MiB group 使用 16/32/64 KiB 页时，LZ4 相对 Raw 的 encode/write/sync 配对均值分别改善 49.98%/46.36%/46.69%，文件约减少 97.8%/98.2%/98.4%；warm reopen/decode 均值改善 40.93%/44.61%/37.72%。高熵和本次 mixed 输入都被 prescreen 拒绝并保持逐 byte Raw，LZ4 的时间区间跨零。

这些数字来自 WSL2 `ROTA=1 Virtual Disk`，所有 read physical bytes 为零；它们证明候选实现和软件 I/O/空间效果，不是物理 HDD cold-read 认证。CPU 对照还显示 LZ4 并非在所有页长、encode/decode 方向都优于低等级 Zstandard，所以两者都只保留显式策略，默认维持 Raw。原生 ARM64 CI 尚未取得本提交的成功结果，不能据固定 digest 或 cross compile 宣称硬门禁关闭。

## 实施顺序

1. 提交本设计，冻结身份、格式、安全边界、资源上限和性能门槛。
2. 在 `page-codec` 实现并完成边界、复用、损坏和确定性测试。
3. 接入 Columnar writer/eager/lazy reader、资源账本和混合页测试，保持既有格式 golden 不变。
4. 按恢复包兼容审计结论接入或拆分格式 ADR；再暴露显式 CLI 策略。
5. 扩充 portable/auto CRC、backup/reopen、HTTP E2E 和双架构 canonical fixture 门禁。
6. 在持久工作盘执行 30 对 A/B 并提交机器可读报告；物理 HDD 与原生 ARM64 数据不足时明确保持 Pending。

设计、实现、验证与性能证据分开提交。任一实现文件不得超过 3,000 行；接近上限前按 codec、策略、格式适配和测试职责拆分。

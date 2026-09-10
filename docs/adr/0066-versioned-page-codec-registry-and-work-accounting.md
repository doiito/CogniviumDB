# ADR 0066：版本化页 Codec 注册表与工作量账本

- 状态：Implemented；本机功能/质量门禁通过，目标物理 HDD 与原生 ARM64 性能门禁待外部环境
- 日期：2026-09-10
- 关联：ADR-0031、0043、0048、0058、0059；HDD 存储性能、可扩展算法、x64/ARM64 硬门禁

## 问题与审计结论

当前 CRC 已固定为 CRC-32/ISO-HDLC，`auto` 在 x86-64 和 little-endian ARM64 上按运行时 capability 选择经过自检的实现，Raw 页只扫描一次字节。压缩页必须先验证 encoded CRC、解压、再验证 decoded CRC；两次校验保护不同故障域，不能合并。现有正确性边界保持不变。

设计前存在三个生产缺口：列式 payload 与恢复包分别直接持有具体压缩实现；列式页虽已持久化 codec ID/version，解码仍由固定分支决定；线上指标只知道读写字节，不能区分压缩尝试、收益不足回退、Raw/压缩页与 codec 工作字节。这样既不利于增加低延迟或专用 codec，也不能用生产工作量解释 HDD 的 I/O/CPU 权衡。

## 决策

### 共通模块

新增独立 `page-codec` crate。它只依赖共通错误和具体算法库，不依赖 Engine、WAL、列式存储、恢复包或资源治理器。公开接口分成三层：

1. `PageCodec` 是不可变工厂，声明稳定的非零 `(id, version)`、短名称，并创建独立 encoder/decoder session。
2. `PageEncoder` 与 `PageDecoder` 是有状态会话；调用者在一批相邻页之间复用会话，避免重复创建压缩上下文。session 不要求 `Sync`，不会在没有外部同步时跨线程共享。
3. `PageCodecRegistry` 用有序键保存 `Arc<dyn PageCodec>`。注册时验证身份、名称、空输入行为和重复键；内置 Raw 与低等级 Zstandard。注册表在注入 reader/writer 前由调用者构建，此后以 `Arc` 只读共享，不使用进程全局可变表。

注册表提供有上限的 codec 数量，未知 `(id, version)` 稳定失败。内置与扩展实现使用同一动态分派路径。扩展 codec 不能占用保留 ID，不能通过名称或运行架构改变持久身份。

### 磁盘格式与策略分离

codec SPI 的身份不自动成为任何文件格式字段。每个持久格式负责显式映射：

- Columnar v3 现有 `Raw=(1,1)`、`Zstandard level 1=(2,1)` 与共通内置身份一致；reader 按页中完整 ID/version 查表。现有字节保持不变。
- Recovery pack v1 继续使用自己的 `Raw=0`、`Zstandard level 1=1` 字段；适配器把它映射到共通身份。v1 parser 继续拒绝其他值。若未来允许扩展，必须新建格式版本，不能让部署时注册表改变旧格式的接受集合。

`PayloadCompression` 保留 `Raw` 与现有 adaptive 策略，并增加显式 `(id, version)` adaptive 策略供库调用者注入。命令行在完成运维配置、兼容测试和性能门禁前仍只暴露已认证策略。算法选择策略负责预筛选、最小节省和回退；codec 只负责确定性变换，二者不可混合。

### 有界解码与错误语义

所有 decode 在调用 codec 前检查非零 encoded/decoded 长度、页上限和最大膨胀比；codec 返回后必须得到精确 decoded 长度。Raw 还要求 encoded/decoded 长度和两个 CRC 声明一致。压缩错误在列式层映射为 `COLUMNAR_CORRUPT`，在恢复包层映射为 `RECOVERY_PACK_CODEC` 或损坏错误；未知 codec/version 是格式不兼容而不是静默 Raw 回退。

encoder 的结果先执行最小节省与膨胀约束，未达标即写 Raw。扩展算法失败会使本次构建失败，不得写一半后悄悄换算法。页缓冲仍受调用者的列/页/文件限额约束；codec context 的独立内存上界和全局 reservation 已由 [ADR-0067](0067-governed-page-codec-session-memory.md) 接入进程父预算。调用者最终持有的页/列输出缓冲仍是独立资源接入项，不能与 session 账本混称。

### 精确工作量账本

共通 session pool 维护普通整数的本地 `PageCodecUsage`，每次批处理结束由调用者一次性合并，避免每页原子竞争。至少包含 encode/decode calls、输入/输出字节和失败数。存储层再增加：compression attempts、accepted pages、Raw fallback pages、Raw pages、compressed pages、encoded CRC bytes 与 decoded CRC bytes。

这些计数必须满足可校验不变量，例如 `attempts = accepted + fallbacks + failed_attempts`，Raw 页 decoded CRC bytes 为零，压缩成功页的 encoded/decoded CRC bytes 分别等于相应字节数。错误路径只记录已经实际执行的工作，饱和加法不能回绕。

不在每个页上读取时钟。线上精确 bytes/calls 用于定位工作量，CPU 时间继续由 production profile 的交替 A/B、同一输入与完整 oracle 采集。需要线上阶段耗时时，另行设计低频采样和误差预算；不能把计时开销混入本次算法收益。

## SIMD 与算法启用规则

CRC 继续使用已有运行时分派和 portable 差分权威，不实现新的 `unsafe` intrinsic。共通 codec 可以使用算法库在 x64/ARM64 上提供的受支持实现，但 `codec name` 不得暗示实际执行了某条 SIMD 指令。新增 LZ4、字典或整数 SIMD codec 必须先分配稳定身份、声明 scratch 上限、提供 scalar/跨架构互操作 oracle，再通过 ADR-0031 的端到端门槛；未验证算法不能成为默认值。

io_uring、Direct I/O、预取和 codec 是正交决策。只有真实目标 HDD 上的队列深度、冷热读 P95/P99、CPU、读取字节和维护干扰共同改善，才允许调整默认 I/O 后端或压缩策略。

## 实现与当前证据

独立 `page-codec` crate 已实现稳定 key、内置 Raw/Zstandard level 1、扩展 ID 隔离、有界注册表、预调用输出上界检查及复用 encoder/decoder session。Columnar v3 的 writer、eager reader 和 lazy reader 使用同一注入注册表；测试扩展 codec 可被写入并由两条读取路径重开，缺少注入时稳定拒绝。Recovery pack v1 通过显式适配复用共通 session，旧格式接受集合与持久摘要不变。

`PayloadCodecUsage` 精确记录页数、预筛选拒绝、压缩尝试/接受/回退、encoded/decoded CRC calls/bytes、codec calls/input/output/failures 和错误；encode 通过 `SegmentEncodeStats` 返回，活跃 reader 经 `StorageMetrics` 与 Engine `/metrics` 聚合。恢复包 publish/inspection 也返回同口径工作量。所有字段使用饱和合并，测试对拍成功、回退、扩展、损坏和 lazy/eager 路径的不变量。Raw 页及恢复包 Raw 页现在只扫描一次相同 payload CRC，压缩页仍保留前后两次独立校验。

[最终 CPU A/B](../performance-reports/2026-09-10-codec-registry-final.json) 在 `/dev-data` 所在持久 ext4 报告路径运行，输入本身为热内存；x86-64 `auto` 实际选择 `x86_pclmulqdq`。成功压缩页相对旧直接分派的均值变化在 16/32/64 KiB 分别为 +5.80%、+2.72%、-0.23%，95% 区间上界分别为 +9.74%、+4.81%、+1.43%；Raw 单 CRC 路径均值改善约 31.0%～39.8%。这只证明当前 host 上注册分派/账本的 CPU 固定成本受控，不是 HDD、端到端或 ARM64 认证，也不足以切换默认压缩。

## 实施顺序

1. 新增共通 crate、注册表、会话池、内置实现和边界/并发/动态分派测试。（完成）
2. Columnar writer/reader/lazy reader 注入注册表，移除直接算法类型；扩展 adaptive 策略，保持 golden bytes。（完成）
3. Recovery pack v1 通过显式映射复用会话，保持 parser 接受集合和文件 digest。（完成）
4. 暴露并聚合 codec/CRC 工作量指标，补不变量和错误路径测试。（完成）
5. 在持久工作盘运行完整回归、E2E、损坏/恢复以及 CPU 与实际读写路径 A/B；x64 与原生 ARM64 各自执行硬门禁。

设计、实现、测试证据分别提交。任一步未完成时，需求矩阵保持 Partial；持久虚拟盘结果不称为物理 HDD 认证，QEMU 结果不称为原生 ARM64 认证。

## 验收门禁

- 全部旧 Raw/adaptive 文件逐 byte/digest 不变；列式 eager/lazy、恢复包 publish/visit 对损坏数据 fail-closed。
- 注册重复/零值/保留身份冲突、未知版本、错误长度、膨胀炸弹、codec 错误和 session 复用均有测试。
- 一个扩展测试 codec 经 writer 写入、重新打开并由 lazy/eager 两路读取；未注入时稳定报格式不兼容。
- 工作量计数和文件目录声明逐页对拍，失败及回退不变量成立。
- workspace fmt、clippy `-D warnings`、全部单元/集成/E2E 通过，所有 Rust 文件尽量且硬检查不超过 3000 行。
- 性能报告位于真实持久工作盘、记录设备/文件系统/架构/kernel/编译器、原始样本和置信区间；没有双架构目标 HDD 数据时默认仍为 Raw。

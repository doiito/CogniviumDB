# ADR-0187：可扩展整数块编码与双架构执行内核

- 状态：Implemented（portable 与 typed v2 opt-in；默认 FixedWidth）
- 日期：2026-09-15
- 关联：ADR-0043、0066、0067、0076、0078、0124、0165～0178

## 问题

HDD profile 已把校验/压缩页、连续读取 extent 和维护单元分离，但窄整数列仍主要使用固定 64-bit
表示。typed projection 中的有符号整数、无符号整数和时间戳每个非空值均占 8 bytes；邻接 ordinal、
posting doc ID、版本与时间列也缺少可复用的整数压缩内核。把它们交给通用字节压缩器能够减少部分
文件大小，却不能提供按整数块定位、跳过或将来直接谓词计算所需的格式边界。

简单增加手写 SIMD 不是可接受的方案。可变 bit width、尾块、unaligned 输入、大小端和 CPU feature
探测容易产生跨架构差异；解码提速若不能抵消额外编码、CRC、目录和 HDD 读取成本，也不应进入默认
路径。现有 page codec、CRC runtime、父级内存预算和请求级 I/O 收据必须继续作为唯一共通边界。

## 决策

### 独立 crate、SPI 与职责

新增无 `unsafe` 的 `integer-codec` crate，禁止把算法塞入 storage writer。crate 提供：

- `IntegerCodecKey { id, version }`、`IntegerCodec`、`IntegerEncoder`、`IntegerDecoder`；
- 有界 `IntegerCodecRegistry`，内建 ID 使用保留区，扩展算法从 1024 开始；
- `IntegerKernelPolicy::{Auto, Portable, Hardware}` 与不可变 runtime；
- `IntegerCodecLimits`、operation receipt 和 stable error code；
- 固定宽 Raw64 与 FOR-BitPack 两个算法，writer 可以按每块真实成本确定性选择；
- 完整解码、选定 ordinal 解码和未来直接谓词扫描使用同一 verified block view。

Storage 只保存 codec key、参数和制品；不按具体算法分支。未知 required key、重复注册、ID/version 为
零、扩展占用内建 ID、低报内存/输出上界都在读取 payload 或发布 generation 前失败关闭。reader 只依赖
制品记录的 key，不依赖当前 writer 自适应策略。

### FOR-BitPack v1 规范

输入是规范 `u64` 序列。有符号数和时间戳在 storage adapter 中先做
`ordered = bits ^ 0x8000_0000_0000_0000`；无符号数保持原值。空值继续由 typed presence bitmap 表达，
不会混入整数流。

每块最多 128 个值，独立保存：

- `value_count: u16`、`bit_width: u8`、flags/reserved；
- `base: u64`，等于该块最小值；
- `payload_len: u32`，必须严格等于 `ceil(value_count × bit_width / 8)`；
- encoded CRC-32/ISO-HDLC、decoded canonical-u64 CRC；
- payload 相对偏移，由单调 block directory 定位。

残差为 `value - base`，以 little-endian bit stream、低位优先连续打包；`bit_width=0` 表示常量块。
若 FOR block 加目录/CRC 后不小于 Raw64 block，则写 Raw64 block；选择规则、相等时的 Raw64 决策和尾部
padding 必须规范化，确保不同 CPU、线程数和构建批次产生相同字节。Raw64 payload 使用 little-endian
`u64`，不省略 encoded/decoded CRC。

容器保存 magic、major/minor、codec key、总值数、块数、目录/数据长度、decoded bytes、header CRC、
BLAKE3 和 footer CRC。所有 offset/length 使用 checked arithmetic；reserved bytes 必须为零；尾部 padding
必须为零；目录必须完整覆盖数据且没有 gap/overlap。强摘要负责静态完整性，CRC 负责读取热路径快速故障
定位，两者不作为认证码。

### CRC、页压缩与 HDD I/O 分层

整数 block CRC 复用 `common::checksum` 的 `auto/portable/hardware` runtime。`auto` 在当前 x86-64 可使用
依赖库已验证的 PCLMULQDQ 路径，在 ARM64 可使用已验证的 CRC capability；启动自检失败自动退回 portable，
显式 `hardware` 则失败关闭。格式始终是 CRC-32/ISO-HDLC，不能因 CPU 改变多项式或字节序。

typed pack 的 outer extent CRC、integer container/header/footer CRC 和 block CRC 分层保留：

1. range read 后先验 outer encoded CRC；
2. 解析有界目录并验证容器/header/footer；
3. 只对请求 block 验 encoded CRC，解码后验 decoded CRC；
4. 管理 scrub/backup 仍验证全部块和强摘要。

整数编码发生在 page codec 之前。Raw/LZ4/Zstandard 仍是外层 page codec SPI；不得把“bit-pack 后又压缩”
的字节节省重复计入。点查/窄范围只读目录与必要 block，相邻 block 才在相同 generation/file 内按
256 KiB～1 MiB 起点合并 extent，且受 deadline 与 max extent 限制。逻辑 bytes、source/backend calls、
encoded/decoded CRC bytes、integer blocks 和叶设备 physical I/O 分开计量。

### CPU/SIMD 策略

Portable 是格式与正确性 authority。v1 首先实现分支受控的标量 pack/unpack，并对 0、1、8、16、32、
64 及任意 width 使用同一 oracle。编译器自动向量化不作为“硬件 SIMD”证据。

`IntegerKernel` 是与持久格式独立的执行 SPI。未来 x86-64 AVX2/AVX-512 或 ARM64 NEON 内核只有同时满足
以下条件才能注册为 Hardware 并被 Auto 选择：

1. capability 在运行时探测，二进制不要求目标机器统一启用该指令集；
2. 以 portable 对每个 width、尾长、unaligned slice 和随机/极值 corpus 启动自检；
3. 所有读取和输出边界在调用内核前由安全代码验证，内核不能读取 padding 之外的字节；
4. x86-64 与 ARM64 原生分别完成 correctness、Miri/ASan（适用时）、格式互换和性能门禁；
5. 生产 profile 的完整 decode/selected decode/typed predicate CPU P95 达标，且 HDD 端到端 P95/P99 不回归。

本 ADR 不以目标无关的 unsafe intrinsic 先占实现；若后续确需 unsafe，必须进入隔离 crate、提供逐函数
safety proof 并经独立 ADR 放宽该 crate 的 lint。没有原生证据时 `Hardware` 返回稳定 unavailable 错误，
`Auto` 明确报告 portable fallback，不能把架构名称伪装成已执行 SIMD。

### typed projection 集成与兼容

typed column envelope 升级为 v2。v1 固定 64-bit 文件保持只读兼容；v2 header 的 reserved 区记录整数
codec key 和 container logical length，非整数 kind 必须写零。writer 对每个整数列比较完整 v1 fixed-width
与 v1 FOR-BitPack 成本，只有至少节省 `max(64 bytes, raw/16)` 才写 bit-pack，否则写 Raw64 container。
该阈值是格式规范的一部分，后续策略使用新 minor/version，不能静默改变 canonical bytes。

min/max statistics 保持 8-byte big-endian ordered 值，因此现有 may-match 与 predicate 语义不变。解码后
继续计算 typed decoded CRC，防止合法压缩流映射到错误值。projection pack v1/v2 目录和 authority fallback
语义不变；新列制品必须绑定 schema/projection registry proof，旧 runtime 不认识 required integer codec 时
隔离该 typed artifact 并走同 snapshot authority，不得返回空集合。

### 资源、错误与可观测合同

- block size 固定 128；单容器值数、块数、encoded/decoded bytes 受 checked hard limit；
- registry 最多 256 个算法；name 最多 48 ASCII bytes；一次 operation 固定 codec/runtime snapshot；
- encoder/decoder 在分配前声明最大输出、scratch 和 retained bytes，并从现有父级 session 预算取得唯一
  owner；拒绝、error、panic/unwind 和 drop 必须归零；
- receipt 至少包含 codec/key/kernel、raw/encoded bytes、raw/FOR block、bit-width histogram、CRC calls/bytes、
  requested/decoded blocks、fallback/rejection/self-check；无 tenant、ID 或字段值等高基数标签；
- corruption、limit、unavailable、contract violation 分离稳定错误；选择性读取遇到未请求坏块不扩大在线
  故障域，full verify 必须发现它。

新增文件应优先低于 1,000 行，任何源码和正式文档文件不得达到 3,000 行。format、registry、portable
kernel、runtime、receipt 和 tests/bench 分文件；storage adapter 不复制 bit arithmetic 或 CRC 逻辑。

## 原子与发布门禁

1. writer 在制品/Manifest mutation 前完成 registry、shape、内存、设备容量和最坏输出准入；失败不产生
   staging、WAL、Catalog 或 generation 可见变化。
2. typed v2 与现有 schema proof、storage Manifest、WAL/recovery pack、backup、migration 同一发布链；
   crash 后只允许完整旧 generation 或完整新 generation。
3. 旧 reader fixture、v1/v2 混合 Base/Run、base+delta、删除/类型变化/旧 snapshot 必须与 authority oracle
   一致；损坏不能触发不安全 statistics 剪枝。
4. `scripts/check-architecture.sh` 增加 crate 依赖方向、unsafe、文件行数、CPU cfg 和格式常量门禁；CI 对
   x86_64/ARM64 执行 portable/auto×Raw/LZ4/Zstandard golden 与跨架构互换。
5. SIMD、外层自适应压缩、Direct I/O 和 `io_uring` 分别裁决；本能力不会自动授权任何其他默认变更。

## 验证计划

1. exhaustive 0..=64 width、0/1/127/128/129 值、极值、常量、单调、锯齿、高熵、unaligned、尾 padding；
   portable、auto、所有实际硬件 kernel 与简单逐值 oracle 完全一致。
2. 对 magic/version/key/count/offset/length/base/width/padding/CRC/digest 逐字段变异；选择性坏块、full scrub、
   truncated/oversized/expansion 和 unknown codec 均验证稳定错误与零部分结果。
3. v1 read、v2 Raw64/FOR、混合 typed pack、checkpoint、compaction、migration、backup/restore、WAL tail、
   restart 与 authority fallback E2E；所有 page codec 组合保持同一结果和 decoded CRC。
4. memory limit 1-byte-short、父池竞争、并行 encode/decode、提前取消、错误/unwind 后重试；receipt 与实际
   block、bytes、CRC work 完全守恒。
5. 在非 `/tmp` 的持久块设备做每组至少 30 对 Raw64/FOR：常量、低范围、单调时间、邻接 ordinal、随机
   32-bit、随机 64-bit；报告 artifact bytes、build/open、full/selected decode、predicate、logical/backend/
   physical I/O、schedstat CPU、P50/P95/P99 和 bootstrap 区间。
6. 物理 HDD 另测 cold/warm/mixed、QD 1/2/4、1/2/4 GiB 预算、查询+checkpoint/backup/index-build 干扰，
   保存型号、旋转属性、文件系统和缓存控制证据。虚拟盘或 physical delta 为零只能形成软件/warm 证据。

默认启用条件：所有 workload 结果相同；可压缩分布 encoded bytes 至少减少 20%；随机 64-bit 不膨胀超过
1%；build CPU P95 不回归超过 5%；full decode CPU P95 不回归超过 10%；selected decode 的读取 extent 与
调用数不增加；HDD 端到端 P95 不回归超过 3%、P99 不回归超过 5%。某分布未通过则由确定性 Raw64 回退，
某硬件 kernel 未通过则 Auto 使用 portable；不能用其他分布或另一架构的成绩代替。

## 不采用

- 不把 page compression 当作整数可定位编码；
- 不使用跨块 delta chain，避免随机读取必须解码前驱块；
- 不把文件偏移或物理地址编码为稳定身份；
- 不在未验证的 CPU 上执行指令或以编译目标名称宣称 SIMD；
- 不用 `/tmp`、tmpfs、warm cache 或虚拟设备成绩冒充 HDD；
- 不因 bit-pack 节省空间就删除 outer CRC、强摘要、generation lease 或 authority 复核。

## 实施裁决

独立 crate、FOR-BitPack v1、Raw64 块回退、注册表、portable kernel、选择性/full verify、双 CRC、强摘要、
typed v1/v2 兼容和持久盘 A/B 已实现。第一轮 x86-64 持久虚拟盘结果证明可压缩 workload 节省
46.05%～96.05% bytes，但 portable 完整 encode/decode CPU 未通过门禁，random64 独立容器膨胀
3.95%，write+sync 配对区间均不能证明稳定收益。因此 `TypedIntegerEncoding::FixedWidth` 保持默认，
`ForBitpack` 仅显式 opt-in 且高熵列按完整成本回退 v1；`Auto` 如实报告 portable fallback，Hardware
策略失败关闭。物理 HDD 和原生 ARM64 证据完成前不得改变该裁决。

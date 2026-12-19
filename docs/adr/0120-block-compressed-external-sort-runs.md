# ADR-0120：块式可扩展外排序 Run Codec

- 状态：Implemented；physical-HDD/cross-architecture certification pending
- 日期：2026-09-13
- 关联：ADR-0031、0048、0078、0114～0119；HDD 最终设计第 7、13～15、18 节

## 问题与目标

共通 external-sort 已经以有界内存、固定 fan-in 和顺序 I/O 完成两阶段 Knowledge
迁移，但 v1 run 把每条 key/value 原样写入 scratch。每增加一轮 merge，相同逻辑字节会再次
写出并读取。对可压缩的 Knowledge event/physical row，这会直接放大 HDD 传输、页缓存污染
和临时空间；逐记录压缩又会产生过多 codec 调用、极差的小输入压缩率和无法摊薄的 frame
开销。

本 ADR 在不改变排序、重复处理和上层 authority 语义的前提下，增加：

1. 记录边界保持不变的有界 decoded block；
2. 版本化、可扩展且受内存治理的 block codec；
3. block、record、run 三层完整性与稳定的跨架构格式；
4. 能解释压缩 CPU、logical I/O、实际 scratch 和 fallback 的操作收据；
5. Raw 同步路径作为格式 oracle 和生产默认值。

压缩是减少顺序传输字节的候选，不是减少 HDD seek 的承诺。没有指定物理 HDD、原生
x86-64/ARM64 和相同负载 30 对端到端证据前，默认保持 Raw，也不据 CPU-resident
microbenchmark 启用 `io_uring`、Direct I/O 或更高压缩等级。

## 模块与依赖

`external-sort` 继续只理解 opaque key/value，不理解 Knowledge、Storage 或索引。为避免
`format.rs` 继续膨胀，当前实现拆分为：

```text
crates/external-sort/src/
├── format.rs             public facade and v1 compatibility oracle
├── block_format.rs       production block writer/reader and run-level validation
├── run_block.rs          v2 block framing and corruption checks
├── run_codec.rs          policy/runtime adapter and operation usage
├── plan.rs               raw upper bounds plus codec/session memory proof
└── workspace.rs          governed files, capacity, lifecycle and merge
```

每个文件必须小于等于 3,000 行，目标小于 1,000 行。`external-sort` 可以依赖共通
`page-codec` SPI；后者只提供 format-neutral codec、版本化 registry、session memory bound
和父预算治理，不反向依赖 sorter。`run_codec.rs` 是唯一适配层，排序/merge/workspace 不得
直接判断具体算法 ID。

## API、注册表与配置所有权

新增稳定策略：

```rust
enum RunCompression {
    Raw,
    Adaptive {
        codec: PageCodecKey,
        probe: CompressionProbeKey,
        minimum_savings_bps: u16,
    },
}

struct SortPolicy {
    // existing fields ...
    run_block_bytes: u32,
    run_compression: RunCompression,
}
```

`run_block_bytes` 是普通 block 的 decoded 目标，限制为 16 KiB～1 MiB、2 的幂；默认
256 KiB，以匹配顺序 spill 而不把它解释成点查页。单条 encoded record 大于目标时使用
dedicated block，硬上限仍来自 source shape 和 `run_memory_bytes`，记录不跨 block。

生产组合根通过 `ExternalSortRuntime` 注入已经冻结且共享父内存账户的
`PageCodecRuntime`。注册必须在分享 runtime、创建 sorter 和读取 source 之前完成；运行中
不能替换同一 `(codec_id, codec_version)`。库兼容入口只允许 Raw，不能悄悄创建一个隔离的
大 codec 预算。扩展 codec 使用既有扩展 ID 区间，并满足同一安全 trait；CLI 只开放已完成
持久格式、故障、性能和运维文档认证的内置组合。

计划 digest 绑定 block 大小、compression、probe、最小节省阈值和格式版本。owner marker
继续绑定完整 plan digest；orphan reconcile 不需要 codec 即可删除 workspace。未知 required
flag、codec、probe 或版本在首次 namespace/source I/O 前拒绝。

## v2 Run 格式

整数固定 little-endian；所有长度和计数使用 checked arithmetic。header/footer 延续 v1 的
plan、count、body bytes、first/last key digest 与 body BLAKE3 语义，format minor 升级并声明
block-framed required flag。body 由连续 frame 构成：

```text
block_header:
  magic | header_version | flags
  codec_id:u16 | codec_version:u16
  record_count:u32
  decoded_bytes:u64 | encoded_bytes:u64
  encoded_crc32:u32 | decoded_crc32:u32
  first_key_digest:[u8;32] | last_key_digest:[u8;32]
  header_crc32:u32
block_payload: encoded_bytes
```

decoded payload 是非空、完整的 v1 record sequence：

```text
key_len:u32 | value_len:u32 | key | value | record_crc32:u32
```

保留 record CRC，使测试可在重算 block CRC 和 run digest 后继续发现被篡改的内部记录，且
不改变 record parser 的可信边界。block CRC 使用全局 CRC-32/ISO-HDLC adapter，持久结果在
x86-64/ARM64 完全相同：

- Raw：`codec_id=raw`、encoded/decoded 长度和 CRC 必须相等；reader 对相同 bytes 只遍历
  一次并同时验证两个声明。
- compressed：先验证 encoded 长度/CRC，再在已准入的精确上限内解压，随后验证 decoded
  长度/CRC；两个 CRC 不能为减少 CPU 合并。
- run body BLAKE3 覆盖 block header 与 encoded payload，继续防止 frame 重排、删除、复制
  和 CRC 可组合替换。

reader 在任何 payload allocation/codec 调用前验证 header CRC、plan 上限、remaining file
length、record count、encoded bound、decoded bound 和 expansion ratio。解码后再验证每条
record 的长度/CRC/顺序、block fence、run fence、总 count/body bytes 和 footer。截断、尾随、
零进度、未知 flag、错误 codec、膨胀炸弹或任意不一致全部失败关闭。

## Adaptive 选择与 CPU/SIMD 边界

writer 先用版本化 probe 对 decoded block 做固定、O(n) 上限的收益筛选。probe 拒绝时直接
写 Raw，不创建 codec session。probe 接受后调用配置 codec；只有：

```text
raw_frame_bytes - compressed_frame_bytes
  >= ceil(raw_frame_bytes * minimum_savings_bps / 10_000)
```

才持久化 compressed block，否则丢弃候选并写 Raw。`minimum_savings_bps` 限制
1～5,000，建议起点 1,250（12.5%）；该值不是生产默认授权。候选编码失败属于操作失败，
不能静默回退 Raw，因为失败可能是内存合同、实现缺陷或输入损坏；只有“收益不足”是合法
fallback。

CRC 只调用共通 runtime-dispatch adapter：x86-64 可选择已自检的 PCLMULQDQ 路径，ARM64
可选择已自检的 CRC 路径，均保留 portable oracle。codec 自身的安全依赖可使用其已审计的
架构优化，但 product code 不增加 `unsafe` intrinsic、`target-cpu=native` 或架构专属持久
结果。若后续增加手写 SIMD，必须作为相同 SPI 下的可选 kernel，先通过逐字节 oracle、非法
输入、非对齐、大小尾部、原生双架构与端到端 A/B。

## 内存与容量计划

压缩不得成为容量准入成立的前提。对每个 run，计划中的最大持久字节始终按全部 Raw
records + 最大 block 数 × frame bytes + run header/footer 计算；`maximum_scratch_bytes`、
`maximum_final_bytes`、capacity permits 和 namespace 上限均使用该值。因此高熵输入、probe
拒绝或全部 fallback 不会在写入中途突破计划。

在创建 workspace 和消费 source 前，计划额外证明以下最大同时集合：

- 当前 decoded block（普通目标或 dedicated 最大记录）；
- codec 的 `maximum_encoded_bytes(decoded_max)` 输出 buffer；
- encoder session bound；
- merge 每个输入的有界 encoded/decoded block窗口和 decoder session bound；
- 现有 I/O buffer、heap heads、记录 owner、output batch 和 live-run metadata。

具体实现可以复用 buffer，但计划取无法证明互斥的并集，不取平均值。所有 session 都从
`ExternalSortRuntime` 的 codec child budget 取得；sorter 的 sibling child reservation只
覆盖记录、block/output buffer、I/O buffer、heap和metadata，不再重复包含 session bytes。
计划公开的 `maximum_operation_memory_bytes` 是这两个互斥账户上界的 checked 总和。两个
child 都必须在 workspace/source 前完成准入，任一失败都释放另一方且不创建 namespace。
codec/session/output 上界无法在 `usize`、`u64` 和两种目标架构上共同表示时，创建 sorter
前拒绝。

## I/O、收据与 HDD 判定

ADR-0119 的操作级 logical I/O 收据继续从真实 `Read`/`Write` 边界计量，因此自然报告压缩
后的 scratch 字节。新增 `ExternalSortCodecStats`：

- raw/compressed blocks 与 decoded/encoded bytes；
- probe calls/rejections、codec attempts/accepted/fallback；
- encode/decode calls/failures；
- encoded/decoded CRC calls/bytes；
- dedicated blocks和最大 observed decoded/encoded block；
- codec key、probe key、policy digest。

成功操作必须满足 block/count/bytes 守恒、`compressed_blocks = accepted`、
`raw_blocks = probe_rejected + fallback + Raw-policy blocks`，且 actual scratch peak 不超过 Raw
计划。收据仍是逻辑文件 I/O，不是块设备 sector、filesystem journal 或 RAID 写量；物理
HDD 证据必须另采 block-device counters、cache 条件、queue/service 和文件 identity。

HDD A/B 使用相同输入、排序结果、durability、fan-in、buffer、内存/cgroup、并发和 cache
条件，Raw 与候选按样本交替至少 30 对，报告 P50/P95/P99、CI、logical/physical bytes、
seek、fsync、CPU、RSS、scratch peak 和设备等待。可压缩、部分相关、高熵和真实 Knowledge
分布都必须覆盖；高熵 fallback 不能回归超过单项阈值。只有整体 migration/checkpoint 持锁
时间和混合前台 P99 不回归、物理传输显著下降、双原生结果一致时，部署才可显式选择
adaptive。自动默认选择需要另一个 ADR。

## 实施顺序

1. 先拆分 v1 format facade，保持 golden bytes、计划 digest和现有 fault matrix不变。
2. 实现 v2 Raw block、计划上界、三层损坏矩阵和 v1/v2 oracle 对拍。
3. 接入 runtime/registry、adaptive LZ4 fast 与 Zstandard level 1，补全 session 内存及
   fallback/错误收据。
4. 将 migration 显式配置接到组合根；默认 Raw，故障注入覆盖每个 block write/decode、
   run sync、remove 和进程退出边界。
5. 在 `${PERSISTENT_DIR}` 持久虚拟盘只做回归；在指定真实物理 HDD 和原生 x86-64/ARM64 完成
   发布门禁后，才允许生产部署显式启用候选。

## 硬门禁

- format：Raw/LZ4/Zstandard 固定 golden，portable/auto/hardware CRC 逐字节相同，
  x86-64↔ARM64 双向 producer/consumer；
- corruption：每个 header/length/flag/codec/count/fence/encoded CRC/decoded CRC/record CRC/
  run digest/footer/truncation/trailing bit 的损坏与重算外层攻击；
- resources：所有 checked overflow、少 1 byte 内存/capacity、codec 谎报上界、allocator
  failure、panic/unwind 后父子预算及 workspace 归零；
- algorithm：不同 block/run/fan-in/codec 的最终 SortRecord 流与内存 oracle 完全相同，
  duplicate 四策略保持语义；
- durability：既有 13 个 sort 与 3 个 reconcile 边界矩阵保持，通过新增 block fault 后仍不
  发布上层 coverage并可重做；
- performance：真实非 tmpfs 路径；虚拟 `ROTA=1` 不能冒充物理 HDD；目标 HDD 30 对、
  cold/warm、超缓存、混合维护、x86-64/ARM64、1/2/4 GiB 与长稳债务门禁全部独立记录。

## 不采用

- 不逐 record 创建 codec session或压缩 frame；
- 不因压缩率缩小 source shape、capacity permit 或 emergency reserve；
- 不取消 Raw oracle、record CRC、compressed decoded CRC 或 run 强摘要；
- 不把 `crc32fast`/codec backend 名称当成每个输入都执行 SIMD 的证明；
- 不用 tmpfs、warm cache、单样本或 CPU benchmark 宣称 HDD SLO；
- 不在缺少物理 HDD 与双原生证据时打开自动压缩、`io_uring` 或 Direct I/O。

## 当前实现边界

format minor 1 的生产 spill、merge、完整重开验证、visitor、owned iterator 与二阶段
transform 已全部切到 block-framed Raw 路径；兼容 writer/reader 保留为逐记录格式 oracle，
不再被 workspace 使用。计划在任何 namespace/source I/O 前冻结 block target、最大 decoded
block、最坏 frame/body/scratch/final bytes 与 spill/merge block buffer 峰值；穷举 packing
性质测试覆盖普通、exact-fit、dedicated record 和任意 run boundary，证明容量公式不会低估。
生产 reader 在返回第一条记录前验证全部 frame/record/run 层，迭代时继续逐 frame 复验，
现有 Error/unwind/独立进程 exit 与 orphan reconcile 矩阵保持通过。

显式 `create_with_runtime` 已把 `RunCompression::Adaptive` 和 `PageCodecRuntime` 注入生产
workspace；LZ4/Zstandard 均完成 multi-run spill/merge、完整重开、结果 oracle、逻辑写入下降
及 session 释放 E2E。每个操作在 workspace 前预创建一个 encoder 和一个共享串行 decoder，
frame I/O 在 decoder 锁外完成。操作收据已分别累计 writer Raw/Compressed block、reader
Raw/Compressed decode、logical encoded/decoded bytes、probe/codec/fallback、CRC 与最大 block，
并通过生产 E2E 守恒。Adaptive 二阶段 transform 也已在 target memory/capacity/session 全部
准入后才扫描 source，并证明两阶段 session 峰值、结果和释放守恒。未知 codec 及重算 block
header CRC、run BLAKE3/footer 后的 decoded CRC/record CRC 攻击均失败关闭。

Engine epoch-2 投影迁移组合根现注入共享 `PageCodecRuntime`，分别为 event sort 和 physical-row
transform 构建可复现 admission；迁移指标公开 block 策略、Raw 容量边界、候选编码上界、
session 与 main-memory 准入，并在发布 coverage 前验证 writer/reader block、probe、codec、双 CRC
及 encoded/decoded bytes 守恒。强制 multi-run/multi-pass 的 Adaptive LZ4 迁移 E2E 已覆盖
review→promotion、四域历史、closure、coverage、scratch 清理及预算释放。默认仍为 Raw；物理
HDD 30 对和原生 x86-64/ARM64 双向格式、正确性与性能 A/B 仍是发布硬门禁。

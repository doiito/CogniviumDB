# ADR-0080：父级治理的索引 Artifact 加载内存

- 状态：Implemented；本地功能与持久 warm-cache 组件证据完成，原生 ARM64、物理 HDD 和 provider decoded-memory 门禁开放
- 日期：2026-09-11
- 关联：ADR-0010、0031、0048、0059、0063、0068～0070

## 背景与问题

本地索引 artifact 已有不可变 generation、强摘要 Manifest、文件级摘要、原子发布、quarantine/sweep，以及按设备和 workload 分类的有界 I/O。但 `ArtifactStore::open` 当前按 Manifest 逐文件分配 `Vec<u8>`，一次合法 generation 最多可达 1 GiB；这些 payload、文件 map 和 manifest owner 没有接入进程 retained-memory 父池。并发数据库、启动恢复、在线 shadow build 或旧 generation reader pin 可因此绕过进程 4 GiB 默认上限。

`ArtifactSnapshot` 是 provider-neutral 的跨 crate 所有权对象，并可被 Clone；如果只在 `open` 栈帧临时计费，返回后额度提前释放。相反，把本地 `SharedMemoryBudget` 加入 `ArtifactStore` trait 会迫使远端、内存和第三方实现依赖本地资源模型。还需区分两个范围：原始 artifact bytes 的加载/交接内存可以在读取前由 Manifest 精确约束；provider 解码后的 postings/vector/graph 常驻结构可能大于压缩 artifact，必须由后续独立 provider memory contract 在分配前治理，不能用本 ADR 的原始 byte charge 冒充解决。

## 决策

### 1. 模块与所有权边界

在 `index-artifact-local` 增加独立 `memory.rs`，定义 `ArtifactLoadMemory` 和只读 snapshot。它持有 caller-owned `SharedMemoryBudget` 子池与拒绝计数，不依赖 Engine、CLI 或具体索引 provider。`LocalArtifactStore::open_with_resources(root, device_io, load_memory)` 是 Engine 的生产构造路径；现有 `open`/`open_with_governor` 保留兼容语义，但创建隔离的默认 load pool，不能被 Engine 使用。

`ArtifactStore` trait 不增加本地 governor 参数。`ArtifactSnapshot` 增加私有、Clone 共享的 opaque owner，并提供构造函数；自定义 store 仍可用无 owner 的通用构造函数，本地 store 使用受治理构造函数注入唯一 `Arc<MemoryReservation>`。snapshot clone 共享同一 charge，最后一个 owner drop 才释放，不按 clone 重复计费。provider 仍可读取公开 manifest/files 字段，持久格式和 provider 方法签名不变。

### 2. 两阶段准入

Manifest 路径先执行 symlink/type/长度 metadata 检查，再按实际 encoded manifest length 取得瞬时 reservation，成功后才分配 buffer 和发起 governed read。JSON 解析、身份、摘要、条目、总长度和目录精确集合校验保持原顺序；正常/错误/unwind 返回时该 reservation 释放。

完整 `open` 在 metadata-only export 验证成功后、读取第一个 payload byte 前，根据实际 `total_bytes`、实际 Manifest encoded bytes、文件数、名称上限、`ArtifactSnapshot`/BTree node/Vec/Arc 的保守固定开销，用 checked arithmetic 计算 `snapshot_charge_v1`。一次取得整个 charge 后才逐文件读取。这样不会出现读到中途才发现父预算不足，也不需要为每个小文件做一次原子 admission。任何文件长度变化、EOF/trailing、摘要错误、分配错误或 provider 拒绝都通过 RAII 释放。

charge 是 allocation ownership 的保守估计，不宣称等于 allocator RSS；公式和常数必须有边界测试，不能小于 payload `total_bytes`，不能 overflow，也不能因文件数增加而下降。读取函数的内部 accounted 变体必须要求借用 reservation capability，防止未来调用者在没有 owner 时复用。

metadata-only `export_view` 返回后不保留 Manifest encoded buffer，因此它只产生瞬时 peak；backup payload 仍由 backup copy 的既有受治理 buffer 负责，不能对同一 payload 重复长期计费。

### 3. 配置、失败与可观测

`ResourceGovernorConfig` 增加 `index_artifact_load_hard_bytes`，默认 1 GiB + 8 MiB，必须非零且不大于 `retained_memory_hard_bytes`。CLI/环境变量为 `--index-artifact-load-memory-bytes` / `COGNIVIUM_INDEX_ARTIFACT_LOAD_MEMORY_BYTES`。Engine 在创建数据目录前验证该 child limit，并在构造本地 store 前从进程父池建立子池。

预算不足映射为 retryable `ARTIFACT_MEMORY`，不改写为 corrupt，不读取 payload、不发布 catalog。启动恢复打开 catalog 已激活 generation 时，该错误必须作为背压直接阻止启动，绝不能 quarantine 健康 artifact 或降级为“损坏后重建”。在线构建刚发布、但尚未写入 catalog 的同操作输出没有活动引用；为保持 generation immutability 且允许同编号重试，可以把该孤立输出移入 quarantine，但 reason 必须明确为资源失败而非校验损坏。Manifest 自身预算不足允许 metadata stat，但必须在文件内容 read 前失败。释放竞争 owner后相同操作可重试。

`ArtifactLoadMemorySnapshot` 至少包含 `used/peak/limit/rejections`；Engine `/metrics` 增加 `index_artifact_load_memory` 与 `index_artifact_load_memory_rejections`。静止且没有返回 snapshot owner 时 used 必须为零。metrics 是 allocation ownership，不是 RSS、page cache 或 provider 常驻内存。

### 4. 不改变的契约

- artifact bytes、Manifest schema/digest、provider descriptor/config/watermark、reader接受集合和 quarantine 决策不变；
- payload I/O 仍经原 `DeviceIoGovernor`，本 ADR 不改变 request size、class、workload 或 sync 次数；
- 不引入 mmap、Direct I/O、io_uring、手写 SIMD、unsafe、后台 cache 或隐式全局 budget；
- provider 解码后的常驻索引、build output、Engine State 和查询结果仍是显式未完成范围，后续必须以 provider 可声明且可验证的 pre-allocation bound 另立设计。

## 模块拆分

`index-artifact-local/memory.rs` 只负责 charge 公式、reservation、错误映射、snapshot 与拒绝计数；`io.rs` 增加要求 admission capability 的读取 primitive；`export.rs` 负责 Manifest 的瞬时准入；`lib.rs` 只编排完整 snapshot owner，不内联资源算法。Engine 配置预检留在 `codec_resources.rs` 同级的新 index resource helper 或独立 `index_resources.rs`，避免继续扩大 `engine.rs`。

所有生产源码继续受单文件 3000 行硬门禁；本批不把新逻辑回填进 `engine.rs`。

## 验收与性能门禁

正确性必须覆盖：0/刚好/超 1 byte manifest 与 snapshot 预算、charge overflow/单调性、1/4,096 文件、空/最大名称、多 snapshot clone、最后 owner 释放、父子池竞争、跨数据库共享父上限、错误与 unwind 零泄漏；Manifest 预算拒绝前无 content read，snapshot 拒绝前无 payload read；损坏、symlink、特殊文件、未知 entry 和 publish failure 原矩阵保持不变。

Engine 必须覆盖 child limit 在数据目录创建前拒绝、启动恢复 artifact open 的 commit-recovery I/O 分类、metrics used/peak/limit/rejections、在线 generation pin/switch/reclaim，以及释放 owner 后重试。x86-64/ARM64 原生 job 均运行 workspace、fixed charge oracle、auto/portable CRC 与 Raw/Zstandard/LZ4 E2E；cross compile/QEMU 只能诊断。

production component benchmark 在持久报告路径运行，至少覆盖 1/64/4,096 文件和小/中/接近配置上限的 payload，每 case 30 个轮换样本，报告 snapshot charge、实际 payload、peak、read calls/bytes、P50/P95/P99 和 host/device/cache。另做 reservation-only 配对消融，保存原始样本与 95% 区间；完整 open 不得以 tmpfs 证明 HDD 结果。目标是一次 snapshot admission，不随文件数增加原子 reservation 次数；资源治理不能改变 bytes/digest 或额外读取 payload。

共享虚拟盘、warm cache 或 physical read 为零只能关闭功能与软件计量门禁。目标物理 HDD 的 cold/warm、超内存启动、query+rebuild 干扰、P95/P99 和长期 generation 债务保持开放。

本地 production 消融的父+子两级 reservation 目标为 P95 不高于 100 ns/次；完整 open 不设置脱离目标介质的绝对延迟 SLO，但必须满足每次恰好一次 Manifest 和一次 snapshot 成功准入、governor 完成字节等于 Manifest+payload、charge 不超过配置且最后 owner 释放后父子 used 同时归零。此目标只裁决本机固定治理成本，不能替代原生 ARM64 或物理 HDD 阈值。

## 实施顺序

1. 独立提交本 ADR，冻结作用域、ownership、charge v1、错误、指标和硬门禁。
2. 实现 `ArtifactSnapshot` opaque owner、`memory.rs` 与 accounted read；先完成 foundation/unit oracle。
3. 接入 LocalArtifactStore、Engine child pool、CLI 和 metrics；完成拒绝顺序、重试、clone/pin 与现有故障矩阵。
4. 增加 production CPU 消融和持久文件规模报告；根据实测调整固定开销，但不得减少到实际 owner 下界以下。
5. 更新 README/架构/运维/性能/需求追踪；完整本地门禁、原生双架构和目标介质状态分别记录，不能相互替代。

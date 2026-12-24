# CogniviumDB 存储内核层技术文档

> **简体中文** · [**English**](STORAGE_KERNEL_OVERVIEW.en.md)
>
> 可配合 [架构设计概览](ARCHITECTURE_OVERVIEW.md)、[Engine 技术文档](ENGINE_OVERVIEW.md)、
> [检索与图层技术文档](RETRIEVAL_LAYER_OVERVIEW.md) 与
> [语义与治理层技术文档](SEMANTIC_GOVERNANCE_OVERVIEW.md) 阅读。本文聚焦存储内核层：
> WAL（`crates/wal`）、存储 SPI 与本地存储（`crates/storage-api`、`crates/storage-columnar`、
> `crates/storage-delta`、`crates/storage-local`）、恢复包与备份（`crates/recovery-pack-local`、
> `crates/backup-local`）、复制与只读副本（`crates/replication-api`、`crates/replication-local`、
> `crates/replication-encrypted-local`、`crates/replication-mirror`）、留存提供方
> （`crates/retention-*`）、显式加密（`crates/envelope-crypto`、`crates/envelope-kms-aws`）
> 以及存储路径上的资源治理（`crates/resource-governor`、`crates/page-codec`）。项目整体处于
> **Production Preview**，其中存储内核、加密、留存与复制的完整生命周期仍为 **Partial**，
> 已实现能力与开放门禁见第 10 节。

---

## 1. 存储内核层的定位与边界

### 1.1 在架构中的位置

CogniviumDB 采用端口—适配器结构。Engine（`src/engine/`）负责事务组合、鉴权与策略、知识语义、
查询协调与派生索引；存储内核位于 Engine 之下，负责把已经排序的提交变成**可校验、可恢复、
可回收的持久状态**，并为备份、恢复包、复制、留存与显式加密提供物化边界。

这一层不解释 Claim、Evidence、Agent Memory 或租户策略。它接收的资源标识、类型、模式版本与
payload 字节都来自上层；它关心的是：

- 哪些字节已经成为 durable truth，哪些还只是未发布的准备状态？
- 一个提交对应的 WAL 帧、存储行、Checkpoint 与 Manifest 如何保持一致？
- 崩溃、部分写入、损坏或未知格式出现时，恢复应接受什么、拒绝什么？
- 固定快照如何在一代代 Base/Run 文件被替换、压缩与回收时保持稳定？
- 备份、恢复包、只读副本与留存提供方如何验证数据完整性与代际关系？
- 加密、内存、设备 I/O 与容量预算如何进入发布路径，而不是停留在建议层面？

### 1.2 主要职责

- **WAL 与恢复**：追加分段提交帧，校验 CRC 与链式摘要，原子轮转与封口，保存 Manifest，
  执行只读检查、启动恢复与安全截断，并为 Checkpoint 提供保留锚点。
- **存储 SPI 与本地存储**：实现 `StorageEngine` 的 `snapshot`、`prepare`、`publish`、
  `checkpoint` 与 `checkpoint_range`，管理不可变 Base、Delta Run、活跃 memtable、Manifest、
  缓存、编解码器与回收队列。
- **逻辑到物理的物化**：在 MVCC 行模型上保存 Put/Delete、历史版本与提交序列，支持按
  `ResourceId` 点查、类型批扫描、ID 范围分页与保留 tombstone 的合并。
- **耐久发布与恢复证明**：通过临时文件、文件同步、原子替换、目录同步与恢复围栏发布 Manifest；
  在启动、备份与维护时验证结构、摘要、覆盖范围与内容边界。
- **DUR 能力**：提供物理备份与只读文件校验、顺序 Recovery Pack 与 WAL 锚点切换、受校验的
  初始快照种子、可续传复制包、只读副本栅栏、受管 generation 切换与保留旧代的回收。
- **治理与安全旁路**：为加密对象提供有界 AEAD 帧与 KMS 上下文绑定；为存储、WAL、恢复包、
  备份、复制与留存接入父子内存账本、设备 I/O 准入、容量预留与 RAII 许可。

### 1.3 明确边界

- **不是业务恢复证明**：`verify-backup` 只做只读文件完整性检查，不打开数据库、不重建业务状态，
  也不提供密码学签名或外部存管证明。真正的恢复安装与迁移由 Engine 的安装流程在私有副本上
  验证并切换。
- **不是电源故障或物理介质认证**：同步调用成功、故障注入与进程退出模拟只证明软件协议与
  可控失败分支；不能替代真实 HDD/SSD 的掉电、写回缓存、控制器乱序或介质坏块认证。
- **不是自动高可用**：复制协议提供 lineage、source、term、fencing、摘要链、只读副本写栅栏与
  受外部 authority 授权的 人工晋升 流程；自动故障检测、自动选主、quorum、同步复制与零 RPO
  仍不在已完成范围内。
- **不是完整加密生命周期**：单对象 AEAD 帧、加密 WAL/存储路径、KeyProvider 与租约式密钥依赖
  已实现；完整加密复制/留存、外部 KMS 运维边界、密钥托管与加密删除的端到端证明仍需补齐。
- **不是完整 Retention 生命周期**：提供方 API、目录/运行时/分页与原子 worker 已存在，
  六个物理域的清理证明、外部持有引用协调与生产验收尚未全部完成。
- **不是无界流式备份**：备份复制、清单与校验有明确上限和缓冲策略，但 Engine 仍持有现有状态，
  全备份不宣称单次扫描或全进程无额外内存。

### 1.4 设计取向

- **WAL 为提交真相**：提交只有在完整帧和提交标记同步后才能确认；Base、Run 与 Recovery Pack
  都属于可验证的物化或恢复层，不能反向替代 WAL 的提交序列。
- **不可变文件与代际 Manifest**：数据文件一次发布、不再原地修改；Manifest 通过临时文件、
  同步与原子 rename 更新；目录扫描不能猜测活动代际。
- **失败关闭**：未知版本、未知必需列或编解码器、摘要不符、覆盖缺口、非法路径、同步失败、
  预算耗尽与部分发布都返回稳定错误，不做静默修复或降级。
- **前后向兼容显式化**：旧 WAL、Columnar、Manifest 与备份格式可按声明规则只读或自然迁移，
  但不能原地降级写回；格式规则、未知字段与保留位均严格校验。
- **预算随路径走**：内存、页解码、编码缓冲、元数据扫描、设备 I/O 队列、请求字节、容量保留
  与保留时间都进入准入和发布流程。

---

## 2. 代码结构与模块地图

### 2.1 Crate 分层

存储内核由一组相对独立的 foundation crate 组成，Engine 是唯一组合根。

| 模块 | 路径 | 主要职责 |
|---|---|---|
| WAL | `crates/wal` | 分段提交帧、固定头校验、CRC 与 BLAKE3 链、封口、Manifest、只读检查与恢复 |
| 存储 SPI | `crates/storage-api` | `StorageEngine`、`SnapshotReader`、`PreparedWrite`、`MutationBatch`、有界读与 Checkpoint 类型 |
| 列式 Base | `crates/storage-columnar` | MVCC 物理行、列式 row group、payload 页编解码、行组缓存与列解码注册表 |
| Delta | `crates/storage-delta` | 活跃 memtable、冻结快照、不可变 Run、合并游标与流式排序编码 |
| 本地存储 | `crates/storage-local` | 本地实现、Manifest、Checkpoint、压缩、回收、发布围栏、加密存储与运行指标 |
| 恢复包 | `crates/recovery-pack-local` | 顺序 Recovery Pack 格式、CRC/BLAKE3、页编解码、发布与读取验证 |
| 备份 | `crates/backup-local` | 备份清单、严格路径规则、有界复制、发布与只读文件校验 |
| 复制协议 | `crates/replication-api` | Seed、Batch、Term、Page、来源/接收方状态、保留确认与外部晋升授权类型 |
| 复制实现 | `crates/replication-local`、`replication-encrypted-local`、`replication-mirror` | 本地导出、分页与断点续传、受管 generation 安装/切换/回收与加密镜像 |
| 留存 | `crates/retention-api`、`retention-catalog`、`retention-runtime`、`retention-paged` | 提供方合同、代际与水位、反向依赖、分页游标、运行时活动提供方与验证报告 |
| 加密 | `crates/envelope-crypto`、`crates/envelope-kms-aws` | AEAD 帧、对象身份与 KMS 上下文、`KeyProvider` SPI 与 AWS KMS 适配器 |
| 资源治理 | `crates/resource-governor`、`crates/page-codec` | 父子 retained-memory 预算、设备 I/O 类与队列、容量准入、同步屏障、页编解码注册表 |

```mermaid
flowchart TB
  subgraph ENGINE["Engine 组合根"]
    EC["src/engine/: 提交器 / 恢复 / 备份 / 复制 / 加密配置"]
    EB["src/engine/backup/: install / verify / publish 协调"]
    EK["encryption_profile.rs / encrypted_database_registry.rs / storage_reencryption.rs"]
  end

  subgraph CORE["存储核心"]
    W["crates/wal: SegmentedWal / WalManifest / WalRetentionAnchor"]
    API["crates/storage-api: StorageEngine / SnapshotReader / PreparedWrite"]
    SL["crates/storage-local: LocalStorage / Manifest / Checkpoint / Reclaim"]
    SC["crates/storage-columnar: PhysicalRow / RowGroup / Codec"]
    SD["crates/storage-delta: DeltaMemTable / ImmutableRun / SortedRunEncoder"]
  end

  subgraph DUR["耐久与数据服务"]
    RP["crates/recovery-pack-local: PackDescriptor / Writer / Reader"]
    BK["crates/backup-local: BackupManifest / Publisher / Verifier"]
    RA["crates/replication-api: Seed / Batch / Term / PromotionAuthority"]
    RL["crates/replication-local / encrypted / mirror"]
    RET["crates/retention-*: Capability / Descriptor / Runtime / Paged"]
  end

  subgraph GUARD["安全与资源底座"]
    ENC["crates/envelope-crypto + envelope-kms-aws: AEAD / KeyProvider"]
    RG["crates/resource-governor: SharedMemoryBudget / DeviceIoGovernor / Capacity"]
    PC["crates/page-codec: Raw / Zstd / Lz4 注册表"]
    CM["crates/common: Digest / Deadline / StableError / PublicationFence"]
  end

  EC --> API
  EC --> W
  EC --> RA
  EC --> RP
  EC --> BK
  EC --> RET
  EB --> BK
  EK --> ENC
  EK --> SL
  EC --> SL
  RA --> RL
  RL --> BK
  RL --> SL
  W --> CM
  API --> CM
  SL --> API
  SL --> SC
  SL --> SD
  SL --> W
  SL --> RG
  SL --> PC
  SL --> ENC
  RP --> PC
  RP --> RG
  BK --> RG
  RET --> RG
  SC --> PC
  SC --> CM
  SD --> SC
  W --> RG
```

### 2.2 磁盘目录与权威入口

典型数据库根目录的显式布局如下；具体文件名和 Manifest 版本由各 provider 的格式定义约束：

```text
database/
├── CURRENT                 # 指向 wal/MANIFEST.json，标识 durable truth 入口
├── FORMAT                  # 数据库格式标记，与 CURRENT 一样拒绝符号链接/非普通文件
├── LOCK                    # 稳定 inode 的排他文件锁，退出时不删除
├── wal/
│   ├── MANIFEST.json       # WAL format/generation/current/sealed/durable_head/anchor
│   ├── WAL-000001.log      # 当前或已封口分段
│   └── WAL-000002.log
└── base/
    ├── MANIFEST.json       # Base/Run 绑定、覆盖范围、长度、BLAKE3 与 CRC
    ├── BASE-...-.cvseg     # 不可变列式 Base 段
    ├── RUN-...-.cvdelta    # 不可变 Delta Run 段
    └── quarantine/         # 等待宽限期与预算清理的受管旧文件
```

`CURRENT` 只包含指向 WAL Manifest 的路径与换行；它不随 Checkpoint 修改。WAL Manifest 保存
当前段、封口段、`durable_head` 与可选保留锚点；Base Manifest 独立保存 Base 与 Run binding。
WAL 是提交真相，两个 Manifest 无需跨文件原子提交，但恢复必须通过覆盖范围与重叠提交交叉校验
建立一致视图。目录中未引用的文件不会被猜测为活动代际；只有严格受管、完整且满足回收协议的
文件才进入 quarantine 与物理清理。

### 2.3 Engine 集成点

Engine 在启动时先获取数据库根锁，按 `FORMAT` 与 `CURRENT` 校验权威入口，然后打开或恢复 WAL，
打开存储视图，验证 Manifest 与文件集合，按 WAL 重叠记录对拍存储状态并重放尾部。写入路径上，
Engine 负责生成事务与业务校验，调用 `StorageEngine::prepare` 获得不可见的准备状态；WAL 帧与
提交标记完成同步后，才以 durable 回执调用 `publish`。Checkpoint、备份、恢复包切换与只读副本
服务由 Engine 的运维与复制模块协调，存储 crate 不反向依赖 Engine。

---

## 3. 存储 SPI、写读路径与固定快照

### 3.1 `StorageEngine` 与 `PreparedWrite`

`crates/storage-api` 定义最小而明确的存储合同：

```rust
pub trait StorageEngine: Send + Sync {
    fn snapshot(&self, seq: CommitSeq) -> Result<Box<dyn SnapshotReader>>;
    fn prepare(&self, batch: &MutationBatch) -> Result<Box<dyn PreparedWrite>>;
    fn publish(&self, write: Box<dyn PreparedWrite>, receipt: CommitReceipt) -> Result<()>;
    fn checkpoint(&self, target: CommitSeq) -> Result<Checkpoint>;
    fn checkpoint_range(
        &self,
        range: &CheckpointRange,
        target: CommitSeq,
    ) -> Result<RangeCheckpoint>;
}
```

`MutationBatch` 是一组 `Mutation`：每项包含 `resource_id`、`type_url`、`schema_version`、
`Put/Delete` 操作与 payload 字节。`prepare` 对批次做准入与临时准备，返回尚未对外可见的
`PreparedWrite`；它可能阻止竞争性的写入或维护准入，但不产生可见提交。`publish` 消费同一个
准备能力并绑定 `CommitReceipt { commit_seq, durable_lsn }`，确保“只有 WAL durable 回执才能
推进存储可见性”。`CommitReceipt` 与 `Checkpoint { commit_seq, manifest_digest }` 是上下层之间
的明确交接点。

`SnapshotReader` 提供按固定 `CommitSeq` 的历史读取：点查、批量点查、按类型批扫描、按 ID 范围
分页与受治理游标。它不是“读取最新值的便利接口”，而是绑定请求序列、当前 Manifest 视图与
捕获的 delta 的稳定视图。

### 3.2 写路径

写入从 Engine 得到一个逻辑提交序列，随后经过以下阶段：

1. **准入与准备**：`prepare` 检查写角色、配置与内存/容量预算，把批次放入准备状态并保留内存
   与容量许可。准备状态对读取不可见；若准入失败，不消耗逻辑提交序列。
2. **WAL 持久化**：Engine 将规范化提交记录写成 WAL v2 帧，完整头校验、payload CRC、提交
   标记与同步完成后返回 durable 回执。写入或同步结果不确定时进入隔离健康状态，不能继续把
   该 writer 当作可信提交源。
3. **存储发布**：`publish` 校验回执与准备状态匹配，把 mutation 应用到捕获的 delta/memtable
   视图，推进 storage head，并释放许可。准备或发布失败不会产生部分可见提交。
4. **后续物化**：活跃 delta 达到行数或字节阈值后冻结为不可变 Run；后台维护按层级合并、在
   Checkpoint 时生成 Base 并更新 Manifest。物化滞后不影响 WAL 的提交真相，但会受容量与
   `durable_delta_watermark` 覆盖约束。

### 3.3 固定快照与有界读取

本地快照 `LocalSnapshot` 固定三部分：请求的 `CommitSeq`、当时引用的一组不可变 Base/Run 文件
视图，以及当时捕获的 memtable/delta 数据。之后发生的 Checkpoint、Manifest 替换或旧文件回收
不会改变旧快照；回收必须等待 reader lease，不能使正在读取的快照失去文件。

读路径的设计重点不是尽量少调用，而是让“读取了多少、触发多少物化、消耗多少预算”可验证：

- **类型排除**：`definitely_excludes_type` 只有在所有物理来源都能证明不存在该类型时才返回
  `true`；`false` 表示未知，不能据此推断存在。
- **点查与批查**：点查先在有序 row group 或 Run 目录上缩小范围，再在所需列内定位目标版本；
  批量点查遵守每行 payload 上限与累计物化峰值，超限时返回稳定错误而不是先复制再拒绝。
- **受治理扫描**：`scan_type_batches_with_options` 和 `open_governed_id_range` 把累计来源准入、
  死线与内存计入读取合同；旧提供方不能退化成逐条普通读取来假装支持。
- **读回执**：`StorageReadReceipt` 汇总操作回执与 `StorageReadWork`（点批、来源组、payload
  页/扩展区、编解码调用与字节、失败计数等），供 Engine 指标与慢查询归因使用。
- **延迟物化**：在明确绑定的 Base/Run 上，重开可以验证结构、权威元数据、范围内摘要与页目录，
  而不读取所有 payload 正文；真正命中 payload 页时仍验证 encoded CRC、长度/膨胀比与 decoded
  CRC。`Database::verify`、备份读回与显式 scrub 坚持完整读取。

### 3.4 权限、角色与读写隔离

本地存储以 `read_only`、`encrypted` 与恢复状态显式区分能力。只读副本在打开空目录时即失败，
不创建目录项、`LOCK` 或 WAL；写准入与 WAL append 各有角色检查，拒绝时 head 与 WAL 字节应保持
不变。明文维护路径与加密维护路径分离：加密实例不会偷偷回退到明文 checkpoint、压缩或回收。
加密只读重开要求调用方提供独立信任的数据库身份与 `KeyProvider`，不从目录内容猜测密钥或代际。

---

## 4. WAL：分段帧、持久化与恢复

### 4.1 帧格式与提交标记

CogniviumDB 的新写入使用 WAL v2 固定 32 字节 little-endian 头：

| 偏移 | 字段 | 说明 |
|---:|---|---|
| 0 | magic `CGWL` | 4 字节魔数 |
| 4 | frame version = 2 | 2 字节 |
| 6 | flags = 0 | 2 字节，未知 flag 拒绝 |
| 8 | payload length | 8 字节，单帧最大 64 MiB |
| 16 | payload CRC-32/IEEE | 4 字节 |
| 20 | commit sequence | 8 字节正数，等于 Manifest 覆盖推导的帧序号 |
| 28 | header CRC-32/IEEE | 4 字节，覆盖前 28 字节 |

头后是 payload 与固定 8 字节 `COMMIT!!` 标记。读取器必须先验证完整头 CRC，才能信任
payload 长度并判断 payload/marker 是否完整；不能因为长度位损坏就丢弃可能已提交的帧。CRC
用于检测意外损坏与结构错误，不是密码学认证；完整帧链另由 BLAKE3 链和 Manifest 绑定提供
强摘要。v1 的 20 字节头保持可读，v1 完整头后出现不完整 payload/marker 时因无法判断写入意图
返回 `WAL_LEGACY_TAIL_AMBIGUOUS`，保留全部字节，不猜测修复。

### 4.2 分段、Manifest 与版本

WAL 以分段组织，默认目标段大小 64 MiB；单个合法大帧允许段超过目标尺寸。封口段不可修改，
Manifest 保存每段的 ID、长度、首末提交序列、帧版本、内容强摘要与前段链摘要。封口 ID 严格
递增，提交覆盖从 1 连续，与实际帧数和 v2 头中的 sequence 一致。

`WalConfig` 默认限制包括：

| 配置 | 默认值 | 作用 |
|---|---:|---|
| `segment_bytes` | 64 MiB | 目标段大小 |
| `max_manifest_bytes` | 16 MiB | Manifest 读取上限 |
| `max_sealed_segments` | 16,384 | 封口段上限 |
| `max_directory_entries` | 65,536 | 目录条目上限 |
| `recovery_memory_hard_bytes` | 128 MiB（上限 1 GiB） | 恢复期内存预算 |
| `capacity_emergency_reserve_bytes` | 1 GiB | 容量紧急保留 |

Manifest 版本显式承载兼容规则：v1 只允许 v1 段；v2 增加 `current_frame_version` 与段
`frame_version`，允许继承 v1 封口段，但 current 必须为 v2；v3 增加 provider-neutral 的
`retention_anchor`。旧库打开不自动升级；首次追加先完成预检并原子轮转发布 v2 Manifest 与新
空 v2 current，再写业务帧。已存在的旧封口段和孤儿文件不会被覆盖、自动删除或改写；禁止原地
降级 writer。

### 4.3 打开模式与恢复

WAL 打开模式区分明确意图：`Existing` 要求全部活动文件存在且缺失时不重建；`ExistingReadOnly`
要求完整 durable 状态且不修改命名空间，遇到可恢复尾部也拒绝截断；`InitializeEmpty` 只在
根 `FORMAT` 缺失且能证明为空时继续初始化；`OpenOrCreate` 是独立 API 的可创建入口。恢复
顺序如下：

1. 获取根排他锁；`LOCK` 是稳定 inode，退出时不删除。已有 `FORMAT`/`CURRENT` 必须是内容
   精确匹配的普通文件，拒绝符号链接与异常类型。
2. 存在 `FORMAT` 时要求 WAL 目录、Manifest 与所有引用段完整；不存在时只允许可证明为空的
   初始化，先同步 WAL，再发布 `CURRENT`，最后发布 `FORMAT`。
3. 有界读取 Manifest，按顺序单遍校验每个封口段的大小、帧头、payload CRC、BLAKE3 链、实际
   帧数与提交序号；任何封口段损坏或截断都使恢复失败。
4. 校验 current 的完整前缀。少于 20 字节的尾部按未完成头处理；v2 的 20～31 字节先验证固定
   前缀，完整头必须先通过 CRC、sequence 与 length 检查，之后才允许未完成 payload 的尾部。
   完整损坏一律拒绝。
5. 只有在证明尾部不完整且允许截断时，才先同步 current、Manifest、WAL 目录与父目录，任一
   失败不截断；全部成功后同步截断并 seek 到完整前缀末尾。
6. 打开 Checkpoint 并验证所有引用文件，从 Checkpoint 重建状态，与 WAL 重叠 payload 逐条
   对拍，再重放尾部；每个 payload 序号必须等于其物理帧序号。最后验证提交序列、完整覆盖与
   存储层一致。
7. 对 Base 未引用受管文件按隔离回收协议处理；WAL 孤儿或暂存文件保留、不自动删除或激活，
   并受目录容量约束。只读 `inspect/verify` 不执行同步、截断、创建或回收。

### 4.4 健康、轮转与写入隔离

WAL 追加与轮转的结果必须能区分“确定失败、可重试”与“结果不确定”。当前段写满时，上一笔
成功不依赖随后是否成功轮转；轮转通过原子发布新 Manifest 与新 current 段完成。写入、同步或
轮转结果不确定时，整个 writer 进入隔离健康状态并阻止继续提交，调用方需要重新打开、恢复并
重新验证；不能把短暂错误当作可忽略状态继续追加。WAL 容量路径还检查目录条目、分段数量、
紧急保留与流式 I/O 预算，避免在空间耗尽时破坏已有提交证据。

---

## 5. Columnar Base、Delta Run 与 MVCC 物理模型

### 5.1 MVCC 物理行

存储层不直接保存“当前对象”，而保存按 `(ResourceId, CommitSeq)` 严格升序排列的历史物理行。
每行至少描述资源标识、类型、模式版本、提交序列、操作（Put/Delete）与 payload；读取某个
`target_seq` 时，在每个资源 ID 的历史中选择不超过目标序列的最新版本，只有该版本是 Put 时
才对外可见。Delete 会作为 tombstone 保留到不再被任何安全快照或合并范围需要为止。

这种模型让“逻辑删除”“历史读取”“幂等重放”“Checkpoint 跨代读取”统一落在物理行和 Manifest
范围上，而不是依赖可变状态中的覆盖写。物理行的范围、覆盖与提交序列由 Manifest binding 与
列式文件头共同约束；恢复时若发现未知必需列、重复或无序范围、覆盖缺口或超过边界，直接失败
关闭。

### 5.2 Columnar Base v3

Base 由列式 segment 组成，每个 segment 内按默认 2,048 行形成 row group；复杂度和上限由
`ColumnarLimits` 定义。每行组包含固定头、按稳定 `ColumnId` 排序的列描述符、列数据与 footer。
权威等列采用适合扫描与定位的编码：资源 ID/类型字典与序号、逐 ID 提交差量、schema RLE、
Put/Delete 位图、payload offsets 与分页 payload。描述符绑定 codec ID、flags、物理/逻辑范围
与 CRC。

payload 按页保存，默认目标解码页大小 32 KiB；默认使用 Raw，adaptive Zstandard level 1 必须
显式启用。自适应压缩先做无分配采样，只有预计可压缩且至少节省 12.5% 时才写压缩页，否则逐页
回退 Raw。解码前检查页绝对上限、encoded/decoded 长度、膨胀比、codec 与版本，先验证 encoded
CRC，再验证 decoded CRC。未知可选列在结构与 CRC 通过后跳过；未知必需列或未知 codec 失败
关闭。

`ColumnarLimits` 的默认边界包括：每 row group 2,048 行、最大 10,000,000 行、最多 100,000
row group、payload 页 32 KiB、解码组 128 MiB、最多 1,024 列、总 payload 8 GiB、单 segment
16 GiB。这里的数值是默认实现上限，不是对任意配置的隐含承诺；所有配置在打开与发布前校验。

### 5.3 Delta Memtable 与不可变 Run

活跃 delta 以持久化映射和内存表保存尚未物化的最近提交。`DeltaLimits` 默认限制活跃行
100,000、活跃字节 512 MiB、保留字节 1 GiB；本地存储配置进一步设置 memtable 硬上限
1,000,000 行 / 1 GiB、保留硬上限 2 GiB，以及冻结阈值 65,536 行 / 64 MiB。达到冻结阈值后，
memtable 按 MVCC key 有序冻结为不可变 Run。

Delta Run v1 外层保存独立 magic/version/feature、层级、连续 coverage 起止、行数、内部长度、
头 CRC、内部列式 segment、BLAKE3 与 footer CRC。空 Run 可以证明某个提交区间没有 mutation；
任何非空行都必须落在声明 coverage 内。Manifest v4 要求 Run coverage 从
`base_watermark + 1` 无缝连接到 `durable_delta_watermark`；恢复以 durable delta watermark 为
存储 head，先与 WAL 重叠提交逐条对拍，再重放尾部。

### 5.4 读取、合并与缓存

Base、多个 Run 与捕获的 memtable 通过“每个来源一个 cursor 的稳定最小堆”归并，选出每个资源
ID 在快照中的最新版本后，再应用 tombstone 与类型过滤，避免构造完整 visible-ID map。Point
查询利用有序 group 的 `max_id` 目录定位，再在候选 group 内通过字典/序号查找；范围扫描使用
有界页与游标，允许调用方在预算内提前停止。

行组缓存由数据库级 content-key pool 管理，同时限制 group 数与估算字节，并计入父内存预算；
只有完整 footprint 可驻留时才填充完整 decoded group，更大的活动集合走 MVCC 安全的 metadata
扫描与延迟 payload 物化。cache 不缓存 payload 正文或 snapshot 选择结果；命中权威元数据后
仍重新执行 canonical/MVCC 解码。相邻 payload 页可以合并为有界 extent 供同组 deferred rows
复用；编码侧同样区分缓存、源缓冲、lazy decode、编码缓冲与 scratch 内存，并通过资源治理器
申请与释放。

### 5.5 格式兼容与迁移

当前 reader 兼容既有 Columnar v2、旧 v1 JSON checkpoint、扁平 v2 与单 Base v3 等历史形态，
并在下一次自然 freeze/checkpoint 时迁移；不在原文件上改写。新 Checkpoint 默认写 Manifest
v4/v5 与一个或多个 Columnar Base v3；首次局部 Checkpoint 写 v5，增加完整、连续、无重叠且
合并相邻同水位的 `range_watermarks`。v4 不接受该扩展，v5 缺失该字段拒绝。

Reader 遇到未知 major、required feature/column、codec、文件角色、重叠/无序 Base range 或
coverage 缺口时失败关闭；旧格式与当前 Manifest 的归属证明必须使用同一水位语义，不能拿局部
最大水位去验证仍按统一锚点保存的旧 Base。自更早单 WAL 预览格式的在线迁移与已 Checkpoint
WAL 回收在专用迁移/保留策略落地前保持关闭。

---

## 6. Manifest、Checkpoint、Compaction 与回收

### 6.1 Manifest 与全局 Checkpoint

Base Manifest 是物化视图的权威入口：它保存 generation、base watermark、durable delta
watermark、Base 与 Run binding、文件角色、格式版本、行/提交/资源范围、长度、BLAKE3 与 CRC，
以及 v5 的局部范围水位。Manifest 通过临时文件、内容 hash、文件同步与原子替换发布，替换前后
的读取只能看到完整旧代或完整新代。恢复必须能使用旧或新 Manifest 建立一致视图，不能观察到
中间组合。

全局 `checkpoint(target)` 将不超过目标的版本从活跃 delta/Run 物化为新的有序 Base 文件，
发布新 Manifest，并保留目标之后的 residual Run。它要求目标与当前 durable head/状态一致，
成功后推进统一 base watermark；残留 delta 从 `target + 1` 开始。Checkpoint 不允许通过跳过
验证或降低覆盖来提前回收 WAL。

### 6.2 压缩与层级

Delta Run 使用多层级合并：达到 fan-in（默认 4）的相邻同层 Run 通过流式 k-way cursor 与
incremental sorted encoder 稳定归并到下一层，默认最大层级 8。没有 oldest-safe-snapshot 水位
时保留全部版本与 tombstone，避免压缩破坏仍可能被读取的历史。合并、Base 重写与 Checkpoint
都不把全部输入行装入内存：编码器维护有界缓冲与游标，并把最大缓冲行数/字节写入统计。

本地配置默认限制包括：活跃 Run 64 个、总活跃 Run 16 GiB、L0 硬上限 16、单次 compaction
4 GiB、最多 256 个计划候选、范围来源软/硬限制 4/8、局部 Checkpoint 输入文件 16 个 / 4 GiB /
10,000,000 行、最多 1,024 个水位带。Base 目标段 250,000 行 / 256 MiB，最多 128 个 Base
段，单段硬上限 10,000,000 行 / 1 GiB，活跃 Base 上限 1,000,000,000 行 / 24 GiB，存储目录
上限 64 GiB，目录条目上限 100,000。配置校验保证冻结阈值、批大小、Run/Base 段数与目录容量
之间存在可行空间，而不是允许互相矛盾的硬上限通过。

### 6.3 局部 Checkpoint 与范围水位

`checkpoint_range(range, target)` 允许按管理用物理存储键范围（`CheckpointRange`）物化局部
数据。Manifest v5 用 `range_watermarks` 记录完整、连续、无重叠的半开键范围及其水位；端点可
为无界，但只能用于首尾，相邻同水位必须合并。对每个范围 `id`，Base 只包含 `seq <= W(id)` 的
版本，Run 只包含 `seq > W(id)` 的版本，二者物理唯一；Run coverage 仍从统一锚点之后连续到
完整前沿，搬空的 Run 仍保留空时间覆盖文件。

局部发布不提高统一 base watermark，因此不会仅因范围 Checkpoint 就回收 WAL。全局 Checkpoint
不能低于任一局部水位；成功后可归一为全范围单水位但保持 v5。`RangeCheckpoint` 返回范围水位、
全局水位、generation、manifest digest、统计与是否经过准备冻结；它明确不是 WAL 移除授权。
局部重写边界文件必须保留范围外较新版本，历史增补、备份与重开使用同一归属证明。

### 6.4 旧文件回收、quarantine 与 reader lease

Manifest 替换淘汰的旧 Base/Run 不会立即 unlink。每个被淘汰文件先等待其读者租约释放，然后
在回收器控制下移动到 `base/quarantine/`，再按宽限期、文件数与字节预算物理删除。启动时只
协调严格受管、完整且未被引用的文件；未知文件、符号链接、跨目录异常与不完整 quarantine
状态失败关闭，不会通过扫描目录“猜测应删除谁”。

回收路径同时受输出容量计划、目录条目、quarantine/purge 单次配额（默认各 256 个文件、
32 GiB）与物理指标约束。物理删除或目录同步失败不撤销已提交的数据库状态，而是形成可见的
物理债务，由后续回收或恢复继续处理。该区分使“逻辑上不再引用”“文件安全可移动”“物理空间
已释放”成为三个可观测阶段，而不是一次不透明删除。

### 6.5 发布围栏与治理

存储文件与 Manifest 发布经过窄适配层：目标预检、exclusive create、按 `max_request_bytes`
分块写入、文件同步、no-replace link、受控临时文件移除、既有文件同步与目录同步，都在对应
memory 与 metadata I/O permit 下执行。发布序列遵循“写内容 → 同步文件 → 链接目标 → 移除
临时 → 同步目录”；Manifest 替换保留其 publication fence 顺序。rename 前失败可重试且保留旧
generation；rename 后出现不确定性则保留 sticky fence，不能把“返回错误”当作“确定未发布”。

发布治理器完成只表示软件操作返回与资源计数归零，不冒充介质掉电证明。恢复阶段会在 orphan
协调前对活动 Manifest 与目录执行 `CommitRecovery` 类 I/O；历史增补与范围 Checkpoint 归为
`Maintenance`，两者在指标与优先级上明确区分。

---

## 7. 备份、Recovery Pack 与恢复安装

### 7.1 物理备份

备份在固定提交锁、连续 WAL 视图、storage maintenance lease 与索引绑定的共同保护下进行。
它绑定一个精确的 `commit_seq`，收集当时活动的 Base、Run、Checkpoint、WAL（含未物化尾部）、
索引 Manifest 与必要控制文件，并对每个来源导出预期字节与 BLAKE3。Base/Run 保持完整结构、
覆盖与摘要验证；索引只导出有界 Manifest 和文件证明，不重新编码或装载整代 payload。

`BackupManifest` v1/v2 保存 `format_version`、`commit_seq`、`created_at` 和按规范相对路径排序的
`files`；每项记录 `bytes` 与小写 BLAKE3。严格解析拒绝未知字段/版本、重复 key、非法 digest、
路径穿越、非法路径字符、文件/目录前缀冲突与元数据超限；默认硬上限为 16 MiB Manifest、
65,536 个文件、131,072 个目录项、1,024 字节相对路径与 16 层目录，字节累加不得溢出。v2
可携带可选的 hook 信任快照摘要与加密复制备份元数据（`TailOnly` 或 `RetainedInventory`），
但消费者仍必须通过加密锚点验证身份与清单，不能从目录存在性猜测恢复语义。

发布顺序为：按计划复制并进行来源/目标摘要核对，对数据文件执行同步与有界读回，验证目标
WAL 与 Manifest 完整覆盖固定 snapshot，再同步临时 Manifest、rename 并同步根与父目录。只有
最终 Manifest 同步完成后才是完整备份；失败目录保留，已有目标拒绝覆盖，权限为目录 0700 与
文件 0600（Unix 实现）。rename 后的同步错误可能已经发布，不能描述为确定不存在。

### 7.2 只读校验与恢复安装

`verify-backup` 不打开数据库、不执行修复，只读取并检查 Manifest、实际文件集合、大小与摘要，
拒绝缺失/额外文件、链接/特殊文件、重复 key、未知字段与超限元数据，并显式报告范围是
`file-integrity`。它不验证业务状态重建、WAL 可重放性、密码学来源签名或外部保留证明；这些
需要 Engine 恢复流程、KMS 信任与外部存管系统共同完成。

恢复安装由 Engine 在私有副本上验证后切换：`BackupInstallMode::Restore` 安装已验证的普通备份；
`Migrate` 还会对打开后的格式执行 Checkpoint 并再次验证重开，返回源格式、提交序列、清单
摘要、字节数与是否 Checkpoint 的安装回执。安装只接受普通可写数据库配置，不接管加密实例的
密钥或只读副本角色；加密备份需要对应的加密恢复路径与信任调用方提供的密钥身份。

### 7.3 Recovery Pack 格式与发布

Recovery Pack 是独立于 WAL、存储与 Engine 的顺序恢复物化层，用于避免无限保留完整 WAL 的
顺序重放开销。格式 v1 使用显式 little-endian、固定宽度与 checked 算术：固定文件头声明
magic/version/header 字节、flags、目标 page 解码大小、首末提交、记录数与保留字段；未知
flags 或非零保留字段拒绝。普通页默认 64 KiB，单条记录最大 64 MiB；1 MiB 是页解码上限，
配置可调但始终有界。文件头/页头/记录头使用 CRC-32/ISO-HDLC，完整文件使用 BLAKE3 绑定。

`RecoveryPackConfig` 默认值：页 64 KiB、记录 64 MiB、文件最大 1 TiB、记录最大 1,000,000,000、
目录项 65,536、最大解压膨胀比 64、压缩最少节省 64 字节、编码 Raw（可显式选 adaptive
Zstandard level 1）。压缩页只有在节省阈值与膨胀比都满足时才持久标记为压缩，否则逐页回退
Raw；Raw 页在 encoded/decoded CRC 相等后只遍历一次 payload。文件身份不能替代签名或对不可信
介质的外部认证。

发布遵循 `create_new` 临时文件 → flush → 文件同步 → no-replace link → 移除临时文件 → 目录
同步，完成后才返回 `PackDescriptor`。描述包含格式版本、文件名、字节数、摘要、首末提交、
记录数、页大小、页数、原始/压缩页数与压缩策略。目录、文件名、普通文件身份、条目数与累计
字节均受硬上限约束；reader 按记录 visitor 流式读取，不收集整包业务记录。

### 7.4 Checkpoint 与锚点的交叉证明

Recovery Pack 只保存连续 `(commit_seq, canonical durable-record bytes)`，不理解业务 JSON
语义；Engine 负责业务记录 canonical 顺序与 Checkpoint 对照。全库 Checkpoint 的安全顺序是：

1. 完成并验证 storage durable checkpoint；
2. 从旧 pack + WAL tail 顺序生成新 pack，并对 pack 做完整回读；
3. 将 pack 中每条 durable record 与 storage snapshot 做交叉证明，验证 `1..D` 连续；
4. 原子切换到 WAL Manifest v3 的 retention anchor，锚定提交 `D`、provider 标识、文件路径、
   格式版本、字节数、摘要、首末提交、记录数与 provider descriptor；
5. 最后才物理回收旧 pack 与不再保留的 WAL 段。

锚点提交为 `D` 时，保留的 WAL 必须从 `D + 1` 连续开始并在 retained 集合上重建摘要链；空
tail 的恢复 head 仍为 `D`。只有全库 Checkpoint 目标等于当前 WAL/State head 时才能推进锚点；
范围 Checkpoint、ANN/全文水位或内存 State 都不能作为回收依据。启动证明把 pack 前缀与 WAL
tail 的实际分配统一计入 `proof_budget_bytes`，先完整校验活动 pack，再协调未引用 pack/WAL
孤儿；删除或目录同步失败只形成可观测物理债务。`verify` 重建 pack + tail 的完整业务状态，
备份固定并强摘要复制活动 pack 与 retained WAL，目标发布前再次证明 `1..H` 连续。

```mermaid
flowchart LR
  C["逻辑提交 / WAL v2 frame"] --> S["完整帧 + commit marker 同步"]
  S --> P["storage prepare / publish"]
  P --> D["active delta / frozen Run"]
  D --> CP["全局 Checkpoint：Base + Manifest"]
  CP --> OLD["旧 pack + WAL tail"]
  OLD --> NEW["新 Recovery Pack + 完整回读"]
  NEW --> X["逐记录与 storage snapshot 交叉证明"]
  X --> A["WAL Manifest v3 retention anchor 原子切换"]
  A --> R["旧 pack / WAL 物理回收"]
  S --> B["备份：固定提交锁 + 连续 WAL + maintenance lease"]
  B --> V["verify-backup：只读 file-integrity"]
  B --> SEED["replica-seed / ReplicationSeed"]
  SEED --> RO["只读副本 / 受管 generation"]
  CP -.-> V
  R -.-> DB[("物理债务 / quarantine")]
```

---

## 8. 复制、只读副本与 Retention

### 8.1 复制协议与数据包

`crates/replication-api` 定义安全核心，避免传输和 HTTP 实现决定数据库协议语义。格式版本为
v1，`LineageId`、`SourceId` 与 `ReplicaId` 为长度有界、字符集受限的稳定标识。初始
`ReplicationSeed` 绑定 lineage、source、非零 term、base commit sequence 与备份 Manifest
摘要；`ReplicationBatch` 绑定格式版本、lineage/source/term、seed 摘要、首末提交、记录数、
前包摘要、payload 字节/摘要、页表与包摘要。每页记录序号、提交范围、编码偏移/字节、解码
字节、`Raw` / `AdaptiveLz4Fast` / `AdaptiveZstdLevel1` 与解码 CRC；页表必须按序覆盖提交与
payload 偏移，包摘要必须与 canonical digest 一致。

协议上限包括最多 1,048,576 页、单记录 64 MiB、单页 64 MiB + 16 字节；所有长度使用 checked
算术。`PackageSource`、`PackageSink` 与 `ResumablePackageSink` 提供读取页、安装包和断点续传
边界；本地 spool 使用私有暂存、payload/Manifest/目录同步、no-replace 发布与严格 reader。
续传以已验证页账本记录进度，重复与乱序页不能越权推进安装状态；term 转换与 fencing 状态
（`ReplicationTermTransition`、source/receiver state）约束旧源继续提交或旧包覆盖新代。

### 8.2 只读副本与受管 generation

只读副本从经过验证的初始物理快照种子建立：`replica-seed` 完整校验源 inventory 与文件摘要，
拒绝嵌套、已存在或损坏目标，目标文件与 Manifest 逐字节一致，并可再次执行 backup verify、
Database verify 与只读查询。只读角色下，空目录打开在任何目录项、`LOCK` 或 WAL 创建前失败；
公开提交、Checkpoint、索引维护与 HTTP 写入均被拒绝，后者返回 HTTP 409 且 `retryable=false`；
拒绝前后 WAL head、段 ID、当前 WAL 字节与可见对象不应改变。服务不启动后台索引维护 tick。

受管副本以不可变 generation 和原子 `REPLICA-CURRENT` 发布。在线切换将发布权与服务权分开：
`REPLICA-LOCK` 是安装/发布锁，`REPLICA-SERVICE-LOCK` 是稳定 inode 的服务互斥锁。installer
可以在服务读取旧 generation 时构建、验证并原子发布新 CURRENT；服务按有界间隔观察 CURRENT，
一次读取只会得到完整旧值或完整新值，并验证 generation 名称、Manifest、完整文件 inventory/
BLAKE3、receiver envelope、lineage/source/seed/term 与数据库 verify 提交序列。候选要么与当前
完全相同，要么 parent digest 等于当前摘要、receiver head 与 revision 严格增加、身份与 term
一致；回退、旁支、身份漂移或损坏保留旧活动 generation 并让 readiness 反映刷新错误。每个
查询请求绑定一个 generation lease，不允许跨代读取。

旧 generation 的回收由受管清单与引用/租约控制；服务只读 CURRENT 与不可变代际，绝不清理
staging、改写 generation 或推断目录中的最大 head。安装器仍是 CURRENT 的唯一 writer。
`verify`/scrub 对文件与清单链做完整检查，missing/corrupt 旧代不能被误当作可回收空目录。

### 8.3 外部栅栏与人工晋升

`PromotionAuthority`、`ReplicationPromotionChallenge`、`ReplicationPromotionAuthorization` 与
`ReplicationPromotionRecord` 构成带版本的人工晋升内核：challenge/authorization/record 绑定旧
generation/receiver、新 seed、authority、decision、单调 fence token、授权窗口与外部证据。
晋升不是本地程序凭状态自行决定的主从切换；它要求外部 authority 的显式授权，并保持 lineage、
term、摘要链与接收端 head 的连续性。

当前实现只覆盖受外部授权保护的人工晋升路径。它不提供自动故障检测、自动选主、quorum、共识、
同步复制或零 RPO 声明；部署级外部栅栏、旧主隔离、双主防护与完整故障矩阵仍是开放门禁。复制
包、只读副本与晋升验证中的本地成功结果，不能替代跨主机部署认证。

### 8.4 Retention 提供方与原子 worker

`crates/retention-api` 定义提供方能力集合（到期计划、Artifact/Chunk/Evidence/Claim 反向查询、
持久代际与完整 scrub）、格式版本、generation descriptor、绑定权威前缀的 `RetentionAuthorityBinding`、
水位、候选、反向依赖、内存估算与验证报告。`production_ready()` 明确要求提供方同时具备
`PersistentGeneration` 与 `FullArtifactScrub`；仅内存 oracle 不具备生产就绪能力。
`retention-catalog`、`retention-runtime` 与 `retention-paged` 提供目录、代际激活/回收、运行时
活动提供方与有界分页；provider unavailable、opening、fenced 或水位滞后时失败关闭，不回退
扫描 Engine State。

Artifact Retention worker 在固定 durable head 上选择候选与依赖：候选按
`(retention_until, artifact_id)` 严格排序并排除 legal hold；依赖按类型与完整 ID 稳定排序。
`ApplyArtifactRetention` 用一帧 WAL、一个 Storage `MutationBatch` 与一个 commit sequence 同时
提交 Artifact tombstone、全部 Chunk tombstone、Claim Expired 新版本与 versioned Deletion
Intent。写入前先在私有 mutation vector 中验证全部 predecessor，再整体追加；超过代际单提交
或 64 MiB 操作/WAL 边界时记为 dependency-limit skip，而不是拆成不原子提交。管理入口要求独立
的清理权限，writer 能力不隐含管理权限。

存储内核在这里提供的是物理物化与证明边界：Retention 负责选择与业务删除意图，存储负责按
commit 序列持久化 tombstone、维护依赖与回收引用；六个物理域的完整清理证明、外部留存/法定
保留协调与生产认证仍在推进中。

---

## 9. 显式加密存储与资源治理

### 9.1 有界 AEAD 对象帧

`crates/envelope-crypto` 把加密对象定义为**单个不可变对象**的有界 AEAD 帧流，而不是一个
数据库级开关。格式使用 magic `CGVENC01`、格式版本 1、AES-256-GCM；单个独立认证帧的明文
上限为 1 MiB，封口帧额外开销为 8 字节帧头与 16 字节 tag。对象头绑定 `ObjectIdentity`：
数据库 ID、security domain、object ID、generation 与 `ObjectKind`（Wal、Storage、Delta、Index、
Backup、RecoveryPack、Scratch、Control、Replication）。头部最大长度受 key ID 256 字节与
wrapped key 6,144 字节限制；`KMS_CONTEXT_BYTES` 生成稳定的外部 KMS 上下文，KMS 适配器不得
省略字段。

数据密钥由 `KeyProvider` 生成/包装/解包，调用方必须在解包前提供独立期望的对象身份；AEAD
认证单个现存帧并不能检测“缺少最后一帧”，因此对象所有者还必须提交并验证预期帧数与对象
摘要。发生截断、崩溃或截断尾部后，WAL/对象所有者必须轮换对象密钥并重新开始，不能重用旧
sealer。AWS KMS 适配器（可选 feature）以超时范围 100 毫秒～30 秒调用外部 KMS，错误分类不暴露密钥、
KMS 响应或明文。

### 9.2 加密数据库配置与密钥依赖

加密数据库 profile（`DatabaseEncryptionConfig`）显式绑定数据库 ID、security domain、active
key ID 与历史 key ID 列表；历史 key ID 上限 16，加密数据库注册表最多 32 个条目。加密实例
为 storage、WAL、索引、语义层、memory 与 replication 维护分离的加密路径与对象身份，不把
查询租户当作物理安全域。`storage-local` 提供加密只读打开、加密可写打开、加密 Manifest/
文件清单、存储备份视图、密钥依赖快照、再加密进度与 retirement readiness 等显式接口；加密
维护路径拒绝走明文 checkpoint、压缩或回收捷径。

密钥依赖审计记录对象/代际与 key ID 的关系，为轮换与 retire 提供依据；`StorageReencryptionProgress`
报告进度与剩余依赖，只有依赖满足退出门槛时才可判定 retirement ready。当前完整加密复制
（inventory/retention/ack/reclaim）、加密删除证明、备份密钥托管与 KMS 运维边界仍属于
Partial；单对象帧与部分数据库路径通过并不等于整个加密生命周期完成。

### 9.3 父子内存账本与 RAII 预算

`crates/resource-governor` 的 `SharedMemoryBudget` 为进程建立 retained-memory 父池，子预算
（查询结果、查询 wire、有序身份、memory consolidation、页编解码 session、索引 artifact/load、
分页向量/全文查询、行组缓存、metadata scan、源缓冲、编码缓冲与 scratch 等）不能超过父池。
默认进程 retained-memory 硬上限为 4 GiB；部分子池默认 256 MiB 或 512 MiB 等，且配置校验要求
每个子上限不超过父上限。预留以 RAII 许可表示，drop 时归还；拒绝在扩容前发生，避免先把内存
分配到一半再报错。

存储路径会把行组缓存、lazy decode、lazy extent、source buffer、encode buffered/scratch 与
metadata scan 分别记入预算并暴露 usage/peak/rejection 指标；缓存、统计与 memtable 的保留内存
还受对应 provider 硬上限约束。这里的“内存”是显式授予与记账的 retained 内存，不声称等于
分配器 RSS 或整个进程的物理常驻集；全流水线内存与 cgroup 约束仍是发布门禁。

### 9.4 设备 I/O、容量预留与同步屏障

`DeviceIoGovernor` 按物理设备标签进行准入、排队与公平调度，默认最多 4 个在途操作、4 MiB
在途字节、单请求最大 1 MiB、队列 4,096 项、默认准入等待 30 秒、deadline slack 5 毫秒。
I/O 类权重默认 `CommitRecovery = 8`、`Interactive = 4`、`Maintenance = 2`、`Bulk = 1`；
提交与恢复、前台查询、后台维护与批量任务共享设备时，提交/恢复拥有更高调度权重。所有准入
期限从进入 acquire 时计算，不是只计算排队时间，也不把系统调用服务时间算作等待超时。

容量治理为设备/目录维护紧急保留，WAL 默认 1 GiB，存储与恢复包/备份也有各自非零保留配置；
输出容量计划在实际创建/扩展前检查剩余空间与在途容量，避免挤占恢复所需的紧急余量。同步
屏障 `DurabilityBarrier` 支持最多 4,096 份文件和 8 个参与者的分组等待，并受资源与期限约束。
治理层完成只表示软件准入、调用返回与计数释放；它不证明设备缓存已清空、介质已持久或掉电
安全。

---

## 10. 测试支撑与当前边界

### 10.1 测试与故障注入

存储内核的验证以行为与故障分支为中心，而不是只覆盖正常路径：

- **WAL**：v1/v2 头、CRC、序列、链摘要、Manifest 版本、封口、轮转、非法覆盖、删失文件、
  只读检查、可截断与不可截断尾部、`WAL_LEGACY_TAIL_AMBIGUOUS` 与恢复副作用边界。
- **存储**：Base/Run 格式与 CRC/摘要损坏、未知列/codec、覆盖缺口、MVCC 顺序、延迟物化、
  页压缩膨胀、缓存预算、Point/scan 边界、reader lease、quarantine/purge、范围水位与发布
  故障点（含 `FaultController` 控制的 Error/Panic 分支）。
- **恢复包与锚点**：格式边界、所有 header/payload 校验、压缩回退、发布故障点的 Error/Panic
  与有效重试，以及 WAL 锚点切换时只允许完整旧根或完整新根的矩阵。
- **备份**：清单损坏/路径穿越/重复 key/超限、复制与目录同步故障、固定 snapshot 的 WAL 验证、
  目标 WAL 字节与旧格式 fixture、备份权限与只读校验。
- **复制与副本**：seed/包/页覆盖与摘要、断点续传、重复/乱序/损坏包、term/fencing、只读写
  栅栏前后 WAL 字节不变、在线 generation 切换、旧代回收与完整 verify。
- **加密与治理**：帧/头/身份绑定与截断、密钥依赖、发布路径 permit、父子内存拒绝、
  设备队列/deadline、容量预留、同步屏障与指标归零。

故障注入与进程退出测试能暴露协议错误与锁/发布顺序问题，但它们是可控的软件模拟，不是硬件
断电或控制器缓存重排。测试结果还依赖具体源码、程序、输入、文件系统与命令，不能把局部组件
测试通过重复累加为全产品认证。

### 10.2 当前状态

项目处于 **Production Preview**。按 `README.md` 与需求追踪矩阵，存储引擎（WAL / columnar /
MVCC / compaction / backup）与加密、留存、复制均标为 **Partial**：

- **已实现并有本地验证**：分段 WAL v2 与恢复、Columnar Base v3/Delta Run v1/Manifest v4/v5、
  固定快照与有界读取、Checkpoint/压缩/回收、物理备份与只读 verify、Recovery Pack 与 v3
  锚点、只读副本写栅栏与受管 generation 在线切换、可续传复制包与外部授权人工晋升、基础
  Retention 提供方/worker、显式加密帧与加密存储/WAL 路径、资源治理器。
- **范围明确但尚未完整**：加密复制的完整清单/留存/确认/回收、完整 Retention 六域物理证明、
  外部备份/法定保留/对象存储证明、KMS 运维与密钥托管边界、自动故障检测/选主/同步 RPO 与
  高可用。
- **边界声明**：本地虚拟盘或持久 ext4 的结果只证明文件系统功能闭环，不等于物理 HDD/SSD
  cold/warm 性能或真实掉电恢复认证；当前验证记录中的主机与架构也不能自动代表原生 ARM64
  或跨架构交付。

### 10.3 开放门禁与集成建议

在将存储内核用于生产前，仍应逐项核对以下开放门禁：

1. **物理介质与故障矩阵**：指定 CMR/SMR HDD、真实断电/写回错误/ENOSPC、控制器缓存与长稳
   测试；当前虚拟设备、热缓存与注入故障不替代这些证据。
2. **架构与构建矩阵**：x86-64 与原生 ARM64 的相同测试、生产构建、交叉格式读写与性能结果；
   旧源码或模拟器结果不替代当前源码的原生运行证据。
3. **时间与规模**：24 小时、7 天与 30 天长稳；cgroup 1/2/4 GiB、整进程内存、备份/Checkpoint/
   压缩与前台查询并发时的延迟和内存上限。
4. **加密与留存闭环**：完整加密复制/留存/删除回收、KMS 故障与轮换、密钥依赖清理、外部
   删除证明、法定保留与外部持有引用。
5. **复制与高可用**：部署级外部栅栏、旧主隔离、双主防护、自动故障检测/选主、quorum、
   同步复制与 RPO/RTO 声明；受外部授权的人工晋升不等于自动高可用。
6. **运维边界**：`verify-backup` 仅文件完整性、备份不是全 Engine 单遍流式、无加密/删除/
   外部对象证明时不得宣称完整恢复；`io_uring` 或 Direct I/O 未作为默认启用项。

集成时应坚持：让 WAL 完成持久同步后再发布存储；用固定 `CommitSeq` 驱动读取与备份；把
Checkpoint 与 WAL 锚点视为需要交叉证明的独立提交；把回收拆成逻辑解除引用、quarantine 与
物理删除；对加密与容量预算走真实准入路径；并以第 10.2 节的 **Partial** 状态而不是局部
测试通过来界定对外承诺。

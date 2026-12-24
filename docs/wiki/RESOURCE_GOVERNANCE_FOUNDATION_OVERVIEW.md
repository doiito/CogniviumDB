# CogniviumDB 资源治理与基础层技术文档

> **简体中文** · [**English**](RESOURCE_GOVERNANCE_FOUNDATION_OVERVIEW.en.md)
>
> 可配合 [架构设计概览](ARCHITECTURE_OVERVIEW.md)、[Engine 技术文档](ENGINE_OVERVIEW.md)、
> [检索与图层技术文档](RETRIEVAL_LAYER_OVERVIEW.md)、
> [语义与治理层技术文档](SEMANTIC_GOVERNANCE_OVERVIEW.md) 与
> [存储内核层技术文档](STORAGE_KERNEL_OVERVIEW.md) 阅读。本文聚焦跨层的资源治理与基础层：
> 资源治理器（`crates/resource-governor`）、通用契约（`crates/common`）、领域类型与标量
> （`crates/types`、`crates/scalar`）、区间与统计（`crates/interval`、
> `crates/ordered-statistics`、`crates/integer-codec`）、图与成员基础（`crates/graph-topology`、
> `crates/membership`）、持久与认证映射（`crates/persistent-map`、`crates/authenticated-map`）、
> 外部排序与完整性（`crates/external-sort`、`crates/integrity-tree`、`crates/page-codec`）以及
> 宿主边界工具（`crates/file-lock`、`crates/private-file`、`crates/strict-json`、
> `crates/process-allocator` 等）。项目整体处于 **Production Preview**，这些基础组件为上层提供
> 合同、账本与算法内核，但不会把局部组件验证累加为全产品生产认证；当前状态与开放门禁见第 10 节。

---

## 1. 资源治理与基础层的定位与边界

### 1.1 在架构中的位置

CogniviumDB 采用端口—适配器与唯一组合根结构。资源治理与基础层位于所有业务层之下、
存储与检索内核之侧，提供三类横向能力：

- **资源治理**：把 retained memory、设备 I/O 与设备容量变成可准入、可计量、可撤销的许可，
  并让这些许可沿调用路径传播，而不是停留在配置字段里。
- **基础契约**：统一稳定错误、单调 deadline、摘要、预算、发布围栏、范围水位、读取观察器、
  流式完整性工具与独占门等语义，避免每个组件各自发明错误码或生命周期规则。
- **算法与格式内核**：提供类型化标识、精确标量排序、区间索引、加权有序统计、图拓扑、
  成员过滤器、持久/认证映射、外部排序、完整性树、页与整数编解码等可独立测试的基础设施。

这一层不理解租户策略、Claim 语义、检索排序或业务恢复流程。它接收调用方给出的上限、
deadline、预算、身份与数据形状，输出准入结果、许可对象、稳定错误、规范化格式或带摘要的
物化结果。

### 1.2 主要职责

- **父子 retained-memory 账本**：`SharedMemoryBudget` 维护进程根与子池的保留内存账本，
  每个预留以 RAII token 记账并在 drop 时沿祖先链释放；`SharedResourceBudget` 把候选数、
  I/O 字节与 deadline 组合为可共享、可收紧、带契约围栏的工作预算。
- **设备 I/O 准入**：`DeviceIoGovernor` 按设备身份维护 in-flight 操作数、in-flight 字节、
  单请求上限、有界等待队列与按 class 的权重；调度器在同 class 的 workload FIFO 上叠加
  deadline 提升与 slack 窗口，并通过 RAII permit、操作作用域和流式包装器传播期限。
- **容量与耐久辅助**：文件系统容量单样本观察、紧急保留与容量预留、`DurabilityBarrier`
  受账本约束的并发文件同步、粘性 `RecoveryFence` 发布围栏，以及目录批处理与清理模块。
- **通用错误与时间语义**：`StableError` 提供 `code`、`message`、`retryable` 三元稳定错误；
  `Deadline` 维护单调绝对终点；`stable_io_error` 保留组件错误并只把瞬时 OS I/O 错误标记为
  可重试。
- **数据与结构基础**：精确十进制 `OrderedNumber` / `OrderedScalar`、半开区间
  `IntervalIndex`、带权重前缀和 `WeightedIndex`、CSR/CSC 拓扑、版本化成员过滤器、
  预算化持久 AVL 映射与认证 KV 映射。
- **有界物化与校验**：受治理的外部排序、分块 Merkle 完整性树、版本化页编解码与整数列
  编解码、严格 JSON 解析、私有文件读取、受治理目录批处理与进程分配器构建标识。

### 1.3 明确边界

- **不是分配器 RSS 或 cgroup 内存认证**：`SharedMemoryBudget` 记的是调用方声明并预留的
  retained allocation 费用，不观察 malloc 元数据、分配器碎片、线程栈、内核页缓存或 cgroup
  实际占用；它不能替代进程级内存上限与 cgroup 验收。
- **不是设备 SLA 或硬件认证**：I/O 调度器、deadline 提升和容量预留提供协议与软件边界；
  现有消融与虚拟盘记录不能替代真实机械 HDD、冷缓存、队列深度 1/2/4、控制器写回或原生
  ARM64 证据。
- **不是容量配额或空间保留**：`filesystem_capacity` 是一次 `statvfs` 观察；
  `DeviceCapacityGovernor` 只依据最近样本和活动预留做准入，不保证采样间隔内其他写入者、
  突发或不可中断内核 I/O 不会耗尽磁盘。
- **不是凭据或权限系统**：`private-file` 校验私有普通文件身份与有界读取，`file-lock` 持有
  OS 文件锁，但权限、鉴权、租户隔离与策略判定仍由上层安全层负责。
- **不是业务权威或安全审计**：`membership` 允许假阳性、不允许假阴性，永远不是权威存储；
  `authenticated-map` 只认证调用方提供可信根下的不可变值，不建立“哪个根是当前根”，也不
  认证用户；严格 JSON 与私有文件校验不替代完整安全审计。
- **不是默认高性能承诺**：整数 SIMD 后端、压缩 codec、I/O 快路径与外部排序压缩都受显式
  门禁约束；未经原生验收的候选不会被默认启用。

### 1.4 设计取向

- **预算随路径走**：内存、I/O、候选数、字节数、deadline 与操作数进入真实准入路径；
  预留失败返回稳定错误码，不静默降级或扩大上限。
- **RAII 与失败关闭**：预留在 drop 时释放，未完成的发布或 I/O 尝试在 drop 时把恢复围栏
  永久置为需要恢复；未知算法、未知 codec、非法边界与非规范字段一律拒绝。
- **累计而非可续期**：deadline 使用单调 `Instant`，收紧只能取更早终点；共享工作预算克隆
  共享同一账户，不允许回调把剩余额度或期限调大。
- **可移植格式与显式版本**：CRC 使用 IEEE 格式并保留 portable 权威；codec、codec registry、
  integrity 算法、成员过滤器与认证映射节点都有版本化 key、保留内置 ID 空间和规范编码。
- **观测与计量分离**：计数器与快照用于说明准入、失败、压力与内存峰值，但快照不当作锁；
  内存与 I/O 的“已付账”口径与分配器/RSS/物理设备口径分开陈述。

---

## 2. 代码结构与模块地图

### 2.1 Crate 分层

基础层由一组职责单一、可独立测试的 crate 构成，Engine 与各上层是主要组合根。

| 模块 | 路径 | 主要职责 |
|---|---|---|
| 资源治理器 | `crates/resource-governor` | `ResourceGovernor`、`DeviceIoGovernor`、`IoContext`、容量准入、耐久屏障、流式 I/O 与目录治理 |
| 通用契约 | `crates/common` | `StableError`、`Deadline`、`Digest`、`SharedMemoryBudget`、`ResourceBudget`、发布围栏、观察器、流与位置 I/O 工具、有界缓存 |
| 领域类型 | `crates/types` | `TenantId` / `ResourceId` / `IndexId` / `ProviderId` 字符串标识与长度校验 |
| 精确标量 | `crates/scalar` | 任意精度十进制 `OrderedNumber`、`OrderedScalar`、前缀上界计算 |
| 区间与有序统计 | `crates/interval`、`crates/ordered-statistics` | 半开区间 AVL 索引、按 key 的加权前缀和与准备/提交式更新 |
| 整数编解码 | `crates/integer-codec` | 版本化整数列格式、FOR bitpack 内置 codec、可移植/硬件内核策略 |
| 图拓扑 | `crates/graph-topology` | 按边 ID 规范化的 CSR/CSC、u64 与紧凑 u32 偏移、邻接构造与一致性验证 |
| 成员关系 | `crates/membership` | 版本文档封套、完整 key 指纹、`BlockedBloom12` 与算法注册表 |
| 持久映射 | `crates/persistent-map` | 受父子内存账本约束的不可变 AVL 映射，根克隆共享节点 |
| 认证映射 | `crates/authenticated-map` | BLAKE3 认证 KV 树、证明、批量读取、准备式更新与受限节点源 SPI |
| 外部排序 | `crates/external-sort` | 计划与准入、run 格式、多路归并、scratch 命名空间与可选加密保护 |
| 完整性树 | `crates/integrity-tree` | 版本化分块 Merkle 树、resident/paged 读取、外部构建、范围证明与差异报告 |
| 页编解码 | `crates/page-codec` | 版本化页 codec 注册表、会话内存上界、runtime、编解码池与压缩探针 |
| 文件锁 | `crates/file-lock` | 拥有 OS 文件锁且 drop 时释放的 `OwnedFileLock` |
| 私有文件 | `crates/private-file` | 稳定私有普通文件身份校验、有界读取与原子替换配置 |
| 严格 JSON | `crates/strict-json` | 拒绝重复键、越界深度/节点/字节与尾随内容的解析 |
| 进程分配器 | `crates/process-allocator` | 构建标识、精确独立启动参数与 musl mimalloc 可选包装 |

### 2.2 依赖方向与公共契约

资源治理与基础层内部没有环形依赖：`common` 提供最底层的错误、时间、预算、摘要与 I/O
观察类型；算法 crate 依赖 `common` 的稳定错误与摘要；`resource-governor` 依赖 `common`
并在部分基础设施路径被外部排序、完整性树与存储内核复用；`page-codec` 与
`resource-governor` 共同承载存储与排序路径的会话内存和 I/O 治理。

```mermaid
flowchart TB
  subgraph GOV["资源治理"]
    RG["resource-governor<br/>ResourceGovernor / DeviceIoGovernor<br/>容量 / 耐久 / 流式 I/O / 目录"]
    PC["page-codec<br/>PageCodecRegistry / PageCodecRuntime<br/>编解码池 / 压缩探针"]
  end
  subgraph CONTRACT["通用契约 common"]
    ERR["StableError / Result / Deadline / Digest"]
    MEM["SharedMemoryBudget / MemoryReservation<br/>SharedResourceBudget / Retained"]
    FENCE["RecoveryFence / KeyRange / RangeWatermarks<br/>ReadOperationObserver / BoundedCache"]
    IO["positioned_io / stream_io / io_errors<br/>catalog_scan / checksum / ordinal_proof"]
  end
  subgraph DATA["数据与算法基础"]
    TY["types / scalar"]
    STAT["interval / ordered-statistics"]
    GRAPH["graph-topology / membership"]
    MAP["persistent-map / authenticated-map"]
    SORT["external-sort / integrity-tree / integer-codec"]
  end
  subgraph HOST["宿主与进程边界"]
    EDGE["file-lock / private-file / strict-json<br/>process-allocator / exclusive gate"]
  end
  CONTRACT --> GOV
  CONTRACT --> DATA
  CONTRACT --> HOST
  GOV --> SORT
  GOV --> HOST
  TY --> DATA
  DATA --> UP["Engine / 存储内核 / 检索与语义上层"]
  SORT --> UP
  HOST --> UP
```

### 2.3 Engine 集成点

- **组合根注入**：`src/engine.rs` 持有 `ResourceGovernor` 配置与实例；打开数据库时校验
  配置并绑定父内存账户，支持以 `with_device_io_and_parent_memory` 把数据库 retained memory
  子预算挂到调用方父账本上，拒绝超过父账本的上限。
- **设备策略一致性**：设备 I/O 配置参与配置摘要与快照；注入的 `DeviceIoGovernor` 必须与
  资源策略完全一致，否则返回 `RESOURCE_GOVERNOR_CONFIG`。
- **只读与专项路径**：只读副本打开、受治理快照、修复与加密数据库路径复用同一设备治理器、
  操作观察器与父内存账本，避免为每个子系统建立独立进程根。
- **错误映射**：上层配置文件、只读限制或预算失败在创建数据库目录前返回配置错误，
  防止非法资源上限留下半初始化目录。

---

## 3. 父子 retained-memory 账本、RAII 预算与错误模型

### 3.1 `SharedMemoryBudget` 与父子账本

`SharedMemoryBudget` 包装一个 `Arc<Budget>`，记录 `limit`、原子 `used`、单调 `peak`、
可选 `parent` 与可选预付所有权。

- **预留沿祖先链扣除**：`reserve(bytes)` 先向父账户预留，再在当前账户做
  `checked_add` 与上限比较；当前账户拒绝时回滚父账户的临时扣减。子账户上限之和可以大于
  父账户，以支持借用，但父账户始终是硬聚合边界。
- **释放沿祖先链退款**：`MemoryReservation` 在 drop 时沿当前账户与全部祖先原子减回，
  并把变化前的余额纳入峰值观察，避免并发增长丢失峰值。
- **观察接口**：`usage()` 返回 `{used, peak, limit}`；`available_bytes()` 只是当前最紧
  剩余额度的非预留观察，并发下会变化，权威判定仍以 `reserve` 为准。
- **账户关系**：`shares_account` 判断是否同一账本；`charges_to` 判断预留是否会实际借记
  某个祖先；`is_prepaid` / `prepaid_capacity` 区分赞助者已预付的账户链，预付链上不再按次
  借记赞助者。
- **`Retained<T>`**：在构造值前按“值本体 + 控制块 + 保守分配开销 + 调用方声明的堆字节”
  预留，构造失败或 unwind 自动释放；通过 `Deref` 暴露值，适合被 `Arc` 共享且需要随最后
  所有者释放的节点。

### 3.2 `MemoryReservation` 的所有权转移

`MemoryReservation` 不可克隆，只能随其所属分配共享所有权。它支持：

- `absorb` / `absorb_from`：把同一账户谱系下的另一笔预留并入当前 token，不重新预留，
  也不制造父账户短暂“已退款”窗口；失败时借用版本保持源 token 完整。
- `split_off`：从当前 token 切出指定字节的新 token，账本上总额不变。
- `into_prepaid_budget`：把已预付的费用转为子预算的赞助上限，供后续子会话共享而不重复
  扣减父账户。
- `metadata_heap_bytes`：该 token 本身不引入祖先堆分配。

这些操作让“先在父预算付费，再在构建阶段拆分或吸收费用”的路径可以保持账本守恒，而不必
引入新的预算框架。

### 3.3 `SharedResourceBudget` 与 `ResourceBudget`

`ResourceBudget` 是单次工作使用的可变预算：

- 字段为 `remaining_candidates`、`remaining_io_bytes` 与 `deadline`；
- `consume_candidates` / `consume_io` 先检查 deadline 再 checked 扣除；
- `ensure_candidates` / `ensure_io` 只做预检不消费，便于在执行完整计划前确认额度；
- `tighten_deadline` 只把期限收紧到更早者，不续期。

`SharedResourceBudget` 把该预算放入 `Arc<Account>`，在创建时向内存账本预留账户本体，
使用 `try_lock` 获取状态：忙时返回可重试的 `RESOURCE_BUDGET_BUSY`，锁中毒返回
`RESOURCE_BUDGET_POISONED`。`with_budget` 在回调前后比较快照，若候选数、I/O 字节或
deadline 被增大/延长，就把账户永久标记为 fenced 并返回 `RESOURCE_BUDGET_CONTRACT`。
它检测的是可观察的额度增加，不是对原生插件的沙箱；受信回调仍应使用借来的 `&mut`
预算做消耗、检查与收紧。

### 3.4 `StableError`、`Deadline` 与预算错误

- **稳定错误**：`StableError { code, message, retryable }` 可序列化，所有组件以稳定
  `code` 区分配置错误、预算耗尽、deadline 过期、准入超时、契约违例、锁中毒与容量不足。
- **deadline 语义**：`Deadline::at` 保留已有单调终点；`after` 以当前 `Instant` 加时长；
  `unbounded` 仅用于没有调用方期限的同步生命周期工作，不应替代请求或后台任务期限；
  `remaining` 饱和到 `Duration::MAX`；`expires_within` 直接比较单调 `Instant` 与 slack；
  `check` 在已到期时返回 `DEADLINE_EXCEEDED`。
- **I/O 错误分类**：`stable_io_error` 遇到内嵌 `StableError` 时原样返回，不压平组件语义；
  在 Linux 上把 `ENOSPC` / `EDQUOT` 映射为可重试的 `DEVICE_CAPACITY_IO`；
  `WouldBlock`、`TimedOut`、`WriteZero` 标记可重试；权限、损坏等永久错误保持不可重试。
- **敏感值显示**：`Sensitive<T>` 的 `Debug` 只输出 `Sensitive([REDACTED])`，避免将凭据或
  密钥材料误写日志。

---

## 4. 设备 I/O 准入、公平调度与 deadline 传播

### 4.1 设备治理器与设备身份注册表

`ResourceGovernor` 聚合两个治理面：retained memory 与目录级设备 I/O。

- `ResourceGovernor::new(config)` 构造设备治理器与内存账本，并校验配置；
- `memory_pool(hard_bytes)` 为上层创建子池，要求子池上限位于 `1..=retained_memory_hard_bytes`；
- `snapshot()` 输出 `config_digest`（配置 JSON 规范化编码的 BLAKE3）、内存 `MemoryUsage`
  与 `DeviceIoSnapshot`；
- 配置默认 retained memory 为 4 GiB，各领域子帽包括 query result/wire 各 256 MiB、
  ordered identity 256 MiB、memory consolidation 512 MiB、page codec session 512 MiB、
  index artifact load 1 GiB+8 MiB、index provider 2 GiB、分页向量与全文查询各 256 MiB；
  所有子帽必须非零且不超过进程 retained 上限。

`DeviceIoRegistry` 以 `DeviceIdentity`（非空、最多 128 字节、无控制字符）索引
`DeviceIoGovernor`，默认最多 64 台、硬上限 4,096 台。同一设备身份在同一运行时只能使用
同一份 I/O 策略；不同策略复用同一身份会返回 `DEVICE_IO_CONFIG_CONFLICT`，达到容量上限返回
`DEVICE_IO_REGISTRY_LIMIT`。

### 4.2 I/O 分类、权重与硬限额

`IoGovernorConfig` 的默认值构成可运行基线：

| 参数 | 默认值 | 硬边界 |
|---|---|---|
| `device_label` | `database-root` | 非空、≤128 字节、无控制字符 |
| `max_inflight_operations` | 4 | 1..=1,024 |
| `max_inflight_bytes` | 4 MiB | 非零 |
| `max_request_bytes` | 1 MiB | 非零且 ≤ in-flight 字节 |
| `max_queued_operations` | 4,096 | 1..=1,000,000 |
| `default_wait_millis` | 30,000 | 1..=3,600,000 |
| `deadline_slack_millis` | 5 | 0..=60,000 |
| class 权重 | CommitRecovery 8 / Interactive 4 / Maintenance 2 / Bulk 1 | 均非零，总和 ≤4,096 |

配置校验还要求 `max_inflight_operations × max_request_bytes ≤ max_inflight_bytes`，确保每个
in-flight 槽位都有字节容量。请求区分：

- `IoClass`：提交恢复、交互、维护、批量四类；
- `WorkloadId`：同一 class 内的公平轮转单位；
- `IoRequestKind`：`Data` 必须带正字节数并区分读/写；`Metadata` 要求零字节且方向未分类；
- `IoDirection`：已分类的读、写或未分类方向。

### 4.3 排队、deadline 提升与公平选择

准入路径位于 `DeviceIoGovernor::acquire(request, deadline)` 与各默认等待入口：

- 无竞争且容量足够时走同锁直接准入，避免把轻载请求送入完整有序队列结构；
- 否则登记到有界 waiter 队列，由调度器按 class 权重选择槽位，同 class 内保持 workload
  FIFO，并结合最早绝对 deadline、可配置 slack 窗口与 eligible workload 轮转；
- 同一 workload 的后继即使 deadline 更短也不能越过 FIFO 队首；超时/取消可从有序索引中
  精确删除而不改变队首语义；过期队首只在触发清理时处理，避免热点路径重复扫描；
- 等待超时与准入超时产生稳定 `IO_ADMISSION_TIMEOUT`（可重试），原始请求的 deadline 在
  队列等待与服务窗口之间传播，`deadline_slack` 决定何时允许更紧急 workload 越过普通轮转；
- 入队后未获准、交付前过期、已完成与失败等状态分别计量，避免只统计已在执行的请求。

```mermaid
flowchart LR
  OP["上层操作"] --> CTX["IoContext::enter<br/>class + workload"]
  CTX --> REQ["IoRequest<br/>Data/Metadata · Read/Write · bytes"]
  REQ --> ADM{"DeviceIoGovernor::acquire"}
  ADM -->|"无等待者且容量足够"| FAST["同锁直接准入"]
  ADM -->|"需要排队"| Q["有界 waiter 队列<br/>class 权重 · workload FIFO"]
  Q --> SEL["调度器选择<br/>deadline 提升 · slack 窗口"]
  SEL --> PERMIT["IoPermit / 操作作用域"]
  FAST --> PERMIT
  PERMIT --> STREAM["GovernedReader / GovernedWriter<br/>目录批处理 · 元数据操作"]
  STREAM --> DEV["底层文件 I/O"]
  DEV --> REL["完成或失败后释放<br/>in-flight 操作与字节"]
  REL --> SNAP["设备 / 操作观察器快照"]
```

### 4.4 作用域、操作观察与流式 I/O 包装

- **线程内上下文**：`IoContext::enter` 把 `{class, workload}` 压入线程局部栈并返回非 `Send`
  guard；正常返回、unwind、乱序 drop 都恢复此前上下文，栈溢出借出状态返回
  `IO_CONTEXT_STATE`。`current_io_context_or` 允许调用方提供回退上下文。
- **操作观察器**：`DeviceIoOperationLimits` 以 `maximum_admitted_data_bytes` 与
  `maximum_metadata_operations` 约束一次请求级操作，`DeviceIoOperationObserver` 产生
  `DeviceIoOperationReceipt`；`OPERATION_OBSERVER_MEMORY_BYTES` 让观察器本体也进入父内存
  账本。作用域结束后可 seal 并核对前后回执一致。
- **流式包装**：`crates/resource-governor/src/stream_io.rs` 提供 `GovernedReader` /
  `GovernedWriter`，按 `max_request_bytes` 分窗准入，真实读写完成量分别计入 data/metadata；
  `read_exact`、`write_all`、`write_all_vectored` 与元数据操作助手在 deadline 与字节帽下
  重试短写/EINTR 并返回稳定错误。
- **目录与清理**：`governed_directory` 以固定 64 条批大小、4096 字节路径上限、255 字节名
  上限和保守内存报价遍历目录；`directory_cleanup` 与 `tree_cleanup` 提供有界删除与清理
  事件，要求调用方持有命名空间校验与独占变更权。

### 4.5 `IoContext` 传播与耐久屏障

`DurabilityBarrier` 把多个已打开文件的同步纳入同一 I/O 与内存账本：

- 配置 `maximum_participants` 限制在 1..=8，`MAX_SYNC_FILES = 4,096` 限制一次屏障文件数；
- `required_memory_bytes` 按参与者数计算工作线程栈与固定控制开销，并在启动任何同步前从
  调用方内存账本预留；
- `sync_files` 捕获调用方的写操作许可，校验写准入与 deadline，按参与者在
  `FileSyncBackend` 上执行 `sync_all`，通过 `SyncBarrierReceipt` 返回已同步文件数、参与者
  数与受治理内存计费；
- 后端可注入，默认 `BlockingFileSync` 直接调用 `File::sync_all`；`Ok` 明确表示该文件已同步
  完成，排队或仅提交不算完成。

---

## 5. 容量观察、紧急保留与发布准入

### 5.1 文件系统容量观察

`filesystem_capacity(path)` 每次通过 `statvfs` 读取写者可见的空闲块数 `f_bavail` 与分配
单位 `f_frsize`，用 checked 乘法计算 `available_bytes`，返回 `{available_bytes,
allocation_unit_bytes}`。规则包括：

- 分配单位为 0 或字节乘法溢出返回非重试的 `DEVICE_CAPACITY_OBSERVATION`；
- 剩余空间合法为 0 时返回 0，是否允许写入由上层容量预留与紧急保留决定；
- 每次调用都重新采样，不缓存旧样本、不把两次调用结果必须相等当作文件系统不变量；
- 调用方必须先把路径绑定到已校验的设备身份；该观察不是配额，也不承诺后续样本相同。

### 5.2 设备容量准入与紧急保留

`DeviceCapacityGovernor`（通过设备治理器暴露）在写入或发布前依据一次样本执行准入：

- 计算 `reserved_bytes + requested_bytes + emergency_reserve_bytes`，要求不超过
  `available_bytes`；不足或溢出时拒绝并返回可重试的 `DEVICE_CAPACITY`；
- 请求字节必须非零；准入成功后分配 `DeviceCapacityPermit`，drop 时将预留归零，
  `reserved_bytes` 与 `peak_reserved_bytes` 记录活动与历史峰值；
- `DeviceCapacitySnapshot` 同时记录 `admissions`、`rejections`、`observations`、
  `last_available_bytes`、`last_required_bytes`、`last_emergency_reserve_bytes`、
  `last_headroom_bytes` 与 `low_headroom_admissions`；
- `DeviceCapacityPressure` 区分 `Unknown`、`Normal`、`Low` 与 `Rejected`：当扣除已预留、
  本次请求与紧急保留后的余量小于本次请求时，准入仍成功但标记 `Low`，表示同一观察不能
  再覆盖另一笔等额请求。

紧急保留是同一设备上多个受治理写入者之间的保守间隔，不是文件系统级预留；外部进程、
采样间隔内突发和内核延迟写回仍可能改变可用空间。

### 5.3 发布围栏与恢复状态

`crates/common/src/publication.rs` 提供粘性恢复围栏，用于外部串行化的持久指针发布：

- `RecoveryFence::begin()` 开启标准三阶段发布：`PointerReplace` → `DirectorySync` →
  `MemoryInstall`；阶段顺序在 API 中强制，只有完成 `memory_install` 后显式 `complete()`
  才视为健康；
- `begin_io(phase)` 允许调用方自行编排其他协议，支持 `DataWrite`、`DataSync`、
  `RotationRead`、`FileCreate`、`FileSync`、`RecoverySync` 等阶段；
- 未完整完成的尝试在 drop 时记录首个失败阶段并永久置为不健康；后续发布或 I/O 返回
  `RECOVERY_REQUIRED`，直到上层完成恢复；成功完成不会清除旧围栏；
- 该围栏不拥有发布锁，也不代替事务或目录同步协议；调用方必须在指针替换、目录同步与
  内存安装期间持有串行化锁。

### 5.4 指标与可观测性

资源治理快照将配置摘要、内存使用与设备 I/O 观测放在同一结构中：

- 内存侧暴露 `used`、`peak`、`limit`，并与父账本口径一致；
- 设备侧暴露各 class 的等待、准入、完成、失败、取消、字节、deadline 提升与 timeout
  计数，以及 in-flight 操作/字节和队列深度；
- 操作观察器提供本次已准入数据字节、元数据操作数与读/写/未分类完成字节；
- 容量侧暴露单样本结果与压力分类；这些快照是诊断与验收输入，不是锁或后续准入的保证。

---

## 6. 基础类型、标量、区间与有序统计

### 6.1 标识符与领域类型

`crates/types` 用宏生成 `TenantId`、`ResourceId`、`IndexId`、`ProviderId` 等字符串标识：

- `parse` 拒绝空白或空串以及超过 4,096 字节的值，返回稳定 `INVALID_ID`；
- 标识实现 `Clone`、`Eq`、`Ord`、`Hash` 与 serde 序列化，适合作为映射键与规范排序键；
- `allocation_bytes` 暴露其自有堆字节，集合与分配器开销由持有层另行记账；
- `crates/types` 还提供与资源 ID 相关的既有对象引用解析助手，保持跨层 ID 语义一致。

### 6.2 标量与常量

`crates/scalar` 不依赖二进制浮点来做规范排序，而是保存精确十进制表示：

- `OrderedNumber` 由符号、有效数字串与指数三元组构成；`parse` 拒绝前导零、非法指数、
  多重小数点与空尾数，规范化时去除尾随零并调整指数；
- `Ord` 先比较数量级（有效数字长度加指数），再比较有效数字与符号，因此 `0.1`、`1e-1`
  等不同写法得到相同规范值与确定顺序；零统一规范为无符号 `0`；
- `OrderedScalar` 为数字与字符串的 tagged 枚举，`from_json` 只接受 JSON 数字与字符串，
  `allocation_bytes` 报告自有堆字节；
- `lexical_prefix_upper_bound` 计算给定 UTF-8 前缀的独占上界，跳过代理区间并在无法递增时
  返回 `None` 表示无上界；
- `common::database_format` 保存带 `format`、`wal` 与 `encryption` 字段的加密根魔数及
  版本解析，作为启动时格式识别的基础。

### 6.3 区间索引与加权有序统计

`crates/interval` 提供无 `unsafe` 的确定性 AVL 区间索引：

- 键为 `[start, end)` 半开区间，`end = None` 表示正无穷；树节点缓存 `max_end` 与子树
  高度以支持点查询剪枝；
- `IntervalIndex<V>` 支持插入、按起点删除、包含判定、`visit_point` 与全量访问，并提供
  `verify` 校验排序、高度、`max_end` 与子树计数；
- `crates/common` 的 `closed_ranges::peak_overlap` 在闭区间集合上计算最大重叠峰值，
  用于范围资源与冲突统计。

`crates/ordered-statistics::WeightedIndex<K>` 维护 key 到非零 `u64` 权重的有序映射：

- 每个子树缓存权重和与 key 数量，支持 `prefix_weight`（可选包含当前 key）与
  `range_weight` 的对数级查询；
- 权重为零的 key 会被移除，因此 `len` 表示存活 key 数；
- `prepare` 先对全部增量做归一化、溢出、下溢与重复 key 检查，生成 `PreparedUpdate`；
  `commit_prepared` 校验索引未变化后原子应用，`apply` 为便捷封装；序列化拒绝零权重与
  重复 key。

### 6.4 范围水位、目录扫描与有界缓存

- **范围水位**：`KeyRange<K>` 在构造时校验非空且递增；`WatermarkBand<K, V>` 视为未受信
  线格式，必须经 `RangeWatermarks::from_bands` 接受后才有效。覆盖必须首尾无界、相邻连续且
  水位不同，构造结果共享不可变 `Arc` 根并记录最小/最大水位；条目上限不是 key 自身堆内存
  或进程 RSS 的预算。
- **目录扫描**：`CatalogScanCursor` 表示进度而非变更权，`visit_window` 每次最多检查
  `MAX_CATALOG_SCAN_EXAMINED = 256` 项，接受游标 `after` 与上界 `upper`，校验目录实例与
  扫描上下文身份，并对 key/context 堆字节设 64 KiB 上限；延续游标转交的是已计费所有者。
- **有界缓存**：`BoundedCache<K, V>` 结合最大条目数与 `SharedMemoryBudget`；加载器声明的
  `heap_bytes` 覆盖结果自有堆与临时空间，缓存条目按保守的固定节点/条目开销预留；被外部
  `Arc<Cached<V>>` 固定的值在最后一个所有者释放前持续计费。使用统计包含命中、未命中、
  加载、加载错误、重复加载、驱逐与旁路计数。
- **有序指纹表**：`OrdinalProofTable` 按每页 4,096 项分页保存序号指纹，页面目录与条目在
  给定字节上限及父内存账本内分配，不保留原始 payload。

### 6.5 BLAKE3 摘要与校验和内核

- `Digest` 以 `{algorithm, value}` 表示带算法标识的十六进制摘要，内置 BLAKE3 构造与
  字节转换；配置解析可选用 `deny_unknown_fields` 的严格反序列化。
- `common::checksum` 实现格式稳定的 CRC-32/ISO-HDLC（非 CRC32C、非认证码）：
  `Crc32Mode` 支持 `Auto`、`Portable`、`Hardware` 并通过环境/CLI 解析；`Crc32Kernel`
  在存在硬件后端时先与 portable 权威做自检，失败在 `Auto` 下回退、在 `Hardware` 下返回
  `CRC32_SELF_CHECK_FAILED`；`hash(bytes)` 与增量 `Hasher` 共享同一内核。
- 存储与发布路径的 CRC 字段保持 IEEE 跨架构一致性，portable 实现作为格式权威。

---

## 7. 图拓扑、成员关系与持久/认证映射

### 7.1 CSR/CSC 拓扑表示

`crates/graph-topology` 提供确定性的压缩稀疏行/列表示：

- 输入为 `TopologyEdge<V, E>`，包含边 ID、源顶点与可选目标顶点；`destination = None`
  表示该边只参与出边方向；
- 构建时按边 ID 排序，再建立稳定顶点字典与边序，输出 `TopologyParts`：顶点数组、边数组、
  CSR 偏移与边序号、CSC 偏移与边序号；默认使用 64 位偏移，`compact` 子模块提供 32 位
  紧凑偏移；
- `CsrCscTopology` 支持 `build`、`from_parts`、`parts` / `into_parts`、顶点/边按 ordinal
  访问、按 ID 查找 `edge_by_id`、`outgoing` / `incoming` 邻接切片与 `verify` 一致性检查。

### 7.2 紧凑偏移、构造与验证

- 邻接构造使用“先计数、再前缀、再反向放置”的三段流程：复用偏移数组的尾部计数槽，
  逆序插入使每行边序号保持升序；
- 偏移与度数使用 checked 加法并转换到 `u32` 或 `u64`，溢出返回稳定 limit 错误，
  非法顶点 ordinal 或计数不一致返回 corrupt 错误；
- `from_parts` 重新校验偏移单调、边序号范围、源/目标 ordinal 与字典一致性，拒绝手工
  构造的越界、重复或截断结构；
- 该 crate 只保存拓扑，不定义图语义、遍历策略或权限；索引与图分析层在其上构建具体视图。

### 7.3 成员关系过滤器

`crates/membership` 提供版本化、可选的完整 key 成员过滤器：

- 封套固定 32 字节头与魔数 `CVMBFL01`，编码总长最多 `32 + 1 MiB`；字段包括算法 ID、
  算法版本、哈希 ID、key 数量与 body 字节数，保留字段必须为零，非法或非规范封套返回
  corrupt 错误；
- `Fingerprint::for_key` 使用固定域分隔的 BLAKE3 128 位指纹；注册算法必须确定性、
  不拒绝已插入 key，并按 `maximum` 在流式构建中控制自有/临时内存；
- 内置 `BlockedBloom12`：每 key 约 12 bit，64 字节块，8 条乘性盐生成掩码，查询在块内
  无分配探测；
- `FilterRegistry` 按 `(id, version)` 注册与查找算法，`FilterView` 校验封套与算法后再
  判断 `may_contain`；
- 过滤器永不作为权威存储：`false` 表示 key 一定不存在，`true` 只表示可能存在，命中后
  仍需权威点查。

### 7.4 持久不可变映射与认证映射

- **`PersistentMap<K, V>`**：以 `Arc<Retained<Node>>` 组成不可变 AVL 树，根克隆不复制
  key、value 或节点；每次插入/删除分配新路径节点并向共享内存账本预留，旧版本节点在最后
  引用释放时退款；提供首/尾、点查、floor、有序游标与基于 `(A, B)` 复合键的 floor 辅助。
- **`AuthenticatedMap`**：节点与 32 字节 key/摘要组成前缀压缩的认证 KV 树，节点魔数
  `CGAMAP01`，叶与分支使用 `cognivium.authenticated-map.node.v1` 域分隔哈希；分支记录
  首个差异位与左右子摘要，空根为固定域哈希；
  - 边界：单值最多 16 KiB，节点最大 43+16 KiB，证明最多 257 个节点，批量 key 最多
    4,096，拥有形工作集上限 128 KiB；
  - SPI：`NodeSource` 按节点或批量访问有界节点，必须执行字节上限与同一 deadline，
    不允许回退到无界存储读取；批量接口不允许退化为逐点读取；
  - 能力：`AuthenticatedProof` 验证路径证明与根绑定，`PreparedUpdate` 生成规范编码的新
    节点，`AuthenticatedValues` 支持受限批量读取与访问；
  - 安全前提：调用方必须从独立权威取得并围栏“当前根”，该内核不认证用户，也不判断哪个
    根应当生效。

---

## 8. 外部排序、完整性树、页编解码与可移植性

### 8.1 外部排序计划与运行时准入

`crates/external-sort` 把排序形式化为可审计的计划与资源收据：

- `SortPolicy` 默认 run 内存 8 MiB、每 run 最多 65,536 条、fan-in 16、初始 run 上限
  16,384、归并轮数上限 16、I/O 缓冲 256 KiB、run 块 256 KiB、压缩默认 Raw、
  scratch run 默认 Durable、输出批 256、重复策略 `Identical`；run 内存边界
  64 KiB..1 GiB，I/O 缓冲 4 KiB..8 MiB，run 块 16 KiB..1 MiB；
- `SourceShape` 声明记录数、key/value 总字节与最大单条字节；`SortPlan::build` 校验形状
  一致性，计算每 run 记录数、初始 run 数、归并轮数、编码字节、运行块数、 scratch 与
  最终输出上界、最大操作内存及命名空间对象数；
- `ExternalSortAdmissionPlan` 与 `ExternalSortRuntimeAdmission` 把计划绑定到
  `PageCodecRuntime`、父内存、设备 I/O 许可与容量收据，在创建工作区前完成准入；
- 小规模输入可使用 `ResidentSorter`，避免无谓落盘。

### 8.2 排序 Run 格式、合并与故障注入

- **Run 文件**：固定 80 字节头、128 字节尾、记录前缀含 12 字节 CRC；运行块头固定
  128 字节，块带格式版本、描述符与统计；`RunWriter` / `RunReader` 与流式写入器处理短
  读写、`Interrupted` 和截断/尾随字节拒绝。
- **压缩**：`RunCompression` 支持 Raw、LZ4 fast、Zstandard level 1；运行块包含编译
  codec 收据与未压缩/压缩统计；默认仍为 Raw，压缩收益须通过格式正确性与性能门禁才可
  启用。
- **多路归并**：按 fan-in 与归并轮数约束合并 run，支持 `Reject`、`Identical`、
  `KeepFirst`、`KeepLast` 重复策略，并输出 `SortedOutput` / 共享迭代器。
- **scratch 命名空间**：`ScratchRoot` 前缀 `.cognivium-sort-`，包含所有者文件、独占门与
  路径长度上限；`reconcile` 在父内存预留下扫描并清理由中断遗留的工作区，先验证后变更，
  并在变更后同步目录；限制默认最多 64 个工作区、每个 65,536 条目（硬上限 1,024 /
  1,000,000）。
- **可选加密**：`ScratchEncryption` 绑定 `KeyProvider`、key ID、database ID、
  security domain 与 generation，复用 `envelope-immutable` 的加密流容器，并把加密扩张、
  文件开销与并发 reader 的内存上界计入计划。
- **故障与遥测**：`FaultController` 支持在排序/合并/清理的多个变更点注入 Error、panic、
  独立进程退出、部分写、读错误与损坏读；`ExternalSortIoTelemetry` 计量逻辑/物理读写字节
  与调用次数。

### 8.3 分块完整性树

`crates/integrity-tree` 是提供方无关的分块 Merkle 树内核：

- **格式与算法**：当前格式版本 1；内置 `blake3-binary-v1`（ID 1、版本 1），扩展算法 ID
  从 1024 开始，注册表最多 64 个算法、名称最多 48 字节、算法配置最多 1,024 字节；
  叶/父哈希使用域分隔并绑定 ordinal 与 level，奇数层使用一元父节点；
- **形状与限制**：叶大小必须为 2 的幂且在 64 KiB..64 MiB 之间；`TreeBuildPlan` /
  `TreeExternalBuildPlan` / `TreeReadPlan` / `TreeShapePlan` 冻结资源与结构计划，
  对 leaf/node/level/header/sidecar/内存给出 checked 上界；
- **构建**：resident 构建器一次顺序扫描 payload；`build_tree_external` 使用固定 64 KiB
  读写缓冲把每层摘要写入私有受治理 scratch，再由父层顺序归约并流式生成 sidecar，与
  resident 逐字节一致；
- **读取与证明**：`TreeIndex` 同时提供 resident 与 paged 后端，paged 读取在第一次证明前
  顺序验证完整 sidecar 并建立分页强摘要目录，逐出页面重载时重新认证；提供范围验证、
  完整 scrub、`AuthenticatedRangeProof`、`FullPayloadProof`、`ProgressiveRangeProof`、
  分层差异报告与带 deadline 的变体；
- **边界**：sidecar 的 64 MiB 默认上限是显式格式/I/O 边界而非完整常驻内存；打开/验证
  范围不等于已读取 payload；当前跨架构 golden 仅在本地 x86-64 执行通过，原生 ARM64
  生成与双向消费仍是开放门禁。

### 8.4 页编解码、整数编解码与可移植性

- **页 codec 注册表**：内置 Raw=1、Zstd level 1=2、LZ4 fast=3，版本 1；扩展 ID
  从 1024 开始，最多 256 个 codec，名称最多 48 字节；`PageCodec` 必须声明
  `maximum_encoded_bytes` 以及编码器/解码器的 retained-memory 上界，禁止把内存增长
  留给隐式扩容；
- **会话 runtime**：`PageCodecRuntime` 把会话构造与编解码保留量计入父内存账本，
  `DEFAULT_ISOLATED_SESSION_MEMORY_BYTES = 512 MiB` 仅用于隔离/兼容入口；生产组合根应
  复用同一 runtime，并通过 `shares_session_memory` 拒绝拆分记账；`PageCodecEncoderPool`
  / `PageCodecDecoderPool` 按 codec key 复用会话并在 drop 时退还预留；压缩探针注册表
  提供确定性的可压缩性采样。
- **整数列格式**：`CVIBPC01` / `CVIBPF01`、版本 1、固定 80 字节头、40 字节目录项、
  44 字节尾，每个 128 值块使用 Raw 或 FOR bitpack；`IntegerCodecLimits` 限制值数、块数
  与编码字节；`IntegerCodecRegistry` 内置 `for_bitpack`（ID 1、版本 1），扩展 ID 从
  1024 开始；编码返回 `EncodedIntegerColumn` 与收据，解码可选 selection 与验证；
- **内核策略**：`IntegerKernelPolicy` 支持 `Auto`、`Portable`、`Hardware`；由于尚无通过
  原生生产门禁的整数 SIMD 内核，`Hardware` 直接失败关闭，`Auto` 诚实报告
  `portable_scalar` 后端与回退原因；
- **可移植性**：CRC 使用跨架构 IEEE 实现与 portable 权威；成员封套、认证映射节点、树
  sidecar 与整数列使用固定端序和规范编码；当前 fixture 与测试主要在本地 x86-64 运行，
  双原生与交叉格式互换仍需按发布节点补验。

---

## 9. 流式 I/O、文件锁、私有文件与进程边界

### 9.1 位置读与流式完整性工具

- **位置读**：`PositionedRead` 是单次定位读取的最小接缝，期望实现只做一次后端尝试且
  不写入超过返回字节数的区域；`read_exact_at` 在其上实现完整读状态机，记录
  `PositionedReadReceipt`（后端调用、字节、中断与短进度）并把错误分类为稳定
  `PositionedReadError`。
- **deadline 读取器**：`DeadlineReader<R>` 在每次委托读/定位前检查同一个单调 deadline，
  不创建隐藏线程或定时器，适合包在已经限制单次请求的读取器外层。
- **完整性写入器**：`DigestWriter` 只计算 BLAKE3 与字节数、不保留 payload；
  `DigestingWriter<W>` 只对目标实际接受的字节（短写/错误时仅已提交前缀）更新摘要；
  `DigestReader<R>` 对读取流计数与哈希。
- **单遍复制与精确读**：`blake3_copy_exact` 用固定 64 KiB 缓冲单遍复制并返回
  `FileIntegrity { bytes, digest }`，目标同步与发布由调用方负责；失败可能留下部分目标，
  绝不能按完整文件发布。`blake3_read_exact` 拒绝超出声明长度的尾随字节；
  `write_all_vectored` 无拼接 payload 拷贝，重试 `Interrupted` 并处理任意短写。
- **读取观察**：`ReadOperationReceipt` 区分常驻读取与来源读取；`backend: Option<_>`
  中 `None` 表示至少一个非驻留来源未暴露位置读工作量，合并时保持“未知”而不转成零；
  `ReadOperationScope` 为不可克隆、不可外部修改的 RAII 转发边界，防止同一本地回执被
  重复转发。

### 9.2 文件锁与独占门

- **`OwnedFileLock`**：`acquire` / `try_acquire` 以共享或独占模式取得 OS 文件锁，
  `as_file` / `as_file_mut` 访问锁文件但不允许取出并遗弃底层 `File`；drop 时显式
  `unlock`。注释明确复制或 fork 继承的描述符可能比逻辑所有者存活更久，因此锁的释放
  以逻辑所有者生命周期为准，而不是仅依赖描述符关闭。
- **`ExclusiveGate`**：`crates/common` 的进程内独占门以原子布尔保持单一持有者，
  `try_acquire` 返回 RAII `ExclusivePermit`；外部排序 scratch root 等资源使用它防止
  同进程并发变更，跨进程互斥仍由锁文件等上层机制提供。

### 9.3 私有文件读取与原子替换

`crates/private-file` 面向宿主配置与私钥文件提供稳定身份的有界读取：

- **身份校验**：Unix 上要求有效所有者、单链接以及稳定的 device/inode 与修改/变更时间
  信息；`read_private_bytes_with_io` / 文本快照读取在读取期间绑定同一文件身份，防止
  symlink、硬链接或并发替换混淆；
- **有界读取**：容量与字节上限由调用方给出，令牌文件上限由凭据层最大 bearer 字节数
  加换行余量决定，不读取无界文件；
- **可注入 I/O 计量**：`PrivateFileIo` SPI 把一次元数据调用与一次受限读交给宿主，
  实现可在不改变私有文件身份策略的前提下接入治理器；默认直读实现仅用于未接治理路径；
- **原子替换**：`replace_private_json_configuration` 与可注入 hook 的变体用于私有 JSON
  配置的受控替换，返回 `PrivateJsonReplacementReceipt` 与替换点信息，调用方仍需执行上层
  权限与目录同步协议。

### 9.4 严格 JSON、目录治理与进程分配器

- **严格 JSON**：`parse_strict_json(bytes, max_bytes, max_depth, max_nodes)` 拒绝空输入、
  超出字节边界、UTF-8 BOM、超深度、超节点、重复对象键与尾随内容；三类错误分别为
  `ByteBoundary`、`Malformed`（含重复键与结构超限）与 `TrailingContent`。重复键在后续
  值覆盖前就被拒绝，避免安全相关配置字段被静默替换。
- **目录治理**：`GovernedDirectory` 以固定批大小与父内存预留在 `DeviceIoGovernor`、
  `IoContext`、可选绝对 deadline 下打开与读取目录；批次条目不可无费用移出；
  `directory_cleanup` / `tree_cleanup` 与外部排序共享清理原语，要求调用方持有命名空间
  校验与独占变更权。
- **进程分配器**：`crates/process-allocator` 输出受长度约束的 `BUILD_IDENTITY`，包含
  family、wrapper、source、TLS 与 target-env 字段；非 musl 默认使用系统分配器，
  musl 可选 `mimalloc` 包装；仅精确、独立的 `--allocator-build-info` 参数会打印身份
  并退出，不匹配的参数按正常启动继续。该标识用于核对实际程序构建，不构成内存上限或
  RSS 证明。

---

## 10. 测试支撑、当前状态与开放门禁

### 10.1 测试与故障注入

基础层的验证以精确边界、反例与失败分支为中心：

- **通用契约**：`SharedMemoryBudget` 并发子账本峰值与回滚、预留吸收/拆分守恒、预付能力、
  `SharedResourceBudget` 忙/中毒/契约围栏、`Deadline` 不续期与 `expires_within` 边界、
  `stable_io_error` 保留源错误与 ENOSPC/EDQUOT 分类、范围水位规范校验、目录扫描窗口
  少一/多一、缓存预算与固定值计费、`RecoveryFence` 各阶段 drop 围栏。
- **资源治理**：配置每个 hard boundary 少一/越界校验、父子内存绑定与注入策略不一致、
  I/O 准入超时/取消/交付前过期计量、同 workload FIFO 与 deadline 提升双线程用例、
  class 权重轮转、队列容量与 in-flight 归零、容量预留/拒绝/紧急保留/并发释放、文件系统
  容量单样本与乘法溢出、同步屏障文件数/参与者/内存预留守恒、流式包装短读/EINTR/
  deadline 结算。
- **算法与格式**：区间与加权索引的规范化及序列化拒绝、图拓扑排序/偏移/邻接与 `from_parts`
  篡改拒绝、成员过滤器封套与位腐、认证映射证明/批量读取/节点边界/更新、外部排序
  Raw/LZ4/Zstd 三臂摘要一致与多 run 归并、完整性树空/单叶/奇数层/sidecar/短 I/O/
  差异报告/外部与常驻逐字节一致、页与整数 codec 未知 key/内存上界/内核回退。
- **宿主边界**：文件锁重复描述符释放、私有文件身份与上限、严格 JSON 重复键/BOM/尾随、
  目录批处理、进程分配器参数精确匹配。
- **测试支撑 crate**：`crates/testkit` 提供 `TestClock`、字节损坏、故障注入、基准与并发
  门、进程与资源观察、签名令牌、系统调用审计与 WAL fixture；`crates/index-testkit` 提供
  黑盒故障装饰器，可在索引构建阶段注入 Error、panic、进程退出、部分写、读错误与损坏读。
- **证据口径**：故障注入与进程退出模拟只证明协议与可控失败分支，不证明硬件断电、控制器
  缓存重排或物理介质；测试通过必须绑定实际源码、程序、输入、文件系统与命令，不能用
  局部组件通过累积替代全产品认证。

### 10.2 当前状态

项目整体处于 **Production Preview**。按 `README.md` 与需求追踪矩阵，存储、索引、安全治理、
加密/留存/复制、Agent Memory、SDK 等产品面均标为 **Partial**；资源治理与基础层是这些
产品面的支撑基础设施，本身不另设独立产品状态行：

- **已实现并有局部验证**：父子 retained-memory 账本与 RAII 预留、共享工作预算与契约围栏、
  设备 I/O 准入/优先级/deadline 调度、容量观察与紧急保留、粘性发布围栏、耐久同步屏障、
  流式与位置 I/O 工具、精确标量与有序统计、图拓扑与成员过滤器、持久/认证映射、外部排序
  与受治理 scratch、分块完整性树、页/整数 codec 注册表与 runtime、文件锁、私有文件、
  严格 JSON 与进程分配器构建标识。
- **范围明确但仍开放**：分配器 RSS/cgroup 与内核页缓存不计入 `SharedMemoryBudget`；
  I/O 调度器只在软件选择层面通过 CPU 消融，真实 HDD、冷缓存、队列深度 1/2/4、混合
  查询/维护干扰与端到端 P99 未认证；容量观察在采样间隔内的并发写入与内核延迟写回不在
  保证范围内；整数硬件 SIMD 无通过原生门禁的后端，`Hardware` 策略失败关闭；外部排序
  压缩默认保持 Raw；完整性树跨架构 golden 尚待原生 ARM64 双向验证；安全审计尚未完成。
- **边界声明**：本地虚拟盘或持久 ext4 的结果只证明文件系统闭环，不等于物理 HDD/SSD
  cold/warm 性能或掉电恢复认证；当前主机与架构也不自动代表原生 ARM64 或交叉交付证据。

### 10.3 开放门禁与集成建议

在将资源治理与基础层用于生产前，仍应逐项核对以下开放门禁：

1. **整进程内存与 cgroup**：在 cgroup 1/2/4 GiB、并发查询/维护/备份/压缩负载下核对
   `SharedMemoryBudget` 计费与实际 RSS、内核页缓存、线程栈和分配器碎片的关系，明确哪些
   路径已接入公共父账本、哪些仍是独立根。
2. **物理设备与 I/O 尾延迟**：在真实 CMR/SMR HDD、独占宿主的 leaf device 上覆盖冷/热
   缓存、队列深度 1/2/4、deadline miss、批量/维护债务与完整 query/checkpoint/backup 干扰，
   再决定是否调整默认并发、权重或引入 `io_uring`/Direct I/O。
3. **容量与故障矩阵**：真实 ENOSPC、配额、采样间隔并发写入、控制器写回与部分发布失败；
   顶层 8 GiB 验收容量保护、运行时紧急保留与文件系统配额策略不能互相替代。
4. **双架构与跨格式**：原生 Linux x86-64 与 ARM64 在同一提交执行格式 producer/consumer、
   CRC portable/auto/hardware、完整性树 golden、成员/认证映射、整数/页 codec 与外部
   排序故障矩阵；旧源码或交叉编译成功不能替代原生运行证据。
5. **长期稳定与安全边界**：24 小时、7 天与 30 天长稳；密钥材料与私有文件路径的完整安全
   审计；严格 JSON、私有文件与 `Sensitive` 的调用覆盖核对；未通过的加密/删除/外部对象
   证明不得由治理计数器替代。

集成时应坚持：所有新建子内存域通过 `ResourceGovernor::memory_pool` 或既有父账本接入，
不为局部便利创建独立进程根；所有真实数据与元数据 I/O 走 `IoContext` 与设备治理器，
并以实际完成字节结算；发布前用 `RecoveryFence` 围住指针替换、目录同步与内存安装；容量
准入在创建临时文件或工作区之前完成并持有 permit 直到释放；对基础算法的未知 ID/版本、
明文默认、失败路径与跨架构格式保持失败关闭；以第 10.2 节的 **Partial** 状态和开放门禁
而不是局部测试通过，来界定对外承诺。

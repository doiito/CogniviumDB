# ADR-0230：Engine Generation V2生产写入集成

- 状态：Implemented；默认切换、物理HDD与双原生认证仍为开放硬门禁
- 日期：2026-09-17
- 关联：ADR-0047、0124、0175、0223、0227、0228、0229

## 1. 问题

ADR-0229已经实现generation store的单次扫描builder，但Engine的seed与advance仍直接构造V1 Manifest。advance中的`freeze_generation_files`还会先完整读取数据库成员并计算BLAKE3；如果直接在调用点叠加Merkle构树，将重新引入同一构建阶段的第二次payload全量扫描。seed、advance、离线serve、online refresh和promotion分别打开store/reader，若各自判断格式与资源，会产生不一致的算法注册表、父内存和降级行为。

本决策冻结Engine侧生产集成合同。目标是让所有托管副本入口共用一种格式选择、运行时构造、输入冻结和发布路径；V2显式启用时不预Hash payload，V1默认兼容路径保持原语义。

## 2. 模块边界

新增`engine/replication/install/generation.rs`，集中：

```text
ReplicationGenerationConfig / ReplicationGenerationFormat
  配置验证、显式V1/V2策略、TreeLimits、父内存上限

ManagedGenerationRuntime
  从本操作ResourceGovernor创建child memory
  绑定DatabaseRuntime注入的只读算法注册表
  统一构造LocalGenerationStore/Reader

FrozenGenerationInputs
  规范路径、冻结长度、可选provider expected digest
  不读取payload

publish_generation
  V1：单次完整Hash后构造旧Manifest
  V2：调用store one-pass builder并消费staging capability
```

`seed.rs`只负责备份复制和receiver状态；`advance.rs`只负责clone、WAL apply与数据库语义验证；`serve.rs`、`online.rs`和`promotion.rs`只通过共通运行时打开generation。算法、sidecar或格式分支不得回填`engine.rs`，每个文件继续低于3,000行。

## 3. 显式配置与默认值

`DatabaseConfig`新增独立`replication_generation`配置：

- `format`：`V1`或`V2 { policy: GenerationIntegrityPolicy }`；
- `memory_hard_bytes`：generation tree build/open的父内存child上限；
- `tree_limits`：payload、sidecar和resident硬上限。

默认必须是`V1`。物理HDD和双原生门禁完成前，不能通过“自动”“推荐”或文件大小隐式切换V2。V2内部的Flat/Merkle选择只由规范路径、冻结长度和显式policy决定；达到Merkle阈值后任何算法、资源或I/O失败使整个操作失败，不回退V1或Flat。

所有字段在创建或打开目标目录前验证：非零内存必须能作为`ResourceGovernorConfig`的child，`TreeLimits`和policy必须合法，policy引用的算法key必须在注入注册表中精确存在。未知算法不能等到复制完数据后才失败。

## 4. 可扩展算法运行时

`DatabaseRuntime`持有`Arc<IntegrityTreeRegistry>`。默认runtime安装内置注册表；嵌入方可在操作开始前注入包含扩展算法的冻结共享注册表。注册表为空、算法缺失或同key配置不合法均失败关闭。

每次seed、advance、serve、online service或promotion从该操作的`ResourceGovernor`创建generation专用child memory，再构造`GenerationIntegrityRuntime`。禁止使用`SharedMemoryBudget::new`建立脱离进程父预算的隐藏池。store与reader持有runtime clone，使sidecar index及payload proof在其完整生命周期内继续受父账户约束。

## 5. 输入冻结而非预Hash

`FrozenGenerationInputs`严格排序，且每个成员只包含路径、长度与可选expected digest：

- 物理backup plan成员复用provider已经声明的`bytes`与`expected_digest`，并验证路径属于当前数据库；
- seed备份成员复用已验证Backup Manifest中的长度和BLAKE3；
- `MANIFEST`、`LOCK`等生成控制成员只做`lstat`、`NOFOLLOW`打开身份和长度冻结，expected digest可缺失；
- `RECEIVER.json`复用`LocalReceiverControl`已经产生的完整摘要。

冻结阶段不得为了补expected digest读取完整文件。V2 builder是这些成员在构建阶段的唯一payload摘要扫描；V1兼容materializer仍对每个文件顺序Hash一次并交给原Manifest构造器。发布阶段独立完整证明保留，不属于可合并的同一信任边界。

## 6. 共通发布状态机

seed与advance必须调用同一个`publish_generation`：

1. 收集并严格排序全部`GenerationBuildFile`；
2. V1执行兼容materializer，核对可选expected digest并创建V1 Manifest；
3. V2调用`prepare_v2_manifest`，取得只读build receipt和staging内部capability；
4. 核对Manifest payload总量没有越过clone/growth或backup边界；
5. 调用同一个store `publish`执行最终proof和CURRENT切换；
6. 生成统一观测summary。

summary至少包含format version、payload/sidecar文件数与字节、最大builder resident、容量permit。幂等命中已有CURRENT时builder峰值可为空，但Manifest总量仍必须准确。观测字段不参与正确性判断。

V1→V2与V2→V2允许；V2→V1继续由store拒绝。读取V2时必须提供匹配runtime，配置退回V1不能把已有Merkle generation当作Flat打开。

## 7. 各入口一致性

- seed：目标设备`ResourceGovernor`同时派生receiver control和generation child；备份Manifest摘要直接作为expected digest。
- advance：物理plan只冻结身份/长度/已有摘要；数据库语义verify先于generation发布；seed、离线install和online installer复用同一函数。
- serve与online refresh：用共通reader factory打开CURRENT及后续链，范围/完整proof算法注册表一致。
- promotion：源generation用同一runtime完整打开；产生的新可写数据库仍由已验证backup seed，不复制旧sidecar。
- reclamation：继续只做Manifest/namespace proof，不因V2重新读取payload或sidecar内容。

## 8. 故障、兼容与安全

V2 Engine路径继承ADR-0229 builder故障矩阵和现有generation publication矩阵。新增集成测试必须覆盖seed与advance在builder失败、publication失败和进程退出后的重试；只允许无CURRENT、旧CURRENT或完整新CURRENT。

V1真实fixture、默认配置、generation digest和CLI默认行为不得改变。扩展算法配置进入policy canonical digest与Manifest tree descriptor；runtime注册表本身不序列化，也不能根据本机硬件重写持久字节。x86-64与ARM64必须产生相同sidecar和Manifest。

Merkle root不是数据库语义证明。Engine仍在发布前执行`Database::verify`，发布仍执行`FullPayloadProof`，online切换仍重新打开数据库并验证commit head。

## 9. 测试与门禁

实现顺序：

1. 配置、注册表注入和父内存创建；
2. 无payload读取的物理/备份输入冻结；
3. seed与advance共通发布；
4. serve、online refresh和promotion共通reader；
5. 默认V1回归、显式Flat V2、显式Merkle V2、V1→V2与V2→V2 E2E；
6. expected digest错误、未知算法、内存/容量少1、Error/unwind/exit；
7. `${PERSISTENT_DIR}`production profile单次扫描计数工具；
8. 原生x86-64/ARM64互换及独占物理HDD至少30对门禁。

自动测试必须证明V2 freeze阶段payload data read bytes为零，builder阶段每个选中payload只有一次顺序源读取；不能用总逻辑调用数替代backend与leaf-device证据。物理HDD、双原生、前台P95/P99和容量/CPU门禁完成前，默认保持V1，也不授权SIMD、Direct I/O、`io_uring`或sidecar压缩。

## 10. 不采用

- 在seed和advance分别复制格式判断与runtime构造；
- 为V2先调用`file_integrity`再调用Merkle builder；
- 从备份Manifest已经具备强摘要的文件再次预Hash；
- 在Engine内部写死算法实现或只允许内置算法；
- 为打开V2临时创建独立内存预算；
- 资源或算法失败时静默降级V1/Flat；
- 未经物理HDD和双原生证据改变默认格式。

## 11. 实现状态

Engine已经以独立`install/generation.rs`模块交付本决策：`DatabaseConfig`显式选择V1、Flat V2或Merkle V2，`DatabaseRuntime`注入版本化算法注册表，seed与advance共用metadata-only冻结和发布状态机，serve、online refresh及promotion共用受父资源治理的reader/store构造。seed/install回执暴露格式、payload/sidecar总量、builder resident峰值与容量permit；幂等命中准确返回Manifest总量并把本次未执行的builder字段置零。

Engine E2E已覆盖显式Merkle V2的seed、幂等重试、V2 advance、在线refresh与数据库语义校验，V1→Flat V2升级和V2→V1拒绝，以及已注册扩展算法的seed/reopen和未知算法在目标根变化前失败。独立CLI进程链还覆盖Merkle V2的seed、install、verify、幂等重放及promotion。正式CLI与服务配置均提供相同的显式generation参数，默认仍严格保持V1。store层的单次扫描、资源少1和构建故障矩阵继续由ADR-0229测试覆盖。

尚未完成的门禁是独立进程Engine级V2故障矩阵、production profile单次扫描设备账本、原生x86-64/ARM64互换和独占物理HDD至少30对性能认证；因此本实现不改变默认格式，也不授权额外SIMD、Direct I/O、`io_uring`或sidecar压缩。

# CogniviumDB 模块化详细设计

状态：Approved for implementation

设计版本：1.0
范围：数据库核心、服务端、维护工具、内置索引和外部扩展。

## 设计原则

CogniviumDB 采用端口与适配器架构。事务、知识语义和安全策略位于稳定内核；磁盘布局、索引算法、协议和后台执行器通过窄接口接入。

1. 每个 crate 只有一个主要变化原因。
2. 高层模块依赖抽象端口，不依赖具体索引、网络或文件实现。
3. 公共 crate 只保存跨域稳定原语，不成为任意代码的堆放区。
4. 索引只返回候选，不能决定事务可见性、租户权限或知识真值。
5. 持久扩展共享 Catalog、commit sequence、generation 和校验协议。
6. 核心语义 crate 禁止 unsafe；FFI、mmap、SIMD 只存在于隔离适配器。
7. Rust 生产与测试源码单文件不得超过 3,000 行；拆分必须沿职责和一致性边界，不接受机械切片。
8. Linux x86-64 与 Linux ARM64 是同级 Tier 1；canonical 磁盘字节、公开结果和恢复语义跨架构一致。
9. SIMD、异步 I/O 与高级算法通过能力 adapter 接入，只有满足 [ADR-0031](adr/0031-cross-architecture-performance-and-io-acceleration.md) 的差分、跨架构和真实介质收益门禁才进入默认路径。

## Workspace

~~~text
crates/
├── common/                 Error、时钟、deadline、digest、限额、原子文件工具
├── resource-governor/      父子内存账本、按设备I/O准入、公平调度与资源快照
├── types/                  ID、值、快照、批次、CandidateSet、公开 DTO
├── catalog/                Schema、IndexDescriptor、generation、manifest
├── index-catalog/          generation 状态机、watermark 门禁、activate/rollback
├── wal/                    frame codec、segment、recovery、archive
├── transaction/            snapshot、提交器、冲突验证、outbox
├── storage-api/            Page/Segment/Delta/ObjectStore 抽象端口
├── storage-columnar/       不可变 row-group/column codec、reader 与结构校验
├── storage-delta/          有序 MVCC memtable/run、批量 merge 与 compaction
├── storage-local/          Manifest、fsync、lease、checkpoint 与本地文件适配
├── knowledge/              Claim/Evidence/Observation、双时态、状态机
├── resource-api/           Resource/Artifact/Chunk、Memory、Provenance 稳定契约
├── semantic/               Context、canonical form、Shape、projection rule
├── policy/                 RBAC/ABAC、purpose、authoritative filter
├── scalar/                 string/number 类型域与精确十进制有序 codec
├── interval/               半开区间增广 AVL、maximum-end 剪枝、visitor 与 verify
├── ordered-statistics/     可验证带权 AVL、原子 delta、prefix/range aggregate
├── graph-topology/         泛型稠密 ordinal、CSR/CSC 构建/重开/结构证明
├── index-api/              Index SPI、能力、生命周期、候选和统计
├── learned-sparse-model/   稀疏模型bundle、Rust后处理与供应链校验
├── learned-sparse-fastembed/ 离线Rust ONNX推理适配器与资源准入
├── index-runtime/          Provider 内存峰值准入、常驻 owner 与合同验证
├── analyzer-unicode/       可替换 Analyzer SPI 的 Unicode/CJK+Latin 基线实现
├── index-artifact-local/   不可变 generation 制品、canonical manifest、强校验与 quarantine
├── index-bm25/             tenant 前缀倒排、positions、BM25、delta overlay 与 artifact reopen
├── vector-graph/           VectorAlgorithm SPI 的确定性分层邻接图实现
├── index-ann/              持久向量表、ANN 候选、exact rerank、delta exact 与 Recall gate
├── index-scalar/           exact/typed-range/prefix-seek/temporal posting 与稳定候选收集
├── index-fulltext/         analyzer、posting、BM25、phrase
├── index-vector-exact/     精确距离与重排 oracle
├── index-vector-graph/     可变近似向量索引
├── index-vector-disk/      稳定磁盘向量索引适配器
├── index-graph/            CSR/CSC、路径和有界扩展
├── query/                  AST、binder、逻辑计划、物理计划、执行器
├── optimizer/              统计、代价模型、规则与后端选择
├── retrieval/              hybrid fusion、GraphRAG、EvidenceBundle
├── engine/                 组合根、事务协调和 embedded API
├── server/                 HTTP/gRPC、鉴权、限流、可观测
├── maintainer/             checkpoint、compaction、rebuild、backup、verify
├── plugin-api/             versioned C ABI/WASM manifest 和能力模型
└── testkit/                临时库、故障点、模型 oracle、数据生成器
~~~

## 依赖方向

~~~mermaid
flowchart TB
  SERVER[server] --> ENGINE[engine]
  MAINT[maintainer] --> ENGINE
  ENGINE --> TX[transaction]
  ENGINE --> QUERY[query and optimizer]
  ENGINE --> KNOW[knowledge semantic policy]
  ENGINE --> IXRT[index-runtime]
  IXRT --> IX[index-api]
  IXRT --> COMMON
  QUERY --> IX[index-api]
  QUERY --> ST[storage-api]
  TX --> WAL[wal]
  TX --> ST
  KNOW --> TYPES[types]
  ENGINE --> RES[resource-api]
  RES --> COMMON
  IX --> TYPES
  ST --> TYPES
  WAL --> TYPES
  TYPES --> COMMON[common]
  BUILTIN[built-in index crates] --> IX
  LOCAL[storage-local] --> ST
~~~

强制规则：

- common 不依赖其他产品 crate；types 只依赖 common 和序列化基础库。
- resource-governor 只依赖 common；组件通过组合根注入同一父预算和设备句柄，不创建隐式全局旁路。
- index-runtime 只依赖 common 内存账本与 index-api 合同；它不依赖 Engine、本地 artifact store 或具体 Provider。
- 顺序文件 I/O 通过 resource-governor 的格式无关 bounded adapter 统一处理短读写、请求切片、data/metadata permit 与实际完成计量；各持久组件仍拥有自己的格式、publication fence 和故障恢复语义。
- index-api 不依赖具体索引；query 不直接依赖具体索引实现。
- engine 是唯一组合根，通过 registry 注入实现。
- server 不读取存储文件或直接操作索引。
- knowledge 不依赖 HTTP、CLI 或具体磁盘后端。
- CI 解析 cargo metadata，禁止环依赖和反向依赖。

## 核心端口

DurableLog 负责 append、scan、seal 和 sync，只理解版本化 commit envelope。StorageEngine 负责 snapshot、prepare、publish 和 checkpoint；prepare 不可见，只有 durable receipt 产生后才能 publish。PolicyEvaluator 负责编译安全上下文、权威授权和输出复核。Clock、Digest、ObjectStore 通过接口注入，测试使用确定性实现。

Engine 的长期业务状态按 [ADR-0113](adr/0113-disk-authoritative-engine-state.md) 迁入磁盘 authority port。组合根内存只允许保留受父预算治理的活动 control/window；point、batch、history 和 scan 通过带 tenant、snapshot、范围、row/byte budget 与 deadline 的窄接口访问，禁止重新引入全历史 HashMap 或无界 `Vec`。迁移完成前，现有内存 State 仅是兼容实现，不是容量架构。

~~~rust
pub trait StorageEngine: Send + Sync {
    fn snapshot(&self, seq: CommitSeq) -> Result<Box<dyn SnapshotReader>>;
    fn prepare(&self, batch: &MutationBatch) -> Result<Box<dyn PreparedWrite>>;
    fn publish(&self, write: Box<dyn PreparedWrite>, receipt: CommitReceipt) -> Result<()>;
    fn checkpoint(&self, target: CommitSeq) -> Result<Checkpoint>;
}
~~~

## 事务协调

~~~mermaid
sequenceDiagram
  participant E as Engine
  participant V as Constraint/Gate
  participant S as StorageEngine
  participant W as DurableLog
  participant I as IndexCoordinator
  E->>V: validate(snapshot, write-set)
  V-->>E: validated mutations
  E->>S: prepare
  E->>W: append CommitBatch
  W-->>E: durable receipt
  E->>S: publish(receipt)
  E->>I: enqueue IndexDelta(commit-seq)
~~~

一个 commit batch 可包含 Catalog、知识、存储、审计和 outbox mutation。派生索引不进入 durable critical path；唯一索引和权限撤销由事务约束层同步维护。异步索引查询必须比较 watermark，并选择等待、delta 补扫或精确降级。

## 查询模块

查询管线依次为 Parser、Binder、Policy Rewrite、Logical Planner、Optimizer、Executor 和 Output Verifier。物理计划只持有 IndexHandle 与 StorageHandle，不持有具体算法类型。计划缓存键包含 schema、policy、index generation、安全上下文类别和 feature set。

所有算子使用同一绝对 deadline 和 ResourceBudget。输出序列化前必须再次验证 tenant、ACL、双时态、Claim 状态和 Evidence。

## 共通能力

common 只提供：

- AtomicFilePublisher：临时写入、校验、sync、rename、目录 sync。
- FramedCodec：长度、版本、CRC、commit marker 和大小上限。
- Deadline/CancellationToken 与 ResourceBudget。
- 带算法标识的 Digest 和 Generation、CommitSeq、TenantId newtype。
- 默认禁止日志输出的 Sensitive 类型。
- 仅测试构建启用的 FaultPoint。
- 稳定错误码、脱敏 detail 和 retry classification。
- TestClock、临时数据库 builder、golden record 比较器。

业务规则、索引算法和网络 helper 不得进入 common。

`scalar` 是独立 foundation crate，定义可序列化的 `OrderedScalar`、不经浮点近似的 `OrderedNumber` 全序和 Unicode lexical prefix exclusive upper bound；Index SPI、标量 provider、统计目录和权威查询 evaluator 共用该契约。`ordered-statistics` 以泛型 key 提供稳定逻辑序列化、原子 batch 和 `O(log NDV)` 带权 prefix/range aggregate；statistics 的独立 scalar/temporal 子模块分别组合它维护 typed field 与 valid-time endpoint 分布，并以覆盖标记对旧状态精确回退、字段级惰性补建。`interval` 以泛型 value 提供按 `(start, value)` 排序、缓存 subtree maximum end 的半开区间 AVL，point visitor 为 `O(log N + K)` 且可按预算提前终止。`graph-topology` 以泛型 vertex/edge 提供确定性稠密 ordinal、CSR/CSC 双向 slice、受校验 parts 重开和结构证明。四个 foundation crate 都不依赖 Engine 或具体 provider；新增数值、统计、区间或图算法不得复制比较规则和结构不变量，也不得让具体容器进入公共查询 envelope。标量 provider 内部以独立 prefix adapter 和稳定 ID collector 隔离访问算法与资源协议；图 provider 以 config/model/codec/traversal/verify 模块隔离 admission、存储、执行与校验，避免主分派文件增长及不同索引错误语义分叉。

`index-api::memory` 只提供架构稳定的 checked charge primitive 和 Provider/Analyzer/向量算法峰值合同，不暴露 Engine governor。`index-runtime` 在 create/open/apply 前取得父级子池 reservation，并把成功 handle 与计费 owner 捆绑到最后 `Arc` lease；五类内置 Provider 在结构变更后缓存经验证 charge，使治理热路径保持 `O(1)`。二进制 shape header 只能在 decoder 逐项消费声明、并在对应分配前拒绝低报时用于准入；不可信统计字段不能单独决定分配容量。

## 扩展等级

- 编译期 Rust provider：内置与高性能首选，与核心同版本编译。
- 进程内 C ABI provider：仅批量调用，opaque handle，分配方释放。
- 进程外 provider：高风险或独立扩缩组件，使用 versioned RPC 和批数据协议。

插件 manifest 声明 ABI、provider ID、能力、格式、CPU 特性、资源上限、hash 和签名。插件不能获得 WAL 文件句柄、主数据写权限、密钥或未过滤租户数据。

## 可测试性

每个端口都有内存 fake 和生产实现 contract test。所有 IndexProvider 运行 create/open/close/drop 幂等、mutation/watermark、snapshot/delete/tenant、crash、rebuild、corruption、exact 对拍、deadline/cancel 和 deterministic explain 测试。

架构测试验证 crate 依赖规则；API golden test 验证序列化兼容；磁盘 golden test 验证旧 reader 和未知 feature fail-closed。

## 实施顺序

1. 建立 common、types、index-api、storage-api、testkit，不迁移行为。
2. 将 WAL、知识状态机和 API 拆入对应 crate，保持 E2E golden 不变。
3. 引入 IndexRegistry，先接入 exact、fulltext、graph provider。
4. 增加 generation/watermark、shadow build、dual-read compare 和原子 activate。
5. 实现 checkpoint/base/delta，再增加可变与磁盘向量 provider。
6. 扩展 parser/optimizer/executor、语义和治理能力。

每一步都要求旧 E2E、恢复测试和格式兼容测试通过，禁止一次性重写后再补验证。

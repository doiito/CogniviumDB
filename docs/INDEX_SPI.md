# Index SPI 与可扩展索引架构

## 原则

Index 是带生命周期的候选加速器，不是平行数据库。主数据、MVCC、ACL、双时态和 Claim 状态由权威存储决定。新算法实现 SPI 与 contract tests，不修改查询语义或事务提交器。

## 稳定类型

~~~rust
pub struct IndexDescriptor {
    pub id: IndexId,
    pub provider: ProviderId,
    pub domain: Domain,
    pub capabilities: CapabilitySet,
    pub format: FormatVersion,
    pub generation: Generation,
    pub config_digest: Digest,
}

pub struct CandidateSet {
    pub domain: Domain,
    pub snapshot: CommitSeq,
    pub ids: IdSet,
    pub scores: Option<ScoreVector>,
    pub filter_provenance: FilterProvenance,
    pub authoritative_acl_checked: bool,
}
~~~

IdSet 可选择 small sorted vector、dense bitmap 或 compressed bitmap，语义保持一致。Score 与 ID 通过 ordinal 对齐。

## Provider 契约

~~~rust
pub trait IndexProvider: Send + Sync {
    fn provider_id(&self) -> ProviderId;
    fn capabilities(&self) -> CapabilitySet;
    fn validate(&self, spec: &IndexSpec, schema: &SchemaSnapshot) -> Result<ValidatedSpec>;
    fn create(&self, context: BuildContext, spec: ValidatedSpec) -> Result<Box<dyn IndexBuilder>>;
    fn open(&self, context: OpenContext, descriptor: &IndexDescriptor) -> Result<Box<dyn Index>>;
}

pub trait Index: Send + Sync {
    fn descriptor(&self) -> &IndexDescriptor;
    fn watermark(&self) -> IndexWatermark;
    fn search(&self, request: &IndexQuery, budget: &ResourceBudget) -> Result<CandidateSet>;
    fn statistics(&self) -> Result<IndexStatistics>;
    fn verify(&self, level: VerifyLevel) -> Result<VerifyReport>;
}
~~~

MutableIndex 额外提供批量 apply 与 flush；IndexBuilder 提供 ingest 和 finish，finish 统一返回运行时 handle 与可选的算法无关 artifact bytes。`IndexProvider::create` 同时接收 immutable descriptor 与已经规范化的 provider config，并必须重算、比对 `config_digest`；支持持久化的 provider 还实现 `open`，从 ArtifactStore 已完成强校验的 bytes 重建 handle。`ArtifactSnapshot` 可携带私有资源 owner，本地实现的 clone 共享同一次原始 byte charge，最后 owner 释放；provider 不得假设该 charge 覆盖其解码后常驻结构，后者必须由独立 provider memory contract 在分配前声明和准入。查询与变更 envelope 带 type URL 与 schema version；未知类型返回 UNSUPPORTED_CAPABILITY。

## 能力协商

能力是结构化集合：

- domain：Node、Edge、Claim、Chunk、Artifact。
- query：Exact、Range、NumericRange、Prefix、Phrase、VectorKnn、GraphExpand、Temporal、RelationshipSeek。
- filter：PreFilter、InlineFilter、PostFilter。
- consistency：Synchronous、DeltaAware、EventuallyConsistent。
- score：None、Distance、BM25、CustomMonotonic。
- storage：Memory、LocalDisk、Remote。
- mutation：Insert、Update、Delete、BulkReplace。

优化器只生成 provider 明确声明且通过 schema validation 的计划。

`Range` envelope 使用 `OrderedScalar` typed bound；string range 要求 `Range`，number range 同时要求 `Range + NumericRange`。`IndexDelta` 分离用于 exact/prefix 兼容的显示 `fields` 与用于有序访问的 `ordered_fields`。旧 generation 未声明 `NumericRange` 时只能使用权威路径，不能根据当前 provider 二进制能力越过 descriptor。

`GraphExpand` envelope 显式携带 tenant、Claim edge seeds、关系类型集合、有效时间、最大 hop、limit 和 snapshot。`GraphEdgeDelta` 显式携带 source、可选 destination、relationship type 与半开有效区间；不得从通用 links 或文本字段猜测方向和类型。首个 `index-graph` 实现使用可复用 CSR/CSC foundation，并在公共 envelope 后保持 provider 算法可替换。

## 生命周期

~~~text
ABSENT -> BUILDING -> STAGED -> VERIFYING -> ACTIVE
                         |          |          |
                         v          v          v
                       FAILED   QUARANTINED   STALE
                                                |
                                                v
                                           RETIRING -> DROPPED
~~~

Build 读取固定快照并记录 delta 起点；staged artifact 完成校验和、强 hash 和目录 sync；verifying 执行 exact 抽样及安全测试；activate 是单一 Catalog 事务；旧 generation 在查询 lease 释放后删除。失败 generation 永不覆盖 active descriptor。打开 active generation 的资源准入失败是可重试背压，不得改写为损坏、quarantine 或精确降级；同一在线构建刚发布但尚未写入 Catalog 的孤儿输出可因资源失败进入 quarantine，以允许相同 generation 安全重试。

## 水位与一致性

IndexWatermark 包含 base sequence、delta sequence、schema/policy generation。目标快照为 S：

- delta 等于 S：使用候选后做权威复核。
- delta 小于 S 且支持 DeltaAware：与缺口 delta 精确补扫合并。
- Strict 且不可补扫：等待至 deadline，然后精确降级或显式失败。
- Eventual 可使用旧水位，但删除、ACL 和 tenant 按 S 复核。
- delta 大于 durable head：立即 quarantine。

## 算法扩展

Analyzer、标量结构、向量 ANN、量化器、图展开后端和 reranker 均为独立 provider 或子 SPI。Analyzer 通过独立 registry 注入，输出 term、position 与 byte offsets，并绑定版本和 config digest。参数通过版本化 schema 校验并计算 digest。算法参数不进入公共 AST；查询只表达全文 Any/All/Phrase、距离空间、召回目标、过滤和预算。

VectorAlgorithm 通过独立 registry 注入，只负责候选图的 build/open/search；ANN provider 拥有精确向量表、delta 合并、rerank 和 Recall gate。候选图必须报告 point count，并按 tenant/resource 返回内嵌向量摘要，provider 在打开和 verify 时与精确表逐项交叉验证，防止两个结构分别合法但集合或向量不一致。

知识关系图与 ANN 候选图是两个独立语义域。Claim graph provider 保存 tenant-qualified 原始 edge incidence，声明 `GraphExpand`、同步 delta 和持久 artifact 能力；其他图算法可注册新的 provider ID，但必须保持同一稳定遍历、完整回退、水位和权威复核契约。

向量 descriptor 固定 dimension、element type、metric 和 embedding generation，维度错误在 bind 阶段失败。缺失 provider 使对应索引 unavailable，主库仍可走精确路径；禁止静默改用语义不同的 provider。

## 注册与发布门禁

IndexRegistry 由 Engine 组合根构建，Provider ID 重复注册失败。新增 provider 必须包含 descriptor schema、contract test、fuzz、exact 对拍、crash/corruption/rebuild 测试、同 Recall 性能报告、资源模型、供应链审计以及降级路径。

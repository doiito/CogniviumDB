# 持久全文与向量索引设计

状态：Approved for implementation

## 目标与不变量

本设计把中文全文和向量召回从进程内精确扫描升级为可替换、可验证、可恢复的持久 generation，同时保留权威存储复核与精确降级路径。索引永远只是候选加速器：tenant、ACL、tombstone、Claim status、system/valid time 和 Evidence 仍由 Engine 在返回前检查。

必须持续成立：

1. artifact watermark 不超过 durable commit sequence；
2. active catalog 只引用完整发布且 hash 验证通过的 artifact；
3. provider 缺失、artifact 缺失/损坏、维度错误或水位落后不能产生静默 false negative；
4. delete 在 active generation、delta 和权威过滤中都不可见；
5. 相同 snapshot/config/analyzer/seed 生成相同 manifest digest；
6. 新算法只实现 SPI 与 contract tests，不修改事务真相或公开查询语义。

## 模块结构

```text
cognivium-index-api
├── provider/query/candidate contracts
├── Analyzer / VectorAlgorithm sub-SPI
├── ArtifactStore byte-oriented contract
└── manifest/open/build/verify contracts

cognivium-index-artifact-local
├── generation namespace validation
├── temp write + file sync + atomic manifest publish
├── strong digest/open verification
└── lease-aware quarantine and garbage collection metadata

cognivium-index-bm25
├── analyzer-owned token/position stream
├── immutable dictionary/postings/doc table
├── mutable bounded delta overlay
└── BM25/phrase candidate executor

cognivium-index-ann
├── metric/dimension/quantizer validation
├── deterministic graph builder and search
├── exact rerank and delta exact scan
└── Recall audit against exact oracle

engine
├── fixed-snapshot build and delta catch-up
├── artifact/catalog transaction coordination
├── active handle pin/swap and fallback
└── authoritative candidate verification
```

Provider crate 不依赖 Engine、HTTP、WAL 或业务模型。Local artifact store 不理解 BM25/ANN 内容，只处理不可变 bytes、manifest、hash 和目录耐久性。

## Index SPI v2

新增而不暴露具体算法的稳定类型：

- `BuildContext`：artifact namespace、base snapshot、target watermark、schema/policy generation、resource limits；
- `OpenContext`：只读 artifact source 与期望 descriptor/manifest digest；
- `ArtifactManifest`：format、provider、index/generation、config/analyzer/embedding digest、watermark、文件 size/hash、总 hash；
- `VerifyLevel`：manifest、structure、exact-sample；
- `VerifyReport`：checked files/entries/samples、Recall、错误码；
- `IndexProvider::open`：从已验证 artifact 打开 handle；不支持持久化的 provider 必须显式返回 `UNSUPPORTED_PERSISTENCE`。

ArtifactStore 使用 byte-oriented 接口而不是把本地路径交给 provider，以便将来替换为远程对象存储。文件名只允许受限相对 component，拒绝绝对路径、`..`、链接和重复名。`publish` 先写临时 generation、逐文件 sync、生成 canonical manifest、目录 sync，再原子发布；已发布 generation 不可覆盖。

格式 major 不兼容时拒绝打开；minor 只允许 provider 明确声明可读。Manifest 同时绑定 descriptor/config digest，防止把另一 generation 或参数的文件误挂载。

## Analyzer SPI 与 BM25

Analyzer 输出 `(term, position, start_offset, end_offset)`，descriptor 固定 analyzer ID/version/config digest。首个 analyzer 使用 Unicode 字母数字归一化、连续汉字 unigram+bigram、ASCII lowercase；token、单 token 字节、每文档 position 数均有上限。新分词算法通过 registry 注入，不进入 Engine。

BM25 artifact 包含：

- sorted term dictionary；
- tenant-prefixed postings `(doc ordinal, term frequency, delta-coded positions)`；
- doc table `(tenant, ResourceId, length, source commit)`；
- delete bitmap/tombstone generation；
- corpus statistics 与 checksum footer。

评分使用 descriptor 固定的 `k1`、`b` 和 IDF 公式；浮点非有限值、越界参数和零长度 corpus 拒绝。AND/OR/phrase 是显式 query mode，稳定 tie-break 为 ResourceId。Phrase 必须检查连续 position，不能用 substring 冒充。

Active base 上维护有界 delta overlay。Upsert/Delete 先移除旧 delta 状态再应用新版本；查询合并 base postings 与 delta，随后 Engine 权威复核。overlay 达到内存/提交阈值时触发新 shadow generation，不原地改写 immutable base。

## ANN 与 exact oracle

向量 descriptor 固定 dimension、`f32`、metric、embedding generation、algorithm ID/version、build seed 和量化参数。首个持久 ANN 使用确定性分层邻接图；构建顺序按 `(tenant, ResourceId)`，同距离按 ResourceId 打破平局。每个 tenant 独立入口，禁止跨 tenant 邻接。

查询流程为 prefilter（如有）→ graph candidate search → bounded exact rerank；active generation 之后的 delta 使用 exact scan 并与 base 合并。零向量、NaN/Inf、维度不一致在 bind/apply 阶段失败。删除 bitmap 和权威复核双重保证 tombstone 不返回。

每次 build 必须使用固定 query set 与精确 cosine/L2 oracle 计算 Recall@K。Recall、P95/P99、build time、artifact bytes、峰值内存和过滤选择率写入 build report；低于配置门槛的 generation 进入 `failed`，不得激活。Exact provider 永久保留为正确性 oracle 和小数据降级路径。

## Build、恢复与切换

```text
catalog building
  -> provider build at snapshot S
  -> artifact publish + reopen + structure verify
  -> apply WAL delta (S, H]
  -> exact differential / Recall gate
  -> durable ready(descriptor, manifest, watermark H)
  -> CAS activate(expected active generation)
  -> retired generation retained while leases/snapshots exist
```

Catalog 事务不携带 artifact bytes，只保存 manifest digest、watermark 和验证报告。启动时对 active generation 执行 manifest+structure verify；成功则 `open`，失败则 quarantine 并从权威数据同步重建或使用精确 fallback。不得因为 catalog 标为 active 就跳过文件验证。

查询先 pin `Arc<dyn Index>`，因此原子 swap 不影响已开始 reader。回收必须同时满足 retired、无 handle lease、无 snapshot/backup 引用和保留期结束。删除先移动到 quarantine 并同步父目录，后台延迟清理。

## 资源治理

- build：显式最大 documents/tokens/vector bytes/artifact bytes/elapsed time；
- query：candidate、postings bytes、graph visits、exact rerank count 和 deadline；
- delta：最大 entries/bytes/lag，超过阈值触发 backpressure 或 rebuild；
- mmap/open：校验所有 offset/length checked arithmetic，读取前验证 manifest；
- metrics 不使用 tenant/term/resource ID 标签，避免高基数和敏感信息泄露。

## API 与可观测

现有 generation API 扩展返回 artifact manifest digest、build snapshot、delta watermark、provider verify report 和 lifecycle reason。`Explain Analyze` 报告 provider/generation、query mode、base/delta candidate 数、exact rerank 数、authoritative filtered 数、degradation reason；不返回原始向量或敏感 term。

核心指标：build duration/failure、artifact bytes、open/verify duration、query P50/P95/P99、postings/graph visits、delta lag/bytes、Recall gate、fallback/quarantine count。

## 验收门禁

- ArtifactStore：路径穿越、重复发布、partial file、fsync/rename 故障、hash/length/manifest 损坏；
- BM25：公开公式向量、中文/Latin analyzer、phrase positions、update/delete、tenant、稳定 tie、oracle 差分；
- ANN：dimension/NaN/zero、deterministic build、delete、tenant、filtered Recall@K、exact rerank、adversarial graph；
- lifecycle：snapshot build、catch-up、ready、CAS、reader pin、rollback、quarantine、safe reclaim；
- recovery：正常 open、缺失/损坏 artifact fallback、catalog/artifact mismatch、checkpoint/backup restore；
- 非功能：10k/100k/1m 分层数据，冷/热缓存，并发 reader+delta+activation，目标介质 P99 和峰值 RSS；
- E2E：ingest→build→activate→query→update/delete→restart→corrupt→fallback→rollback。

在目标数据规模、Recall 和故障矩阵通过前，持久 provider 不替换默认精确 oracle，也不得宣称百万级容量。


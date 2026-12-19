# ADR-0152：Artifact 保留回收原子事务与同序列批量投影

- 状态：Implemented
- 日期：2026-09-14
- 关联：ADR-0052、0085、0123、0133、0134、0151

## 问题

Retention provider 已能在固定 generation 上有界返回到期 Artifact、关联 Chunk，以及由精确
Artifact Evidence 支撑的 current Claim；Engine 也能安装、追平并验证 active generation。但现有
`DeleteResource` 每次只关闭一个对象，`sync_indexes` 每个 sequence 也只选择一个 Resource 和一个
Claim。若逐个提交依赖删除，会暴露父对象已删除而子对象仍可见的中间状态；若继续沿用单对象索引同步，
同一提交中的其余 tombstone/Claim 失效不会进入所有 active index。

事务还必须可从 WAL 和 Storage authority 独立重放。只在 worker 的内存中验证 Evidence 关系不足以证明
恢复时所应用的 Claim 失效与原 Artifact 历史版本有关，因此 durable operation 必须保存最小、确定且可
重新核验的依赖证明。

## 决策

### 1. Durable operation 结构

新增 `IntegrationOperation::ApplyArtifactRetention`，负载包含：

- 原候选 Artifact 的 `id/version/system_from/retention_until/retention_class` 与本次 `cutoff`；
- 一个由原 current Artifact 派生的 tombstone；
- 按完整 ID 严格递增且不重复的 Chunk tombstone；
- 按完整 Claim ID 严格递增且不重复的 Claim Expired 新版本；
- 每个 Claim 对应一个 `evidence_id/evidence_commit_seq` 证明；
- 有界、枚举式触发原因。

Artifact 与 Chunk tombstone 保留原 payload/attributes，版本加一、`system_from=commit_seq`、
`system_to=None`、`deleted=true`。Claim 保留业务字段，状态改为 `Expired`，
`system_from=commit_seq`、`system_to=None`。不把 URI、digest、locator 或全依赖 ID 复制到 audit/outbox。

operation 的资源与 Claim 列表均受 API 上限、encoded record 上限及 process memory admission 约束。
排序和去重属于持久格式规范，而不是实现细节；恢复遇到乱序、重复、跨 tenant 或过量集合即判损坏。

### 2. 两阶段 preflight/apply

`engine/persistence/retention.rs` 提供纯 preflight，先构造 `RetentionApplyPlan`，期间不修改 State：

1. 校验 sequence、tenant、集合边界和 canonical 顺序；
2. 精确匹配 current Artifact 的 version/system interval、策略、截止时间及 `legal_hold=false`；
3. 验证 `retention_until <= cutoff`，且 cutoff 为正；
4. 精确匹配每个 current Chunk，并验证其父 ID 指向目标 Artifact；
5. 精确匹配每个 current Verified/Contested Claim；
6. 由证明定位不可变 Evidence，验证它在 Claim 的 `evidence_ids` 中，并精确匹配历史 Artifact 的
   `id/version/system_from/uri/content_digest`；
7. 在 StatisticsCatalog 的 clone 上预演全部 Resource/Claim replacement；
8. 定位全部待关闭历史版本并拒绝缺失或重复 open interval。

只有 preflight 全部成功后才执行无业务失败分支的 apply：关闭旧 interval、追加新版本、替换 current map
和预演后的 statistics。逻辑校验、统计溢出或关系不一致均发生在首次 State mutation 之前。进程级分配
失败沿用 Rust allocator 的 fail-stop 模型；worker 在构造 operation 前仍必须完成显式内存准入。

### 3. 固定文件权威复核

worker 在 commit guard 内读取 durable head，并要求 active Retention provider 已完整验证且 watermark
精确等于该 head。provider 不可用、opening、fenced 或滞后时 mutation 失败关闭，不扫描 State 代替。

候选及依赖通过 `AuthorityReadSnapshot` 在固定 head 上复核。历史 Artifact 证明使用
`artifact_system_from` 固定快照读取并再核验 version、URI 和 digest。复核后生成 operation；发布前若
head、候选或任何依赖令牌改变，则作为并发跳过且不提交。

legal hold 在 provider 候选阶段和锁内 authority 复核阶段各检查一次。旧式只有 class、没有绝对截止时间
的 Artifact 永不进入计划。

### 4. Storage/WAL 原子投影

一个 operation 编码为一帧 WAL 和一个 Storage `MutationBatch`。`append_projection` 在产生任何 mutation
前验证完整结构与所有 predecessor，然后按以下稳定次序追加：

1. Artifact predecessor closure、新 tombstone；
2. Chunk 按 ID 的 predecessor closure、新 tombstone；
3. Claim 按 ID 的 predecessor closure、新 Expired 版本；
4. durable record、coverage 与其余批次元数据沿用既有发布协议。

prepared batch 的任何验证、容量、写入或 fsync 失败都不得发布部分逻辑对象。Evidence 保持不可变；历史
snapshot 继续看到事务前版本。

### 5. 同 sequence 索引批次

索引协调器从 State 收集 `system_from == commit_seq` 的全部 current Claim、Resource 和 Memory delta，
分别按 `(tenant_id, id)` 稳定排序。空 domain 使用一个 Noop；非空 domain 把完整 slice 用一次
`MutableIndex::apply` 调用交给 provider。

批次内每条 delta 的 `commit_seq` 必须相同且 ID 唯一。Claim 的
`prior_vector_presence` 仍从 `commit_seq-1` 的历史版本计算。provider 合同要求对整批先验证/准入后应用，
失败不能只推进部分条目；权威 scalar/graph index 失败沿用写关闭恢复协议，派生全文/向量 index 沿用
精确 fallback 与 rebuild 协议。

### 6. Worker 结果、幂等与可观测性

每个 Artifact 使用由 tenant、候选 ID、候选 version/system_from 和 cutoff 组成的确定性内部幂等键。
worker 每项单独获取 commit guard，允许两个 worker 竞争而不会重复提交。响应游标只越过已提交或经固定
authority 明确判定为并发/hold/依赖上限跳过的候选；provider/authority 损坏不推进游标。

单次事务只产生一个有界 audit 和一个 `artifact.retained` outbox。指标限于 scanned/reaped/skips、
expired claims、deleted chunks、最后 commit/cutoff 与 provider generation，不包含高基数业务值。

## 模块边界

- `engine/artifact_retention.rs`：有界 worker、authority 复核、operation 规划；
- `engine/persistence/retention.rs`：State preflight/apply；
- `engine/indexes/sync.rs`：同 sequence 批量 delta 协调；
- `engine/authority/write.rs`：Storage authority 批量 closure/object 投影；
- `api.rs` 与独立 API 测试：鉴权、HTTP 映射和错误稳定性。

每个生产文件保持在 3,000 行以内。CRC、压缩、SIMD dispatch、positioned I/O、ResourceBudget 和设备
governor继续复用共通模块；本事务层不复制 codec 或 I/O 实现，也不把特定 CPU 指令写进持久格式。

## 验证门禁

1. unit：空依赖、最大边界、乱序/重复、跨 tenant、伪造 Evidence、历史 Artifact 不匹配、hold 与截止
   时间竞态均在 mutation 前失败；
2. fault/recovery：Storage prepare、WAL append、publish、索引批次及 runtime catch-up 注入故障无部分
   current 可见性，restart 重放结果一致；
3. integration/E2E：HTTP 鉴权、幂等、双 worker、分页游标、旧 snapshot、audit/outbox 与 backup/restore；
4. HDD：只在 `${PERSISTENT_DIR}` 持久设备记录真实物理 I/O、fsync、P95/P99 和并发矩阵；tmpfs 只可作功能测试；
5. 架构：原生 x86-64 与 ARM64 都通过 build/open/catch-up/query/scrub/corruption/E2E；交叉编译和模拟只
   是预门禁；
6. codec：Raw/LZ4/Zstandard 与 portable/硬件 CRC 路径逐项等价；SIMD 必须运行时探测、标量 fallback
   始终可用，且以目标 HDD workload 实测收益决定默认启用；
7. workspace all-targets/all-features、strict Clippy、正式文档、SDK/C ABI 与 3,000 行门禁通过。

## 不采用

- 不把 provider 输出直接当作删除 authority；
- 不逐对象提交或在失败后补偿拼接“原子性”；
- 不在 runtime 缺失时全 State 扫描；
- 不把多个同 sequence delta 压缩成最后一项；
- 不把 logical tombstone 宣称为物理擦除；
- 不因平台支持 SIMD、io_uring 或 Direct I/O 就绕过基准与正确性门禁。

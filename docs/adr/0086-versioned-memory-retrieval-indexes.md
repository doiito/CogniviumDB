# ADR-0086：版本化 Agent Memory 联合检索与可替换索引

- 状态：Accepted；设计冻结，按独立切片实施
- 日期：2026-09-12
- 关联：ADR-0012、0014、0021、0031、0081、0085；持久 Agent Memory、历史重放、全文/时间索引与 HDD 门禁

## 背景与缺口

现有 Memory 已覆盖 Working/Episodic/Procedural/Reflective、Working TTL、来源引用、乐观版本、tombstone、WAL/backup/recovery 和 tenant 隔离，但公开读取只有当前 `agent_id` 可选过滤，并对 `State.memories` 全扫。`memory_versions` 已保存 system interval，却没有历史 API；Episode 没有独立 event time；文本、类型和时间联合检索也没有接入 provider-neutral index。数据量增大后，全扫会同时放大 CPU、返回前 materialization 和 HDD 恢复后的 cache miss，且调用方无法稳定重放某一系统快照。

不能直接把 Memory 塞入 Resource 属性索引：两者有不同 authority、TTL、版本和权限动作；也不能在 `resources.rs` 内增加专用 hash/倒排/时间表，因为它会绕开现有 IndexProvider capability、watermark、generation、内存治理、故障降级和权威复核协议。

本 ADR 先冻结 wire、authority、索引组合和性能门禁，再实现。记忆巩固、Lesson/DerivedClaim 生成、反馈强化、法规擦除和备份删除追踪另立状态机；数据库不会因为检索频率自动提升、强化或删除记忆。

## 决策

### 1. 稳定 Memory 时间与查询契约

`MemoryWriteRequest` 和 `MemoryRecord` 追加可选 `event_time: TimestampMillis`，serde 缺省为 `None`，因此旧 WAL、backup、SDK JSON 和现有调用方继续可读。Episodic 推荐提供 event time，但第一兼容版本不强制，避免把已存在的合法 Episode 变为不可恢复；缺少 event time 的记录不会命中显式 event-time range。

新增 `MemorySearchRequest`：

```text
agent_id?: string
kinds?: [working|episodic|procedural|reflective]
text?: string
text_mode: any|all                 # default all
event_from?: inclusive millis
event_to?: exclusive millis
snapshot_seq?: u64                 # default current durable head
effective_at?: millis              # default server now，用于 TTL
limit: 1..1000                     # default 100
max_candidates: 1..100000          # default 10000
deadline_ms: 1..30000              # default 1000
trace: bool
```

event range 是半开区间 `[event_from,event_to)`；两端均缺省表示不限制，反向/空区间拒绝。text 规范化后必须至少一个 token，原文不超过 1 MiB，token 数、单 token bytes 和分析工作量受限。`effective_at` 不是客户端时钟 authority，只是可重放 TTL 视图的显式参数；缺省才读取服务器时钟。未来保留策略可以进一步限制调用方查看已过期内容，本阶段仍要求 `memory.read` 且不提供 `include_deleted`。

响应 `MemorySearchResponse` 包含按稳定排序返回的 records、snapshot/effective time 和可选 trace。默认排序为：有 event time 的记录按 event time 降序，无 event time 在其后，再按 id、version 确定性升序。limit 在全部权威 predicate 后应用。相同请求、snapshot、effective_at 和数据必须跨重启/架构产生相同顺序。

保留 `GET /v1/memories?agent_id=...` 兼容端点，其行为不变；新接口为 `POST /v1/memories/search`，要求 `memory.read`，授权先于 body。SDK 可先使用 raw versioned transport，typed helper 在各语言 contract 同步后再标记完成。

### 2. Memory authority 与历史选择

authority 只来自 `memory_versions` 的 system interval：

```text
system_from <= snapshot
AND (system_to IS NULL OR snapshot < system_to)
```

每个 `(tenant,id)` 在 snapshot 最多一个版本；重叠、缺口伪造、version 逆序或 current map 与 open interval 不一致在恢复/verify 时视为 corruption。选中版本必须 tenant 相同、`deleted=false`、TTL 满足 `effective_at < expires_at`（无 expiry 为无限），再应用 agent/kind/text/event predicate。当前 `memories` map 只可作为 current snapshot 快路，不能作为历史真相。

Memory ID 在 index 中继续使用 `ResourceId` 的通用 opaque key 类型，但 CandidateSet domain 新增明确的 `Domain::Memory`；不得伪装为 Resource/Claim/Chunk。Domain 使用字符串 serde，新 variant 不改变旧持久字节，未知旧 reader 会按既有兼容策略拒绝新 descriptor，而不是错误解释。

### 3. 两个逻辑索引与可替换 provider

索引 Registry 新增两个逻辑 index，均受现有 generation/capability/watermark/内存合同约束：

- `memory-fulltext`：默认 `builtin.memory.hybrid` current fallback，允许 shadow build/activate `builtin.bm25` 或后续兼容 FullText provider；字段包含 `agent_id`、`kind`，text 只来自 `MemoryRecord.text`，不把任意 JSON content 隐式字符串化。
- `memory-temporal`：默认 `builtin.scalar`，字段包含 `agent_id`、`kind`，ordered `event_time` 用于 range。后续 B-tree/LSM/分区时间 provider 只要声明相同 capability 即可替换。

`memory_index_delta` 是唯一投影函数：Upsert 写规范字段/text/ordered event time，Delete 移除，非 Memory 提交发 Noop 推进水位。Engine 启动、在线 build、active open、catch-up、commit 后 apply、activate/rollback、backup、lease 和 reclaim 使用与其他索引相同协调器；不得由 Memory handler 直接更新索引。

逻辑 index/provider/domain 兼容表和 artifact 校验 fail closed。默认 current fallback 可以无持久 artifact，但 active 持久 generation 的错误、隔离、重建和 `INDEX_MEMORY` 语义不得弱化。索引 runtime handle 与 provider decoded ownership继续由 ADR-0081 父预算计费。

### 4. 访问路径组合与精确回退

planner 只在 `snapshot_seq == durable head`、相关 index watermark 等于 head、domain/capability/config generation 匹配时使用 current index。历史 snapshot 始终走有界 authority version scan，直到历史 index 独立设计完成。

当前查询按 predicate 选择候选：

- text 使用 `FullText`；mode 不受 provider 支持则整组回退；
- agent/kind 使用 `Exact`，多个 kind 做有界 union；
- event range 使用 `Range(event_time)`；
- 多类候选按 ResourceId 做稳定交集，先选择估计/实测候选较小者，但结果与顺序不依赖计划。

一次 query plan 的任何 provider error、stale watermark、wrong domain、候选超预算、deadline、无效 ID 或集合合同失败，都丢弃整个 candidate plan 并从 authority 起点重新执行；不能从已截断候选继续。若 fallback authority 自身超过 `max_candidates` 或 deadline，返回稳定预算错误，不返回部分结果。

无论 candidate 来源，executor 都回到同一个 snapshot authority 复核 tenant、system interval、deleted、TTL、agent/kind、event time 和使用共通 analyzer 的完整 text predicate。index 不具备 ACL/TTL/历史证明能力。trace 明确报告 access operator、两个 generation/watermark、各路候选数、intersection 数、authority examined/matched、fallback reason 和 budget；不输出 memory text、agent ID、token 或 tenant label。

### 5. 文本语义与分析器

查询与 authority 复核使用注册的 Unicode analyzer stable identity/version。`all` 要求每个规范 token 命中，`any` 至少一个；大小写、CJK unigram/bigram、标点边界与既有 analyzer oracle 一致。provider 返回分数只可用于同一权威匹配集合内的排序扩展；本阶段默认稳定时间排序，不用不可复现浮点分数改变结果顺序。

active generation 必须绑定 analyzer identity/config digest。unknown analyzer、token 上限或 provider position capability 不匹配时回退或拒绝 build，不能悄悄改成 `str::contains` 产生假阴性。Memory content JSON 不进入全文索引，除非未来显式 versioned projection 选择字段。

### 6. TTL、删除与派生副本

过期 Working Memory 在权威读取中不可见，但首次实现不自动产生删除事务；index 中可能仍有其 current candidate，executor 以 `effective_at` 复核丢弃。后台 TTL reaper 必须另行以幂等、审计、WAL 和删除追踪事务实现，不能直接删 index posting。

显式 delete 关闭旧 system interval并写 tombstone，新提交同步删除两个 current index 的 posting。历史 snapshot 在删除前仍可返回旧版本，除非法规擦除策略明确要求物理不可恢复删除。法规擦除必须覆盖 WAL、Base/Run、index artifact、cache 和 backup；本 ADR 不把逻辑 tombstone冒充可证明擦除。

### 7. 模块与文件边界

```text
crates/resource-api/src/memory.rs     Memory wire model、validation、排序 key
src/engine/memory.rs                  write/read/search authority、planner、trace
src/engine/indexes/memory.rs          唯一 IndexDelta 投影与 access adapter
src/api.rs                            只组装路由/response，不承载算法
src/engine/memory_tests.rs            history/TTL/index/fallback/restart oracle
```

现有 `resources.rs` 中 Memory 方法迁到 `engine/memory.rs`；不让该文件继续承担 Resource、Provenance、Receipt 和 Memory 四类职责。若拆出 `resource-api::memory` 会破坏首个兼容提交，可先保留 public re-export，但实现文件必须独立。每个文件继续小于 3,000 行，架构门禁阻止 handler 内索引和 Memory domain 冒充 Resource。

### 8. 指标与资源治理

Engine metrics 增加 current memory count、version count、fulltext/temporal generation/watermark、searches、index plans、fallbacks、candidate/authority examined/matched、expired filtered、deadline/budget rejection。计数饱和且无 tenant/agent/text label。

候选集合、token、union/intersection、authority result 和排序 scratch 都必须有 checked size 与 query-local budget；`max_candidates` 在 provider 请求和 fallback scan 中同样生效。首实现可使用调用级保守预算，不得宣称已纳入全进程父内存，直到 reservation owner 与 response 生命周期接通。

索引 build/open/apply 继续使用 Provider 内存治理；持久 BM25 artifact、backup 和 publication 使用现有设备 I/O governor。查询 current in-memory index 不访问 HDD；重启、build 和未来冷层索引的介质成本必须单列，不能把 warm resident QPS 当作 HDD 结论。

## 正确性与兼容门禁

- 旧无 `event_time` WAL/backup/JSON fixture 可恢复且 legacy list 结果逐字节兼容；新字段在 Rust/Go/Java/C unknown-field 路径不破坏旧 consumer。
- 0/1/多版本、同 seq 边界、更新/删除前后 snapshot、TTL 前/等于/后、event range 开闭边界、无 event time、四 kind 和多 tenant 与独立 brute-force oracle 一致。
- text any/all、大小写、CJK、标点、空/超限、多 token 与 analyzer oracle 一致；索引 candidate 从不产生假阴性，authority 过滤假阳性。
- fulltext/temporal 单路、联合交集、空集合、重复 IDs、stale/wrong-domain/wrong-watermark/unsupported/error/oversized/deadline 都与从头 authority scan 结果一致或返回完整稳定错误，无部分结果。
- build/activate/rollback/catch-up/restart/checkpoint/backup/restore/reclaim 覆盖两个 memory index；索引损坏不破坏 Memory authority，`INDEX_MEMORY` 不隔离健康 artifact。
- 每个 Memory 提交和所有非 Memory 提交后，全部 retained generation 水位等于 durable head；失败 channel 精确降级并进入现有重建流程。
- 46-route 授权门禁扩为 47 个业务 handler；新 search 在 body 前要求 `memory.read`，writer-only/其他 tenant 无法读取。
- x86-64 与 ARM64 对相同 fixture 产生相同 analyzer tokens、descriptor/config/context digest、排序与 JSON；cross compile/QEMU 不关闭原生门禁。

## HDD 与性能门禁

所有端到端/介质报告根必须在 `${PERSISTENT_DIR}` 等持久非 tmpfs 文件系统。环境记录 CPU、内存、kernel、filesystem/mount、块设备链、ROTA/model/scheduler、virtualization、cache 状态和 production revision；Virtual Disk 即使 ROTA=1 也不能称为物理 HDD。

数据矩阵至少为 10k/100k/1m Memory，Working/Episodic/Procedural/Reflective 与过期比例可控，文本 Zipf/中文/英文混合，event time 顺序/乱序，1/10/1,000 agent，current 与 1/10/100 versions per ID。每项至少 30 个交替样本并保留原始数组、P50/P95/P99、95%配对区间、RSS/分配、logical/physical I/O 和 cache 温度。

比较 scan、memory fallback、持久 BM25+scalar active，覆盖 text、agent、kind、event range、三路交集、零命中、高命中、历史、重启冷/暖、checkpoint/backup/rebuild 干扰。功能硬门槛为结果/顺序/TTL/history oracle 完全一致、当前水位无滞后、失败完整回退。100k current 的选择性联合查询 P95 必须比 authority scan 改善至少 5 倍且候选复核不超过 authority rows 的 20%；低选择率/小数据下 P99 不得回退超过 5%。

目标物理 HDD 另测 startup/build/backup 和 active artifact cold/warm；索引减少 CPU 扫描不等于减少物理读取。Memory current 查询若全部 resident，只能报告 in-memory path。原生 x86-64/ARM64 分别达标后才能更新平台 Tier。

不为本切片启用自定义 SIMD、`io_uring`、Direct I/O 或新压缩。文本 tokenization 和集合交集先 profile；持久 artifact 复用现有 CRC/BLAKE3、Raw/LZ4/Zstandard 与 portable fallback。只有相同字节、失败、内存、publication 和双架构目标介质 A/B 同时通过，才可单独评审后端变化。

## 实施顺序

1. 独立提交本 ADR；冻结 wire、authority、domain、逻辑 index 和门禁。
2. 拆分 Memory 模块，追加兼容 model/search validation，先实现纯 authority 历史 oracle 与 HTTP 负路径。
3. 增加 `Domain::Memory`、唯一 delta 投影、两个 default index、commit/catch-up/build/activate/rollback/restart；再接 planner/intersection/fallback。
4. 增加 trace/metrics、OpenAPI/SDK raw contract、backup/recovery/fault/E2E 和结构门禁。
5. 在 production revision 上生成持久路径性能报告；证据支持才更新需求矩阵，物理 HDD和原生 ARM64 未跑则继续开放。

## 不采用的方案

- 不把 Memory 转成普通 Resource 或复用 Resource domain；authority、TTL 和版本语义不同。
- 不在 handler/`resources.rs` 内维护专用倒排表或时间 map；它绕过 provider lifecycle。
- 不让 index 直接返回最终 Memory；候选必须回到固定 snapshot authority。
- 不只保存 current map 后伪造历史查询；`memory_versions` system interval 是唯一历史真相。
- 不把过期过滤等同于物理删除，也不因访问次数自动巩固。
- 不默认索引整个 JSON content；projection 必须显式版本化。
- 不用 `/tmp`、tmpfs 或 warm Virtual Disk 报告关闭物理 HDD 门禁。

## 当前完成判定

兼容 model、authority search、两个逻辑 index、provider-neutral generation 生命周期、联合 planner、完整回退、trace/metrics、HTTP/OpenAPI、Rust/Go/Java/C ABI、恢复与持久目录 E2E 已实现；证据见 [Memory 检索验证记录](../MEMORY_RETRIEVAL_VERIFICATION.md)。ADR-0087/0088进一步让持久虚拟ext4上的100k resident选择性门禁在默认2 GiB Provider子池中完成BM25与Scalar构建，达到43.95倍P95和0.1% authority复核；1m/低选择率/干扰、物理HDD cold/warm和本提交原生ARM64结果尚未完成，因此durable Agent memory仍保持`Partial`。TTL reaper原不在本切片范围，现已由[ADR-0103](0103-bounded-durable-memory-ttl-reaper.md)续接；巩固/反馈、法规擦除和backup删除追踪仍开放。

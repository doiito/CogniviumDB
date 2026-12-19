# ADR-0114：Knowledge 权威投影与有界迁移

- 状态：Approved for implementation
- 日期：2026-09-13
- 关联：ADR-0045、0057、0058、0070、0074、0111、0112、0113；HDD 最终设计第 6、9、11、13、16、18 节

## 问题与范围

Claim 和 Resource 已写入统一 MVCC object projection，但 Observation、Evidence 仍只从全历史 WAL 恢复后的 `KnowledgeState` 读取。`promote` 的前置条件、Evidence 关系查询、检索证据回读和旧库迁移因此仍依赖常驻 HashMap；现有 projection coverage v1 只证明 Claim/Resource，不能在新增对象域后继续代表“全部已知域完整”。

本 ADR 决定 Knowledge 域的最终权威布局、迁移算法和查询端口。实现按可独立验证的提交边界推进，但只有 Observation、Evidence、Claim 的在线写入、旧库完整迁移、权威读取和上层调用点全部切换后，Knowledge 域才可从 Engine 全历史状态中删除。

## 逻辑对象与生命周期

统一对象键仍由版本化、长度定界的 tenant/ID 摘要构造；稳定身份不依赖文件、页、压缩或 checkpoint generation：

```text
object-key(domain, tenant, id) -> MVCC object versions
closure-key(domain, tenant, id, system_from) -> immutable close record
```

| 域 | `system_from` | 更新模型 | 返回语义 |
|---|---:|---|---|
| Claim | `Claim.system_from` | transition 关闭旧版本并写新版本 | 暴露完整双时态区间 |
| Observation | `Observation.commit_seq` | review promotion 关闭旧版本并写新版本 | snapshot 选择版本；公开对象保持现有字段 |
| Evidence | `Evidence.commit_seq` | 创建后不可变 | snapshot 之前存在即可见 |

持久 envelope 明确保存 format version、domain、tenant、ID、`system_from` 和 canonical object。物理 row key/commit/type/schema 必须与 envelope 双向一致。Observation 即使公开模型不含 `system_to`，旧版本也必须具有 closure；snapshot reader 用 closure 验证半开系统区间，不能把“字段未公开”等同于“历史未关闭”。Evidence 不允许同 ID 第二次创建；重复版本仅在迁移时字节完全一致才接受。

## Projection epoch 与覆盖证明

coverage 从“存在一个 marker”改为版本化 epoch 合同。epoch 2 精确表示：截至 head 的 DurableRecord 已完整投影 Resource、Claim、Observation、Evidence，并且所有可变对象的 predecessor closure 完整。epoch 1 marker 只能证明旧域，打开时必须触发 epoch 2 迁移，不能因 head 相同而跳过。

```text
system:object-projection:2:coverage:{head:020}
CoverageV2 {
  format_version,
  projection_epoch,
  head,
  domains_digest,
  source_digest,
}
```

`domains_digest` 绑定排序后的域/type/schema 合同；`source_digest` 绑定恢复 proof 已验证的 `1..head` canonical record 摘要。未知 epoch、错误 head、物理 commit/type/schema、域摘要或 source 摘要一律 fail closed。旧 marker 保留为历史字节，不再授权新 reader。

## 在线原子投影

Knowledge transaction 在 WAL durable 前通过既有 storage prepare 一次预留以下同批 mutation：

1. 新 Observation object；promotion 时同时写 predecessor closure；
2. 可选 Evidence object；
3. 可选 Claim object；
4. DurableRecord、Audit/Outbox 后续域投影以及本 head 的 epoch coverage。

prepare 必须从提交锁内的前一权威状态校验 predecessor tenant、ID、version/status 和 commit sequence。WAL durable 后只消费已经准备好的 capability，不再做可预见 allocation/admission。任一对象 envelope 无法编码、batch 行数/字节超限、storage 落后或 predecessor 不匹配，必须在 WAL append 前拒绝且不消费幂等键。

## 有界旧库迁移

禁止通过给 `KnowledgeState` 增加 `observation_versions: Vec<_>` 完成迁移；这会把磁盘历史重新变成常驻内存。恢复 proof 已验证 canonical record 后，同时把每条 record 映射为零到多个 `ProjectionMutation`，交给 provider-neutral 的 governed external sorter：

```text
validated record stream
  -> constant-record projector
  -> bounded in-memory sorted run
  -> immutable checksummed spill runs
  -> fixed-fan-in k-way merge
  -> LocalStorage::augment_history(sorted iterator)
  -> epoch-2 coverage in the same atomic Manifest publication
```

排序键为 `(ResourceId, CommitSeq)`；相同键只允许完整物理行字节相等。run 大小、run 数、fan-in、单 mutation 大小、workspace、final 输出和 namespace objects 都使用 checked plan，在创建目录、分配 buffer 或读取 payload 前分别从进程父内存和同设备容量池取得 reservation。scratch 使用数据库受管 staging namespace，写入/读取/删除/同步经 `DeviceIoGovernor` maintenance context；错误、取消、panic、ENOSPC 或进程退出均不得发布 coverage，旧 Manifest 保持可读，重启可幂等重做并回收未引用 scratch。

迁移投影器只接受已经通过 recovery sequence/digest 验证的 record，并重算下列状态机：

- 首次 ingest 创建 Observation；Committed 时同时创建 Evidence/Claim；
- ReviewRequired promotion 必须关闭完全匹配的 Observation predecessor，再创建 committed Observation/Evidence/Claim；
- Claim transition 必须关闭期望的 Claim version，再创建新状态版本；
- 重复身份、跨租户引用、倒退/缺失 predecessor、零或越界 sequence 均是 corruption；
- Rejected/ReviewRequired Observation 也持久投影，不能只保存已晋升知识。

## Authority port 与查询迁移

`AuthorityReadSnapshot` 扩展以下对象安全能力，不返回无界集合：

```rust
fn observation(&self, tenant: &str, id: &str) -> Result<Observation>;
fn evidence(&self, tenant: &str, id: &str) -> Result<Evidence>;
fn visit_claims(&self, request: ClaimScan, sink: &mut dyn ClaimSink) -> Result<()>;
fn visit_evidence(&self, request: EvidenceScan, sink: &mut dyn EvidenceSink) -> Result<()>;
```

Scan request 必须绑定 snapshot、tenant、稳定 ID range/continuation、row budget、byte budget 和绝对 deadline；sink 每次只借用一个 batch，Provider 不得保留。索引只产生候选，batch point 经 authority 再校验 tenant、snapshot、valid interval、Claim status 和 Evidence identity。

迁移顺序如下：

1. `promote` 通过 authority point read 校验 Observation；
2. Claim transition/replacement 通过 authority batch point 校验当前 Claim；
3. Evidence join 和 EvidenceBundle 回读使用 Evidence batch/stream；
4. Claim Cypher authority scan、关系执行、verify-answer、GraphRAG 和 index build source 使用 Claim stream；
5. 调用点清零并通过超内存门禁后，删除 `observations/evidence/claims/claim_versions` 全历史 owner，仅保留显式、有字节上限的活动 review/idempotency/control window。

## HDD 与 CPU 加速边界

Knowledge point/batch 优先复用范围路由、deferred page open、同页合并和有界 cache；EvidenceBundle 先按 Artifact/页聚类再晚物化 payload，避免每条关系一次随机寻道。scan 保持 ID/range 单调和 256 行以内借用批次，不能先物化全租户再排序。

CRC、压缩和 canonical digest 继续走版本化 adapter。SIMD 仅允许优化 CRC/hash、typed predicate 或解压 kernel，并必须与 portable oracle 在 x86-64/ARM64 逐字节差分；`io_uring` 仅能位于 `DeviceIoGovernor` 后，在指定物理 HDD 的 cold/warm、队列深度、P99、取消、短 I/O、fsync 和故障矩阵证明确有端到端收益后启用。projection key、envelope 和上层端口不感知 kernel/I/O adapter。

## 模块边界

```text
engine/authority/
├── repository.rs       provider-neutral ports and requests
├── format.rs           object/closure/coverage envelopes and keys
├── read/               local snapshot point, batch and stream adapter
├── write/              transaction projection planner
└── migration/          validated source, external runs and atomic install
```

通用 external sort、checked memory shape、borrowed batch sink 和 staging 生命周期应下沉复用 crate；Knowledge 只提供 record→mutation projector。任一源文件保持低于 3,000 行，目标模块通常控制在 1,000 行以内；测试、bench 与 production implementation 分文件。

## 验证门禁

- format golden/property：domain separation、最大 ID、canonical bytes、epoch/domain/source digest 和跨架构固定向量；
- transaction：ingest/reject/review/promote/transition 的 object+closure+coverage 同批，全部 prepare/admission 故障在 WAL 前零副作用；
- migration：record-only Base、Run、WAL tail、pack+tail、epoch-1 库、多 run/fan-in、重复相等、冲突、截断、损坏、ENOSPC、panic 与每个发布退出点；
- query：清空对应 Engine 集合后 point、历史、Evidence join、EvidenceBundle、Cypher/GraphRAG/index candidate 结果与迁移前 oracle 一致；tenant/snapshot/双时态/状态/ACL 失败关闭；
- memory：数据量超过 process retained limit 仍可 open/migrate/query；每项 allocation 少 1 byte 时前置拒绝，drop 后父子 used 归零；
- 非功能：`${PERSISTENT_DIR}` 持久盘先做功能与 warm 回归；指定物理 HDD 做 cold/warm、30 对、查询+摄取+compaction/backup 干扰、P50/P95/P99、physical bytes、queue wait/service、CPU、RSS/cgroup peak 和恢复 RTO；
- x86-64 与 ARM64 在同一提交执行 correctness、portable/auto CRC、Raw/Zstandard/LZ4、故障、HTTP E2E、迁移与双向 backup/restore。任一原生架构缺席均不得认证完成。

## 不采用的方案

- 不继续扩大 `KnowledgeState` 历史集合，也不以 JSON 长度乘经验系数伪造内存上界。
- 不沿用 epoch 1 coverage 表示新增域完整；marker 的语义必须可版本化验证。
- 不只投影 committed Observation；拒绝和待审核状态同样是审计与晋升权威。
- 不从当前 Observation HashMap 反推历史；promotion predecessor 必须由 canonical record stream 重建。
- 不让 Evidence/Claim 查询直接读取本地页布局，也不让索引候选绕过 authority 复核。
- 不因微基准或 tmpfs 数字默认启用 SIMD、adaptive codec、Direct I/O 或 `io_uring`。

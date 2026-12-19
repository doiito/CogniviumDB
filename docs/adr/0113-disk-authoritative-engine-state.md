# ADR-0113：模块化磁盘权威 Engine State

- 状态：Approved for implementation；行为保持型模块拆分先行，磁盘权威迁移与资源认证开放
- 日期：2026-09-13
- 关联：ADR-0047、0057、0058、0070、0081、0111、0112；HDD 最终设计第 4、6、7、13.1、13.3、16.1、18 节

## 问题与边界

当前 `Engine::State` 同时保存知识事实、语义编译结果、资源与 Memory 全历史、Outbox、统计和索引目录。启动恢复虽然已经流式扫描 WAL/恢复包并以分页摘要对拍，但第二遍仍将全部业务历史重建到一个进程内对象；部分查询和索引重建也直接遍历这些集合。因此数据库容量仍受内存限制，不能把 WAL frame 与 proof 已有的常数/有界工作集外推成完整恢复有界。

不能用 durable JSON 长度乘固定系数来掩盖该缺口。Ontology 闭包、推理、Projection 和容器 capacity 可能相对输入产生非线性放大；事后统计也不能阻止 allocator 已经越过上限。在线提交若在 WAL durable 之后才因 State 内存拒绝，还会制造本可在提交前避免的 recovery-required 状态。

本 ADR 决定最终结构，并规定可独立验证的迁移顺序。最先实施的模块拆分只改变源码所有权，不改变内存性质；完成对应磁盘端口、查询迁移和资源门禁之前，需求状态必须保持 Partial。

## 决策

### 领域状态与组合根

`engine/state/` 按一致性和生命周期拆为五个领域，不允许再次形成单文件全局状态仓库：

```text
EngineState
├── KnowledgeState   Observation、Claim/Evidence 当前视图与兼容窗口
├── SemanticState    Context/Shape/Ontology/Projection 的有界活动 generation
├── ResourceState    Resource/Memory 当前写窗口与 TTL 调度游标
├── DeliveryState    Outbox/Audit 消费进度和有界发送窗口
└── CatalogState     IndexCatalog 与 Statistics 的有界控制面
```

第一步将现有结构定义从组合根移入 `engine/state.rs`，固定所有权边界并保持调用行为；随后每个领域迁入独立子模块。任何文件继续遵守 3,000 行硬门禁。组合根只持有 `RwLock<EngineState>`、磁盘 authority port、资源 capability 和协调锁，不实现领域存储算法。

### 磁盘 authority port

在现有 `StorageEngine` snapshot/prepare/publish/checkpoint 合同之上增加 Engine 内部、可替换的 `AuthorityRepository`：

```rust
trait AuthorityRepository {
    fn current(&self, domain: Domain, tenant: &str, id: &str, at: CommitSeq)
        -> Result<Option<AuthorityObject>>;
    fn history(&self, request: HistoryRequest, sink: &mut dyn HistorySink) -> Result<()>;
    fn scan(&self, request: ScanRequest, sink: &mut dyn AuthoritySink) -> Result<()>;
}
```

端口只返回权威对象或向 caller-owned sink 流式发送，不返回无界 `Vec`。`HistoryRequest`/`ScanRequest` 必须携带 tenant、稳定键范围、row/byte budget、绝对 deadline 和 snapshot；无范围全库扫描只允许维护调用并使用外排/分页算法。首个本地 adapter 复用已发布的 MVCC object projection，逐域补齐 Observation、Evidence、Memory、语义文档、派生行、Audit 与 Outbox，不复制新的旁路文件格式。

索引仍然只产生候选。候选必须通过 `AuthorityRepository` batch point/range 复核 tenant、snapshot、双时态、删除和 Claim 状态，不能回退到完整 Engine HashMap 扫描。索引 build/rebuild 使用固定 snapshot 的流式 source；大规模排序、图构建和全文/向量构建继续走已有受治理 external pipeline。

### 提交与恢复

在线提交顺序保持 prepare → WAL durable → authority publish。新增或替换的内存窗口、控制面 generation 和同步约束必须在 prepare 前计算 worst-case peak/retained plan，并从进程父池取得 reservation；reservation 与 prepared capability 一起持有，cancel 释放，publish 后转交唯一常驻 owner。WAL durable 后不得再发生可预见的内存准入。

恢复分三条流：

1. proof pass 只构建已治理的序号摘要；
2. authority reconciliation 只对 storage watermark 之后的 WAL tail prepare/publish，不构造全历史 State；
3. control bootstrap 从 authority 按领域读取活动 generation、消费 cursor 和受配置限制的当前窗口，索引由 artifact reopen 或固定 snapshot 流式重建。

WAL/恢复包解码必须在分配前取得独立 transient reservation。其上界由版本化 record codec 的结构 shape、字段长度/元素限制和 architecture-stable allocation envelope checked 计算，不允许使用未经证明的比例估算。reservation 覆盖 raw frame 仍存活时的 decoded object、校验和单条 apply scratch，visitor 返回即释放。需要保留的内容必须转入对应窗口或 Provider 的常驻 owner，不能借用 transient token。

### 内存模型

每个领域公开 `plan_open`、`plan_apply` 和 `resident_memory_bytes` 合同：

- estimator 使用固定宽度计费常量，覆盖 x86-64/ARM64 的 element、entry、allocation 和 owner envelope；
- capacity 而非 length 进入实际 retained charge；共享 `Arc` 只由唯一 owner 计费一次；
- reserve 先于 `try_reserve`/decode/build，actual 不得超过 plan；超过即 contract failure，generation 不发布；
- activity window、cache、TTL batch、Outbox delivery 和 statistics sketch 均有独立配置上限，但全部 child 向同一 process parent 借用；
- heap ownership 指标与 RSS、page cache、cgroup current/peak 分开报告，不以其中之一替代另一个。

完整历史和大对象只驻留磁盘页/cache，不再由 Engine State 永久持有。活动 schema generation 也必须有数量/字节上限；旧 generation 依赖不可变 authority 与 artifact lease，不能无限保留 compiled clone。

### HDD、算法与可扩展性

本地 authority 继续使用范围可路由 Delta/Run/Base、批量 point、deferred page open、bounded cache 和顺序 scan。领域端口不暴露 HashMap、BTreeMap、页大小或具体压缩算法，便于替换存储与索引实现。

CRC/压缩继续经过现有版本化 adapter；SIMD 只优化 codec/hash/typed filter 等纯计算 kernel，并以 portable oracle、x86-64/ARM64 差分和目标介质端到端数据准入。`io_uring` 只可作为 `DeviceIoGovernor` 后的 Linux I/O adapter，在真实 HDD 队列深度、P99、取消、短 I/O、fsync 和故障语义均优于同步路径时启用；磁盘格式与上层 repository 不感知该选择。

## 实施与提交边界

1. 先提交本 ADR；随后做行为保持型 State 模块拆分、依赖检查和现有全量测试。
2. 建立 architecture-stable record/state memory shape 与 transient decode capability，覆盖 WAL、恢复包、checkpoint、verify 和 backup visitor。
3. 按 Knowledge → Resource/Memory → Semantic → Delivery → Catalog 补齐 object projection 和 repository contract tests；每迁移一域即删除对应全历史集合及扫描旁路。
4. 将查询 authority 复核、TTL、Outbox、索引 build/rebuild 和 verify 切换为 point/batch/range/stream port。
5. 删除全历史 replay，完成 tail-only reconciliation、受治理 control bootstrap、超内存 E2E、cgroup/RSS 与故障矩阵。
6. 在持久 `${PERSISTENT_DIR}` 功能盘和指定物理 HDD 上执行 cold/warm、30 对性能、并发摄取/查询/compaction/backup 干扰、重启 RTO；同一提交执行原生 x86-64/ARM64 和双向格式恢复。

每个边界必须设计、实现、单元/集成/E2E、故障和非功能证据一同提交；不得等全部重写后补测，也不得因某一领域完成而将整项标记 Complete。

## 验收硬门禁

- 数据规模超过 process retained hard limit 时仍能 open、point query、范围分页、写入和 checkpoint；Engine heap ownership 不随历史总量线性增长。
- 任一 transient/retained 准入少 1 byte 时，在对应 allocation、WAL append 或 namespace mutation前拒绝；释放竞争 owner 后可重试，父子 used 最终归零。
- 恢复只物化单 record、单 page/row-group、受限 control window 和已声明 Provider workspace；无全文件 mmap、`Arc<Vec<all rows>>` 或全历史集合。
- snapshot、双时态、tenant、幂等、Outbox、索引 watermark、backup/restore 与损坏 fail-closed 结果和迁移前 oracle 一致。
- 单元、property、集成、进程故障、HTTP E2E、sanitizer、strict Clippy、依赖/文档/3,000 行门禁全部通过。
- Linux x86-64 与 ARM64 是同级硬门禁；canonical bytes、portable CRC、查询结果、错误码和恢复结果跨架构一致。
- 指定物理 HDD 的 cold/warm P50/P95/P99、吞吐、physical bytes、queue wait/device service、CPU、RSS/cgroup peak 和恢复 RTO 有原始报告；tmpfs 或 physical I/O 为零的结果不得认证 HDD。

## 不采用的方案

- 不按 durable JSON 长度乘经验系数给完整 State 计费；该方法无法证明非线性派生和 capacity 上界。
- 不在 apply 后才 reservation；越界分配已经发生，且 WAL durable 后拒绝过晚。
- 不把完整 State 序列化、clone 或重建候选来估算内存；它本身制造与数据量线性甚至双倍的未治理峰值。
- 不只给现有 HashMap 设置总记录数上限并宣称支持超内存数据库；这只会将 OOM 改成容量拒绝。
- 不让查询或索引直接依赖本地文件布局；扩展算法必须通过 authority/index SPI 与统一资源合同接入。
- 不因 CPU microbenchmark 有收益默认启用 SIMD 或 `io_uring`；必须通过双架构和目标 HDD 端到端门禁。

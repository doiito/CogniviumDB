# ADR-0103：有界、持久且可审计的 Agent Memory TTL Reaper

- 状态：Superseded in transaction contract by ADR-0351；expiry目录与历史性能证据继续有效
- 日期：2026-09-13
- 关联：ADR-0012、0054、0058、0085、0086；持久记忆、WAL/恢复、授权、HDD 与跨架构门禁

> 2026-10-01说明：本ADR记录首版逐对象提交设计，仅作为历史决策和候选选择性能基线。
> 当前生产合同由[ADR-0351](0351-atomic-idempotent-memory-ttl-batch.md)取代：显式幂等key、
> 每tenant请求一个原子WAL提交、零候选耐久提交、全量WAL前预验证、typed恢复重放，以及
> `memory.ttl_batch_reap`/`memory.expiry_batch_committed`单批事件。下文“逐项提交”、内部key和旧事件名
> 不表示当前API行为。

## 背景与问题

Working Memory 已要求有限 `expires_at`，列表、联合检索和指标都在权威读路径按半开边界 `effective_at < expires_at` 过滤。过期对象即使仍存在于 current map 或派生索引中也不会泄露。但是当前系统不会为过期对象产生 tombstone，导致 current authority、历史版本、WAL、checkpoint、backup 和索引回收之间没有可审计的删除事件，长期运行还会积累过期 current 对象。

直接周期性扫描 `State.memories: HashMap` 再排序不是生产方案：每个小批次仍消耗与全库 current memory 数量成正比的 CPU 和临时内存；在 HDD 恢复、checkpoint 或索引构建并发时会放大尾延迟。直接删除全文/时间索引 posting 同样错误，因为 index 不是 authority，且会绕开 WAL、system interval、CDC、audit、恢复与重建协议。

本 ADR 先冻结逻辑删除、调度目录、并发、游标、授权、资源和验证契约，再实现。法规可证明擦除、legal hold、备份删除追踪和历史版本物理回收是后续独立状态机；本能力不得宣称完成这些治理要求。

## 决策

### 1. 到期与删除语义

只有满足以下全部条件的 current record 才可由 reaper 删除：

- tenant 与请求的安全上下文一致；
- `kind == Working`；
- `deleted == false`；
- `expires_at == candidate.expires_at`；
- `version == candidate.version`；
- `expires_at <= cutoff`。

TTL 边界继续是半开区间：在 `now == expires_at` 时读取不可见且可回收。`cutoff` 缺省取一次服务器墙钟并在整批中固定；显式值只能用于可重放运维且不得晚于服务器当前时间，防止调用方提前删除尚未到期的数据。非 Working Memory 即使异常携带 expiry 也不会进入调度目录。

删除关闭旧版本的 system interval，追加 `deleted=true`、`version+1` 的 current tombstone，并通过现有 Integration、WAL、Storage、audit、Outbox、index delta 和恢复链路提交。事件固定为 `memory.expired`，审计 action 固定为 `memory.ttl_reap`，以区别显式用户删除。历史 snapshot 在 tombstone 前仍可看到未过期版本；TTL 的 `effective_at` 过滤仍独立生效。

### 2. 有序到期目录

`State` 增加只由提交 apply/recovery 重建的 current 调度投影：

```text
MemoryExpiryKey = (tenant_id bytes, expires_at i64, memory_id bytes)
memory_expirations: BTreeMap<MemoryExpiryKey, expected_version>
```

tuple 比较使用 Rust 字符串 UTF-8 字节的确定性全序；它不依赖 native endian、指针宽度、CPU feature、进程随机 hash 或 locale。相同 WAL 在 x86-64 和 ARM64 必须得到相同目录与选择顺序。该目录不新增磁盘格式：启动由已验证 durable records 的 apply 路径重建，因此 WAL、recovery pack 和 backup 仍只有一个 Memory authority。

每次 Upsert/Delete apply 必须先精确移除该 ID 的旧 Working expiry key，再在新 record 是未删除 Working 且有 expiry 时插入新 key。重复 key、key/version 与 current map 不一致、Working 缺少 expiry，以及同一 current ID 存在多个目录项均属于 corruption；不能静默留下可能删除错误版本的 stale entry。离线/启动验证必须证明 current map 与目录双向等价。

租户是 key 的第一列，因此单租户范围不会遍历其他租户。选取成本为 `O(log N + batch)`，只克隆至多 `max_items + 1` 个固定元数据候选；不克隆 content/text，不扫描 `memory_versions`，也不物化全租户 ID 集合。

### 3. 公共维护 API 与游标

新增协议无关维护操作：

```text
POST /v1/memories/maintenance/reap-expired

MemoryTtlReapRequest {
  cutoff?: TimestampMillis,       # default: server now; explicit <= server now
  after?: { expires_at, memory_id }, # exclusive, same tenant implicit
  max_items: 1..1000,             # bounded default
  deadline_ms: 1..60000
}

MemoryTtlReapResponse {
  cutoff,
  scanned,
  reaped,
  concurrent_skips,
  last_commit_seq?,
  next_after?,
  deadline_exhausted
}
```

`after` 是无状态稳定游标，不含 tenant，也不是 authority 或 snapshot token。候选按 `(expires_at, memory_id)` 升序选择，`next_after` 只在本次选择已证明还有候选时返回。并发写可能在游标之前插入新的到期项；调用方完成一轮或收到空游标后必须从 `after=None` 开始下一轮。过期记录始终已在读路径隐藏，所以这种批次公平性不造成可见性错误。

请求不提供“整批原子”假象。每个 tombstone 是独立 strict commit；进程在第 k 项之后退出时，前 k 项已持久，剩余项保持未提交。重启或重试从目录重新选择即可收敛，不会重复删除。若某项在选择后被续期、显式删除或更新，锁内重验证把它计为 `concurrent_skips`，不得覆盖新版本。持久化、corruption 或资源错误立即终止调用；调用方不得根据错误假设此前项目均未提交。

`deadline_ms` 覆盖选择与逐项提交。deadline 在已提交事务之间检查，不中断 WAL append/sync；到期时返回成功响应并设置 `deadline_exhausted=true`，保留可继续游标。它不是部分失败错误。

### 4. 幂等、审计与事件

每个候选的内部 idempotency identity 由版本化域、tenant、memory ID、expected version 和 expiry 的 canonical length-prefix/little-endian bytes 计算 BLAKE3，形成不超过 512 bytes 的 key。它不包含批次 cutoff 或 cursor，所以相同逻辑到期删除跨调度重试保持同一 identity；版本变化必然改变 identity。

正常重试通常因 expiry key 已移除而不再选中。若进程在 durable commit 后、内存 apply 前退出，恢复重放会同时恢复 tombstone、audit、Outbox、idempotency response 与目录移除。index 同步失败只会把 Engine 标为 not-ready并走既有 catch-up/rebuild，不得撤销已确认 tombstone或重新暴露过期对象。

审计和 Outbox 不包含 content、text、agent ID、tenant label 或 expiry。aggregate ID 是 memory ID；需要 expiry/version 的运维关联从已授权历史 authority 获取，避免观测标签和事件载荷泄露敏感内容。

### 5. 授权与运行边界

新增 `memory.manage`，与 `memory.read`、`memory.write` 分离。HTTP handler 必须在读取 JSON body 前完成认证和 capability/purpose/workspace/resource-domain 检查；tenant 只来自授权 principal。writer-only、reader-only、其他 tenant 和 deny rule 都不能运行 reaper。兼容 owner 凭证仍按既有全部 action 规则工作并保留 legacy 告警。

数据库提供确定性维护 primitive 和 HTTP/SDK 调用，不在核心内创建不可停止的定时线程。部署层可按间隔调用；重试、leader election 与调度属于外部运维控制面。单提交器和版本重验证保证多个 worker 同时运行也不会重复 tombstone。

### 6. 资源、指标与 HDD 行为

新增低基数累计指标：

- current expiry directory entries；
- reaper runs、candidates、reaped、concurrent skips；
- deadline exhausted、failures；
- 最后成功 cutoff 和最后成功 commit sequence。

不使用 tenant、memory ID、agent ID、text 或错误原文作为标签。计数采用饱和语义。候选元数据必须有 checked 字节估算并受固定 `max_items`/ID 长度上限约束；删除正文只复用已存在 current record，不能建立 batch 级 payload clone。

每项删除复用 strict WAL 顺序 append/sync、Storage publication 和 index delta；因此批量吞吐首先受 HDD durable sync 限制。首实现不合并多个对象为一个未经验证的新 WAL batch，也不启用 `io_uring`、Direct I/O、新压缩或自有 SIMD。CRC 继续使用共通 CRC-32/IEEE runtime：x86-64/ARM64 capability 与 self-test 通过时可选现有硬件 backend，portable slicing-by-8 保持相同磁盘字节与 oracle。WAL payload 不新增压缩；小 tombstone 的压缩通常会增加 CPU/格式复杂度，只有目标介质、双架构、故障和恢复 A/B 通过独立 ADR 后才能改变。

性能报告必须把候选选择 CPU、WAL data/metadata logical I/O、device service、governor wait、wall/CPU latency、reaped/s 和写放大分开。`${PERSISTENT_DIR}` 持久虚拟 ext4 只能证明真实文件路径和相对算法成本；只有记录块设备链、ROTA/model/scheduler、cache 状态并在指定物理 HDD 上执行的结果才能关闭 HDD 门禁。

### 7. 模块边界

```text
crates/resource-api/src/lib.rs       兼容 wire model 与有界 validation
src/engine/memory_ttl.rs             expiry key、选择、重验证、运行响应
src/engine/memory.rs                 普通 Memory CRUD/search，不承载调度算法
src/engine/persistence.rs            apply 时唯一目录维护与 corruption 校验
src/api.rs                           route/handler 组装，不承载 reaper 算法
src/api/authorization.rs             memory.manage capability/extractor
src/engine/memory_ttl_tests.rs       状态机、恢复、并发、限额与 index oracle
```

每个源码、正式设计和报告文件保持小于 3,000 行。若 `resource-api/lib.rs` 或 `persistence.rs` 接近维护边界，应优先拆模块，不把 reaper 继续堆入 `engine.rs`。

## 正确性与生产门禁

- TTL 前一毫秒、等于、后一毫秒；负 timestamp、`i64::MIN/MAX`、非法/过长 cursor ID、0/1/1000/1001 limit 与 deadline 边界。
- create、续期、缩短、Working→其他 kind、显式 delete、reaper delete 后，expiry 目录与 current map 双向等价；旧 WAL/backup/recovery pack 无目录字段仍可重建。
- 多 tenant 相邻 key、相同 expiry、多字节 UTF-8 ID、分页无重复/遗漏；单批只 materialize `max_items+1` metadata。
- 选择后 concurrent renew/delete/update、两个 worker 竞争、同请求重试、commit 后进程退出、index apply failure 与重启 catch-up；任何新版本不得被旧候选删除。
- tombstone 的 system interval、audit action、Outbox type、idempotency、historical snapshot、current list/search、全文/时间 index posting 与 authority oracle 完全一致。
- WAL header/payload corruption、storage/WAL sync failure、资源拒绝和 index failure 不产生未记录删除或重新可见；严格错误码保持稳定。
- 新 route 在 body 前鉴权；`memory.manage` allow/deny、purpose/workspace、跨租户和 legacy owner 回归；OpenAPI、Rust/Go/Java raw helper 与 C ABI 兼容性按公开范围同步。
- architecture/formal-doc、strict Clippy、全 workspace all-target tests、production build、HTTP E2E、checkpoint/backup/restore/restart 和双原生 x86-64/ARM64 CI 全部阻断。
- 100k/1m current memory、0/1/10/90% expired、1/1000 tenant、顺序/集中/随机 expiry：选择 CPU 与 materialized metadata 对 batch 有界；与全表 scan 对照至少 30 个交替样本。
- 物理 HDD 上测 1/16/128/1000 items 的 cold/warm、单次与持续 sweep、前台 search+ingest+checkpoint+backup 干扰 P95/P99；报告成功/失败都保留，不用 `/tmp` 或 tmpfs 数据替代。

## 实施顺序

1. 独立提交本 ADR，冻结语义、API、目录、并发和门禁。
2. 实现 wire validation、`memory.manage` 和独立 `memory_ttl` 模块；先用纯状态机测试目录投影与候选边界。
3. 接入 apply/recovery、逐项 strict commit、audit/Outbox、metrics 和 index 同步；增加故障、并发、checkpoint/backup/restart测试。
4. 同步 OpenAPI、SDK、C ABI适用范围、运维/测试/需求矩阵和 HTTP E2E；执行完整生产门禁。
5. 在 clean production revision 上生成 `${PERSISTENT_DIR}` 算法报告；物理 HDD、原生双架构和长期干扰未执行则相应需求继续保持 `Partial`。

## 不采用的方案

- 不按周期全扫 `HashMap` 或 `memory_versions`；批次小不能抵消全库扫描成本。
- 不把 expiry 目录作为第二份持久 authority；它必须可由 durable records 确定性重建。
- 不让 index TTL filter 或 posting 删除替代 tombstone；index 只提供候选。
- 不用一个未经故障验证的大 batch WAL frame减少 sync；吞吐优化必须保持逐项可审计语义或另行设计真正原子 batch。
- 不允许显式未来 cutoff、跨 tenant cursor 或从请求 body 接受 tenant。
- 不把逻辑 tombstone、WAL retention 或 checkpoint 误称为法规可证明擦除。
- 不因“可能更快”默认增加 SIMD、压缩、`io_uring` 或 Direct I/O。

## 当前完成判定

设计提交`b86b7d8`、功能提交`27f6817`和性能基准提交`e093b3a`完成了wire、expiry目录、逐项strict reaper、恢复验证、`memory.manage`、低基数指标、OpenAPI、Rust/Go/Java raw helper、C ABI v1.2及HTTP E2E。WAL不确定性测试证明恢复/重试收敛；checkpoint、backup/restore、并发续期和双worker保持一个tombstone/audit/outbox。

绑定`e093b3a`的x86-64 release报告在100k current、10%到期和batch 1/16/128/1000上完成30对交替样本。expiry目录相对全扫描的P95 wall比例依次为0.0020%、0.0093%、0.1024%、1.0795%，线程CPU比例为0.0021%、0.0097%、0.1088%、1.0946%，四组均通过至少5倍门禁；逐样本结果与全扫描oracle相同。计时区间physical read/write为0，因此这是resident算法证据。

报告位于`${TEST_BLOCK_DEVICE}` ext4，但设备型号是Virtual Disk；它不是物理HDD认证。1m、0/1/90%到期、1000 tenant、cold/warm逐项fsync、前台search/ingest/checkpoint/backup干扰、法规擦除/hold，以及原生ARM64仍保持开放。该结果不授权新压缩、手写SIMD、Direct I/O或`io_uring`；现有共通CRC在本机选择`x86_pclmulqdq`且不改变磁盘字节。

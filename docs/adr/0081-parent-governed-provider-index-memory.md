# ADR-0081：父级治理的 Provider 索引内存合同

- 状态：Implemented/Partial Verification；正确性、Engine 接入、x86-64 build/warm-open 已完成，单条 apply 尾部、原生 ARM64 与物理 HDD 门禁仍开放
- 日期：2026-09-11
- 关联：ADR-0010、0031、0048、0063、0067～0070、0080

## 背景与问题

ADR-0080 已在读取第一个 payload byte 前治理原始索引 artifact snapshot，并让 charge 随最后一个 snapshot owner 释放。但是 BM25 postings、ANN 精确向量与候选图、知识图拓扑、标量二级结构和内存 fallback 在 build/open 后形成了新的常驻堆对象；其大小不等于 artifact bytes。压缩率、重复 key、collection node、capacity、算法辅助结构和增量 overlay 都可能造成解码放大。把 `statistics().bytes` 在分配完成后补记账无法阻止瞬时越界，把 artifact 大小乘固定倍数也不能为可扩展 Provider 提供可信上界。

索引 build 还会同时持有 builder 输入、构建中的结构、编码 artifact 和返回的运行时 handle；open 会同时持有已由 ADR-0080 计费的 raw snapshot、解码临时量和最终 handle；apply 可能 clone 当前 overlay 后才提交。只治理最终常驻量会遗漏这些峰值。相反，把本地 Engine 的 governor 类型塞进每个算法会污染稳定 SPI，并使远端或测试 runtime 难以复用。

## 决策

### 1. 公共、强制且版本化的内存合同

`index-api` 增加只描述 allocation ownership 的 checked 类型：

~~~rust
pub struct IndexMemoryEstimate {
    pub peak_bytes: u64,
    pub retained_bytes: u64,
}

pub trait Index {
    fn resident_memory_bytes(&self) -> Result<u64>;
}

pub trait MutableIndex {
    fn apply_memory(&self, deltas: &[IndexDelta]) -> Result<IndexMemoryEstimate>;
}

pub trait IndexProvider {
    fn build_memory(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        deltas: &[IndexDelta],
    ) -> Result<IndexMemoryEstimate>;

    fn open_memory(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        artifact: &ArtifactSnapshot,
    ) -> Result<IndexMemoryEstimate>;
}
~~~

`peak_bytes` 是操作期间 Provider 所有堆对象同时存活时的保守绝对上界，包含最终常驻对象；`retained_bytes` 是操作成功后 handle 所有对象的保守上界，且必须不大于 peak。build 的 peak 还必须包含 builder、算法临时对象和返回的 artifact buffers；其 retained 只描述运行时 handle。open 的 peak 不重复包含 `ArtifactSnapshot`，因为 raw owner 已独立向同一个进程父池计费，但必须包含所有 decoded 临时对象。apply 的两个值分别描述该 handle 在本次变更期间和成功后的绝对大小，而不是增量。

这些方法是 Provider 能力合同，不提供“零内存”默认实现。未实现、overflow、`peak < retained`、操作后实际值超过声明，均以稳定 `INDEX_MEMORY_CONTRACT` 失败关闭。新 Provider 只有实现合同并通过通用 contract suite 才能注册到生产 runtime。它是逻辑 allocation ownership 上界，不宣称等于 allocator RSS；公式必须计入 collection capacity/node、字符串/向量 capacity、共享控制块和保守 allocation overhead，不能只累计 payload 长度。

全文 Analyzer 和 ANN 内部 `VectorAlgorithm`/`VectorCandidateIndex` 同样是可替换的分配主体。它们分别增加 build/analyze/open peak 与返回对象常驻量合同；上层 Provider 必须组合而不能覆盖子合同。任一子算法缺少合同即拒绝生产注册，防止通过嵌套 SPI 绕过边界。

### 2. 独立 index-runtime 与所有权

增加独立 `index-runtime` crate。它只依赖 common allocation budget 与 index-api，不依赖 Engine、本地 artifact store 或具体算法。`IndexMemoryRuntime` 持有 caller-owned `SharedMemoryBudget` 子池、成功 build/open/apply 次数、拒绝数和合同违规数。

`GovernedMutableIndex` 包装 Provider handle，并持有不可 Clone 的 `MemoryReservation`。外层 `Arc` clone 只共享同一 wrapper 和一次 charge；旧 generation、查询 lease 或 retained catalog handle 任一仍存活时 charge 保留，最后 owner drop 后父子 used 同时释放。

build 在 `create/ingest/finish` 前一次性预留声明 peak。`GovernedBuildOutput` 在 artifact buffer 仍可被调用方持有时保留 peak owner；非持久结果在确认 artifact 集为空后缩至实际常驻量并转成 governed handle。持久结果提供受控 publish 方法：先取 watermark/verification，再丢弃 build handle，保持 artifact 所需 charge直到 `ArtifactStore::publish` 消费 buffers；返回后释放 build charge。Engine 随后通过独立 governed open 获得最终 handle。调用方不能取走裸 `artifact_files` 而提前释放 owner。

open 先由 ADR-0080 获得 raw snapshot，再在调用 `provider.open` 前预留 decoded peak。成功后检查 `resident_memory_bytes <= retained_bytes <= peak_bytes`，缩减到实际声明常驻量并把 reservation 移入 wrapper；失败或 unwind 自动释放 decoded reservation，raw snapshot 仍按自身 owner 规则释放。

apply 由 wrapper 的 accounting mutex 串行化：在调用 Provider 前读取并核对当前实际常驻量，取得 apply estimate，再把现有 reservation 原子 grow 到 peak；准入失败时不得调用 inner apply。成功后复测实际量并 shrink 到该值。Provider 必须保证错误返回不改变可见索引；若错误后常驻量增长，wrapper 保留足以覆盖已声明 peak 的 charge、标记合同违规并使 generation 不再可服务，不能假装回滚成功。锁顺序固定为 wrapper accounting lock 再进入 Provider 内锁，查询不取得 accounting lock，避免与读路径形成反向依赖。

### 3. 统一 checked charge 工具

`index-api::memory` 提供无分配、无 unsafe、架构无关的 checked estimator primitive：fixed object、allocation、String/Vec capacity、BTree/Hash entry 和 `IndexDelta` 深度 charge。所有加法、乘法和 `u64 -> usize` 转换均检查 overflow/isize 边界；x86-64 与 ARM64 使用同一显式 v1 常数，不能用平台 `size_of` 改变准入语义。

各内置 Provider 在自己的 `memory.rs` 组合公共 primitive，并在 build/open 与成功结构变更时遍历实际私有结构计算并缓存 charge；`resident_memory_bytes` 的运行时查询必须为 O(1)，不能在每次准入前重扫整个索引。pre-allocation 估计只能读取输入 slice、已计费 artifact bytes、固定 metadata header 和已存在索引，不得为“估计”构造 postings、token、拓扑或候选图。二进制 codec 应提供只扫描 header/count/string length 的无分配 inspection；合法 input 的 estimate 必须不低于操作后实际 charge，损坏输入仍由正式 decode/verify 给出权威错误。格式内 shape 摘要只有在正式 decoder 逐项消费、并在对应分配前拒绝低报时才可作为 O(1) 准入依据；不能信任一个与 decoder 不绑定的计数字段。

Analyzer 合同必须依据输入 byte/character 上界覆盖 token Vec、term strings 与规范化临时量；ANN 候选算法合同必须覆盖 points 排序副本、nodes、各层 neighbors、entries/lookup、编码 buffer 和 open decode。通用 fixture 会用不同 tenant/key 长度、Unicode、高维向量、稀疏/密集图、替换/删除/noop 交叉验证声明与实际。

### 4. Engine 配置、指标与失败语义

`ResourceGovernorConfig.index_provider_memory_hard_bytes` 默认 2 GiB，必须非零且不大于进程 `retained_memory_hard_bytes`。CLI/环境变量为 `--index-provider-memory-bytes` / `COGNIVIUM_INDEX_PROVIDER_MEMORY_BYTES`。Engine 在创建数据库目录前完成 child-limit 校验，然后把父级 child pool 注入一个 `IndexMemoryRuntime`；所有启动 fallback、scalar、persistent open、在线 shadow build、activate/rollback reopen、catch-up 和 commit 后 apply 都必须经过它，禁止保留裸 Provider 调用旁路。

父池允许不同 child 借用但守住总上限，因此 artifact raw、provider decoded、page codec、memtable 和 metadata scan 的并发峰值会在同一 aggregate boundary 竞争。Provider 配额不是预切 2 GiB 的物理分区。

预算不足映射为 retryable `INDEX_MEMORY`/Engine Backpressure。启动时活动 generation 的 decoded 准入失败直接阻止启动；不得 quarantine 健康 artifact、不得计为 corruption、不得静默重建或降级。在线 build 在任何分配前被拒绝时不发布 artifact、不写 catalog；publish 后 governed reopen 被拒绝时，只能按 ADR-0080 规则处理同操作未引用孤儿，reason 明确为 memory admission，允许相同 idempotency key/generation 重试。apply 在调用 inner 前被拒绝时索引和 watermark 不变；权威事务可按现有 index-sync 故障策略保留 durability，但对应 generation 必须进入可观测 rebuild/blocked 状态，不能报告同步成功。

metrics/status 至少暴露 `index_provider_memory {used,peak,limit}`、build/open/apply admissions、rejections 和 contract violations。静止空库仍会为两个 fallback handle 保留非零 charge；释放 Database 或回收最后 generation lease 后相应 charge 必须下降，不能再用“used 必须为零”作为运行中健康条件。

### 5. 启动与在线路径优化

启动优先打开 catalog 中已激活的持久 generation，只在不存在或确认为损坏/不可用时构建语义等价 fallback；内存背压不触发 fallback。这样避免每次正常启动先构建并立即丢弃大型 exact fallback。非持久 `claim-current` 与 `resource-current` 仍按固定 state snapshot 构建并受同一 runtime 治理。

在线持久 build 的临时 handle 不进入 retained map；artifact 成功持久发布后丢弃 build owner，再执行 raw snapshot + decoded open，以免 build peak、artifact raw 和最终 decoded handle无必要地长期叠加。若 Provider 能在未来证明 build handle 与 reopened handle具有完全相同的持久校验语义，可通过新 ADR 增加 ownership transfer 快路径，本版本不做推断。

## 模块拆分

- `index-api/memory.rs`：稳定估计类型、checked primitive 和通用 delta estimator；
- `index-runtime/lib.rs`：parented pool、metrics、governed build/open；
- `index-runtime/governed.rs`：handle wrapper、apply 准入和 lease ownership；
- 各 Provider 的 `memory.rs`：私有结构实际 charge 与 build/open/apply estimate；
- `engine/index_resources.rs`：配置预检和 runtime 构造；
- `engine/indexes.rs`：仅保留 catalog/lifecycle 编排，接近 2,400 行时按 build、activation、recovery/sync 拆分，绝不等待 3,000 行才处理。

任一生产源文件不得超过 3,000 行；新增内存算法不得回填 `engine.rs`。

## 验收与非功能门禁

### 正确性与故障

- 每种 Provider 覆盖 empty、单项、批量、替换、删除、noop、最大合法字段/term/vector/edge，证明 `actual <= retained <= peak`；
- build/open/apply 分别覆盖差 1 byte 拒绝、exact limit、parent competition、overflow、provider error、panic unwind、锁 poison 和最后 Arc owner 释放；拒绝前用 spy Provider 证明 create/open/apply 调用次数为零；
- persistent open 同时观察 artifact 与 provider child charge，两个 owner独立释放且 parent peak 等于并发总和；snapshot clone 和 index Arc clone 均不重复计费；
- BM25 analyzer、ANN 子算法、graph topology 的子合同组合必须有 contract tests，伪造低估 Provider 触发稳定违规并不进入 registry/retained map；
- 启动、build/publish/reopen、activate、rollback、commit sync、rebuild、reclaim、关闭与失败重试 E2E；内存背压不 quarantine，真实摘要/格式/结构损坏仍 quarantine；
- 原有 artifact、WAL、backup/recovery、Raw/Zstandard/LZ4、SDK/ABI、fault-injection 和 sanitizer 矩阵不得回退。

### 性能与双架构

production benchmark 在 `${PERSISTENT_DIR}` 持久文件系统运行，禁止用 `/tmp`、tmpfs 或 ramfs形成 HDD 结论。每个 Provider 至少做 30 个轮换样本，分开测 estimator-only、reservation-only、build、warm/cold open 和 apply；报告数据规模、声明 peak/retained、实际 charge、父/子 peak、P50/P95/P99、95% 配对区间、CPU、RSS、fault、artifact bytes 与物理 I/O。治理后的同 workload 不得改变候选、score、watermark、artifact digest 或 read/write bytes。

本地 estimator + 父子 reservation 固定成本目标 P95 不高于 250 ns/操作；apply 端到端 P95 回退不高于 3%，build/open P95 回退不高于 5%，且 95% 区间不支持更大回退。复杂 Provider estimator 允许线性扫描输入/header，但不得执行 tokenizer、distance、排序或构建二级结构；报告需单列扫描成本。

x86-64 与 ARM64 原生 runner 均必须运行 workspace、合同 fixture、production build、sanitizer可用矩阵和 HTTP E2E；两端对固定 fixture 给出完全相同的 estimate/charge。cross compile/QEMU 只作诊断。共享 `ROTA=1` 虚拟盘只关闭软件路径门禁；物理 HDD cold/warm、超内存 reopen、query+rebuild 干扰、24 小时/7 天长稳继续单独记录。

SIMD、io_uring、Direct I/O 或 allocator 替换不属于本 ADR。只有 profiler 显示 estimator/header scan或解码是瓶颈，且 portable authority、runtime dispatch、x86-64/ARM64 差分、损坏输入和 HDD 端到端收益均成立时，才另立优化决策。

## 实施顺序

1. 独立提交本 ADR，冻结合同、ownership、错误、指标和测试门禁。
2. 实现 index-api memory foundation、index-runtime 与 spy contract tests，不接 Engine。
3. 逐一实现 memory/scalar、Analyzer+BM25、VectorAlgorithm+ANN、graph Provider 合同；每个 Provider先完成 actual/estimate oracle。
4. 接入 Engine 配置、启动/在线/rebuild/sync 全路径，消除裸调用并补拒绝、重试、lease/reclaim E2E。
5. 运行完整本地门禁和持久盘 component benchmark，更新正式架构、SPI、运维、性能与需求追踪。
6. 分别记录原生 x86-64、原生 ARM64、共享持久盘和物理 HDD 结果；证据不足的门禁保持开放。

## 实施与验证状态

公共合同、独立 runtime、五个内置 Provider、Analyzer/向量子合同、Engine 全索引生命周期配置/指标/错误语义与故障测试均已实现。运行时 handle 缓存已验证 charge，纯 Noop 只推进水位；BM25、ANN 和图索引把不可变 base 与 overlay charge 分离，避免重复全量扫描。图制品新写格式加入受 decoder 约束的固定 shape 前缀，旧格式继续走完整 inspection 并保持读取兼容。

[索引 Provider 内存验证记录](../INDEX_PROVIDER_MEMORY_VERIFICATION.md)保存实现版本、合同/E2E 范围和持久 ext4 原始报告。x86-64 上五类 build 与三类持久 warm open 达到 5% 门槛；BM25/ANN 单条 apply 达到 3% 门槛，memory/scalar/graph 的尾部或区间仍未通过。该结果不关闭原生 ARM64、物理 HDD cold/warm、超内存、并发重建或长稳门禁，也不授权启用 SIMD、io_uring 或 Direct I/O。

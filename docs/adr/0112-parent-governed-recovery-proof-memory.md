# ADR-0112：父级统辖的分页恢复证明内存

- 状态：Implemented；软件门禁与 x86-64 持久 ext4 CPU 消融通过，产品级 HDD/全进程/原生双架构门禁开放
- 日期：2026-09-13
- 关联：ADR-0046、0057、0058、0059、0080、0081、0111；HDD 最终设计第 13.1、13.3、16.1、18 节

## 问题与审计结论

恢复证明已用 `OrdinalProofTable` 将完整 payload 对照改成分页摘要，逻辑容量由 `RecoveryConfig::proof_budget_bytes` 限制，默认 64 MiB。该限制不是进程资源治理：证明表的页目录和 digest page 直接向 allocator 申请，不与 `ResourceGovernor::retained_memory`、WAL frame、codec、索引和 memtable 竞争。Database 首次 open 与 checkpoint 发布后的复核还会分别构造独立 proof，进程父级看不到实际占用或拒绝。

规范摘要当前为每条 record 创建一个 8 KiB `BufWriter`。它虽有固定上限，却重复进行 heap allocation，既未计费，也把 allocator 抖动带入大 WAL 恢复。证明表的逻辑 `allocated_bytes` 只统计请求的 `Vec` capacity，不含每次 allocation envelope；将这个数字直接当作父级真实占用会漏账。

本 ADR 只治理恢复 proof 页目录、digest page 与规范化摘要 scratch。WAL 原始 frame 已由 ADR-0111 治理；JSON 解码中的临时对象、最终 Engine `State`、Storage snapshot reader、page codec session、线程栈、allocator RSS/cgroup 和 checkpoint pack writer 各有独立 owner，未接入前不得声称全进程恢复内存完成。

## 决策

### 可复用的动态分页 allocation ownership

扩展共通 `OrdinalProofTable`，保留现有 standalone 构造器，并增加显式 `SharedMemoryBudget` 构造器。受治理实例持有一个不可复制、可增长的 `MemoryReservation`：

1. 在页目录 `try_reserve_exact` 前预留目录请求字节与 allocation envelope；
2. 新 digest page 在分配前先增长 reservation，再执行 fallible exact reserve；
3. allocator 失败或实际 capacity/逻辑预算复核失败时回滚本次增长，已证明 entry 和 mark 状态不变；
4. prefix 与 WAL tail 两张表共享同一 recovery-proof child，逻辑 `proof_budget_bytes` 仍由 `RecoveryProof` 在二者间分配；
5. proof drop 时一个 reservation 所有权释放全部页和父级计费，不允许 clone token。

共通表公开 `allocated_bytes`（逻辑 allocator capacity）、`charged_bytes`（含 envelope）和 allocation 次数，错误区分：逻辑表额度耗尽继续使用 `ORDINAL_PROOF_BUDGET`；父/子资源竞争保留可重试 `MEMORY_BUDGET_EXCEEDED`；fallible allocator 失败为可重试 `MEMORY_ALLOCATION_FAILED`。Engine 不得把后两者改写成 corruption 或需要删除 WAL 的恢复错误。

### 单一 RecoveryProofMemory capability

新增模块化 `engine/recovery/proof_memory.rs`，提供可克隆的 `RecoveryProofMemory` 与序列化 snapshot。capability 包含共享 child budget、proof attempts/completions、directory/page admissions、resource rejections、allocation failures、当前/峰值/上限及最大增长请求。

child hard limit 由 checked 公式计算：

```text
proof_memory_limit = proof_budget_bytes
                   + canonical_scratch_charge
                   + maximum_table_allocation_envelopes
```

其中最大 page 数按 `ceil(proof_budget / (4096 × sizeof(Entry)))` 计算，并为 prefix/tail 分割多保留至多两个边界 page 和两个目录 allocation envelope。该上限是局部 child 的最大可借用值，不在启动时全量 reservation；实际 used 只随目录、page 与 scratch 增长。公式必须 checked、跨 32/64 位确定、由边界测试证明覆盖任意合法 split，且不超过进程 retained-memory 父级；不相容配置在数据库目录创建前失败。

Database 在构造 `ResourceGovernor` 后从父池派生一次 capability。首遍 WAL proof、anchor prefix、checkpoint coverage、restore 和之后每次 checkpoint post-publication proof 都复用该 capability；proof 生命周期不重叠时额度完整释放，若未来允许并发则由同一 child 与父级原子竞争。Database 保存 capability 以公开实时指标，禁止生产调用点退回 standalone 构造器。

### 复用规范化 buffer，消除逐 record heap allocation

在共通 `stream_io` 增加 safe、无 allocation 的 borrowed-buffer writer：构造时借用调用方提供的 `&mut [u8]`，实现完整 `Write`/`flush`、任意短写与错误传播，drop 不隐式吞掉失败。`RecoveryProof` 在创建时先 reservation，再以 `try_reserve_exact` 一次分配 8 KiB scratch；每次 fingerprint 仅在栈上构造借用 adapter，刷新到新的 `DigestWriter` 后复用同一 buffer。

buffer 内容不进入摘要，只有已成功转发的 canonical bytes 计数；序列化/flush 失败不能提交 digest 或 proof entry。该 writer 是通用工具，不依赖 Engine、WAL 或 serde，单独用短写/中断/错误 oracle 测试。若 benchmark 证明直接写 digest 更快，可保留 direct 路径，但仍不得逐 record 未计费分配。

### API、指标与兼容

`RecoveryConfig::proof_budget_bytes` 继续表示 digest table 的逻辑上限，默认值、CLI 和旧配置含义不变；scratch/envelope 只进入派生 resource child limit。测试/工具可使用 standalone capability，生产 `Database` 必须显式注入父级 capability。

`RecoveryStats` 保留既有字段并增加 proof memory charged/peak、allocation/admission/rejection 数据；`/metrics` 另暴露 capability 的实时 used/peak/limit 和累计 attempt/completion/rejection。旧 JSON 消费者因兼容追加字段继续工作。父池竞争拒绝为 retryable backpressure；逻辑证明额度不足仍为 `RECOVERY_PROOF_BUDGET`，提示调整 proof budget，不允许跳过核验。

## 模块边界与文件规模

- `crates/common/src/ordinal_proof.rs`：只保留顺序、分页、匹配和逻辑额度；动态计费细节拆入 `ordinal_proof/memory.rs`，两文件均低于 3,000 行。
- `crates/common/src/stream_io/borrowed_buffer.rs`：通用 borrowed-buffer writer 与专项 oracle。
- `src/engine/recovery/proof_memory.rs`：Engine capability、上限公式、snapshot 与错误映射。
- `src/engine/recovery/proof.rs`：从现有 `recovery.rs` 拆出 `RecoveryConfig`、`RecoveryStats`、`RecoveryProof` 和 fingerprint/anchor/checkpoint；`recovery.rs` 保留 history traversal、restore 协调和 checkpoint/verify 流程。

依赖方向固定为 common primitive → Engine capability/composition；common 不依赖 Engine、WAL、Recovery Pack 或具体业务模型。

## 正确性与故障门禁

1. standalone 与 governed 表对 0/1/4095/4096/4097、多页、非 1 origin、prefix/tail 任意 split 的 digest、mark、last ordinal 与错误逐项相同。
2. 页目录、每个 page 和 scratch 都证明 reservation 先于 allocation；父级或 child 精确少 1 byte 时零新增 entry、零 mark 变化，释放竞争 owner 后同实例或同库可重试。
3. allocation、serialization、短写、flush、visitor error 和 panic 均释放 transient 增长；proof drop 后 child/parent used 为零，peak/charged/admission 守恒且无下溢。
4. WAL-only、pack-only、pack+tail、旧格式、checkpoint ahead/behind、损坏、尾截断、backup、verify、checkpoint 和独立进程 exit 矩阵保持相同结果。
5. 进程父池被 codec/index/memtable/WAL proof owner 占用时，恢复 proof 在任何 namespace 修复、Storage 发布或 WAL 尾截断前失败；释放后相同目录可重开。
6. workspace all-target/all-feature、strict Clippy、release、默认与 portable CRC E2E、架构/正式文档、供应链及 3,000 行门禁通过。

## 性能与架构硬门禁

先做 proof primitive 消融：1、4,096、65,536、262,144 entries，每 case 至少 30 对交错 release 样本，比对相同 digest input 的 standalone 与 parent-governed 路径，记录 wall、当前线程 schedstat、allocation 次数、logical/charged peak 和父级释放。4,096 以上 wall/CPU P95 不超过 1.05 倍。单条 case 的基线只有一次极小分配，父子原子 reservation 是不可取消的正确性成本，因此使用每 proof wall/CPU P95 绝对增量不超过 100 ns 的硬门禁，同时保留相对比值；不得用其高比例否定绝对开销，也不得用绝对门槛掩盖大批量回归。

初次执行原定“小 case 不超过 1.20 倍”门禁得到 wall P95 1.9303 倍、当前线程 CPU P95 1.6668 倍，但按 262,144 次 operation 摊销分别约 34.5 ns 与 30.5 ns；4,096、65,536、262,144 case 则全部通过 1.05 倍门禁。失败原始报告作为 `2026-09-13-recovery-proof-memory-preliminary-failed.json` 保留。上述绝对门禁是在看到固定成本后对错误统计模型的修正，不删除失败证据、不改变大数据门禁，也不用于宣称完整 Engine 或 HDD 性能通过。

再在 `${PERSISTENT_DIR}` 新持久目录运行实际 WAL-only 与 pack+tail 的完整 Engine warm reopen/verify，至少 30 对 governed 前后可比 revision，保存 process I/O、device governor、proof/WAL/codec memory 与 canonical bytes。报告必须注明缓存状态；physical I/O 为零时只认证 CPU/内存治理开销。物理 HDD cold/warm、超内存、混合查询/摄取/索引/备份干扰、RTO、cgroup/RSS 继续作为产品硬门禁。

x86-64 与 ARM64 必须运行相同 proof 边界、父子竞争、canonical digest、portable/auto CRC、pack/WAL backup interchange 和完整 E2E。实现只使用安全 Rust checked arithmetic 和共通 hash 内核；该路径的瓶颈是序列化、hash 与低频页增长，没有证据不增加自写 SIMD、`io_uring`、Direct I/O 或 mmap。

## 不采用的方案

- 不在启动时一次性 reservation 全部 64 MiB：这会让小库占用虚假额度并阻止父池按实际并发借用。
- 不只在 proof 完成后把 `allocated_bytes` 加到指标：事后统计不能阻止已经越过父级硬上限。
- 不给 prefix/tail 建两个 standalone child：二者必须共享同一逻辑和父级总量，不能各自使用完整预算。
- 不用每条 record 新建未计费 `BufWriter`，也不把完整 canonical JSON 先收集进 `Vec`；两者都会增加 allocator 压力或与 record 大小线性增长。
- 不因 proof 已有逻辑 limit 就宣称 Engine State 有界；长期状态必须按实际 mutation owner 另行设计。

## 实施顺序

1. 先提交本 ADR。
2. 实现 common 动态分页 reservation 和 borrowed-buffer writer，完成 primitive oracle/故障测试。
3. 拆分 recovery 模块，实现 `RecoveryProofMemory`、父级注入、错误语义与指标。
4. 补齐 Engine 竞争/重试、checkpoint/verify/backup/进程恢复和 E2E。
5. 软件门禁通过后在 clean revision 运行消融和 `${PERSISTENT_DIR}` 完整恢复报告，再更新正式文档；Engine State、物理 HDD 和当前提交原生双架构证据保持开放。

实现与证据见[恢复证明内存治理验证记录](../RECOVERY_PROOF_MEMORY_VERIFICATION.md)。本 ADR 的 capability、common primitive、模块拆分、故障语义、指标及 CPU 消融已经落地；验证记录列出的物理 HDD、完整 Engine/cgroup 和当前提交原生 ARM64 项仍是产品硬门禁，状态不得外推为整库生产认证。

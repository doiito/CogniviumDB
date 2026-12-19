# Engine State 磁盘权威迁移验证记录

状态：ADR-0113 的领域拆分和对象安全读取端口完成；ADR-0114 已批准 Knowledge 权威投影/迁移设计并完成 Observation、Evidence、Claim 在线原子投影；ADR-0115 的共通受治 external-sort 执行层和崩溃 orphan 协调 capability 完成；ADR-0116 的 epoch-2 两阶段有界历史迁移、Engine startup 接入和 source coverage proof 已实现；ADR-0117 的冻结计划/shape/耗时快照已公开；ADR-0118 的共通外排逐持久化边界 Error/unwind/exit 矩阵及上层 epoch-2 逐点进程退出恢复已实现；ADR-0119～0121 的 block-framed run、operation-scoped logical-I/O/codec 收据及显式 Adaptive runtime admission 已接入 Engine 迁移组合根。全量切读、完整迁移 physical-I/O、物理 HDD 与双原生硬件认证仍开放。

日期：2026-09-13

## 已完成边界

组合根中的单体 `State` 已迁入 `engine/state/`，并按一致性与生命周期拆为 Knowledge、Semantic、Resource、Delivery、Catalog 五个数据所有权模块。生产、测试和基准调用点都显式选择领域；`engine.rs` 不再声明业务集合，当前为 907 行；迁移执行再拆为 `migration/mod.rs`、`event.rs` 与 `physical.rs`，均低于 400 行，继续满足单文件低于 3,000 行硬门禁。

本切片没有改变结构字段类型、默认值、锁、提交顺序、WAL/Storage 字节、恢复顺序、索引 watermark 或公开 API。它只建立后续逐域替换为 authority repository 的源码边界。因此没有伪造内存性能改进，也没有把现有全历史恢复标记为有界。

提交 `fbf5a49` 增加对象安全的 `AuthorityRepository` 与 `AuthorityReadSnapshot` 端口。Resource 点查、Resource 搜索的索引候选复核/有界权威扫描以及 Claim 当前/历史列表不再构造本地快照实现；它们只依赖 snapshot capability。首个本地 adapter 继续复用既有 MVCC object projection、固定 snapshot pin、closure 校验和有界最小逻辑 ID 保留，不引入第二套格式或旁路权威。

端口不暴露文件、页、BTree/HashMap 或 codec 类型。结果方法只返回单对象或 caller 给定 `limit` 的集合；Resource 过滤器是对象安全、不可保留的 `FnMut` 调用方能力。合同测试以独立空 Provider 经 `&dyn AuthorityRepository` 和 `Box<dyn AuthorityReadSnapshot>` 动态分派，证明替换实现不必依赖本地布局；本地 adapter 测试同时证明状态型过滤器、逻辑排序和结果上限。该切片只覆盖已经投影的 Resource/Claim，不能外推为所有 durable domain 已完成。

ADR-0114 先固定 Knowledge 对象键、版本/closure、coverage epoch、受治外排、查询切换和 HDD/CPU 加速边界，然后实现在线写路径。每条 knowledge ingest 现在与 DurableRecord 同一 `prepare` batch 投影 Observation，Committed 同时投影 Evidence/Claim；promotion 另原子关闭待审 Observation 前任并写入新 Observation/Evidence/Claim。Evidence 的 tenant、commit、source digest/locator 和 Claim 的 observation/evidence 引用在 WAL durable 前做强一致校验。

投影规划器不再从 `State` 寻找 Observation、Claim 或 Resource 前任；它在提交锁内捕获与 storage head 一致的固定 authority snapshot，点查包含 tombstone 的版本，再生成同批 object/closure。恢复 tail 发布使用实际 storage head 的同一语义。专项测试在 promotion 前主动清空内存 Observation 当前表，仍能从磁盘前任生成可验证的 seq-1 closure 和 seq-2 对象。格式逻辑已从 `authority.rs` 拆到 `authority/format.rs`；组合根和迁移细节均保持在上述单文件硬上限内。

coverage 已升级为按 head 隔离的固定 88-byte epoch-2 二进制行，绑定固定 domain digest、恢复记录的增量 source hash chain、物理 row 元数据和 IEEE CRC。在线提交从已验证前一 coverage 派生下一 digest；重开时恢复 proof 独立重算并比较。旧 epoch-1 库不被当作完整证明，而是进入受治理迁移；CRC 正确但 source digest 错误也会失败关闭。

ADR-0115 进一步冻结可复用受治 external sort 合同，其独立 `cognivium-external-sort` crate 已完成 checked source/policy plan、architecture-stable run codec 和进程内执行层。run 使用固定字节序、plan digest、count、首尾 key digest、每记录 IEEE CRC 和整 body BLAKE3；reader 先扫全部 body 核对长度、排序、CRC、digest 和 fence，通过后才允许返回第一条记录。执行层在 namespace/source 前一次准入保守操作峰值内存与同设备最坏 scratch capacity，记录使用私有精确 capacity；spill、固定 fan-in heap merge、输出 batch 和 workspace cleanup 全部有界，数据/metadata/seek/sync/remove 统一走 maintenance governor。每组输出 `fsync` 并重开完整验证后才删除输入；Reject/Identical/KeepFirst/KeepLast 跨 run 语义保持原始 ordinal。执行层又增加同一 crash-owned workspace 的受限二阶段 transform 和 owned sorted iterator；转换期间同时持有 source/target 计划额度，B 成功且完整验证后才回收 A。固定 golden、截断/尾随/多层损坏、伪造 plan、内存少一字节、source shape、跨 run 重复、多轮归并、二阶段资源守恒和进程残留恢复测试已通过。

随后实现的 `ScratchRoot` 绑定规范 root、device governor、workspace/entry 限额和进程内独占 gate；调用方合同要求先持有数据库跨进程 writer lock。固定 owner marker 绑定 UUID、plan digest 与 CRC，目录和 run 名称使用严格保留语法。reconcile 先以固定 512 KiB 父预算、64-entry metadata 量子完整验证所有受管 workspace，再第二遍复核删除并同步 root；非保留名称保持不动，非法保留名称、symlink/special/未知文件、marker 损坏、限额或内存不足均在第一遍阻止所有删除。独立测试子进程在真实 spill 后直接 `exit(86)`，父进程重建 capability、删除 orphan，并在同一 root 健康排序重做。

ADR-0116 已将该 capability 接入数据库写锁内的启动流程：WAL/recovery pack 验证后、迁移源读取前创建同根真实目录并回收受管 orphan。恢复首遍在既有 proof 中统计 event shape/source digest，固定源再扫描生成 identity event；A 按 domain/identity/commit 排序，常量 identity 状态机重建 Resource/Observation/Evidence/Claim 版本与 closure；B 按物理 key/commit 排序，通过 owned iterator 交给 `augment_history`，coverage 与对象在同一 Manifest 中发布。强制多 run/multi-pass 的持久当前目录测试覆盖 review→promotion、Evidence/Claim、资源释放、scratch 清空与幂等重开。

ADR-0118 已在共通外排层加入非默认、编译期隔离的逐持久化边界故障能力。13 个排序边界覆盖 workspace/root、owner temporary/write/file-sync/rename/directory-sync、run create/write/file-sync/verify 和旧 run 删除前后；3 个 reconcile 边界覆盖删除前后和根目录同步。Error 与 unwind 的 32 个 case 均断言恰好命中、资源释放、orphan 收敛和同根确定性重做；16 个独立子进程逐点 `exit(86)` 后由父进程完成相同恢复。默认依赖图不启用控制器，`Drop` 不执行可 panic hook，未知/损坏 workspace 的先证后删规则未放宽。

同一控制器已经通过仅测试配置接入真实 `Database::open`。上层 16-case 子进程矩阵的每个 case 都构造 epoch-1 record-only Base、checkpoint 2 和 WAL tail 3～5，在13个排序/归并边界或3个启动回收边界之一 `exit(86)`；父进程重开后验证 Resource/Observation/Evidence/Claim 全历史、epoch-2 source coverage、scratch 清空和幂等结果。由此关闭迁移逻辑崩溃门禁；故障 capability 仍不进入默认构建。

reader 为“验证全 run 后再返回记录”，因此 merge/visit 存在安全优先的双遍顺序读；在物理 HDD 的 30 对消融证明完成前不以虚拟盘结果降低验证或默认启用异步 I/O。epoch-2 的逻辑执行与崩溃恢复已实现，但介质性能和双架构生产认证仍保持开放。

ADR-0117 增加低频、一次安装的 `ProjectionMigrationStats`：区分未迁移与已完成迁移，报告 source head/rescan、A/B `SourceShape`、architecture-stable plan digest、initial run/merge pass/live-file、各阶段 memory/scratch/final 上界、pipeline 同时上界与 wall time。该快照不在逐 event 热循环加锁，不包含路径、tenant、对象 ID 或 payload；健康重开不会继承上一个进程的瞬时迁移统计。计划上界不冒充实际物理 I/O；完整 source/Storage application bytes、设备字节和队列服务时间仍是开放项。

ADR-0119 增加独立 `ExternalSortIoTelemetry` capability。run reader/writer 用局部 checked 计数，结束时一次合并，逐 record CRC/encode/decode 不增加共享 atomic 或锁；低频 metadata/sync 每边界计一次。完成收据报告 workspace 数据 logical read/write calls/bytes、seek/flush、metadata、file/directory sync、workspace/owner/run 生命周期及实际 live-run files/bytes peak。两阶段 transform 共享同一收据；迁移在最终 iterator 被 Storage 消费并触发 workspace cleanup 后才读取，强制 multi-pass 用例证明一个 workspace/owner、全部 run verified、除最终随 workspace 删除的一份 run 外逐项 remove、同步数和 pipeline peak 上界守恒。该证据不包含 DurableRecord source rescan、Storage publication、governor queue/service 或块设备 physical I/O，不能写成完整迁移 WA。

ADR-0120/0121 把 format minor 1 block-framed Raw/LZ4/Zstandard run 接入同一生产 spill、merge、重开验证和二阶段 transform。计划按全部 Raw 冻结 scratch/final 容量，Adaptive 另在 namespace/source 前验证 codec/probe 并准入候选 buffer、一个 encoder 与共享 decoder session；文件 I/O 不持 decoder 锁。Engine 组合根为 event 和 physical plan 分别生成可复现 admission，将共享 `PageCodecRuntime` 显式传入 sorter/transform，并公开 block 大小、策略、decoded/persisted/candidate 上界、独立 main/session memory、两者 retained 总和及 writer/reader/probe/codec/fallback/双 CRC 收据。迁移成功前会复核上述计数及 encoded≤decoded；未知 codec 在创建 scratch 前拒绝。强制 multi-run/multi-pass Adaptive LZ4 的真实 epoch-2 review→promotion E2E 已通过四域历史、closure、coverage、workspace 和预算归零验证；默认配置仍为 Raw，不能把持久虚拟 ext4 功能测试写成物理 HDD 性能认证。

## 软件验证

- `cargo check --workspace --all-features`：通过。
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`：通过。
- `cargo test --workspace --all-features authority::tests`：通过；覆盖端口对象安全/替换实现、本地有限扫描、快照 pin、历史迁移、Knowledge 在线 object/closure、磁盘前任、覆盖/closure/object 损坏与存储落后 fail-closed。
- `cargo test --workspace --all-features`：通过；覆盖所有 workspace 单元、集成、进程故障、WAL/恢复包/checkpoint/backup、HTTP/SDK 和文档测试，需显式持久报告或旧 writer 的测试按既有约定 ignored。
- `cargo test -p cognivium-external-sort --all-features` 及 strict Clippy：通过；17 项 unit、32-case Error/unwind 矩阵、16-case 独立 exit 矩阵和既有进程 orphan 测试覆盖 plan/format/golden/损坏、精确容量、持久工作目录、多轮归并、二阶段 transform、逻辑 I/O 精确 oracle、跨 run 重复、资源拒绝/释放、owner marker、先证后删和同根重做。
- `cargo test --lib --features fault-injection engine::authority::tests::epoch2_process_exit_at_every_sort_and_reconcile_boundary_recovers -- --exact --test-threads=1`：通过；真实旧 coverage/checkpoint/WAL tail 在全部16个持久化边界退出后均恢复四域历史并发布一致 coverage。
- `cargo test --all-features engine::authority::tests::epoch2_migration_rebuilds_review_promotion_closure_and_evidence_from_records -- --exact`：通过；实际 Engine 组合根以 16 KiB block、Adaptive LZ4、强制 multi-run/multi-pass 执行 event→physical transform，并复核 admission、codec/CRC 收据、coverage、scratch 与内存释放。
- `cargo test --all-features engine::projection_migration::tests::database_open_rejects_unknown_migration_codec_before_scratch_io -- --exact`：通过；未注册 codec 在 `projection-scratch` 创建前失败关闭。
- `scripts/check-architecture.sh`：通过；48 个受保护 handler 仍满足 pre-body 授权，依赖方向、安全核心和源码行数门禁通过。
- `scripts/check-formal-docs.sh`：通过。
- `git diff --check`：通过。
- `scripts/verify.sh`：在允许本机回环 HTTP 的环境完整通过；包含默认/all-features 测试、production build、Rust/Go/Java 8 SDK、C/C++ ABI、ASan/UBSan、发布/WAL/恢复包/backup 独立进程故障矩阵、固定旧 WAL writer，以及 Raw/Zstandard/LZ4 × auto/portable CRC 的服务 E2E。

行为保持型领域拆分本身没有性能 A/B 意义；在线 Knowledge 投影则确实增加物理行。Committed ingest 由 DurableRecord+Claim+coverage 的 3 行变为 DurableRecord+Observation+Evidence+Claim+coverage 的 5 行（+66.7%）；review/rejected 由 2 行变为 3 行（+50%）；promotion 由 3 行变为包含 Observation closure 的 6 行（+100%）。这是为获得可独立验证的完整权威语义所必需的结构写放大，不是性能改善；本切片没有伪造吞吐结论。

后续必须在 `${PERSISTENT_DIR}` 持久虚拟 ext4 盘上先执行 30 对 Knowledge 摄取/promotion/checkpoint/reopen 报告，再在指定物理 HDD 执行 cold/warm、并发 compaction/backup 干扰、P50/P95/P99、physical bytes、queue wait/service、CPU、RSS/cgroup peak 和恢复 RTO。当前宿主的 `${TEST_BLOCK_DEVICE}` 虽报告 rotational Virtual Disk，仍不得写为物理 HDD 认证。CRC/压缩继续使用已版本化 adapter；SIMD 只在 x86-64/ARM64 与 portable oracle 逐字节差分通过后使用，`io_uring` 不经上述端到端 HDD 收益证明不启用。

## 开放硬门禁

- 在现有 Resource/Claim 对象安全读取端口之上补齐 batch/history/range/stream sink 与其余 durable domain，继续禁止无界结果集合。
- 继续投影 Memory、语义文档/派生行、Audit、Outbox 与控制 Catalog；在原生双架构执行已固定的 epoch-2 coverage/event/physical golden，并补齐全历史 oracle。
- 补齐 DurableRecord source rescan、Storage publication、governor queue/service 与块设备 physical-I/O 的分层 scoped 指标，并完成双遍验证 I/O 消融和物理 HDD 性能门禁；已完成的外排逻辑收据与故障矩阵须进入 x86-64/ARM64 同提交 CI。
- 查询复核、TTL、Outbox、索引 build/rebuild 和 verify 不再读取全历史 Engine 集合。
- record codec 在 decode 前提供 architecture-stable peak/retained plan；State 窗口和 compiled generation 由进程父预算治理，所有准入位于 WAL 前。
- 恢复只协调 storage watermark 之后的 tail，再从磁盘 bootstrap 有界 control window；超内存数据库可 open/query/write/checkpoint。
- 记录 heap ownership、RSS、page cache 与 cgroup peak；完成真实 HDD cold/warm、混合干扰、30 对性能与长稳。
- 当前提交在原生 Linux x86-64 与 ARM64 执行同一 correctness、故障、E2E、portable/auto CRC 和双向备份恢复门禁。远端原生 CI 仍受账户 Billing 限制，不能计为通过。

最新推送后的 GitHub Actions run `34747823092` 绑定提交 `ccbd3514f33f5e5c03a8f0cb1699810070b238f0`。`audit`、`quality-x86-64`、`quality-arm64` 均为零 steps，ARM64 check annotation 明确说明作业未启动是因近期账户付款失败或 spending limit 需要提高；跨架构 job 因依赖项失败而 skipped。这是外部执行资源阻塞，不是测试失败，也不能作为原生双架构通过证据；恢复 Billing 后必须在同一提交重跑。

在上述门禁全部完成前，需求状态保持 Partial。尤其不能将“State 已模块化”解释为“State 已磁盘化”或“整库已达到超内存生产认证”。

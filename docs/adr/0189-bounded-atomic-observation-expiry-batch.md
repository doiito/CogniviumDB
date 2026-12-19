# ADR-0189：有界原子 Observation 到期批处理

- 状态：Implemented（持久软件门禁通过；物理 HDD 与 ARM64 原生认证开放）
- 日期：2026-09-15
- 关联：ADR-0054、0071、0124、0186、0188

## 问题与基线

ADR-0188 的首个正确性实现对每个到期候选分别执行一次 authority 捕获、WAL append、storage
prepare/publish 和 state/index/retention 同步。2026-09-15 在 `${PERSISTENT_DIR}` ext4 持久文件系统上的 3,000 条、
30 页、每页 100 条基线全部正确回收，但摄取耗时 48,832 ms，页 P50/P95/P99 分别为
1,675,441/3,783,931/4,958,055 us，进程写入 31,551,488 bytes。采样没有观察到物理读取，设备是
`ROTA=1` 的 Virtual Disk，因此该结果只能证明 warm 持久提交路径，不能冒充物理 HDD 认证。

瓶颈是每页 100 个串行耐久事务，不是到期 schedule 扫描、CRC、压缩或异步读取。若在这一层添加手写 SIMD、
`io_uring` 或提高队列深度，只会增加复杂度而不会消除 100 个提交边界。

## 决策

### Durable operation 与界限

增加 `ObservationExpiryTransition` 和 `ManagementOperation::ExpireObservationBatch`。一个 operation 携带按
`observation_id` 严格递增的 1..256 个 transition；每项包含完整 CAS：ID、expected commit sequence、status、
expires_at 和 policy version。单条历史 operation 继续可读、可恢复，worker 的新写入只使用 batch operation。

256 是稳定格式和内存上界，不是吞吐目标。在线准入还必须验证展开后的 storage mutation 数不超过 provider
原子 batch 上限，WAL 编码受既有最大记录与父级内存预算限制。默认 100 条页在一个 durable commit 中完成；
调用者提高 `max_items` 时按最多 256 条分块，不允许把整页隐式变成无限事务。

### 锁内过滤和原子性

worker 对一个 chunk 只取得一次 commit lock，并在锁内固定 storage/state head、捕获一次磁盘 authority，然后
逐项复核完整 CAS 和 `expires_at <= cutoff`。已晋升、已到期、缺失或版本变化的项在组装 durable operation 前
计为 concurrent skip；其余项按 ID canonical sort。过滤后为空则不提交。

同一批所有保留项共享一个 commit sequence。authority projector 在任何 mutation 前验证全部 predecessor 并构造
全部 next object；state apply 同样先完成全批验证和 allocation，再修改 history/current maps。任一项失败时不得出现
部分 observation、schedule、audit、outbox 或 idempotency 可见。schedule tombstone、旧版本 closure、新版本 object、
management record、audit 和 outbox 仍位于同一 prepare/WAL/publish 边界。

### 审计、事件与幂等

一批使用一个 `knowledge.observation.batch_expire` audit，`object_ids` 按 ID 排序列出所有 observation；使用一个
`observation.batch_expired` outbox event，其 aggregate ID 是 tenant、cutoff 和全部 canonical transition 的稳定摘要。
消费者由 audit/object IDs 或 durable operation 展开成员；迁移事件投影按成员展开为确定性的逐 observation 历史事件。
内部幂等键绑定 tenant、cutoff 和完整 canonical transition，不能让不同批次或不同 CAS 意外合并。

批提交完成后，响应的 `reaped` 增加实际成员数，`last_commit_seq` 是该批 sequence。deadline 只在 chunk 边界检查；
已经开始的原子 chunk 必须完成，不能在中间取消并形成部分结果。cursor 前进到该 chunk 已检查的最后 schedule key，
包括被并发过滤的候选，防止本轮重复扫描。

### HDD、CRC、压缩和硬件加速边界

本优化直接减少每页 authority 捕获、WAL append、storage publication 和同步次数。它保持现有统一 WAL、页格式、
CRC32C runtime capability/self-test、portable oracle、adaptive LZ4/Zstandard codec registry 和 positioned I/O backend，
不复制 checksum/codec 实现。CRC 硬件路径仍由共通 runtime 在 x86-64 与 ARM64 安全选择，持久字节和错误语义与
portable 路径相同；压缩是否启用仍由相同数据、durability、CPU、写入字节和尾延迟 A/B 裁决。

本 workload 的实测物理读为零，不能据此启用 `io_uring`、Direct I/O 或新的 SIMD。只有真实目标 HDD 上 cold/warm、
前台干扰、取消/短 I/O/设备错误、双架构原生矩阵证明端到端 P95/P99 至少改善 10%，并且无耐久与内存回归时，
才能分别评审和启用新 backend。

## 模块设计

- `observation_quarantine/batch.rs`：shape/envelope、canonical digest、全批 state plan/apply；
- `observation_quarantine/reaper.rs`：候选 chunk、一次锁内 authority 复核、提交和 cursor/metrics；
- `authority/write.rs`：全批 predecessor 预检与 storage mutation 组装；
- `persistence.rs`：只分派全批 state apply；
- `authority/migration/event.rs` 与 `physical.rs`：确定性展开和 projection；
- API/request/response 保持不变，不向调用者暴露内部批尺寸。

源文件保持低于 3,000 行；本能力不回填到 `engine.rs`，不新建第二套 WAL、checksum、压缩、资源治理或 I/O 抽象。

## 硬门禁

1. shape 拒绝空批、超过 256、重复/乱序 ID、空/超长 ID、零 sequence、非隔离状态、非法期限/版本。
2. durable envelope 严格绑定 action、event type、tenant、commit/timestamp、object IDs、aggregate ID 和幂等键前缀。
3. state、authority projection、replay 和迁移各自验证全批；任一成员损坏均失败关闭且无部分 mutation。
4. 晋升与 reaper 竞态覆盖：同 chunk 中 stale 成员被过滤，其他成员仍原子提交；锁内不得再次改变 predecessor。
5. fault matrix 覆盖 prepare、WAL append、publish、reopen、checkpoint、backup/restore；结果只能是完整旧批或完整新批。
6. 同一源码版本在非 `/tmp` 持久文件系统以相同 3,000/100/30 workload 复测；必须显著减少 commit 数和 P95，
   报告进程/存储/设备 I/O。若 P95 未改善至少 10%，batch worker 不作为性能优化合入。
7. 百万级和真实物理 HDD 的 cold/warm、混合前台、长期维护债务仍是发布认证门禁，本次小样本不能替代。
8. x86-64 与 ARM64 原生通过 format golden、portable/auto CRC、恢复、并发、E2E 和同介质性能矩阵；交叉编译
   只能作为补充，不能标记原生 ARM64 已认证。

## 不采用

- 不逐条 fsync/publication 后用 SIMD 掩盖提交放大；
- 不把 stale 成员留在 durable batch 中导致整批可预见地冲突；
- 不在 batch 中间响应 deadline 或 cancellation；
- 不使用不受限的 transaction、object ID 列表或内存 materialization；
- 不改变默认 CRC、压缩或 I/O backend 来混淆批处理收益归因；
- 不把 Virtual Disk、warm page cache 或 tmpfs 结果表述为物理 HDD 性能。

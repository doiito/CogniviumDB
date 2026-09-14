# ADR-0153：磁盘权威 Deletion Ledger 与可证明擦除状态机

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0008、0029、0052、0056、0058、0134、0152

## 问题

Artifact Retention 已能在一个提交中关闭 Artifact/Chunk 并使依赖 Claim 失效，但逻辑不可见不等于物理
不可恢复。旧版本仍可能存在于 Base/Delta、WAL/PITR、全文/向量/图 generation、cache、活跃 snapshot
lease 和 backup。若仅记录一个 `deleted=true` 或 compaction 成功，就无法回答“哪些副本仍待处理、使用了
什么证明、恢复 backup 后是否重新执行删除”。

Deletion Ledger 自身不能成为随删除数量线性常驻内存的第二份真相，也不能依赖全 WAL 扫描回答单个状态。
它必须和触发删除的业务事务原子持久化、从 WAL 确定重建、在 HDD 上可点查，并且任何缺失证明的域都
保持 pending。

## 决策

### 1. 两层事实

每次删除由两个不可混淆的事实组成：

1. `DeletionIntent`：由触发事务确定，保存 tenant、源提交、触发类型、原 Artifact 并发身份、目标数量和
   canonical target digest；创建后不可改变。
2. `DeletionRevision`：保存 revision、hold 和固定物理域 obligation。只有受信 reconciler 在固定快照上
   验证域专用 proof 后才能追加新 revision；客户端不能直接提交“已擦除”。

首个实现随 `ApplyArtifactRetention` 写入 revision 1：`logical_visibility` 使用同一 commit sequence 的
确定性 proof 标记 acknowledged，其余域全部 pending。它不声称已完成物理擦除。

固定域为：

- `authority_storage`：Base/Delta/history compaction coverage；
- `wal_pitr`：本地 WAL、recovery pack 和远端连续归档边界；
- `secondary_indexes`：全文、向量、图和其他 active/retired generation；
- `cache`：数据库管理的解码页、候选和热投影 cache epoch；
- `snapshot_leases`：所有可能看到旧版本的本地/远端 lease floor；
- `backups`：已登记 backup inventory 的 pending/ack 集合；
- `logical_visibility`：权威 current view 与提交内索引 tombstone。

完成条件是无 hold 且七个固定域均有格式正确、身份绑定的 acknowledged proof。删除 API、指标和审计不得
把 pending、held 或未知状态映射为 complete。

### 2. 确定性身份和目标摘要

删除 ID 由 `source_commit_seq + tenant + Artifact id/version/system_from + canonical target digest` 派生，
文本格式包含固定宽度源序号和 64 位十六进制摘要。相同 durable transaction 在恢复、迁移和 backup restore
后得到同一 ID。

target stream 按 domain、tenant、ID、version/system_from 排序且不得重复。ledger 只保存摘要与
Artifact/Chunk/Claim 计数，不复制至多十万条 ID；reconciler 由 `source_commit_seq` 对 durable record 做
单点读取并重算摘要。这样常驻对象有固定上界，完整工作集仍由 caller memory/I/O/deadline 约束。

### 3. 原子持久化与磁盘点查

`ApplyArtifactRetention` 兼容增加可选的 versioned deletion record。新 worker 必须生成它；缺少字段仅用于
读取该字段发布前已经存在的 WAL。State preflight 和 Storage projection 都独立重算 identity、target
digest、计数、初始 obligation 与 commit sequence，在任何 mutation 前拒绝伪造内容。

同一 Storage `MutationBatch` 在 Artifact/Chunk/Claim mutation 后写入
`cognivium.deletion.record.v1`。键只由 deletion ID 决定，payload 保存完整有界 record；durable record 与
既有 projection source digest 证明 transformer 输入连续。Ledger 不进入 Engine HashMap，也不为每项创建
线程、timer 或文件。

读路径在固定 durable head 的 Storage snapshot 上按 ID 单点读取，复核 row type/schema/commit、tenant、
record identity 和 source sequence。列表/调度在后续独立 paged schedule 中实现；禁止为了列出 pending
任务扫描全部 Engine State 或 WAL。

### 4. Proof 合同

每个 proof 至少绑定 deletion ID、domain、`through_commit_seq`、provider/format identity 和 canonical digest。
`through_commit_seq` 不得早于逻辑删除提交。域专用 verifier 必须在 commit guard 内固定 authority、Manifest、
generation、lease 或 backup inventory 后生成 proof；durable replay 只接受合法状态迁移和 proof 形状，在线
提交还必须重新执行真实 verifier。

hold 是带来源和序号的显式状态。新增 hold 使 record 进入 held，但不得删除旧 proof；解除 hold 产生新
revision，之后各域必须按策略重新确认 proof 是否仍适用。

### 5. Backup/restore

一致 backup 必须携带其 snapshot 可见的 deletion ledger 摘要和 pending deletion 清单。backup inventory
登记后成为 `backups` 域的一项 obligation；只有备份按保留策略到期并由目标端确认删除，或生成已经应用
清单的新备份，才可 ack。

restore 不继承“本机 cache/lease 已清理”的运行时事实。它从 durable ledger 恢复 intent，重新建立本地
pending 工作，并在开放可能泄露旧数据的读取前应用 backup deletion 清单。未登记的外部复制无法由数据库
证明，产品和运维文档必须明确责任边界。

### 6. 安全、资源和可观测性

- 读取 ledger 需要 `resource.manage` 或更严格的审计权限；writer 无权读取或推进。
- 日志和低基数指标只报告 pending/held/completed 数、最老年龄和各域 backlog，不输出 tenant、ID、URI、
  digest 或 backup 名称。
- record、proof、backup inventory、单次 reconcile 目标数、encoded bytes、内存、I/O 和 deadline 均有硬
  上限；算术溢出失败关闭。
- CRC、强摘要、压缩、positioned I/O、SIMD dispatch 和 device governor 复用共通模块。Ledger 层不新增
  私有 codec，也不因运行平台支持异步 I/O 就改变持久格式或默认后端。

## 模块边界

- `deletion-api`：版本化 record、domain、obligation、target digest 和纯验证；
- `engine/deletion_ledger/format.rs`：Storage key、row codec 和精确读回；
- `engine/deletion_ledger/retention.rs`：由 Artifact Retention application 确定派生并交叉验证；
- `engine/deletion_ledger/reconcile.rs`：后续域 proof verifier 和状态迁移；
- `backup-local`：通用的有界 deletion snapshot envelope，不依赖业务对象模型。

每个生产文件保持在 3,000 行以内；catalog、API、codec 和硬件路径通过 SPI/registry 扩展。

## 实施顺序

1. 实现 `deletion-api`、确定性 digest/ID、初始状态机和边界/篡改单测；
2. 把 intent 作为 Retention 原子事务的一部分写入 WAL/Storage并提供固定 head 点查；
3. 增加管理读 API、OpenAPI/SDK/C ABI、指标和 restart/backup restore E2E；
4. 实现 authority compaction、index/cache、lease、WAL/PITR 与 backup inventory 的独立 proof provider；
5. 增加 pending paged schedule、双 worker、进程故障、restore-before-read 与物理删除矩阵；
6. 在独占 CMR/SMR HDD 和原生 x86-64/ARM64 上认证，不以虚拟盘或 tmpfs 结果替代。

## 硬门禁

1. 相同事务跨重启/迁移/backup restore 得到相同 ID、target digest 和初始 obligations。
2. 乱序/重复/跨 tenant/错误计数、伪造 logical proof、错误 source sequence 在首次 mutation 前失败。
3. WAL 或 Storage 任一边界失败时，业务对象与 ledger 不能出现一方已发布、另一方缺失。
4. 未完成任一域、存在 hold、未知 provider/format 或 proof 边界回退时绝不返回 complete。
5. exact read 为有界点查；pending schedule 为分页索引，禁止全量 State/WAL 扫描。
6. backup 清单缺失、摘要损坏或 restore 未重建 pending 工作时失败关闭。
7. 全 workspace、fault/process recovery、SDK/C ABI、正式文档、3,000 行和双架构门禁通过。
8. 物理 HDD 报告记录 cold/warm、1/4/16 并发、fsync、P95/P99、leaf physical I/O 和混合干扰；零物理
   I/O 或 Virtual Disk 只算软件证据。

## 不采用

- 不把 tombstone、compaction、文件 unlink 或 encryption key 轮换中的任一单项当作全域擦除；
- 不允许客户端上传任意 `complete=true` 或无 verifier 的 proof；
- 不把每个 target ID 永久复制到内存 ledger；
- 不扫描全 WAL 回答单项状态，也不把未登记 backup 当作已删除；
- 不覆盖不可变文件原位置来伪造对 SSD/HDD/对象存储均成立的物理擦除承诺。

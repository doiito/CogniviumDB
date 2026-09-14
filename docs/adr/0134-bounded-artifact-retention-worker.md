# ADR-0134：有界 Artifact 保留策略、依赖失效与原子回收事务

- 状态：Implemented（逻辑回收）；物理擦除 ledger 与硬件发布认证待完成
- 日期：2026-09-14
- 关联：ADR-0045、0052、0059、0085、0103、0113～0116、0133、0152

## 问题

Artifact 已有 `retention_class`、`legal_hold`、版本/tombstone和Evidence精确版本绑定，但没有可执行的
保留截止时间、稳定候选游标或后台worker。直接复用Memory TTL的单对象删除会产生错误的中间状态：
live Chunk仍指向已删除Artifact，或current Verified/Contested Claim仍以已退出可见集的来源作为唯一
证据。扫描全部Resource/Evidence/Claim建立依赖集合也会破坏超内存与HDD目标。

普通逻辑保留到期不等于法规物理擦除。不可变Base/Run、WAL、旧snapshot、索引generation和backup
仍可保存历史版本；只有显式删除追踪证明所有副本都越过各自保留线且不受legal hold约束时，才能声明
物理不可恢复。本ADR先关闭在线可见性、依赖一致性和可恢复调度，不能把tombstone冒充物理擦除。

## 决策

### 1. 类型化保留合同

Artifact payload兼容增加：

~~~rust
retention_until: Option<TimestampMillis>
~~~

`retention_class`仍是策略分类，`retention_until`是该版本已经解析并审计的绝对UTC毫秒截止时间。
两者必须同时存在或同时缺失；时间必须为正。`legal_hold=true`允许保留截止时间已过，但永远不进入可执行
候选。更新Artifact可延长/缩短截止时间或切换hold，并产生正常新版本；worker只接受与候选中
`version/retention_until`完全相同的current版本。

新API写入严格执行成对规则。旧持久格式曾允许只有`retention_class`；恢复/只读必须继续接受该历史形态，
但因没有可证明的绝对截止时间而永不进入schedule。它下一次经新API改写时必须同时补齐
`retention_until`或同时清除两个字段。`retention_until`单独存在的任何新旧记录始终视为损坏。

Chunk不单独推导TTL。它跟随当前Artifact的保留事务，避免客户端为父子对象配置冲突截止时间。

### 2. Provider-neutral保留调度与反向依赖

新增对象安全的`RetentionProvider` SPI，职责分成两个能力：

- `due_artifacts(tenant, cutoff, after, limit, budget)`按
  `(retention_until, artifact_id)`严格递增返回current、非hold候选；
- `dependencies(tenant, artifact_id, snapshot, limits, sink)`流式返回current live Chunk，以及通过
`ArtifactEvidenceRef`关联到current Verified/Contested Claim的依赖。

依赖记录使用各对象真实的并发令牌：Artifact/Chunk为数字`version + system_from`，Claim模型没有独立
数字version，因而只保存并复核其权威`system_from`；provider不得派生不可被authority验证的伪版本。

provider结果只是候选，不是删除authority。worker在commit guard内回到固定文件权威快照复核Artifact、
Chunk、Evidence、Claim的tenant、版本、状态和完整关系。任何缺失、重复、乱序、跨tenant、snapshot/
watermark不匹配、预算或provider错误都使本次调用失败关闭，不从半游标继续。

Artifact候选的`version/system_from`必须等于current权威版本；Evidence中的`ArtifactEvidenceRef`则是不可变
历史精确版本，依赖发现按同一Artifact ID覆盖所有历史绑定，不能要求它等于current版本。锁内复核必须
证明该ref指向的历史Artifact版本、URI和digest真实存在且与Evidence一致，再处理使用该Evidence的
current Claim。Artifact更新不得使旧Evidence从回收依赖图中消失。

SPI具有独立descriptor/capability、memory estimate、watermark、verify与metrics合同，可注册内存oracle和
HDD分页实现。production配置只接受通过完整verify且watermark等于durable head的provider；不得因
provider缺失退化为全State扫描。恢复可从文件authority以有界external build重建derived generation，
但重建期间readiness保持degraded且retention mutation关闭。

HDD provider使用独立不可变generation：tenant-local有序schedule B+tree与三类反向posting
（Artifact→Chunk、Artifact→Evidence、Evidence→current Claim）。base+delta按commit顺序追平；候选页和
posting extent按物理offset归组。完整键是authority，摘要只作快速拒绝；页使用版本化Raw/LZ4/Zstandard、
encoded/decoded CRC和Manifest强摘要。查询/构建/verify接入共通ResourceBudget、process memory、device
governor与artifact range账本。

### 3. 稳定请求、游标与结果

管理API：

~~~text
POST /v1/resources/maintenance/reap-retained
Authorization: resource.manage
~~~

请求包含`cutoff`、可选`after={retention_until,artifact_id}`、`max_artifacts`、
`max_dependencies_per_artifact`和`deadline_ms`。cutoff不得晚于服务器当前时间；上限分别从1开始，默认
100/10,000/1,000ms，绝对上限1,000/100,000/60,000ms。body解析前执行`resource.manage`鉴权；writer
角色不隐含维护权，operator/owner或显式allow才可调用。

响应报告scanned/reaped、concurrent_skips、legal_hold_skips、dependency_limit_skips、expired_claims、
deleted_chunks、last_commit_seq、next_after和deadline_exhausted。游标只推进已处理或明确跳过的候选；
deadline在首项前耗尽时保持请求after。指标只含低基数计数、最后cutoff/commit和provider generation，
不输出tenant、ID、URI、digest或locator。

### 4. 单Artifact原子事务

新增`IntegrationOperation::ApplyArtifactRetention`，包含：

- 一个Artifact tombstone；
- 按完整ID严格递增、去重的零到N个Chunk tombstone；
- 按完整ID严格递增、去重的零到M个Claim新版本，状态统一为Expired；
- 候选截止时间、原Artifact版本、策略class与触发reason。

全部对象共享一个`commit_seq`。在任何storage/WAL/index/audit/outbox mutation前完成：最大对象/encoded
bytes/索引delta内存/设备容量准入，旧版本与closure验证，Chunk父关系、Evidence绑定和Claim合法转换
复核。任一失败零提交。Storage batch同时发布全部旧版本closure、新对象和coverage；WAL是一帧；audit
的object IDs有硬上限并保存Artifact及摘要计数，不复制全部依赖ID；Outbox产生一个
`artifact.retained`事件，消费者从durable authority读取详情。

`apply_integration_record`先完整preflight再修改State、statistics、schedule与依赖projection；不能逐项
修改后才发现后续错误。索引协调器把同一sequence的全部Claim/Resource delta作为一个原子batch传给
Provider；任一权威resource index拒绝使服务进入不可写恢复状态，派生检索索引按既有精确fallback与
rebuild协议处理，不能只同步batch最后一项。

### 5. Claim与历史语义

只有current Verified/Contested Claim会转为Expired，复用ADR-0123的合法边；terminal和历史版本不改写。
若Claim还有其他未到期Artifact Evidence，默认仍必须Expired：当前Claim模型没有“最小有效证据数”的
版本化策略，静默猜测会改变知识语义。后续策略provider可以在新版本合同中返回明确keep决定，本格式
不能用隐含计数改变结果。

历史snapshot仍返回保留事务前的Artifact/Chunk/Claim；保留提交之后current读取隐藏Artifact/Chunk和
Expired Claim。Evidence本身保持不可变及可审计，其`ArtifactEvidenceRef`仍指向历史版本。

### 6. legal hold与物理擦除边界

legal hold在候选生成和锁内复核两处生效。候选形成后新版本开启hold时计入concurrent/hold skip，不得
提交。关闭hold只产生新Artifact版本并重新进入schedule。

本worker不删除Base/Run/WAL/backup/index文件。后续可证明擦除必须维护独立Deletion Ledger，至少跟踪
逻辑对象版本、storage compaction、WAL/PITR、全文/向量/图generation、cache、snapshot lease和每份
backup的pending/ack状态；恢复backup后必须重新应用删除清单。ledger未完成前需求矩阵保持Partial。

### 7. 模块和文件边界

- `resource-api`：请求、游标、响应和typed retention字段；
- `retention-api`：SPI、descriptor、capability、budget和contract suite；
- `retention-runtime`：父内存准入、generation/watermark、failure isolation；
- `retention-paged`：HDD schedule/posting格式、external build、range reader和deep scrub；
- `engine/artifact_retention.rs`：worker编排、authority复核和原子operation规划；
- `engine/persistence/retention.rs`：完整preflight与State/statistics应用；
- API/metrics/tests保持独立文件，不扩大`engine.rs`。

任何源文件不得超过3,000行。共通CRC、codec、positioned I/O、ArtifactStore、external sort、resource
governor和testkit证据模块必须复用，不能复制私有实现。

## 实施顺序

1. 先实现typed模型、纯事务preflight、旧格式兼容和内存oracle contract，不接HTTP mutation；
2. 实现HDD paged provider的canonical格式、external build、range read、deep scrub和故障矩阵；
3. 接入Engine build/open/catch-up/backup/restart与父级内存/I/O/容量账本；
4. 接入单Artifact原子retention operation、批量同sequence索引delta与恢复验证；
5. 最后增加`resource.manage`、OpenAPI/SDK/C ABI raw helper、HTTP E2E和指标；
6. 在持久工作盘做软件回归，再在独占物理HDD与原生x86-64/ARM64完成发布认证。

## 验收门禁

1. 空、边界时间、同截止时间、重复游标、跨tenant、更新/删除竞态及1/1,000分页与独立oracle一致。
2. hold开启/关闭、过期延长/缩短、非法class/deadline及旧Artifact无retention字段保持明确语义。
3. 一个事务原子关闭Artifact、全部live Chunk和关联current Claim；任一故障无部分可见状态。
4. Provider遗漏/重复/伪造Chunk/Evidence/Claim、watermark滞后、CRC/摘要/offset损坏全部失败关闭。
5. 相同sequence多Resource/Claim delta在所有Provider保持原子、watermark与权威结果一致。
6. restart、checkpoint、backup/restore、旧snapshot、Outbox/Audit、幂等重试和双worker竞争通过。
7. memory/I/O/candidate/dependency/output/encoded WAL上限在首次相关分配或I/O前准入并在Error/unwind释放。
8. workspace all-targets/all-features、strict Clippy、production build、正式文档、SDK/C ABI、HTTP E2E和
   3,000行门禁通过。
9. HDD报告必须在持久非tmpfs目录记录mount→leaf拓扑、ROTA/model、cache协议、source/backend/
   governor/leaf读写、fsync、P95/P99及1/4/16并发；Virtual Disk或零physical I/O只能算软件回归。
10. 当前格式在原生x86-64与ARM64完成build/open/catch-up/query/scrub/corruption/backup/E2E与性能；
    交叉编译或模拟不能替代原生结果。

## 不采用

- 不按`retention_class`字符串猜测时间；
- 不扫描全部Engine State或把全依赖装入无界Vec；
- 不先删除Artifact再逐项清理Chunk/Claim；
- 不因还有另一条Evidence而隐式保留Claim；
- 不把derived provider候选当作tenant、关系或版本authority；
- 不把logical tombstone、普通compaction或backup过期称为可证明物理擦除；
- 不因存在batch/range接口就默认启用SIMD、io_uring或Direct I/O。

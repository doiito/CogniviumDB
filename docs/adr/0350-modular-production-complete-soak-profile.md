# ADR 0350：模块化 Production Complete 长稳工作负载

- 状态：Implemented foundation, business, Memory TTL and first index lifecycle slices；完整业务执行仍为 Partial
- 日期：2026-10-01
- 关联：ADR-0341～0352、ADR-0085、ADR-0103、ADR-0206、ADR-0330～0337

## 背景

`core-durable@1.0` 已经证明多进程窗口、稳定 ingest 重放、current/historical/Strict retrieval、checkpoint、Full verify、
backup/restore、最终报告和软件故障恢复矩阵，但它有意只允许 Smoke，且 Memory、Graph、索引代际、TTL/retention、容量拒绝和
真实 daemon credential 轮换字段全部为零。直接继续向单一 `worker.rs` 添加分支会同时产生三个问题：

1. profile 身份、默认值和校验仍由硬编码函数决定，已有工作负载注册表没有成为产品选择 authority；
2. 多类写入、可变批维护和失败重试没有统一的确定性提交账本，无法证明物理 head 只包含当前窗口允许的前缀；
3. 业务执行、查询 oracle、维护、故障场景和进程编排混在一个文件，既不利于测试，也会违反生产文件尽量不超过 3,000 行的约束。

本 ADR 冻结完整工作负载的模块、持久语义、故障证明和交付顺序。设计存在不代表功能完成；只有相应实现、自动化测试和运行证据
同时存在时，需求矩阵中的子项才能从 `Partial` 转为 `Complete`。

## 决策

### 1. 两个明确版本化的产品 profile

保留 `core-durable@1.0` 的持久身份和默认行为，不修改既有 PLAN/WORKLOAD 的解释。新增
`production-complete@1.0`，使用同一个固定 `WorkloadPlan` wire 中已经存在的全部字段：

- 每窗口 Knowledge/Evidence、Resource/ExternalProvenance/ExecutionReceipt、Memory 写入；
- current、historical、中文全文、向量、混合与 GraphRAG 查询；
- 周期 checkpoint、verify、backup/restore、索引、Memory TTL、Graph analytics、retention 和恢复场景；
- 所有窗口都形成一次真实 worker 进程重开证据。

`init --profile` 只接受编译进产品注册表的 canonical key。初始化 JSON、inspect、report 和 runbook 均从持久 workload key 输出身份，
不得再硬编码 profile 字符串。未知 key、重复注册、未知 major/minor 或 profile 不支持的非零字段在打开 Database 前失败关闭。

CLI 的工作负载参数改为“未指定则由 profile 提供默认值”；显式值永远优先，并由选中 profile 校验。这样保留 Core Durable 的旧默认，
同时避免一套默认值被两个语义不同的 profile 偷偷共享。`production-complete@1.0` 的 Smoke 默认必须至少包含两 tenant、全部直接操作，
且在有限窗口内命中每个周期类；24h/7d/30d 使用同一 profile 与 wire，只改变冻结 tier、时长、覆盖、事件上限和介质要求。

### 2. 注册表是构造与校验 authority

产品层建立不可替换、有界的 profile registry。每个 provider 至少实现：

- canonical `WorkloadKey`；
- 从 typed init 配置构造 `WorkloadPlan`；
- 从 workload 与 tier 构造 coverage minima 和 plan 边界；
- 独立 shape 校验；
- 确定性窗口程序构造；
- 对应执行器选择。

底层 `WorkloadRegistry` 继续负责 key 唯一性和持久 workload 校验，产品 registry 负责 CLI 构造与执行路由。监督器和 worker 每次打开都通过
同一 registry 重新选择 provider，不能由 CLI、环境变量或当前默认 profile 覆盖已经持久化的 key。

### 3. 先生成确定性窗口程序，再执行动作

新增纯函数 `WindowProgram`，输入只能是已验证的 plan、workload、request 和上一认证 head，输出 canonical action 序列及：

- 每个 mutation 的 domain、ordinal、tenant、稳定对象 ID、稳定 idempotency key 和预期 commit sequence；
- 查询使用的固定 snapshot、结果上界和 oracle 类别；
- 周期动作、最大提交增量、最终精确 head 和操作计数；
- 允许由前一失败 attempt 已经完成的持久前缀。

业务身份域至少包含 profile key、run ID、seed、event sequence、operation kind 和 ordinal。不同 domain 不复用 idempotency key；payload
完全由身份生成，不读取上次 attempt 的易失输出。每个带 idempotency key 的 API 都执行“首次结果 + 同 key 重放”一致性复核。

worker 打开后的物理 head 只能位于窗口程序允许的提交序位集合中，而不只是一个宽松区间。它按 canonical 顺序重放所有动作；已经提交的动作
必须返回原 commit sequence，未提交动作必须恰好占用下一序位。未知插入、缺口、相同 key 的不同内容、响应版本漂移或最终 head 不精确都失败关闭。

批量维护不得让实际提交数成为不可证明的随机量：

- Memory profile写入带固定过期时间的Working memory。TTL不能按窗口数猜测哪些记录已经到期：每个到期cadence必须按tenant执行一次
  有界、原子、幂等的batch。首次调用在同一commit guard下以耐久request的`issued_unix_ms`为cutoff冻结候选ID/version/expiry，
  在一个WAL事务内写入全部tombstone、候选摘要、数量和batch幂等响应；零候选同样形成一个确定性维护提交。重试返回完全相同的
  batch响应，不能因墙钟继续前进而选择另一集合。每tenant batch分别占一个已规划提交序位，输入速率、`max_items`和债务上限必须证明
  backlog有界；
- retention 只消费由本 profile 创建、已进入当前 active retention generation 的到期 Artifact，候选和依赖数必须与 authority 预计算一致；
- index build、activate、catch-up、rollback/reclaim 的每次 catalog 提交分别占用稳定序位；即使回收集合为空也不能模糊计数；
- no-op 维护仍可形成一个逻辑操作和延迟样本，但不得虚报数据回收或 head 增长。

### 4. 业务 bundle 与 oracle

每个 Knowledge bundle 继续生成 Observation、Claim 和 Evidence；同一 canonical 业务 ordinal 还生成：

1. 一个可查询 Resource/Artifact；
2. 一个 ExternalProvenance；
3. 一个引用该 provenance 和固定 knowledge snapshot 的 ExecutionReceipt；
4. Memory bundle 中的持久 Episodic/Procedural/Reflective 记录及用于 TTL 的到期记录。

每类响应都由 typed oracle 验证 ID、tenant、version、commit sequence、引用、固定 snapshot 和 replay 标记。查询覆盖：

- current 与固定旧 system-time；
- 中文 unigram/bigram 与 learned-sparse 通道；
- dense vector、hybrid ranking 与严格证据复核；
- GraphRAG 邻接展开；
- graph analytics 已激活作业的分页读取；
- Memory text/kind/agent/event-time 联合筛选和 authority 复核。

查询只对固定 snapshot 断言结果，稳定排序后进入 oracle 摘要。并发窗口以 barrier 同时启动写入、固定 snapshot 查询和选定维护；查询 oracle
不得依赖竞争完成顺序。任何非计划 degradation、跨 tenant 结果、索引 watermark 超过 authority 或证据引用断裂都使窗口失败。

### 5. 索引与 retention 仍通过可扩展 SPI

长稳 profile 只使用逻辑 index ID、provider ID 和规范 JSON 配置，不识别具体实现类型。索引周期按冻结轮转表覆盖全文、向量、
learned-sparse、Claim graph、graph analytics、Resource、Memory fulltext/temporal；每轮执行 build、完整验证、activate、catch-up 查询和受 lease
保护的 reclaim。provider registry 中新增算法后，只能通过新 profile minor 或显式新配置进入认证，不能改变既有 workload 摘要的含义。

retention 先补齐与索引同等级的产品生命周期 API：build、publish、activate、catch-up、rollback、reclaim、health 和 scrub。soak 不得直接调用
Engine 私有测试构建器，也不得把“reaper 返回空集合”当成 retention 完成功能证据。generation 必须绑定 authority snapshot、provider/config、
四表摘要和 watermark，经过 Store 原子发布、重开与 full scrub 后才能激活。

### 6. 恢复、容量拒绝与真实 daemon 场景分层

`fault_recovery` 只能由可验证恢复事实增加，不能因为 cadence 到期直接置 1：

- supervisor 为到期 sequence 发布 typed recovery scenario；
- attempt 1 在冻结持久边界完成后进入可验证 rendezvous，由父进程发送预定 TERM/KILL 或执行预定普通失败；
- diagnostic 持久化 scenario、point、实际退出/信号和请求摘要；
- attempt 2 使用同一请求重放并核对物理提交前缀、业务对象和最终 head 后，才在 receipt 中计一次 recovery。

这要求对 request/diagnostic 使用向前追加的新 minor wire；旧 minor reader 在开发期明确拒绝，不能静默猜测。普通自然失败不得冒充计划恢复。
Engine 内部 fault controller 继续只存在于 test/显式 feature；正式认证使用进程边界与真实公开 API，不把测试 hook 编入默认依赖图。

软件容量场景使用受限的管理型 admission probe：它绑定独立认证 run、device identity、namespace、请求字节和一次性 nonce，只能缩小该次操作
可见的测试额度，不能扩大生产额度或填满文件系统。必须先证明目标 mutation 零副作用和稳定 backpressure，再释放 probe、以同 key 成功重试并
证明资源账本归零。真实 near-full/ENOSPC 仍只能在专用受控文件系统执行，不能由普通 worker 主动填充用户设备。

credential 轮换由独立 daemon scenario runner 执行：启动真实 daemon、旧 key 成功、原子发布新 credential、等待 policy generation、
新 key 成功、旧 key 拒绝、在途请求满足冻结语义，然后重启 daemon 并复核。报告只保存 key 摘要、generation 和 HTTP/MCP 结果分类，绝不保存 secret。
它不等价于静态数据加密或 KMS 轮换。

### 7. backup、retention 与长周期空间有界

Production Complete 不要求 `max_backup_generations` 覆盖一生全部 backup。每个新 backup 完整验证并完成计划内抽样 restore 后，使用通用受限
目录状态机回收超出数量的最老已验证代际；任何未知成员、symlink、未完成 restore、lease 或验证失败都阻止回收。最终报告保存每个被回收代际
的 Manifest 摘要与 restore 证据，使空间有界不以丢失证明为代价。

TTL、retention、index retirement、WAL、quarantine、backup 和恢复目录均记录首值、峰值、末值与单调债务界。长期运行若债务连续超过计划上界，
即使功能结果正确也不具备认证资格。

### 8. 模块边界与文件限制

产品二进制按以下方向拆分，模块名可因 Rust 可见性微调，但职责不能重新合并：

```text
profile/
  mod.rs                  registry、选择与共通 plan 边界
  core_durable.rs         既有 profile
  production_complete.rs 完整 profile 的默认值与 shape
window_program/
  mod.rs                  canonical program 与 head ledger
  identity.rs             domain-separated identity
workload/
  knowledge.rs            Observation/Claim/Evidence
  resources.rs            Resource/Provenance/ExecutionReceipt
  memory.rs               Memory 写入、查询与 TTL
  retrieval.rs            current/history/fulltext/vector/hybrid/GraphRAG
  indexes.rs              generation 生命周期与 graph analytics
  governance.rs           retention 与容量场景
  maintenance.rs          checkpoint/verify/backup/restore/compaction
recovery/
  scenario.rs             typed scenario 与持久证明
  daemon.rs               daemon credential 场景
worker.rs                 打开、调度、最终收据；不拥有具体算法
```

新模块不得反向依赖 CLI 字符串。共通 checked arithmetic、stable ID、head cursor、typed oracle 和受限目录工具只实现一次。每个生产文件尽量
保持在 3,000 行以内；任一文件接近限制时必须先按职责拆分，不能以继续堆积测试或 helper 的方式绕过门禁。

### 9. 认证分级与证据

Smoke 证明功能和恢复语义但永远 `certified=false`。非 Smoke plan 必须：干净 revision、非易失四根、非零全部 coverage minima、
窗口目标×最小窗口数可达到 tier 时长、最大事件数足以覆盖全部 cadence。coverage minima 由 profile 从 `min_windows` 和 cadence 精确计算，
不能沿用全零默认。

完整门禁包括：

- 纯函数 program/head ledger 的 property、边界、溢出和跨架构 golden；
- 每个业务模块的正常、跨 tenant、幂等、历史、损坏、预算和恢复测试；
- 真实 supervisor/worker 多窗口 E2E、计划恢复、容量拒绝恢复、daemon 轮换与 backup 环形回收；
- 全 workspace test、strict Clippy、production build、正式文档/架构和 3,000 行门禁；
- 固定 Rust 1.98.1 及以上当前 LTS、GCC 14.2.0 的 x86-64/ARM64 编译门禁；
- 原生 x86-64 与 ARM64 分别执行 24h/7d/30d，物理 HDD/NVMe 分项保存原始报告、leaf-device 计数、P50/P95/P99、RSS、空间和债务；
- 真实 near-full/ENOSPC、受控硬件断电和恢复在专用环境执行。

交叉编译、虚拟盘、tmpfs、短 Smoke 或软件 exit 都不能升级为相应原生/物理门禁。

## 实施顺序

1. 本 ADR、需求追踪和模块边界先提交；
2. profile registry、typed CLI 默认解析、coverage 计算与 `WindowProgram` 纯函数先实现并冻结测试；
3. 拆分现有 Core Durable worker，证明逐字节收据、E2E head 和故障矩阵无回归；
4. 实现 Resource/Provenance/ExecutionReceipt、Memory/TTL、完整 retrieval/GraphRAG 模块；
5. 实现可扩展 index 轮转和 retention 产品生命周期，再接入周期维护；
6. 实现 typed recovery minor wire、容量 admission probe、daemon credential runner 与并发窗口；
7. 完成功能/集成/E2E/故障/性能门禁，最后才开放非 Smoke profile；
8. 在目标原生机器和物理介质执行并归档 24h/7d/30d 证据。

每一步都必须在实现前保持对应设计可审计，在实现后更新本 ADR 与需求矩阵；未完成后续步骤时继续标记 `Partial`，不得为了让 profile 可运行而
删减完整目标。

## 实施进展（2026-10-01）

提交 `0ca9e56` 已完成实施顺序第2步：

- 双 profile 产品注册表与底层 `WorkloadRegistry` 共同校验 selector、持久 key 和 shape；
- CLI workload 参数使用 profile 专属默认值，Core Durable 旧默认 wire shape 保持不变；
- Production Complete 的六类直接操作、八类周期操作、Smoke cadence 与非 Smoke coverage 计算已经冻结；
- `WindowProgram` 为 Core 真实 ingest，以及完整 profile 规划中的 Knowledge/Resource/Provenance/ExecutionReceipt、Memory/TTL 和
  index build/activate/reclaim 生成 domain-separated identity 与精确 commit sequence；
- Core worker 已消费该账本，真实三窗口、收据丢失重放及660场故障恢复矩阵全部无回归；
- 未完成 profile 在控制目录发布前失败关闭，不能产生不可执行的认证 authority。

提交`d6bbff8`完成第3步，将worker收敛为181行调度器，并拆出knowledge/retrieval/maintenance模块，Core三窗口和收据丢失重放
无回归。提交`2f1bf83`与`be5cc26`部分完成第4步：公开API支持可选确定性Provenance/ExecutionReceipt ID；首窗口真实执行并重放
Knowledge/Resource/Provenance/ExecutionReceipt与持久/到期Memory，完成固定snapshot的Memory联合查询、current/historical/strict
hybrid retrieval和非零邻接GraphRAG。默认首窗口首次执行与整窗重放均精确收敛head 20并通过full verify。

ADR-0351进一步完成第4步中的Memory TTL切片：TTL cadence为每tenant规划一个原子幂等batch；默认第二窗口在head 20上执行
16个业务提交、4个Memory写入和4个tenant batch后精确到head 44，整窗重放保持head 44。worker核对计划序位、batch ID、
request/candidate摘要、零部分成功和typed replay；空候选仍占一个计划提交。并发同key、请求漂移、后部坏候选WAL前拒绝、WAL不确定性、
重启/backup恢复和production HTTP E2E均通过。

全工作区all-target/all-feature测试、soak binary 23项常规测试、660场Core业务持久边界矩阵、Core真实进程E2E、strict Clippy、
GCC 14.2.0 production build、正式文档、架构及固定GCC 14.2.0 ARM64交叉门禁通过。精确命令、结果和边界见
[基础验证](../SOAK_PRODUCTION_PROFILE_FOUNDATION_VERIFICATION.md)、[业务Bundle验证](../SOAK_PRODUCTION_BUSINESS_BUNDLE_VERIFICATION.md)和
[TTL原子批处理验证](../MEMORY_TTL_ATOMIC_BATCH_VERIFICATION.md)。learned-sparse、graph analytics、索引/retention、typed恢复、
容量/daemon及长期物理证据仍开放，profile继续在控制目录发布前失败关闭，因此本ADR和“长稳和升级”保持`Partial`。

ADR-0352的提交`127b12d`已经完成八类索引轮转注册表和首个分页全文slot：非Smoke默认至少覆盖32个窗口，第四窗口真实消费
build/activate/reclaim三个相邻提交并精确收敛head 91；相同请求即时/重启重放、同key请求漂移Conflict、三个已提交前缀恢复、
strict retrieval和`FullArtifact` verify均通过。Engine、HTTP和OpenAPI共享精确请求幂等合同。证据见
[索引生命周期首槽验证](../SOAK_PRODUCTION_INDEX_LIFECYCLE_VERIFICATION.md)。其余七槽、真实supervisor完整轮转、索引专属故障矩阵和
物理/双原生证据仍未完成，因此第5步仅为部分完成，profile继续失败关闭。

## 不采用

- 不把 Core Durable 改名后冒充完整 production profile；
- 不让未知 profile 回退到当前默认实现；
- 不用宽松 head 上下界代替 canonical 提交序位证明；
- 不把空 TTL/retention/index maintenance 响应冒充完整生命周期覆盖；
- 不因 attempt 大于 1 就自动声称 fault recovery；
- 不在普通生产根主动填盘，也不把测试 fault hook 编入默认产品；
- 不把 API credential 轮换称作静态数据加密/KMS 轮换；
- 不用交叉编译、共享虚拟盘或短时 Smoke 结果替代双原生物理介质长稳证据。

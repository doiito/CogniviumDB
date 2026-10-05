# ADR 0352：Production Complete 索引代际轮转

- 状态：Partial；前六槽已通过软件门禁（2026-10-05），其余两槽及完整生产认证仍开放
- 日期：2026-10-01
- 关联：ADR-0082、0083、0091～0102、0206、0279～0293、0350

## 背景

`production-complete@1.0` 已经在 `WindowProgram` 中为每次索引 cadence 规划连续的
`IndexBuild`、`IndexActivate`、`IndexReclaim` 三个提交，但 worker 尚未执行它们。默认配置在第 4 个窗口会因此缺少三个耐久提交，
无法满足精确 head 合同。Engine 已经提供 provider-neutral 的构建、完整校验、激活、回滚、追平、reader lease 与回收 API，
长稳执行器不应复制具体索引算法或直接调用测试构建器。

完整认证还要求轮转覆盖 Claim 全文、向量、learned-sparse、Claim graph、graph analytics、Resource 与 Memory
全文/时间索引。直接在 worker 中用字符串分支会让 profile minor、provider/config、幂等身份与结果 oracle 漂移，也无法证明失败重试只补齐
计划内的持久前缀。

## 决策

### 1. 版本化、有界的轮转注册表

在 `workload/indexes` 模块定义只读 `IndexLifecycleRegistry`。每个 `IndexLifecycleSpec` 至少冻结：

- 稳定 slot、逻辑 index ID、bootstrap provider ID；
- 由不可变 `WorkloadPlan` 生成的规范 provider config；
- 所需运行时能力与激活后的 typed oracle；
- 是否要求持久 artifact 与 `FullArtifact` scrub。

注册表构造时拒绝空表、重复 slot、重复逻辑 ID、非连续 slot 和未知配置 profile。轮转位置只由
`((sequence + 1) / index_period - 1) % registry_len` 决定；修改顺序、provider 或配置即改变持久语义，只能发布新的 profile minor，
不能静默改变 `production-complete@1.0`。

当前完整顺序冻结为：

1. Claim 分页全文；
2. Claim 分页精确向量；
3. Claim CSR/CSC 图；
4. graph analytics；
5. Resource scalar；
6. Memory 分页全文；
7. Memory temporal；
8. learned-sparse。

前七项使用 profile 内规范、受限配置。learned-sparse 配置必须来自已验证离线模型 runtime，并与模型/词表/tokenizer摘要绑定；
runtime 缺失时该 slot 失败关闭，不能用 fixture producer、BM25 或空 embedding 冒充。非 Smoke 计划最终必须覆盖完整轮转周期；
短 Smoke 只证明实际命中的 slot，不得声称八类均已认证。

### 2. 三提交状态机与幂等恢复

每个到期 slot 严格消费 `WindowProgram` 的三个 `PlannedMutation`：

1. `build` 从固定 authority snapshot 构建、发布、verified-range 重开、完整 scrub、追平并提交 Ready generation；
2. `activate` 以原 active generation 为 CAS 前提切换目标，旧 active 进入 Retired；
3. `reclaim` 使用固定 policy 提交逻辑回收；首轮没有 retired generation 时仍提交明确的零集合收据。

三个公开 API 均使用计划中的 domain-separated idempotency key。worker 每次都执行“调用 + 同 key 重放”，验证逻辑事务 ID、generation、
commit sequence、trace 与 replay 标志。进程可在任意一个提交后退出；重开时先从 catalog 恢复原 build generation 与 activation 前代，再按相同请求
重放，最终 head 必须等于第三个计划序位。任何额外提交、缺口、请求漂移、provider/config漂移、catalog/runtime不一致或未计划 generation
都失败关闭。

artifact quarantine/purge 是 catalog 提交后的可恢复物理协调，可能在重放时继续推进，因此不把瞬时 `physical_pending` 或本次 purge 字节
误写成幂等逻辑响应。认证固定比较 transaction、reclaimed/leased generation 集合和最终 catalog；物理债务另以首值、峰值、末值和启动协调证据
追踪。

### 3. 查询、校验与 operation 计数

一次三提交生命周期只增加一个 `index_operation` 和一个 maintenance latency 样本，但 oracle 分别吸收 build、activate、reclaim 的稳定事实。
激活后必须满足：

- catalog 只有一个 active target，provider/config/format与 spec 相符；
- runtime generation 与 watermark 不落后于最终窗口 head；
-同窗口后续 current/retrieval/GraphRAG/Memory 查询仍由权威结果复核且无非计划降级；
- cadence 同时到期的 `Database::verify` 必须执行对应 artifact 的完整语义 scrub；重启与 backup/restore 后结果不变。

graph analytics slot 还必须读取固定 source snapshot 的 PageRank/PPR 等 typed job；learned-sparse slot 必须在 strict 模式出现真实
`learned_sparse` channel、generation 与 watermark，不能只证明 artifact 存在。

### 4. 模块和资源边界

- `window_program` 只规划稳定提交身份，不依赖 provider crate；
- `workload/indexes/registry.rs` 拥有版本化 spec 与规范配置；
- `workload/indexes/executor.rs` 只调用公开 Database 生命周期 API并验证 typed 状态；
- 查询 oracle 留在现有 retrieval/graph/memory 模块；
- Engine/Provider 继续拥有构建内存、scratch、device capacity、I/O/deadline和 artifact 校验。

不得将索引 builder、具体页读取或私有 Engine 状态暴露给 soak。任一源文件尽量保持在 3,000 行以内，注册表和执行器在职责增长前继续拆分。

## 实施与门禁顺序

1. 先提交本 ADR，冻结轮转、提交和失败恢复合同；
2. 实现注册表、选择纯函数及边界/溢出/golden测试；
3. 接通分页全文 slot，覆盖首次、整窗重放、build/activate/reclaim中断重开、查询和 FullArtifact scrub；
4. 依次接通向量、图、analytics、Resource、Memory 两类和真实 learned-sparse runtime slot；
5. 接入真实 supervisor/worker 第4窗口及完整轮转 E2E、backup/restore和软件故障矩阵；
6. 在非 tmpfs 持久盘执行调用/I/O/RSS/空间债务报告，再完成物理 HDD/NVMe 与 x86-64/ARM64 双原生长稳。

每个阶段都更新需求矩阵。只有八类 slot、完整轮转、故障恢复、非功能和双原生证据同时完成，索引轮转才可标记 `Complete`；
首个 slot 通过只代表该切片完成。

## 实施进展（2026-10-01）

提交`127b12d`完成步骤2和步骤3的第一批实现：

- 新增独立registry/executor模块，冻结八槽顺序、规范配置、选择公式、完整轮转窗口下限和learned-sparse失败关闭边界；
- worker真实消费三个计划mutation，逐次验证首次/同key重放、generation、序位、trace、catalog、runtime、watermark和物理制品；
- 默认第四窗口在已有业务与Memory提交上完成分页全文build/activate/reclaim，精确收敛head 91，并在重开前后通过strict retrieval
  与`FullArtifact` verify；
- build、activate、rollback和reclaim的耐久Integration记录新增domain-separated请求摘要；同key请求漂移在进程内、HTTP和重启后
  均返回Conflict且不推进head；
- build、activate、reclaim任意已提交前缀重开后均只补齐计划内事实，最终head和active generation一致；
- OpenAPI同步分页全文/稀疏provider、`claim-sparse`及请求漂移409合同；测试按架构规则拆分，所有源文件保持3,000行以内。

全workspace/all-target/all-feature测试、主库467项通过且5项显式忽略、soak 25项通过且1项显式忽略、660场既有故障矩阵、strict Clippy、production build、
正式文档/架构门禁及固定GCC 14.2.0 ARM64交叉检查通过。精确范围和未关闭门禁见
[首槽验证记录](../SOAK_PRODUCTION_INDEX_LIFECYCLE_VERIFICATION.md)。该阶段其余七槽、真实supervisor完整轮转、索引专属故障矩阵、
物理介质、双原生与长稳证据仍开放，因此本ADR保持`Partial`，`execution_ready`继续为false。

[ADR-0353](0353-production-paged-vector-rotation.md)进一步完成第二个Claim分页向量槽：计划绑定format 1.3配置、
segmented RaBitQ4候选与FP32最终重排、可扩展typed query oracle、向量三前缀恢复，以及第八窗口精确head 182的
关闭重开和同窗backup/restore均已通过。[ADR-0354](0354-production-claim-graph-rotation.md)进一步完成第三个Claim CSR/CSC图槽：
计划绑定容量、三文件完整scrub、累计三通道typed oracle、第12窗口head 273、三个提交前缀及重开/backup/restore均已通过。
该第三槽软件切片在当时把开放范围收敛为其余五槽；专属进程故障、物理介质、双原生和长稳门禁仍开放。

[ADR-0354](0354-production-claim-graph-rotation.md)已完成第三个Claim CSR/CSC图槽的计划绑定配置、三文件完整scrub、累计typed
expectations、第12窗口精确head 273、三前缀恢复和重开/backup/restore合同；验证范围和开放门禁见其专项记录。

[ADR-0355](0355-production-graph-analytics-rotation.md)进一步完成第四个paged graph analytics槽：配置同时绑定不可变计划和active
Claim图generation，PageRank/WCC分别覆盖score与membership分页文件，第16窗口精确head 364、source snapshot 361、六文件
`FullArtifact` scrub、四槽共12个已提交前缀恢复及重开/backup/restore均已通过。随后的Claim提交还证明旧派生代际以
`RebuildPending`失败关闭，而不会返回过期结果。该软件切片把开放范围收敛为其余四槽；周期重建、专属进程故障、物理介质、
双原生和长稳门禁仍开放。

## 后续实施状态（2026-10-05）

ADR-0356已完成第五槽Resource Scalar四类物理查询、Structural scrub、20窗口head 455及五槽15个前缀的完整软件验收。
ADR-0357已实现第六槽Memory分页全文：24/25窗口head 546/566、base snapshot 543、七类公开typed查询、六槽18个
已提交前缀、原库重开与backup/restore专项通过；本轮完整workspace及660场既有Core故障恢复矩阵最终退出0，关闭第六槽软件验收。
ADR-0358第七槽Memory temporal已实现，29窗口head 637/657、七槽21前缀及重开/备份恢复专项通过，完整合并回归待验收。
第八槽learned-sparse尚未接入。历史章节的测试数和“其余槽”只描述对应日期，当前统一状态见
[需求追踪矩阵](../REQUIREMENTS_TRACEABILITY.md)。完整profile、专属故障/性能、双原生和长期物理证据仍开放。

## 不采用

- 不以三个 no-op 提交满足 head 计数；
- 不让 worker 直接实例化具体 provider 或访问私有 builder；
- 不因当前 active 缺失就回退到未绑定的默认算法；
- 不用测试 producer、在线下载或远程推理冒充 learned-sparse 生产 slot；
- 不把交叉编译、虚拟盘短测或单个 slot 结果外推为完整轮转认证。

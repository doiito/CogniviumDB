# ADR 0355：Production Complete 图分析轮转

- 状态：Partial；第四个图分析索引槽软件切片已完成
- 日期：2026-10-05
- 关联：ADR-0190～0206、0347、0350、0352～0354

## 背景

Production Complete 第四个索引槽是 `claim-graph-analytics`，provider 为
`builtin.graph.analytics.paged`。现有图分析 V2 已经具备受治理 External 构建、六文件 verified-range 制品、分页查询、
完整语义 scrub、重启和备份恢复能力，但轮转注册表仍向该槽传递空配置，累计索引 oracle 也会在提交前拒绝该槽。
组件级能力因此不能证明第 16 窗口已经按不可变计划构建并读取固定图快照。

本槽必须同时解决以下边界：

1. Engine 会把调用方配置中的 source generation 覆盖为当前 Claim 图 active generation；长稳执行器若只比较原始空配置，
   无法证明 catalog 中保存的配置是预期绑定，也无法区分错误源代际；
2. 图分析不是 GraphRAG 候选通道，不能从 `EvidenceBundle` 或字符串 trace 猜测已经执行；必须调用公开 typed API；
3. 仅查询 PageRank 不能证明 membership 结果文件的在线读取，反之也不能证明 score 结果文件；
4. `delta_seq` 会随 build/activate/reclaim 的 Noop 追平而前进，固定 source snapshot 必须取 generation 的 `base_seq`，
   不能误用当前数据库 head；
5. 第四槽完成后仍须持续证明前三槽，没有 typed oracle 的第五槽必须继续在写入前失败关闭。

## 决策

### 1. 计划与源代际绑定的配置

注册表新增独立 `PagedGraphAnalytics` 配置 profile。执行器在任何第四槽写入前通过公开 catalog API 读取唯一 active
`claim-graph` generation，并把它作为 typed config context 传给注册表；缺失、重复、generation 0 或非 Active 均失败关闭。
Engine 仍执行自己的权威 source-generation 绑定，随后通用 lifecycle 校验要求 catalog 中规范 JSON 与长稳预期完全相等，形成双重校验。

数据形状由不可变计划用 checked arithmetic 推导：

- `max_edges = plan.limits.max_events * ingests_per_window`；
- `max_vertices = max_edges * 2`，并要求不超过图格式的 `u32` ordinal；
- `max_result_rows = max_vertices * 2`，精确覆盖本 profile 固定的 PageRank 与 WCC 两个逐顶点 job；
- `max_jobs = 2`、`max_query_rows = max_results_per_operation`、`valid_at = 1`、关系类型只允许 `records`；
- `max_build_millis = window_deadline_ms`，provider 要求的最小 1 秒也成为 production profile 的计划准入条件；
- page 固定 64 KiB、LZ4，External run buffer 32 MiB、fan-in 16，layout 使用 256 KiB 基本 extent、4 MiB 最大
  extent 和 8 MiB root 上限。scratch/final/runs/pass 仍采用 provider 已验证的显式硬上限，实际构建前由 External profiler
  依据该计划的精确 source projection 计算并由共通 Runtime/Workspace 容量准入，不在 worker 复制 planner 常量或估算公式。

job 集合按稳定顺序固定为 `pagerank` 和 `wcc`。PageRank 显式保存 damping 0.85、tolerance 1e-10、最多 256 次迭代；
WCC 使用独立 membership 文件。新增算法或改变 job/config/layout 都会改变 profile 持久语义，必须发布新的 profile minor。

### 2. 累计 typed 图分析 oracle

每个 active expectation 除逻辑 kind 和 generation 外，还保存 catalog watermark 的 `base_seq`。前三槽继续忽略该字段；
图分析把它解释为固定 source snapshot，并从同一累计集合取得 Claim 图 generation。oracle 使用公开
`Database::graph_analytics`，不访问 provider 私有 reader：

- PageRank 与 WCC 请求都携带 `expected_source_snapshot = base_seq`；
- 响应的 result generation、source generation、source snapshot、algorithm ID/version、config digest、converged、
  approximate、processed vertices/edges 和 stale 标志全部做 typed 校验；
- 两个 job 都以 limit 1 读取第一页和下一页，要求稳定 `next_offset`、不重复 Node identity，PageRank 只能返回有限 score，
  WCC 只能返回 Node membership；这同时证明 score/membership 两条分页结果与 vertex identity lookup；
- fresh generation 在 GraphRAG 逻辑操作中执行上述 job 并写入 `WindowOracle`，不额外虚增 `OperationCounts`；同窗
  backup/restore 回调也执行同一 typed oracle。

图分析是固定快照派生结果。第四槽完成后的下一次可见 Claim 写入必须把 active generation 置为 stale；在尚未有计划重建提交的窗口中，
oracle 不得读取旧结果，也不能把符合设计的 stale 当成组件故障。累计 expectation 因此保存采集时的 typed freshness：fresh 时执行分页 job；
`RebuildPending` 时通过公开 health API 证明 runtime/catalog generation 一致、runtime watermark 等于当前 authority head、catalog
watermark 仍等于最后 fresh 代际 watermark、trigger 位于二者之间，且稳定 reason 为
`GRAPH_ANALYTICS_STALE_AT_<trigger>`；此时不发出结果查询。runtime 与 catalog watermark 在 stale 状态下故意不相等，不能把已观察到
新提交误写成派生结果已经追平。通用索引生命周期提交也不得通过全目录推进间接抬高旧图分析代际的 catalog watermark：目录批量推进
必须排除固定快照派生索引，只有新图分析 generation 自身的 activate/reclaim 才能显式推进该目标代际。其他状态均失败关闭。未来计划内维护重建成功后，新 generation 必须重新执行
PageRank/WCC oracle；第四槽软件切片只证明首次 fresh 代际，周期重建提交仍属于完整 profile 的开放门禁。

若图分析 expectation 存在但 Claim 图 expectation 缺失、fresh job 为空、分页不前进、metadata 不一致、结果类型错误，或 stale health
不能证明上述失败关闭状态，整窗失败。该规则保证第四槽不会以 artifact 存在、旧派生值或一次历史组件测试冒充运行时证明。

### 3. 第四槽生命周期与恢复

沿用 provider-neutral build/activate/reclaim 三提交状态机。默认第 16 窗口构建 generation 2；源数据快照是 build 提交前的
authority head，生命周期结束后的 runtime/catalog watermark 则必须追平 reclaim 提交。两者必须分别验证，不能混为一个值。

默认 16 窗口精确 head 序列为：

`20, 44, 64, 91, 111, 135, 155, 182, 202, 226, 246, 273, 293, 317, 337, 364`

第 16 窗口结束后必须证明：

- Claim 全文、分页向量、CSR/CSC 图和 paged graph analytics 均只有一个 active generation 2；
- 前三槽原有累计 retrieval/GraphRAG oracle 不回退，第四槽 PageRank/WCC typed 分页 oracle 同时通过；
- 图分析六文件为 `FullArtifact`，source generation 指向 active Claim 图，source snapshot 精确等于 generation `base_seq`；
- build、activate、reclaim 三个已提交前缀分别关闭重开后只补齐计划内事实；
- 原库关闭重开及同窗 backup/restore 后重复四槽 typed oracle 与完整 verify。

### 4. 模块边界

- `registry.rs`负责稳定槽、typed config context、checked 容量与规范 JSON；
- `executor.rs`只通过公开 catalog/Database API解析源绑定并执行通用生命周期；
- `oracle.rs`负责 active generation/base snapshot 集合及 graph-analytics 响应校验；
- 新的 `analytics_rotation_tests.rs`复用 `rotation_test_support.rs`，不复制 16 窗口业务执行器；
- Provider 继续独占 External planner、算法、格式、CRC/codec、range I/O 和 scrub，soak worker 不复制 PageRank/WCC。

所有正式源文件尽量保持在 3,000 行以内；职责增长时优先拆分 typed oracle helper，而不是扩大 executor 或 Engine 单体文件。

## 实施与门禁顺序

1. 独立提交本 ADR 和需求追踪状态；
2. 实现 context-bound 配置、checked 边界和 registry golden/负例；
3. 扩展累计 expectation 与 PageRank/WCC typed 分页 oracle；
4. 扩展第四槽三个提交前缀恢复，并完成 16 窗口、关闭重开、同窗 backup/restore 集成；
5. 执行全 workspace/all-target/all-feature、strict Clippy、production build、正式文档/架构、五语言 SDK、MCP E2E、
   固定 GCC 14.2.0 x86-64 构建与 ARM64 交叉门禁；
6. 另行执行非 tmpfs 性能报告、槽专属进程故障矩阵、物理 HDD/NVMe、双原生互产互读和长期长稳。

步骤 1～5 只关闭第四槽软件切片；步骤 6、其余四槽及完整 Production Complete profile 仍保持 `Partial`。

## 实施进展（2026-10-05）

设计提交`0bb88c9`、语义细化提交`1fd6370`与`d9f2797`、实现提交`2bc1467`已经完成步骤1～5的软件切片：

- 注册表不再向第四槽传递空配置，而是生成计划容量、固定PageRank/WCC作业、External/layout硬上限并绑定当前active Claim图
  generation；provider自己的严格配置校验也由registry测试直接执行；
- 累计索引expectation新增base snapshot、catalog delta watermark和freshness。fresh代际通过公开typed API分别读取PageRank与WCC
  两页，校验结果/source generation、source snapshot、算法身份、收敛性、精确性、metadata和typed row；
- Claim写入使固定快照派生结果过期后，oracle不读取旧结果，而是证明`RebuildPending`、runtime watermark、catalog watermark、
  trigger和稳定reason形成一致的失败关闭证据；
- 第16窗口精确收敛head 364，图分析generation 2的source snapshot为361、catalog/runtime watermark为364；六文件
  `FullArtifact` scrub、原库关闭重开和同窗backup/restore均再次通过四槽累计typed oracle；
- build、activate、reclaim三个已提交前缀恢复矩阵扩展为四槽共12个前缀，并在重开后只补齐计划内事实；生命周期结束后的下一次
  Claim提交精确推进到head 365并产生`GRAPH_ANALYTICS_STALE_AT_365`，没有把旧结果当作fresh结果返回；
- 全工作区、strict Clippy、production构建、架构/正式文档、五语言SDK与MCP E2E、固定GCC 14.2.0 x86-64构建和
  ARM64交叉门禁均通过。精确证据和未关闭范围见
  [专项验证记录](../SOAK_PRODUCTION_GRAPH_ANALYTICS_INDEX_LIFECYCLE_VERIFICATION.md)。

因此本ADR只把第四槽标为“软件切片完成”。其余四槽、图分析周期重建、槽专属进程故障、非tmpfs性能、物理HDD/NVMe、
双原生互产互读和长期长稳仍未关闭，完整profile不得标记`Complete`。

## 不采用

- 不以 `{}` 和 provider 默认千万级容量冒充计划绑定配置；
- 不把 GraphRAG 的图扩展 trace 当作图分析执行证据；
- 不用 `delta_seq` 冒充固定 source snapshot，也不接受调用方伪造 source generation；
- 不只查询单一结果文件或只检查非空行数；
- 不把虚拟盘短测、交叉编译或既有 provider 测试外推为物理 HDD、ARM64 原生或完整轮转认证。

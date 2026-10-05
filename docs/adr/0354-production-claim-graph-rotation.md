# ADR 0354：Production Complete Claim图轮转

- 状态：Partial；第三个Claim索引槽软件切片完成
- 日期：2026-10-05
- 关联：ADR-0026、0209、0347、0350、0352、0353

## 背景

Production Complete第三个索引槽是`claim-graph`，provider为`builtin.graph.csr-csc`。现有CSR/CSC provider已经具备
tenant、关系类型、有效时间、稳定多跳、base+delta、generation、重启和backup/restore能力，但不能直接把这些组件能力推断为
长稳轮转已经完成：

1. 轮转注册表仍给该槽传空配置，实际采用1,000万边、2,000万顶点等通用默认上限，没有绑定不可变长稳计划；
2. catalog绑定的三文件制品打开时会完整验证，但运行期管理scrub仅返回`Structural`，无法满足持久槽必须取得
   `FullArtifact`证据的通用生命周期合同；
3. 当前`ActiveIndexExpectation`只描述本次到期槽。第三槽激活后若只验证Claim图，会停止对先前分页全文和分页向量generation及
   真实查询路径的持续证明；
4. 缺少第12窗口、三个索引同时激活、三个前缀恢复、关闭重开和同窗backup/restore的组合证据。

本ADR不改变Claim图的事务语义或磁盘格式，也不把resident CSR/CSC图冒充HDD分页图。

## 决策

### 1. 计划绑定的Claim图配置

注册表新增独立`ClaimGraph`配置profile，不再复用`Empty`。所有乘法使用checked arithmetic，并显式生成provider支持的全部字段：

- `max_edges = plan.limits.max_events * ingests_per_window`，覆盖从空库启动时每个计划ingest最多产生一个Claim edge；
- `max_vertices = max_edges * 2`，覆盖每条edge均具有不同source和destination的最坏情况；
- `max_adjacency_entries = max_edges * 2`，覆盖每条edge在CSR和CSC各出现一次；
- `max_overlay_edges = ingests_per_window * index_every_windows * 8`，覆盖同一图槽两次轮转之间的全部增量；
- `max_query_seeds = max_results_per_operation`，与GraphRAG候选种子硬上限一致；
- `max_query_hops = 2`，覆盖profile中普通retrieval的一跳和graph query的两跳；
- `max_relationship_type_bytes = 64`，覆盖当前规范关系类型并为同一profile minor保留有限扩展空间。

边、顶点或邻接超过provider的`u32`物理ordinal边界、任一值为零或任一乘法溢出时，注册表构造失败关闭。未来若工作负载需要更多
hop、关系类型长度或不同edge形状，必须发布新的profile minor并重新生成计划摘要，不能静默扩大配置。

### 2. Eager制品的完整scrub

catalog绑定的Claim图在打开时保留已经由ArtifactStore完成长度和摘要验证的`ArtifactSnapshot`及其独立load-memory reservation；
默认无catalog的可重建内存fallback不保留制品。provider打开和管理scrub共同使用一个小型制品校验模块：

- 精确拒绝三文件集合以外的缺失或额外文件；
- checked汇总文件长度并与Manifest总字节一致，逐文件核对声明长度与BLAKE3摘要；
- 打开阶段从这些已验证字节解码row/topology并完成CSR/CSC与document双向语义证明；
- scrub在读取首字节前预检完整字节预算，逐文件扣减并重新计算摘要，再对当前decoded base与overlay执行完整结构/语义verify；
- catalog制品返回`FullArtifact`、`checked_files = 3`、精确edge数和总字节；无制品fallback只能返回`Structural`，不得满足轮转门禁。

原始字节由ArtifactStore的专用load-memory父预算持有，decoded CSR/CSC继续由Index Runtime预算持有，不重复计入同一pool，也不允许
通过provider私有未计费clone复制整份制品。budget少1、摘要/长度/文件集不一致和语义损坏均须全错失败。

### 3. 有界累计typed expectations

将单项`ActiveIndexExpectation`升级为最多八项、按注册表slot排序且kind唯一的`ActiveIndexExpectations`。生命周期仍在提交前检查
本次selected slot已有typed oracle；完成本次生命周期或无索引cadence的窗口，均从catalog收集所有已激活且受支持的槽，核对runtime
generation后返回累计集合。

一次查询只采集一份前置metrics snapshot，然后逐项验证：

- 分页全文：trace/runtime generation、非零文本候选和目标Claim的`fulltext`通道；
- 分页向量：trace/runtime generation、非零向量候选、目标Claim的`vector_exact`通道和量化query逐次前进；量化码
  record/page/byte必须已有非零物理读取证据且保持单调（分区只命中overlay时允许本次不读取base码页），budget/deadline abort不变；
- Claim图：trace/runtime generation、`CsrCscGraphExpand` operator、非零adjacency visits和expanded candidates，且至少一个非seed
  Claim通过`graph_proximity`通道进入结果。

retrieval、graph query与backup/restore回调都消费同一累计集合。空集合合法；重复kind、零generation、catalog/runtime漂移或查询遗漏
任一已激活通道均失败关闭。后续graph analytics、Resource、Memory和learned-sparse仍通过增加独立typed分支扩展，不在worker中按
provider字符串分支。

### 4. 第三槽恢复与第12窗口

前缀恢复矩阵扩展到sequence 11：在Claim图build、activate或reclaim任一提交后关闭数据库，再用相同稳定请求补齐且不得增加计划外
事实。默认前12个窗口的精确head序列为：

`20, 44, 64, 91, 111, 135, 155, 182, 202, 226, 246, 273`

第12窗口结束后必须同时证明：

- `claim-fulltext`、`claim-vector`和`claim-graph`均为唯一active generation 2，runtime watermark精确为273；
- 累计typed oracle在同一GraphRAG响应中证明全文、量化向量和CSR/CSC图三条真实物理路径，响应无降级或截断；
- Claim图配置等于计划推导值，三文件制品通过`FullArtifact`，分页向量仍通过六文件`FullArtifact`；
- 原数据库关闭重开以及head 273的同窗backup/restore数据库均再次完成三项typed查询和完整verify。

### 5. 模块边界

- `registry.rs`只负责槽、checked配置和稳定顺序；
- `oracle.rs`负责有界累计expectation、一次前置probe与typed dispatcher；
- `index-graph/artifact.rs`负责三文件原始字节/Manifest校验，`lib.rs`只编排Index SPI；
- `rotation_test_support.rs`抽取窗口执行、head和active generation共通夹具，向量与图轮转测试各自保留领域断言；
- executor继续只调用公开Database生命周期API，worker不访问provider私有结构。

所有正式源文件尽量保持在3,000行以内；职责增长时先拆模块，共通测试夹具不得在每个槽复制。

## 实施与门禁顺序

1. 独立提交本设计和需求追踪状态；
2. 实现计划绑定配置及边界/溢出测试；
3. 实现Claim图原始制品保留、打开校验、预算化`FullArtifact` scrub及损坏/预算负例；
4. 将query oracle升级为累计有界集合，补齐三通道正负例；
5. 扩展Claim图三个已提交前缀恢复并完成12窗口、重开、同窗backup/restore集成；
6. 执行全workspace测试、strict Clippy、production build、架构/正式文档、SDK/E2E及固定工具链ARM64交叉门禁；
7. 独立保存非tmpfs调用、RSS、build/open/query/scrub/reclaim和逻辑/物理I/O报告；物理HDD/NVMe与双原生结果仍是完整认证门禁。

步骤1～6关闭第三槽软件切片；步骤7、图槽专属进程故障矩阵、其余五槽和完整长稳仍保持`Partial`。

## 不采用

- 不以空配置和provider默认大上限冒充计划绑定容量；
- 不把打开时一次校验或`Structural` verify改名为`FullArtifact`；
- 不因第三槽到期而停止验证前两个已激活槽；
- 不复制CSR/CSC算法到soak worker，也不从字符串trace猜测未类型化provider状态；
- 不把resident图短测、虚拟盘E2E、交叉编译或通用故障矩阵外推为物理HDD、原生ARM64或长期认证。

## 实施结果

设计提交`9b212d3`、实现提交`73ff68e`和
[验证记录](../SOAK_PRODUCTION_CLAIM_GRAPH_INDEX_LIFECYCLE_VERIFICATION.md)完成本ADR步骤1～6。第三槽在第12窗口以
generation 2收敛到head 273；计划绑定配置、三文件`FullArtifact`、全文/向量/图累计typed oracle、三个已提交前缀、原库重开
及同窗backup/restore均通过。剩余五槽、图槽专属进程故障矩阵、独立性能报告、物理介质、双原生和长期长稳仍开放，因此本ADR
和完整Production Complete profile均保持`Partial`。

# ADR 0353：Production Complete 分页向量轮转

- 状态：Partial；第二槽软件切片已实现并通过门禁
- 日期：2026-10-01
- 关联：ADR-0278、0294～0307、0320、0328、0350、0352

## 背景

ADR-0352 已完成八槽索引注册表、通用三提交执行器和首个 Claim 分页全文槽。第二槽固定为
`claim-vector`，现有注册表虽能生成最小分页向量配置，但仍有三个不能作为生产证据的缺口：

1. 省略的配置字段会使用 provider 的通用上限，未绑定不可变长稳计划的最大 Claim 数、tenant、overlay、查询和模型资源边界；
2. 注册表中的 `IndexOracle::ClaimVector` 尚未驱动查询验证，strict retrieval 只能证明结果未降级，不能证明刚激活的
   generation 实际参与查询；
3. 默认小数据精确扫描阈值会让短期集成测试绕过量化候选路径，无法证明生产配置中的分区、量化码页和 FP32 最终重排已经组合运行。

完整轮转仍保持 format 1.3 单格式策略，不引入开发期旧格式 reader/writer 或兼容分支。

## 决策

### 1. 计划绑定的规范向量配置

`provider_config` 同时接收 `SoakPlan` 与 `WorkloadPlan`，所有乘法使用 checked arithmetic。Claim 容量上界为
`plan.limits.max_events * workload.ingests_per_window`，因为 Production Complete 从空库启动且每个 ingest 最多产生一个可索引 Claim。
配置显式冻结以下字段，不能依赖 provider 默认值静默变化：

- format 1.3、128维默认 workload、Cosine、无预归一化；
- 32 KiB数据页、16 KiB目录叶、adaptive LZ4 fast和128倍页展开硬上限；
- `max_documents`为计划 Claim 上界，`max_tenants`为计划 tenant 数，`max_pages`按最坏每文档一页计；
- `max_overlay_documents`为`ingests_per_window * index_every_windows * 8`，覆盖同一逻辑向量槽两次出现之间的完整增量；
- `max_query_k`为单操作结果上限，`max_rerank_candidates`为其8倍；
- 候选量化固定为segmented RaBitQ4、seed 7、rerank factor 8、exact scan threshold 1；
- 分区固定为确定性centroid、最多256分区、12次训练、最多100,000训练向量、最多8个probe；
- 候选模型和分区模型的文件/常驻上限由维度、分区数和固定1 MiB结构余量精确推导。

分区数取`min(max_documents, 256)`，所以短Smoke和长期计划都满足配置合同。阈值1是认证配置的可观测性要求：只要tenant基座中
存在两个以上向量，查询必须经过量化候选路径；公开最终分数仍由候选集合上的FP32 authority重算，近似分数不得直接返回。

配置容量表示合法运行的硬上限，不是预分配量。若计划乘法溢出、任一上限为零、模型上限无法表示或运行超过上限，初始化/构建/增量应用
必须失败关闭，不得扩大为未绑定默认值。

### 2. 可扩展的索引查询 oracle

新增独立`workload/indexes/oracle.rs`，把生命周期执行与索引专属查询证明分离。执行器在任何索引提交前先确认该槽已有受支持的 typed
oracle；尚未实现oracle的后续槽失败关闭，不能先提交一个无法验证的generation。生命周期成功后返回只读
`ActiveIndexExpectation { kind, generation }`，由retrieval、graph及backup/restore查询路径共同消费。

Claim分页向量oracle对每次查询执行前后快照，并同时要求：

- `RetrievalTrace.vector_index_generation`和数据库运行时generation都精确等于刚激活的目标；
- `vector_candidates > 0`，目标Claim存在且至少一个返回事实带有`vector_exact`最终评分通道；
- `quantized_queries`、量化码记录、码页和码字节计数均前进；
- budget/deadline abort计数不前进，响应无截断、无降级。

分页全文首槽也接入同一dispatcher，验证其generation、非零文本候选和`fulltext`通道。这样注册表的`IndexOracle`不再是装饰字段，未来
Claim图、graph analytics、Resource、Memory和learned-sparse可以增加自己的typed probe，而无需在worker或通用执行器中增加字符串分支。

### 3. 第二槽状态机、恢复和精确窗口结果

第二次索引cadence发生在默认第8个窗口（sequence 7）。前8个窗口的计划提交数为：

- 每窗16个Knowledge/Resource/Provenance/ExecutionReceipt提交与4个Memory提交；
- sequence 1、3、5、7各有4个tenant TTL原子批；
- sequence 3完成分页全文三提交，sequence 7完成分页向量三提交。

因此第8窗口结束后的唯一合法head为182。向量槽继续复用ADR-0352的build/activate/reclaim精确幂等、请求漂移拒绝、三个已提交前缀恢复、
catalog/runtime/watermark核对和`FullArtifact` scrub。集成测试必须在同一持久工作目录连续执行8窗，并在关闭重开以及同窗backup/restore后证明：

- 全文与向量active generation均为2；
- 当前strict retrieval使用向量generation 2和真实量化路径，返回最新窗口的稳定Claim；
- verify有效且向量制品为format 1.3六文件完整语义scrub；
- 重开后head仍为182，查询与完整校验不变。

单元/集成测试使用仓库持久目录，不以`/tmp`吞吐作为介质性能证据。该切片只验证软件合同和短期持久集成；物理HDD/NVMe、长时间分布、
原生双架构及跨架构制品互读仍单独失败关闭。

### 4. 模块边界

- `registry.rs`：槽、配置profile和checked规范配置；
- `executor.rs`：provider-neutral生命周期状态机；
- `oracle.rs`：索引专属query/metrics probe与dispatcher；
- `retrieval.rs`、`graph.rs`、`maintenance.rs`：在自身业务语义位置消费只读expectation；
- 独立向量轮转测试模块：八窗口、前缀恢复、重开和备份恢复证明。

任何文件尽量保持在3,000行以内；职责增长时先拆模块，不把索引算法、私有页reader或builder泄漏给soak层。

## 实施与门禁顺序

1. 提交本设计并把需求矩阵标记为“设计完成、实现待办”；
2. 实现计划绑定配置和typed oracle，补齐边界、溢出、错误generation、无量化进度等负例；
3. 扩展三个生命周期前缀恢复到向量槽；
4. 完成八窗口持久集成、重开、同窗backup/restore和format 1.3完整scrub；
5. 执行全workspace测试、strict Clippy、production build、正式文档/架构、SDK/E2E和固定工具链ARM64交叉门禁；
6. 在非tmpfs持久盘保存定向调用、I/O、RSS、scratch和空间报告；物理HDD与原生ARM64结果仍作为完整profile硬门禁。

步骤1～5落地后才可标记第二槽的软件切片完成；步骤6的独立非功能报告、物理介质、双原生架构与长期运行仍是
完整认证硬门禁。这也不代表其余六槽或完整索引轮转完成。

## 实施进展（2026-10-05）

设计提交`36ca3ec`先冻结上述合同，实现提交`eaa7458`随后完成第二槽软件切片：

- 注册表现在同时接收不可变`SoakPlan`和`WorkloadPlan`，用checked arithmetic显式生成所有容量、量化、分区、页、
  模型和查询上限；不再依赖分页向量provider的通用默认值；
- 新增独立typed oracle模块。生命周期在任何索引提交前检查oracle支持；当前只允许已完成的分页全文和分页向量槽，
  后续六槽继续失败关闭；
- 向量查询逐次核对catalog/runtime/trace generation、非零候选、`vector_exact`最终通道、量化query/record/page/byte
  计数前进，以及budget/deadline abort不变；
- build、activate、reclaim三个已提交前缀已对分页全文和分页向量逐一执行关闭重开与精确收敛；
- 独立八窗口持久集成测试精确得到head序列`20, 44, 64, 91, 111, 135, 155, 182`，最终两个索引均为
  active generation 2；向量制品为format 1.3六文件并通过`FullArtifact` scrub，原库重开和同窗backup/restore库均再次
  完成typed检索与完整校验；
- 所有新增生产模块均小于3,000行；oracle、registry、executor和八窗口测试保持独立职责。

完整workspace测试、strict Clippy、固定GCC 14.2.0的production全目标/全特性构建、架构与正式文档门禁、五语言SDK、
ARM64交叉检查及仓库持久ext4目录上的真实服务E2E均通过。精确命令、结果和未关闭边界见
[分页向量轮转验证记录](../SOAK_PRODUCTION_VECTOR_INDEX_LIFECYCLE_VERIFICATION.md)。未执行的物理HDD/NVMe cold/warm、
向量槽专属进程退出/断电矩阵、原生ARM64运行和24h/7d/30d长稳不得由本切片外推。

## 不采用

- 不依赖100,000,000文档、10,000,000 tenant等通用默认上限冒充计划绑定容量；
- 不因最终结果正确就省略generation和量化物理路径证明；
- 不把量化近似分数作为公开最终排名；
- 不在通用执行器中按provider字符串分支；
- 不用tmpfs短测、交叉编译或单架构制品替代物理介质与双原生认证。

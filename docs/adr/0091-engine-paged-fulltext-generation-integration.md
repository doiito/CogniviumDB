# ADR-0091：Engine分页全文generation接入设计

- 状态：Implemented；规模与介质门禁开放
- 日期：2026-09-12
- 关联：ADR-0083、ADR-0089、ADR-0090

## 目标与边界

把`index-bm25-paged`作为`builtin.bm25.paged`注册到通用`IndexRegistry`，允许`claim-fulltext`与`memory-fulltext`显式构建、激活、回滚、追平、隔离、回收、备份和重启重开。既有`builtin.bm25`继续作为兼容且可回滚的eager Provider；本变更不自动迁移已有generation，也不把分页Provider设为默认。

Engine不得增加分页全文专用发布协议。Provider声明`External + VerifiedRange`后，必须走ADR-0083已有的两遍惰性authority source、冻结计划、父内存准入、同设备workspace、同步Manifest发布和range reopen流程。Catalog只有在发布、强摘要/结构验证、head catch-up全部成功后才能进入Ready或Active。

## 资源与模块合同

- `ResourceGovernorConfig`增加独立`paged_fulltext_query_memory_hard_bytes`，默认256 MiB，必须非零且不超过进程父池；它与分页向量、制品加载、Provider build/open池互不冒充。
- Engine持有`PagedFullTextQueryMemory`与`PagedFullTextMetrics`句柄，Provider和Metrics快照共享同一实例；最后Database owner释放时子池归还父池。
- CLI增加`--paged-fulltext-query-memory-bytes`与`COGNIVIUM_PAGED_FULLTEXT_QUERY_MEMORY_BYTES`。启动在创建数据目录前校验child limit，避免无效配置留下目录。
- Metrics增加分页全文query-memory used/peak/limit/admission/rejection，以及目录/data读取、已校验页、codec/CRC、候选与失败计数。字段只报告该Provider逻辑工作量，不伪称物理HDD字节。
- `EngineExternalDeltaSource`继续按logical index投影权威current state，并冻结总records/owned bytes、最大单record和最大单text；第二遍每条记录由Store与Provider复核。

## Provider兼容与查询语义

`index_domain`只接受以下新增组合：

- `claim-fulltext + builtin.bm25.paged -> Claim`；
- `memory-fulltext + builtin.bm25.paged -> Memory`。

generation恢复校验要求分页与eager全文都必须有artifact。查询仍通过`Arc<dyn MutableIndex>`执行，不按Provider写特例；候选必须在固定snapshot回到authority执行tenant、ACL、状态、TTL、时间和其余谓词复核。Memory的大数据eager快捷阈值不套用到分页Provider，避免改变已经独立计量的分页I/O路径。

分页base上的commit apply继续使用有界overlay。任一apply超限或页读取失败沿用现有索引协调器语义：移除故障handle、切换正确性fallback、排队重建；不得返回部分候选或原位修改不可变artifact。

## 验证门禁

- claim与memory各自执行build→Ready→activate→查询→新commit overlay→重启→查询，结果和authority/eager oracle一致；
- Metrics断言External admission、三文件Manifest、range目录/data reads、校验页和query-memory admission均非零，used最终归零；
- provider/logical-domain错误组合、零或超父池query memory在任何目录创建前拒绝；
- artifact损坏、构建失败和catch-up失败不激活、不污染Catalog，并保持旧active或fallback；
- backup/verify/restore消费激活的分页全文三文件，重启后仍按相同generation水位查询；
- 全工作区测试、strict Clippy、production build、3,000行门禁及正式文档中立性通过。

原生x86-64/ARM64格式互换、物理HDD cold/warm、query+rebuild/backup干扰和长稳仍是独立发布硬门禁。ADR-0092已关闭1m Raw单样本默认Provider配额与资源守恒，但没有关闭延迟分布。没有双架构物理介质证据，不以持久虚拟盘E2E授权默认压缩、自定义SIMD、`io_uring`或Direct I/O。

## 实施顺序

1. 增加资源配置、CLI、Engine持有字段和metrics，先完成启动前拒绝测试。
2. 注册Provider并扩展logical index/generation兼容矩阵。
3. 完成claim分页全文generation E2E，再完成memory、overlay、restart与backup E2E。
4. 同步架构、运维、测试与需求追踪状态；运行全部门禁后提交。

## 实施记录

- 2026-09-12：完成独立分页全文查询内存子池、CLI配置和Engine指标，零值/超父池配置在创建数据目录前失败。
- 同日注册`builtin.bm25.paged`并扩展Claim/Memory logical index与恢复校验矩阵；其他logical index组合在generation创建前拒绝。真实HTTP进程E2E把Claim generation 2设为分页Provider，验证管理API构建/激活、检索trace、generation清单和metrics，随后切回eager Provider验证兼容生命周期。
- Claim E2E完成External三文件构建、Ready/activate、base range查询、commit overlay、backup、restart及restore；Memory E2E完成External构建、激活、base/overlay查询和restart。两条路径均断言generation水位与query-memory归零，Claim另断言目录/data读取、页校验和External receipt指标。
- 本实现没有改变默认Provider。ADR-0092随后关闭1m Raw容量/资源单样本，ADR-0094完成x86-64虚拟盘30样本codec并拒绝默认切换；偏斜/并发/故障注入扩展矩阵、物理HDD与原生ARM64仍未关闭。

# ADR 0377：检索结果上限与共享索引工作预算分离

- 状态：Partial / implemented；独立分支35319817，专项及主库/Clippy通过，完整验收未关闭
- 日期：2026-10-06
- 关联：ADR-0353、0373、0376；GraphRAG公开合同与完整轮转认证

## 实证与问题

两轮真实模型计划保持68个最大窗口、每窗4个Claim和100个结果，分页向量配置按既有公式得到
256个质心。head 191的失败诊断证明generation/不可变锚正确，但量化扫描全为零且budget_aborts增加1。
检索入口却把结果数乘2作为全文/向量共享工作额度：200小于质心probe实际收费256，尚未计全文工作。
单轮最大文档144未触及此错误。结果数不是内部比较、posting扫描或图邻接访问量的有效上界。
稀疏和图入口也将结果数充当工作额度，不能只放大向量的常量乘数。

## 公开合同

RetrievalRequest增加可省略的`max_index_work`，默认1,000,000，合法范围1..=100,000,000，
与现有公开扫描预算量级及不可变workload.max_query_scan_rows一致。`max_candidates`继续只限制
各通道输出、融合和最终事实数量，不随工作预算改变。显式零、超界、负数、非整数必须拒绝；
Engine在获取状态/调用模型前准入，HTTP/OpenAPI、Python同步/异步、TypeScript与MCP公布同一语义。
Rust/Go/Java/C的JSON请求透传不改ABI。开发期新增字段无需旧格式读写或迁移路径。

工作单位沿用Index SPI的consume_candidates：质心比较、provider已计费候选/posting/邻接等，
不是CPU指令数、最终结果数或读取字节。不得减少provider既有收费、按nprobe冒充全部质心工作，
也不得因失败回退、通道切换或少返回结果返还已消费额度。

## 模块与执行设计

新增retrieval/index_work.rs，小型请求独占的剩余额度账本，所有字段私有。execute创建不超过剩余工作量
的ResourceBudget，执行后无论成功或错误都回写剩余额度。复用现有SPI，不为算法增加provider特判。
一个账本由Database::retrieve建立，依次传给learned-sparse搜索、全文/向量共同阶段和图索引阶段。
模型推理本身仍使用专属推理预算；仅其后posting搜索从共享工作额度扣除。

各阶段原有I/O和期限约束保持：全文+向量合计64 MiB/1秒；图阶段64 MiB/1秒；稀疏使用
不可变运行配置I/O与覆盖推理/搜索的绝对期限。它们不是整个请求的统一I/O或时间上限。
4 GiB父池、3 GiB模型预留、查询内存上限、物理扫描和恢复oracle均不变。无新增线程、锁或堆分配。
工作预算扩大表示明确允许更多计算，不宣称性能提升；超额仍按原通道错误/降级策略处理。

范围边界：权威数据可见性过滤、历史/错误回退、融合、实体匹配与最终验证尚非该索引预算约束的全集；
本字段不得宣称整个检索端到端CPU/内存已经有界。全流程父预算及Strict回退语义独立需求仍开放。

soak普通检索、GraphRAG和不可变向量锚共用QueryBudget::from_plan的max_scan_rows映射，
不改workload值、不减少分区或窗口。运行语义变化更新production-complete@1.2及core-durable@1.1，
拒绝旧profile计划冒用新执行证据；数据库format 1.3保持不变。

## 实施与验证顺序

1. 提交本设计及需求项，保留原65窗口失败日志；主线75d95455软件通过不转记新分支。
2. 先增加真实Database/HTTP回归：256质心、结果100，显式工作200必须触发预算拒绝并无量化扫描；
   独立足量预算应实际扫描量化页且返回相同权威事实。新字段在旧实现被忽略时，后者必须失败。
3. 实现共享账本、所有索引通道接线和计划绑定；测试刚好耗尽、差1、失败不返还、零剩余、
   默认值/非法输入、真实跨通道扣减与输出数量独立；新增模块不超过3,000行。
4. Python/TypeScript序列化、MCP发现schema与透传、Engine/HTTP合同测试；完整SDK/ABI/E2E回归。
5. 原65窗口真实模型及两轮prefix/reopen/backup恢复按原规模重跑，不删除降级/物理扫描断言；
   全soak、主库、workspace、严格Clippy、production、固定GCC ARM64交叉重新验收。
6. 保存阶段化工作/I/O/时延证据；物理HDD、原生ARM64、领域质量与长期稳定性仍独立开放。

任何专项通过不关闭完整profile的retention/fault/容量等缺项，execution_ready继续为false。

## 模块大小门禁细化

新增显式字段使原3,000行的engine/tests.rs达到3,008行，架构门禁已拒绝，不提高上限。
先将其中连续的七项索引generation/build/activate/rollback、持久检索、损坏回退、reader pin、
回收、delta维护和重启追平测试整体迁入tests/persistent_indexes.rs子模块（约1,000行）。
父模块保留通用input和文件清单助手，子模块复用；只改变测试归属，不更改断言或生产代码。

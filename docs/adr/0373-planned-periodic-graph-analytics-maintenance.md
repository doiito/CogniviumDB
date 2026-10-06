# ADR 0373：确定性周期图分析维护

- 状态：Accepted design；尚未实现，须先完成ADR-0368/0372当前源码的八槽验收
- 日期：2026-10-06
- 关联：ADR-0350、0352、0354、0355、0368、0372

## 实施前发现

当前Production Complete要求非零`graph_maintenance_every_windows`，默认4；
`WorkloadPlan::expected_operation_counts`也为到期窗口增加一次graph_query。
但WindowProgram只规划业务、Memory TTL和普通索引轮转，worker没有周期图维护执行器。
因此第四槽首次构建和stale拒绝通过，不等于周期重建已经实现；不能只增加计数或开启execution_ready。

已有`run_index_maintenance`从易失队列按next_retry_at选择任一目标，可复用Ready generation，
没有调用者冻结的逻辑操作身份。直接调用它不能保证本窗口的目标、提交数和重放响应。
公开build/activate/reclaim具备请求摘要幂等和独立提交，可复用现有三提交内核。

另一个前置条件是：默认首次图维护发生在第4窗口，普通Claim图轮转在第12窗口；
ADR-0355要求图分析源是唯一健康的managed Claim图generation，不能把未管理runtime或generation 1硬编码
冒充该证明。规划器必须显式规划一次managed源初始化，或使用同窗已经规划的Claim图轮转。

## 确定性计划

1. 增加纯函数维护schedule，输入仅为不可变workload和sequence，输出普通轮转、源初始化、图分析刷新及
   共享动作关系。序位一律checked；不得根据运行时队列或当前时钟临时增加mutation。
2. 执行顺序为业务/Memory/TTL → 普通索引三提交 → 必要的Claim图源初始化三提交 → 必要的图分析三提交
   → 固定最终head的检索/GraphRAG/维护证明 → checkpoint/verify/backup/restore。
3. 首次图维护ordinal为graph period，首次普通Claim图轮转ordinal为3×index period。
   只有前者严格小于后者时，第一次图维护才额外规划一次源初始化；相等时复用同窗普通图轮转。
   随后窗口禁止重复初始化。缺少预期managed源是错误，不允许临时补写。
4. 图维护到期但普通轮转不是图分析槽时，规划一次独立图分析build/activate/reclaim。
   同窗普通轮转已是图分析槽时，共享该三提交并另执行到期维护的typed读取证明，不重复构建相同快照。
   不改变既有八槽次序、轮转周期、模型配置或候选预算。
5. 新mutation使用独立稳定domain/tag，旧Core域/tag和摘要不变。capacity/head上界纳入最多额外六个提交；
   重试必须复用相同动作集合、幂等键和提交序位。只允许已计划前缀，禁止“head在大致范围内”代替证明。

## 模块边界与复用

- `window_program/`独占schedule、mutations和精确head推导；拆分现有builder容量计算，不复制周期算术。
- 从`workload/indexes/executor.rs`提取通用三提交lifecycle模块，接受typed spec、计划动作及oracle标签；
  原八槽、源初始化和周期刷新共用配置摘要、managed响应重放、activation前任、reclaim及FullArtifact验证。
- 新`workload/graph_maintenance.rs`仅协调计划动作与公开Database能力，不实现PageRank/WCC或调用私有State。
- 累计expectation在所有计划写入后统一收集/绑定；reuse当前和恢复的typed oracle，避免保存中间head证据。
- source generation必须来自唯一active catalog并与健康runtime一致；source snapshot取目标generation base_seq，
  不取刷新结束后的watermark。恢复任一前缀时仍核对同一source/config和最终head。

## 维护证明与性能边界

每次到期必须取得fresh PageRank和WCC的独立分页证明及FullArtifact；随后新Claim写入仍须使旧结果stale，
下一个维护窗口重新形成fresh generation。source变化、旧配置漂移、非收敛、重复页、空页或wrong tenant拒绝。
普通八槽的index_operation仍只计原轮转；到期graph_query只在维护及读取全部成功后计一次，不按内部API次数计数。

既有三类延迟收据把graph_query归入Query；该周期项是“刷新并读取”的复合逻辑操作，需完整测量，
不能把构建放到计时外或只测最后一页。报告必须注明复合工作负载，不能冒充纯在线检索P99。
Provider阶段收据和独立只读查询/前台干扰性能门禁继续分别保留；不凭长稳聚合值改变算法或I/O默认。
共享同窗刷新以减少重复构建I/O，不增加父内存、模型预留、查询期限或任何性能门槛。

## 实施与验证顺序

1. 本设计和缺口记录先提交；等待当前八槽源码独立验收，不能用后续语义改动掩盖其失败。
2. 实现纯schedule与容量/head属性测试：不同互质/整除周期、首图源早于/等于/晚于维护、溢出和重复动作拒绝。
3. 行为保持地提取lifecycle并通过原八槽回归，再增加源初始化和周期刷新执行器；每个文件低于3,000行。
4. 首次维护、fresh→stale→fresh、同窗图源替换、同窗分析槽合并、两个完整八槽轮转周期；
   每个新增三提交的所有已提交前缀均关闭重开后精确重放，旧/新source及generation有独立断言。
5. 重开/backup restore、same-key请求漂移、预算/损坏/错误及panic拒绝、父预算归还；真实模型组合不得换mock。
6. 完整workspace、strict Clippy、production、SDK/ABI/E2E、固定GCC ARM64交叉与双原生门禁独立执行。
   持久盘比较共享/非共享构建的实际次数、制品/查询摘要、阶段I/O和前台P95/P99，不能只报告逻辑预留。

这是尚未实施的后续能力。retention生命周期、typed recovery、容量、credential轮换、并发窗口、
物理HDD及24h/7d/30d仍开放，execution_ready继续为false。

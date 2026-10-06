# ADR 0373：确定性周期图分析维护

- 状态：Partial；纯调度、共通lifecycle及失败原子的共享计时已专项通过；周期worker初稿已实现，完整周期验收进行中，未合入主线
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
- 新`workload/indexes/graph_maintenance.rs`作为lifecycle的兄弟模块，仅协调计划动作与公开Database能力，
  不实现PageRank/WCC或调用私有State；外层仍通过indexes协调入口调用，不扩大底层helper可见性。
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

周期worker初稿`a619b15f`已经接入；以下分阶段设计记录中的“尚未实现”保留其先行设计时点，当前证据见[验证记录](../SOAK_GRAPH_MAINTENANCE_VERIFICATION.md)。
retention生命周期、typed recovery、容量、credential轮换、并发窗口、
物理HDD及24h/7d/30d仍开放，execution_ready继续为false。

## 实施前细化：共通调度内核与重放/计时

前置源码`5881d204`已独立通过增强八槽真实模型33窗口、完整soak 49项/2忽略、严格Clippy、固定GCC ARM64交叉，
以及原规模production-profile持久投影；尚未合入主线，主线当前验收源码不得改动。本能力在独立工作树继续。

纯算术不依赖产品IndexId、Engine或文件系统，放入既有控制crate的独立`maintenance_schedule`模块复用。
产品`window_program/`仍独占具体action/tag/head账本，产品八槽注册表独占实际IndexId/provider及布局；
布局通过typed oracle确定source/analytics槽位，再传入共通调度器，不在两个模块复制“第3/4槽”的magic number。
首个提交先将原普通轮转选择迁移到该内核，保持原八槽执行和所有head不变；Graph计划产物本身不等于worker已执行。

- 布局最多64槽，source槽严格早于analytics槽且二者必须在布局内；构造时验证，字段私有，不能绕过。
- 输入sequence为零基，index period必非零，graph period为0表示禁用周期刷新（原普通轮转复用入口）；
  Production Complete配置层仍要求非零graph period，不借此降低完整profile要求。
- 输出类型区分NotDue、Separate和ReuseRotation，并单独给出首次source bootstrap，禁止含糊bool推导重复构建。
  单窗最多普通+bootstrap+刷新三个lifecycle，提交数最多9，其中额外最多6；O(1)、无分配、不扫描历史窗口。
- exhaustive小周期/布局模拟与独立逐窗口状态oracle对拍；明确早于/相等/晚于首次源、两次轮转、禁用、非法布局、
  u32最大周期、u64序位和head溢出边界。纯规划错误必须发生在任何副作用之前。
- 后续通用lifecycle重放校验须区分本动作的耐久响应commit和当前已提交计划前缀head：前者必须原值精确一致，
  runtime水位允许被同窗已计划的后续catalog提交推进，但不得越过整窗终点，也不能省去全部动作的逐commit验证。
  这不允许外来提交、临时补写或降低最终精确head要求；现有“runtime必须等于本动作reclaim序位”的条件不能直接照搬。
- 同窗图分析复用必须记录原index operation的Maintenance样本和周期复合graph operation的Query样本；共享构建执行一次，
  两个逻辑样本均包含自己覆盖的完整构建区间，样本可能重叠，不得将两类sum相加当CPU/wall耗用，也不得伪造零耗时样本。
  recorder需单独设计共享/嵌套计时入口与计数测试；worker active_ns仍为独立权威，失败不产生成功样本。

纯调度和普通选择接入通过后，才能提取lifecycle及接入周期worker；不能仅凭调度测试把ADR或完整profile标记完成。

## 共通lifecycle拆分细节

主线隐私修复和HTTP夹具合同已通过`afd5bdf0`合入本分支，今后真实模型执行必须使用规范隐私环境。
下一提交仅进行行为保持拆分：`indexes/executor.rs`保留普通轮转选择、计时/计数与累计expectation；
`indexes/lifecycle.rs`拥有三提交执行、source配置、幂等响应、generation/前任、scrub和水位校验；
`indexes/lifecycle_tests.rs`承接原连续序位负例和七槽21前缀测试，仍通过普通协调器执行真实Database。
只有三提交执行与序位验证向兄弟模块可见，配置/前任等内部细节不扩大可见性。
本步不改变请求tag、oracle域、head、水位规则、顺序、预算或计时边界；保留全部原断言和真实模型第八槽回归。
周期多动作的重放水位和共享计时调整在下一行为变更步骤实施，不夹带进本次代码移动。

## 共享计时的失败原子性与成本

同窗分析槽只执行一次lifecycle，但产生Maintenance（共享构建）和Query（共享构建及后续typed证明）两个逻辑样本。
Recorder提供显式两阶段入口：一次shared闭包、一次follow-up闭包；两个都成功才提交两个样本。
首阶段失败、follow-up失败或任意计数/纳秒累加溢出均不得留下单边成功样本；相同类别组合在执行闭包前拒绝。
两个时长都从shared开始计时，后者覆盖后续读取，保持非零且外层不短于内层；不伪造零耗时或把构建放到计时外。
该时长有重叠，报告不得把两类sum加总为CPU或window wall；已有独立active_ns和每样本最大值规则不变。

控制crate的Histogram使用Box持有1,024个桶，clone整个LatencySet会分配并复制约12 KiB。
因此新增共通双样本提交必须先以栈上小型prepared update对两个不同histogram完成checked预检，
再在独占mutable借用下无失败地应用两份更新；复用单样本相同计数内核，不clone、无新增堆分配、O(1)，wire不变。
验证所有有序异类组合、同类拒绝、首/次累加溢出的全对象不变，以及Recorder两种闭包失败、执行次数和覆盖区间；
单样本原测试和既有30样本CPU门禁须回归。实现留待本次lifecycle移动的八槽验收完成后进行。

API细化：`OperationLatencySet::record_pair_ns`接受两个不同类别及各自纳秒数，使用私有prepared update，
不公开可延迟应用或重放的token。Recorder的`measure_followed(class, shared_class, shared, follow_up)`
把共享阶段结果移交后续阶段；`shared_class=None`时只记录整个操作，现有`measure`通过该单样本路径复用。
只有Some时读取共享阶段结束时刻并调用双样本提交，普通路径不增加一次时钟读取；不为未接入worker的API隐藏dead-code警告。
控制crate独立测试六种有序类别组合、失败原子性及原wire逐字节等价；Recorder另文件测试结果移交、两种错误、
panic、同类前置拒绝和第二个histogram溢出。既有profile测试实际测量Instant墙钟开销，不能改称独占线程CPU或HDD性能。

## 接入前细节：共享产品注册表、显式动作账本与重放终点

共享计时实现`3f8ea487`已通过控制crate和Recorder定向测试；完整回归及production开销门禁独立执行。
以下是下一行为变更的先行设计，尚未实现，不把源码存在或本节提交当作运行证据。

### 单一注册表与有界计划

现有634行`workload/indexes/registry.rs`同时持有八槽顺序、typed oracle、provider配置和布局推导。
规划器不应反向依赖执行器，也不应另造一份source/analytics槽号表。将该注册表提升为产品根模块
`index_registry`，由profile、window_program和indexes共同引用；配置构造仍归注册表，Engine-neutral算术仍在控制crate。
原select和配置值保持不变，profile的槽位数量也从同一验证注册表取得；独立验收清单仍不能从注册表生成。

WindowProgram拆为公共类型/查找、builder、maintenance动作计划及测试。Production只构造一次schedule，
容量计算与mutation生成使用同一结果；Core不规划索引动作。维护动作是最多三个元素的有界有序清单，
各项明确purpose、slot及build/activate/reclaim三元组，不让executor自行按period推导另一份动作列表。
原IndexBuild/Activate/Reclaim保留tag 8/9/10；GraphSourceBootstrap三项使用11/12/13，
PeriodicGraphAnalytics三项使用14/15/16，并有独立name/idempotency域。ReuseRotation引用同一普通三元组，
不得分配第二组三元组、generation或成功index_operation。容量检查仍遵守MAX_WINDOW_MUTATIONS和checked head。

Production Complete工作负载语义新增实际周期提交，key递增为`production-complete@1.1`并前置拒绝旧计划；
不提供旧1.0执行兼容分支。Core workload、请求wire和现有数据库format 1.3不变；这是工作负载身份，不是数据库格式升级。
生成新计划时冻结工作负载key和当前源码身份，不能将新程序作为旧未完成计划的静默恢复器。

### 三提交证明与水位

当前lifecycle在每次三提交后要求runtime/catalog watermark等于自己的reclaim序位；完整重放时，
后续已计划catalog提交已经合法推进该水位。直接把条件改成一个范围或max(reclaim, head)会丢失来源证明，禁止如此实现。

协调器从WindowProgram取得完整有序三元组，逐项调用原幂等API并校验原耐久response、generation、config及前任。
用有界的批次进度证明记录逐commit验证完成情况；所有三元组无遗漏、无重复且database head精确到整窗终点后，
才生成完成证明并返回最终ActiveIndexExpectations。最终健康/watermark验证消费这个完成证明，
不能在未来三元组尚未验证时把“当前物理head在范围内”宣布为恢复通过。
中间可检查真实当前head对应的runtime健康及目标身份，但该观察不是后续提交来源证明。
只读指标、最后的query/GraphRAG/backup及恢复oracle统一使用这个精确终点。

证明归属细化：WindowProgram保存经校验的`WindowRequest::digest(plan, workload)`，执行器在任何lifecycle副作用前
核对同一摘要。单个VerifiedLifecycle及完整批次证明也绑定此摘要；只比较purpose/slot/offset不足以拒绝另一个
窗口或另一个请求上下文的同形动作。批次record与最终typed读取均复核请求归属，不公开可绕过校验的证明构造器。
新增跨窗口/跨请求、重复/跳项和“head已到终点但缺少逐项收据”的负例；不修改持久wire或引入额外heap复制。

图源bootstrap只在schedule显式要求时执行；分析config绑定该窗口普通图轮转或bootstrap完成后的唯一健康managed源。
每个动作的原请求摘要和三次commit校验均保留；后续外来提交、同key漂移、缺少源或重复active必须失败，不能临时修补计划。
各动作仍保留独立的artifact/structural校验；不得复用不同head或不同generation的旧verify收据来省略检查。
现有公开verify会覆盖全库；周期接入后需独立量化多动作带来的验证I/O，若需聚合或目标化scrub，另行设计快照绑定与计时边界，
不能在此恢复语义改动中隐式省略FullArtifact。

### 计时、读取和独立验收

普通非分析轮转维持一条Maintenance样本。Separate周期项以一条Query样本覆盖必要bootstrap、分析三提交、
校验及PageRank/WCC typed读取；ReuseRotation通过measure_followed将唯一分析lifecycle作为共享Maintenance前缀，
Query再覆盖后续typed读取。两者各计一次已声明的逻辑操作，shared前缀不得执行两遍。
业务写入后的stale证明和到期刷新后的fresh证明保持独立；最终累计expectation在所有写入完成后绑定。

默认周期的独立整数账本应验证：32/33窗口head为752/772；第32窗口sparse base为746、analytics base为749，
Claim图/analytics generation为3/9，其余槽为2。64/65窗口head为1501/1521；第64窗口sparse base为1495，
Claim图/analytics generation为4/17，其余槽为3。它们来自业务/TTL/普通轮转/独立刷新/一次bootstrap的独立累加，
不能调用产品schedule反算测试期望；若实现不符，先诊断账本而不是修改常数使测试通过。
另用互质和不重叠周期证明普通analytics不在graph到期窗口、首次维护早于/等于/晚于普通图源的情况。
原七槽21前缀及第八槽3前缀断言需适配新的精确账本并保留；新增bootstrap和独立刷新所有提交前缀都必须重开收敛。
真实模型两轮八槽使用固定离线资产而非mock；完整profile仍受retention、fault、容量等缺口阻断，不提前开启execution_ready。

## 两轮规模失败的先行诊断

`722add46`完整soak 65项/2忽略通过，真实模型65窗口门禁随后在VectorBaseWitness强证明处失败。
先仅增强该错误分支的有界上下文：固定head/generation、结果条数、anchor是否精确命中、截断/降级标志，
以及查询前后固定形状的向量计数；不输出完整fact、业务ID、向量或模型数据。
把原anchor判定提取为同一bool，保留所有强断言和budget。先用原固定资产及68-event计划复现，
区分身份、候选召回、物理扫描、预算/期限及计数问题，再设计行为修复；不能修改随机种子、减少至单轮、
提高内存预算或删除基座读取要求以掩盖失败。原现场与日志独立保留，后续静态和交叉尚未执行。

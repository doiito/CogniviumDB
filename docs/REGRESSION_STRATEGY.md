# 分层回归测试策略

- 日期：2026-10-08
- 调度复核：2026-10-09，迭代反馈与批次验收分开
- 先行设计：ADR-0405，d0ea3b59
- 状态：开发调度规则已采用；CI触发/自动影响分析改造另行实施

## 原则

每个改动及时验证，但不等于每个改动都跑完整产品。以可验收功能单元为模块
回归边界，以稳定功能批次为全产品集成边界；风险决定提前升级。不能把整个
数据库全部开发结束作为第一次回归节点，也不能以提交数或代码行数决定覆盖。
本策略只调整调度，原正确性、恢复、期限、资源、性能与双原生门禁不降低。

2026-10-10按ADR-0452补齐Retention常规集成覆盖：独立控制客户端14合同入口
接入verify.sh及双原生quality，默认production普通服务特性；dev专项已通过。
该入口属于稳定批次组合/L3，不加入每次SDK组件检查；不改变现有CI触发频率，
也不表示新完整L3或远程双原生已通过，详见[验证](RETENTION_CONTROL_CLIENT_GATE_VERIFICATION.md)。

ADR-0455进一步将closed inventory扩为15项，增加HTTP显式scrub；本单元L2
只实际执行新scrub与原四HTTP，不重跑无影响的十项客户端组合。完整15项在
稳定批次L3执行，不将inventory核验或ignored计作已执行，见[专项](RETENTION_HTTP_SCRUB_VERIFICATION.md)。

ADR-0456再扩为16项，新增Rust SDK/MCP scrub；本L2一次client/MCP模块及
新旧五条直接消费者进程链通过，未执行原全语言16项，不重复无影响的API/
原生/paged模块。完整16项在稳定批次L3执行，见[专项](RETENTION_SCRUB_CLIENT_VERIFICATION.md)。

### 当前成本与频率判断

ADR-0457新增Python/TS scrub，inventory现为17。本L2两SDK模块及新旧四进程
通过；沙箱loopback、续跑cwd及保存证明原型夹具失败均保留。仅重测受影响
项并续未完成链，最后只有TS夹具变化时不重新编译Engine/服务或重跑全部
SDK。TS文件级退出不足以证明实际case，必须取得明细并扣除live skip；见
[专项](RETENTION_LANGUAGE_SCRUB_VERIFICATION.md)。完整17项仍待稳定批次L3。

ADR-0458完成Go/Java scrub，inventory现为18；L2两SDK与新旧五条直接消费者
实际通过，不重跑无影响的其他SDK，全18组合仍待L3，见
[专项](RETENTION_GO_JAVA_SCRUB_VERIFICATION.md)。ADR-0459因原两项期限组合
失败尚未关闭，明确升级为一次原默认并发paged116项阶段诊断；只加测试观测，
不重复Engine/production/全SDK。116项本次通过不等于根因修复，下一步按新
发现的类型化I/O错误边界补反例/修复及受影响模块，禁止同候选反复挑绿；见
[裁决](adr/0459-paged-deadline-concurrent-stage-diagnostic.md)。

ADR-0460已修复六个I/O类型错误边界：先六红反例，局部L1收敛后一次paged完整
原默认并发122与Engine/HTTP直接消费者L2，去重304通过。仅两个cfg(test)位置
改变时复用不受影响的原成功Engine程序；沙箱bind拒绝后只续三HTTP进程和
未执行检查，旧终态保留。未重复全SDK/18进程/production/workspace，旧慢尾
仍开放；编译与harness分别记时，见[本轮记录](PAGED_TYPED_IO_ERRORS_VERIFICATION.md)。

ADR-0461新增原生显式回收/失败废弃，因共通提交/危险物理路径变化升级相关
模块L2：292不同合同、40场新WAL故障及60场新独立进程通过。默认特性cfg
编译失败后仅修正测试条件保护，差异证明复用原成功all-feature程序；清单
输入/沙箱拒绝后只续三普通HTTP，不重跑矩阵。strict/default/原cross/static
通过，7项ignored不计；原生通过不代表新HTTP/SDK/MCP接线。旧paged组件
未变而复用0460证据，不重复全SDK/18链/production/workspace软件测试；
成本与剩余项见[专项记录](RETENTION_NATIVE_TERMINAL_VERIFICATION.md)。

ADR-0462补原生只读回收计划，因共通真实inode锁/SPI/借用visitor变动升级
Local、index API、Catalog、paged及Engine直接消费者的一次L2，698不同
case（17新/681相关）通过。原25样本夹具触发building16帽后仅修夹具，
先验原失败/新交错边界，再冻结最终56c915ee；不沿用旧物理锁消费者成绩。
主链10分45秒，三普通HTTP另执行；编译/guard与harness分开记录，14ignored
不计。未重复完整workspace软件链/production/全SDK/18项组合，见
[记录](RETENTION_RECLAMATION_PLAN_VERIFICATION.md)。新网络合同后续触发
对应入口E2E；本原生计划通过不等于网络接线、旧慢尾根因或非功能认证完成。

ADR-0463交付HTTP三入口，closed inventory现19。本轮因HTTP/共通诊断合同
变化执行HTTP整模块67与原生terminal13/plan7/API28、工具18及新旧四普通
HTTP进程，去重137通过（18新/119相关）。首轮仅测试私有引用编译失败，
修测试接线后续未完成root链；最终同一661e82ea冻结L1/L2/E2E，不重复已
通过且不受影响的Local/paged全库/全SDK/workspace软件/production/全19。
L2主链3分23秒，harness/编译分记；ignored1不计，见
[记录](RETENTION_HTTP_RECLAMATION_VERIFICATION.md)。五SDK/MCP接线另触发
相应语言模块与新入口E2E；全19留稳定批次L3，原全部N门禁不降低。

ADR-0464接通Rust SDK/MCP三入口，inventory现20。L1精确合同收敛后一次
两crate L2，共161不同通过（22新/139相关），含五真实普通产品关联链。
沙箱loopback拒绝只重测六HTTP，余项续跑；E2E夹具身份/并发oracle修改
均以生产diff为空复用两crate/普通产品，只重编译root及原cross/静态并续
失败/未执行链，不重复客户端全模块。保留两个并发请求并验证原背压，
再显式原key确认，不以自动重试/修改锁/延长期限换绿。编译、harness、
审批等待分别记账，soft skip1/ignored1不计，见
[记录](RETENTION_RECLAMATION_CLIENT_VERIFICATION.md)。全20/production/全SDK
留稳定L3；下一语言接线只触发相关模块及入口E2E，原全部N不降级。

ADR-0465接通Python sync/async与TypeScript三入口及完整参数持久化，inventory
现21。L1反例/行为收敛后一次两个受影响SDK全模块L2，可复现包/离线安装、
20工具与新旧四实际语言进程通过，378不同合同（49新/329相关），见
[记录](RETENTION_LANGUAGE_RECLAMATION_VERIFICATION.md)。原共通scrub/write
消费者在本L2覆盖；生产Engine/HTTP不变，以source diff/SHA复用普通daemon，
root只编译新cfg(test)及相关strict/default/cross/static，不跑无影响Rust/MCP
模块或全21运行。失败夹具只重测受影响链，不重复全模块；后续README变化
仅重新验证受影响制品/静态，源码行为证据保留。Go/Java接线触发相应模块及
新入口E2E；全21/全SDK/production和原全部N仍留稳定批次，不降低原门槛。

ADR-0466补齐Go/Java三helper及完整规范参数持久化，inventory现22。先设计/
旧surface实际失败再收敛L1；一次受影响Go完整test/vet/race、Java全模块/
release8/TLS/真实transport及21工具，839不同合同（102新/737相关）通过，见
[记录](RETENTION_GO_JAVA_RECLAMATION_VERIFICATION.md)。沙箱listen失败保留，
获准只从该失败步骤续跑；夹具修正只跑局部新合同。新终态和原native管理写/
switch/scrub/core五实际链覆盖共通校验消费者。生产source diff为空/SHA复用
普通daemon，root只重编译新cfg(test)/strict/default/原cross/static，不重复
无影响Rust/MCP/Python/TS运行或完整workspace。源码/runner运行期间冻结，
race/L1/父test不重复加数，Go live跳过不计；最终仅文档变更只验静态/diff。
全22/全SDK/production和原全部N保留稳定批次，不降低参数或样本。

ADR-0467接通公开原生catch-up真实所有权、增量advance、prepared激活/回滚和
Active易失刷新。先旧surface反例，再17项L1、补资源/证书边界至21项后
一次严格检查；稳定候选只做一次默认并发Engine Retention193、恢复/backup/
物理回收/HTTP/DTO直接消费者及当前普通daemon三E2E，去重339（30新/309相关），
见[记录](RETENTION_NATIVE_CATCH_UP_VERIFICATION.md)。新40场WAL/66场真实进程
及原cold66共同回归，不能将内部场景再加到合同数。生产Engine有变，明确
重建普通产品，不沿用0466旧程序；原工具链/default/cross/static通过。
行为补齐时只重编译相关target/跑局部，不重启全链；末尾文档变更只验源码
diff/静态，28个ignored/编译843/L1重复不算通过。L2约387秒（含归档），
其中Retentionharness194.76秒、普通产品构建38.04秒；审批等待单列，不推断
总开发测试占比。下一网络接线重新设计有界所有权，触发相关HTTP/入口E2E，
不因线性原生API通过就宣布网络合同完成。全22/全SDK/production稳定L3及
原全部N、历史慢尾根因仍保持开放，期限/并发/资源帽/样本不变。

ADR-0468交付HTTP真实跨请求候选及七入口。先真实七路404，再按失败精确
收敛L1；稳定候选一次默认并发Retention193中192通过/1构建期限失败，
**完整相关L2未通过**。保留首终态后只续未执行模块：HTTP91/DTO34/工具22/
恢复/backup/回收通过。签名宏静态门禁失败后改显式函数，独立逐token等价
证明其余source不变，只重编译当前程序/执行19局部及strict/default/cross/
static，不重复原native矩阵或旧HTTP全模块。当前普通daemon新旧四E2E
全部通过，inventory现23；去重380（25新/355相关）与1失败分开记账，见
[记录](RETENTION_HTTP_CATCH_UP_VERIFICATION.md)。新40场WAL和相关旧native
40/66/66均是内部场景不重复加数。原harness185.26秒/HTTP43.73秒、最终
Engine编译45秒/普通产品34秒，审批等待单列；不据此推断总测试占比。
下一步按0469测试侧阶段诊断，原caller5秒/request30秒、并发/帽/断言不变，
隔离成功不能关闭组合失败，不反复同候选全193挑绿。五SDK/MCP追平、
全23/全SDK/production稳定L3和原全部N/双原生/HDD不降级。

ADR-0469仅在测试侧增加固定有界阶段/错误/progress观测；L1三个输出合同和
原失败隔离一次通过后，只做一次原默认并发相关组合。结果195通过/1失败/
5ignored，原0468失败未复现，但另一原10秒runtime持久化构建publish-open
返回PAGED_RETENTION_BUILD_CLEANUP（primary/cleanup均IO_OPERATION_DEADLINE），
所以不能宣布相关L2成功。原组合handle95227终态101保留，仅续未执行
default/原cross/static，handle27654终态0；strict已在L1通过，不再重做。
原期限、并发、输入/帽/断言未变；未变HTTP/四E2E/普通产品专项复用，不跑
全SDK/workspace/production。三个新合同已含在195内、隔离四项不重复加数。
组合harness232.83秒，编译42.043秒，与新增诊断3项/原隔离15.95秒分开，
见[当前证据](RETENTION_PREPARED_DEADLINE_DIAGNOSTIC.md)。下一步只针对已观察
publish-open阶段归因，不同候选也不能无理由重复全组合；根因未证实前不
删同步、改映射或放宽deadline。历史两条Engine与paged慢尾分别保持开放。

ADR-0470仅补测试侧固定八槽时间关联和独立同步工具。L1局部Rust8/tool14
及root strict/default/原cross/static一次通过后，只执行原新失败精确用例
一次；没有重复Retention组合或无关产品/SDK/E2E。首次ptrace拒绝尚未执行
产品，保留handle47495终态1；审批后独立目录只续未执行的精确诊断，
handle53537终态0。23不同通过（10新/13相关），ignored1/编译871不计，
见[证据](RETENTION_PUBLISH_SYNC_DIAGNOSTIC.md)。原10秒和全部断言保留，
隔离未复现不能关闭0469失败。编译43.048秒、harness3.21秒与审批等待分列。
生产差异为空，不重建未变普通产品或重复全部消费者；后续真正生产修改再
按风险升级，不把诊断专项通过冒充完整L2、无扰动性能或物理HDD/双原生。

ADR-0471接通Rust SDK/MCP追平七helper，inventory现24。先旧surface反例再
局部收敛；稳定后两crate默认模块、all-feature严格检查、root cfg(test)
消费者编译/default/原cross/static及六相关普通进程链一次通过，181不同
合同（18新/163相关），见[记录](RETENTION_CATCH_UP_CLIENT_VERIFICATION.md)。
测试引用/Clippy失败只修原target，六HTTP沙箱bind失败获准仅续该六项和
未执行模块；无重跑已通过前置项。普通daemon完整Cargo流证实fresh且SHA
不变，新MCP重建；没有重复无影响原生Retention/WAL全库、其他语言或完整
workspace/production/全24。文档收尾仅做L0及受影响门禁工具核验；全24/
全部SDK/production留稳定L3，原native失败/慢尾及全部N继续开放。

ADR-0472接通Python sync/async与TypeScript七helper，inventory现25。L1实际
旧surface反例后精确收敛，稳定候选一次两语言完整模块/strict/可复现包/
离线安装及四普通daemon链通过，431不同合同（51新/380相关），见
[记录](RETENTION_LANGUAGE_CATCH_UP_VERIFICATION.md)。TS坏数字夹具只修其
target，复用Python已过40项并续未执行检查；root只重编译cfg(test)/相关
strict/default/原cross/static。生产diff为空/SHA复用普通daemon及原Cargo
产品流，不重复Rust/MCP/native全库、workspace/production/全25；文档后只
验证受影响包/静态，行为证据保留。全25/全SDK/L3和原全部N仍开放。

ADR-0473接通Go/Java七helper及完整prepare保存恢复，inventory现26。L1局部
夹具/类型错误精确收敛后，一次受影响Go全模块/vet/race、Java全合同/
release8/TLS及工具/root cfg(test)/strict/default/原cross/static通过；新旧
六实际链最终通过，1045不同合同（203新/842相关），见
[记录](RETENTION_GO_JAVA_CATCH_UP_VERIFICATION.md)。首真实链因manage-only
测试身份读health403，保留终态；仅修独立read观察客户端、重编译一个
Java live class、续失败新链和未执行五链。不重编译未变Engine/Go/daemon
或重复两SDK模块/全26/其他语言/原生Retention。文档后只验L0/证据记账，
全26/全SDK/workspace/production L3和原全部N、原失败根因仍开放。

ADR-0474在客户端接线收敛后回到原生期限失败：先实例绑定观测L1，再执行
一次原默认并发Retention诊断202通过/1失败/5ignored；227不同通过（14新/
213相关）另1失败，不宣称相关L2全通过，见[记录](RETENTION_CONCURRENT_SYNC_DIAGNOSTIC.md)。
新30秒Ready准备失败有九文件sync29.405371秒的原迹线；原两项未复现仍开放。
工具遇故障子进程“= ?”拒绝时仅补设计/反例和显式终止接口，重验25工具并
离线重放同一trace，不重新编译未变Engine或重跑产品/全SDK/26进程链。
Rust局部11包含于批次、工具20包含于25，不重复加数。下一生产同步优化先
设计且按共通耐久/共享资源风险升级相关L2/N，不调整期限/并发或删同步。

现行verify.sh是完整产品验证入口，不适合作为每次小改动的默认命令；ci.yml
仍对每次push和PR执行完整双原生quality。

ADR-0475先共通同步组件L1，再一次治理模块123通过/4ignored及strict/default/
原cross/static。仅测试门闩防悬挂变化后只重建小target、重测受影响两项/
新缺peer及component严格/原cross，不重复原模块/Engine链；去重124（14新/
110相关），见[记录](GOVERNED_DURABILITY_BARRIER.md)。既有capture方法体不变、
新严格wrapper及屏障尚未接入Local发布/default，旧消费者行为有源差异证明
时复用，不启动全SDK/26进程/production/workspace软件或同候选Retention。
下一B发布接线按共通耐久/资源风险立即升级真实恢复/故障及消费者L2，C保留
全部性能/双原生门禁，不以A组件通过关闭旧期限失败或宣布端到端优化。

ADR-0476先存储SPI/发布接线L1，再一次API49/Local188通过、7ignored；
Local harness112.06秒含原有长清理循环。随后发现历史瞬态IO映射丢
retryable，先保留失败反例，再仅修映射、定向18及strict/default/原cross/
static，不重复完整模块。去重238（13新/225相关），有源差异/归档程序/
逐case复用审计，见[记录](WORKSPACE_DURABILITY_PUBLICATION.md)。B1显式
Local入口已接线，B2真实Retention/Engine策略与冻结峰值仍待实施，届时
及时升级新策略恢复/WAL/进程及消费者L2；C保留原性能/双原生/HDD门禁。
不以旧默认进程用例代替新策略矩阵，不改期限/cap/default或重启挑绿。

ADR-0477补B2：精确合同收敛后一次runtime16/paged构建26/Engine构建27/
runtime消费者27/CLI26，共122通过/2ignored；另以源差异和实际归档程序
复用L1已完整运行的两项新矩阵合同，去重124（14新/110相关），见
[记录](RETENTION_PUBLICATION_POLICY_VERIFICATION.md)。新旧策略各20 WAL/
33独立进程通过，内部场景不加数；strict/default/原cross/static通过。
EOF/峰值oracle及无Drop测试写法失败仅重测受影响项并续未执行链，不重复
无影响新矩阵、Local清理循环或全SDK/26E2E/workspace软件链。L2主链149秒，
编译/guard及harness分记；文档收尾只L0，不重启软件验收。本相关模块通过
不关闭旧混合并发三失败或替代L3/N、性能/双原生/HDD认证，默认不改变。

ADR-0478只新增testkit RSS、cfg(test)模块化真实测量和离线工具。精确L1及
六臂smoke收敛后一次testkit benchmark18、default/原cross/static；strict
复用最终源码L1，生产差异为空时复用0477真实故障及消费者，不重复SDK/
26E2E/完整Retention。production构建304.093秒与正式series172.064秒
分记。启动前工具误把空default组等同空Cargo列表，保留失败，只修工具
续未执行测量，不重编译/重跑已有效回归；最终artifact predicate补反例
只Python定向与同一原始系列离线重放。31不同合同及180臂完整通过，但
外排数值门槛失败保持退出2，不增加轮次、剔除极值或称默认获准，见
[记录](RETENTION_PUBLICATION_PAIRED_VERIFICATION.md)。后续阶段归因/优化须
先设计，再升级相关耐久/故障验证；目标HDD/双原生、规模/混合尾延迟和
全L3/N不因本机三类30对完整而关闭。

ADR-0479只新增离线归因工具，无Rust/产品源码变化。先定向新工具9、复用
同步解析12和配对裁决10，再architecture/formal-docs及相对受测程序的
Rust差异证明；直接复用0478实际production artifact执行一次六臂strace，
不重编译、不重跑180臂或任何SDK/E2E。沙箱ptrace失败证明产品未启动后，
仅续获准自有进程树；实际handle终态后再写文档。诊断144.059秒受共享
Virtual Disk高I/O压力和ptrace扰动，只支持路径归因，不覆盖数值门槛。
当时确定Recomputable候选会改变共通scratch耐久合同，必须新ADR、红反例、
external-sort完整故障/进程恢复及Retention直接消费者L2；稳定后才另做
正式A/B，不能复用本次trace wall声称收益或降低原期限/帽。

ADR-0480按上述边界先设计后实现。迭代期只运行新增计划/计数/能力/CLI和
最终字节等价L1；功能收敛后串行运行一次External Sort 47、完整fault 4、
Retention Paged 129，再运行Engine直接消费者5和CLI 3，不重复全SDK、
26 E2E、完整workspace或0478的180个production进程。I/O型测试不得并行：
一次并发和一次仍处于高压的隔离四表测试保留原30秒期限失败；没有修改
deadline/记录/fan-in/帽，`/proc/pressure/io full avg10`由约72%降至约
1.3%后同一二进制原样隔离1.02秒通过。稳定源码一次严格Clippy、原ARM64
musl交叉、architecture/formal-docs。软件门禁通过只允许保留显式opt-in；
默认裁决另启新ADR和一次正式30对，不以0479 trace或逻辑skip数替代N层。

ADR-0481把默认裁决基础设施作为独立功能单元：先实现provider-neutral物理
观察、Paged复核聚合和Engine非wire透传，再实现与0478隔离的actor/series及
离线工具。L1收敛后只执行一次testkit35、runtime18、Paged129、Engine build
31、HTTP3、Python8和六臂持久盘smoke；功能稳定后一次strict Clippy、原
ARM64 cross/static。首次smoke因夹具复用了错误replay key失败并保留，只
参数化夹具后在新目录续跑；没有覆盖现场或重跑已有效模块。第二次6/6通过，
但系列PSI超过5%，故只算软件/正确性smoke，不据单样本切默认。后续冻结
`f281ffea`的干净production artifact已执行一次三类各30对、180 actor formal；
external主效果通过，但两个无run控制组和运行中PSI门槛失败，严格裁决退出2，
numeric/default仍为false。没有增加轮次、删样本或更改原期限/shape/帽。

ADR-0482把0475～0481定义为稳定功能批次并触发一次完整软件L3。设计先冻结
workspace/all-target/all-feature、固定ARM64交叉、production、五SDK/C ABI/
MCP合同、Retention 26项控制客户端、publication/legacy兼容、SDK/八配置daemon/
MCP E2E顺序及单一持久证据根。该链只在设计提交后的干净HEAD执行一次；失败
立即保留终态，不自动重跑同候选。0481 formal不重复，N层物理HDD、双原生、
性能/RSS/P99、安全和长稳不由L3替代。

实际98faa366一次L3在workspace阶段退出101：此前preflight/L0/strict/编译
通过，已结束harness前缀3,314通过/5失败/121忽略；后续cross/production/
客户端/E2E未执行。一个失败是测试夹具用长完整路径违反设备身份上限，另四项
是Retention默认并发矩阵的pause超时或原`IO_OPERATION_DEADLINE`。ADR-0483
先分离确定性夹具修复，再复用冻结程序对四项各隔离诊断一次；不重跑原L3、
不将隔离绿灯冲销组合失败，也不放宽期限或改并发/样本。

现行完整quality重型反馈成本见[已记录的一轮](INTEGRATION_0401_VERIFICATION.md)：
workspace执行62分49秒、production构建57分47秒，足以说明重型反馈成本。
这些是历史wall，不是当前预测；没有完整开发时间账本，不能断言实际测试
占比或所有历史回归均多余。为不同稳定候选做必要集成与同候选无理由重复，
必须区分。当前先落实手工调度，不宣称已经减少CI执行次数。

## 四级软件验证与独立认证

| 层级 | 触发时机 | 验证范围 | 反馈目标（非功能deadline） |
|---|---|---|---|
| L0 快速检查 | 每个准备提交的改动 | diff/格式；按改动选架构、正式文档、配置/schema检查 | 热缓存通常不超过2分钟 |
| L1 针对性验证 | 实现迭代、修复后 | 新增/修改单元、原失败反例、关键边界；局部收敛/准备提交时补受影响target严格Clippy | 热缓存争取2～5分钟 |
| L2 模块回归 | 一个可验收功能单元完成，或高风险改动 | 受影响模块和直接消费者、合同/集成、必要恢复/故障与对应API/SDK测试 | 争取5～15分钟，按模块实际成本记录 |
| L3 全产品集成 | 稳定功能批次准备主线集成、重大跨域改动、发布候选 | 一次完整workspace/严格检查/production/SDK/ABI/MCP及配置E2E软件链 | 后台执行，按真实阶段记录，不要求分钟级 |
| N 非功能认证 | 算法稳定、默认策略变更、风险相关变更或发布认证 | 对应30对性能、真实模型/质量/RSS/P99、双原生/互换、物理HDD、故障、安全和长稳 | 按原合同完整执行，不作为每次小改动的反馈链 |

这些时间是调度目标，冷编译、现有慢模块或机器竞争可以超出；超出必须定位
编译/测试/等待成本，不把超时、未执行或部分通过当成功，不延长产品原期限。
功能完成必须至少L2；产品集成/发布必须取得所需L3和N证据。L1通过不能冒充L2。

“及时验证”不要求每次编辑动作都编译或检查整个crate。正常开发先跑精确的
新增行为/原失败用例；行为与边界收敛、准备提交时做受影响target严格检查。
若原失败就是编译或Clippy，则直接重测该失败检查。一次crate测试已经属于
该单元所需L2时不额外再执行一遍；大型crate内按模块/target筛选并核实inventory，
不能以“针对性”为名默认扫描整个Engine。新增公共SPI或无法界定消费者时
仍按风险扩大范围，不为追求分钟数漏掉必要的消费者验证。

## 影响分析和必须升级的情况

先列出变更的生产文件、测试文件、合同以及反向消费者，再选择测试。Cargo自动
编译依赖不代表测试了消费者；新增SPI/共通算法须显式验证实际使用方。

| 改动 | 最小即时覆盖与后续升级 |
|---|---|
| 纯说明文档、记录、拼写 | L0：差异/链接/正式文档。若含被程序读取的schema、示例、生成内容或doctest，按实际输入升级L1 |
| 测试夹具、诊断输出、Clippy写法 | L1：该用例、夹具边界、对应target严格检查；不因文案修正重跑全部组件和production |
| 单一算法或模块内部实现 | L1新增/对拍/边界；功能单元完成做一次L2模块及调用方回归 |
| WAL/持久格式、提交/恢复、backup、物理回收/lease | 立即L2：原子性、重放、真实文件/故障、直接消费者；稳定批次必须L3及对应跨架构/故障门禁 |
| 并发/锁、预算/deadline、共享基础设施 | 立即L2：原并发、拒绝零副作用、错误/unwind释放和调用方；批次做L3；重复次数遵循已有命名门禁 |
| 权限/tenant、HTTP合同、SDK/MCP/ABI | 立即L2：正负授权、隔离、wire、受影响客户端/进程E2E；批次做全客户端和必要安全认证 |
| SIMD/架构适配、FFI/native依赖、工具链/feature/lockfile | 立即L2编译与能力/回退/数值验证；功能验收和发布取得x86-64/ARM64原生证据，交叉编译不替代原生 |
| 默认算法/存储/压缩/I/O策略变更 | L2/L3加受影响N性能、质量与故障；没有真实证明不启用新默认 |

无法确定影响范围时先补充依赖/风险分析；仍不能界定则保守升级，不猜测“无影响”。
高风险不一定每个编辑动作做全量：先反例/L1，修复形成稳定单元后立即L2。

## 实际执行顺序

### 日常执行卡

| 当前状态 | 本次执行 | 此时不默认执行 |
|---|---|---|
| 同一功能仍在实现、接口尚未稳定 | L1精确新增行为、边界及失败反例 | 整个Engine/crate、workspace、production和全配置E2E |
| 本功能实现与必要正负合同闭环 | 一次L2：本模块、直接消费者及受影响进程E2E | 不相关SDK、其他模块与全配置矩阵 |
| 仅修复测试夹具、等价Clippy写法或报告 | 原失败及受影响L0/L1；评估结果失效范围 | 已通过且未受影响的L2/L3/N |
| 相关功能单元均已L2完成、准备主线集成 | 冻结最终组合，执行一次L3 | 同身份重复链、每个小提交再起整链 |
| 算法/默认策略稳定或发布候选 | 受影响N；发布执行全部适用认证 | 每次小修正都跑长稳或正式性能矩阵 |

“一次”不是失败后免测：功能行为、公共合同或消费者再变，重新验收其受影响
范围；已有覆盖不变则不重复。受影响E2E指实际修改的HTTP/SDK/MCP等调用链；
全客户端、所有压缩/CRC配置等组合仍在L3验证，不能用单场替代。

启动前必须回答：此次改动影响什么、预期执行哪些实际用例、已有证据哪些失效、
为何要升级层级。同一个大型Rust target的精确用例仍可能需要昂贵重新编译；
将编译wall与用例wall分开，不把换过滤器当成已经消除编译成本。开发优先复用
同工具链/feature/profile的target；不同worktree运行不得共用构建输出。

每个批次结束记一行：各层运行次数、编译/执行/排队时间、阻塞开发时间及
升级理由。只优化无影响的重复覆盖和调度，不通过减少命名门禁样本来省时。

1. 计划/设计时写明功能单元、受影响模块、风险、L1/L2清单和L3触发节点。
2. 开发中运行L0/L1；失败先定位修复，再跑失败用例和受影响验证，不从整链起点
   重做fmt、全部组件、全量编译和多配置E2E。
3. 功能闭环包括本单元必要正负合同和耐久/恢复，不是“文件写完”；稳定后一次L2。
4. 将相关、已L2验证的小单元组成明确功能批次，例如生命周期控制的一组完整
   操作及SDK/HTTP接线；最后一轮相关修改结束后冻结候选，执行一次L3。
5. L3若失败，保存终态，先按影响范围修复验证；最后稳定候选仍须取得有效完整
   集成证据。可以复用有完整身份的未受影响结果，不能把不同源码的零散绿灯拼
   成一条没有实际组合验证的整链。新组合至少验证真实跨域组合路径。
6. 发布认证保留完整N和双原生硬门禁；夜间/人工集成可提前执行重型验证，但
   本文不创建定时任务，不以“昨夜通过”替代实际候选身份。

命令例子：Catalog功能单元完成时，执行模块L2和严格检查，不调用verify.sh。
小步迭代先用精确过滤器执行实际新增/失败项，而不是默认执行下面的整模块：

```bash
cargo test --locked --offline -p cognivium-retention-catalog --lib --all-features -j 2
cargo clippy --locked --offline -p cognivium-retention-catalog --all-targets --all-features -j 2 -- -D warnings
```

功能单元完成再组合Catalog/runtime/provider及Engine相关合同。测试过滤先确认
匹配范围和预期数量；0项、ignored或编译成功不能记作测试通过。并发相关L2使用
原默认并发，串行诊断不替代它。verify.sh和完整quality作为重型节点保留，不
在每次小提交后自动手工执行。

## 功能批次的执行清单

测试频率以功能边界为准，不按“每次编辑”“每次提交”或固定代码行数触发全量。

启动完整重型链前检查：相关功能合同闭环，直接消费者L2已完成，原失败已关闭，
候选已冻结，并且没有同源码/输入/参数的有效运行或足够结果。未满足时先完成
开发、诊断或补缺；不要用一次耗时全量代替范围分析。重大跨域诊断可以提前
执行较广验证，但必须明确其目的与未完成项，不声明可集成。

- 开始一个功能：登记负责人、生产改动及反向消费者、风险、必跑反例、L2范围
  和何时形成L3集成候选；没有明确消费者时先分析，不能直接判定低风险。
- 开发迭代：对新增行为和原失败执行L1。纯说明记录做L0；高风险路径的小步
  探索先跑反例，稳定到可验收单元后立即L2，不等待其他无关功能完成。
- 功能单元完成：实现、正负合同和直接消费者已闭环后做一次L2。之后只修
  测试输出或等价写法时先补受影响L1，不自动再次执行整个L2/L3矩阵。
- 集成批次完成：相关单元的L2均已完成，相关修改结束且未解决失败已列明，
  冻结候选后启动一次L3。源码未变的状态报告、提交说明不触发新全量。
  存在未关闭失败的候选只能诊断或继续开发，不能声明可集成/可发布。
- 批次长期未稳定：复核跨模块风险和未验证项；接口漂移、依赖升级或重大
  跨域修改需提前组合验证。没有新增影响的日历推进本身不要求每日完整回归。
- 发布候选：集中执行需要的L3及N，保留x86-64/ARM64原生与物理介质等硬门禁。

每个功能计划至少维护下面的短清单，状态与REQUIREMENTS_TRACEABILITY一致：

```text
功能/批次：
负责人；生产文件/合同；直接消费者：
风险与必须验证的失败反例：
L1清单；L2清单；L3/N触发点：
受测源码/输入/程序身份；通过/失败/忽略/未执行：
当前失败与证据失效范围；下一次需执行的层级：
```

### 失败后的重测决策

原链失败后先保存实际终态，不重新启动同一候选来碰运气。先精确重现失败，
修复后验证原反例和边界，再按生产影响升级。单次重新通过不能关闭flaky根因。

报告或非运行输入的文档更新不使产品结果失效；测试夹具修改使对应测试结果
失效；生产模块修改使其行为及消费者结果失效；共通预算/锁、WAL、公共合同、
工具链或依赖变化要扩展失效范围。无法证明未受影响就补验，不能仅因为重跑
昂贵而复用。诊断只跑失败项，不等于最终候选完整验收。

需补全L3时，先完成影响验证并收敛修复，再启动新稳定候选；不在每个修复中间
状态从fmt重启整链。阶段续跑或证据复用必须证明候选/程序/输入和环境仍有效，
并覆盖实际新组合。没有满足这些条件就重新验证所需范围，而不是拼接绿灯。

## 去重、证据和资源调度

- 每个功能维护“生产变更→风险→测试→结果”清单；同一轮已覆盖的子集不为了
  增加测试数量再跑一遍。单元在模块回归中已执行，只算一次覆盖。
- 重复只因已知flaky、并发修复或指定合同触发；没有理由不固定重复3/20轮。
  已有20轮/30对等命名门禁保持原数目，失败原样保留，不挑选通过样本。
- 代码不变的文档更新不重建产品或重复性能；报告继续绑定实际受测源码。例外
  是文档作为运行输入、生成合同或测试夹具，必须验证其实际消费者。
- 结果复用检查范围、代码/输入摘要、实际程序SHA、feature/profile、依赖/工具链、
  参数、架构、介质/环境；不用mtime或“之前好像通过”替代身份。代码/相关输入
  改变则失效；轻层、不同架构和不同物理介质证据不能替代重层硬门禁。
- 同一feature/profile尽量一次构建多个所需target，复用Cargo JSON绑定的实际程序；
  每组唯一程序统一绑定证据，不在每个子测试前重建或重复扫描所有产物。终态
  一致性复核保留；性能基准后续拆成小target，避免微小CPU测量链接整个Engine测试库。
- 重型链后台运行，先确认具体进程handle；观察超时不重启。冻结期间不改该
  worktree的HEAD/源码/文档；用独立worktree、target与数据继续开发。
- 同物理设备的重型I/O/性能测量原则上排队；CPU测试只在资源允许时并行。普通
  并发回归与性能认证的环境分别记录，不能因并发负载放宽原deadline。
- 会在单项内展开完整故障/进程矩阵的耗盘测试使用显式、可审计、有证据定容的
  共通资源类准入；保持默认harness及矩阵内部并发。准入必须FIFO、有界等待并
  超时失败关闭，不能使用全局串行锁、ignored、soft skip或环境变量降级。
- TMPDIR用持久盘；Rust1.98.1、固定GCC14.2.0/原musl链、jobs2和8 GiB容量
  保护不变。Virtual Disk/tmpfs结果不作物理HDD认证。

## CI演进与观测

现有ci.yml仍在push/pull_request执行完整quality；本次没有修改它，不能宣称
自动跳过已经生效。后续另行实现：普通提交按路径及依赖影响做L0/L1，功能PR
做L2，稳定集成批次/发布候选做L3双原生及互换；未知路径、格式/工具链/全局配置
保守升级。同一候选相同上下文的push/PR任务去重，最终集成候选不能只复用旧PR。
取消过期候选只适用于有明确owner且尚无验收价值的任务，不能在此次策略调整中
静默杀掉现有活跃链。权限、required checks与多任务分片须另行验证。

按完整功能批次记录编译、测试、hash绑定和排队wall、各层触发次数、重复覆盖与
漏检逃逸。开发反馈等待占比超过约25%作为复盘信号，不是允许跳过失败或生产
门禁的硬阈值；后台耗时和阻塞开发耗时分开。当前实际收益尚未测量，不宣称节省
固定百分比。原始完整生产目标及REQUIREMENTS_TRACEABILITY中的未关闭项保持不变。

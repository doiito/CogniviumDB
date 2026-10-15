# 需求追踪与验收矩阵

状态：Living document。每个 `Complete` 必须同时有实现、自动化测试和运维边界；只有 SPI 或设计不得标记完成。

## 当前状态摘要（2026-10-15）

当前最新完整软件基线是第十二个全新远程L3：候选`74dfb378`/tree `b94ed60d`绑定
产品实现`2beb554d`/tree `7bf3281c`，从setup开始于2026-10-13 16:30:44 UTC运行，
2026-10-13 20:12:20 UTC退出0。稳定准入、preflight、loopback、静态门禁、严格
Clippy、workspace build/tests、规定ARM64交叉、production、SDK/C ABI/MCP合同、SDK
E2E、Retention控制、publication faults、legacy writer、八种daemon E2E、MCP E2E和
final verify全部通过；根/daemon/MCP/manifest独立审计为`0555/0555/0555/0444`，14份
消费收据闭合，`stages.log` SHA-256为
`51769f2417c652fa099a52551a6aa03d6ed22cdb85bf3ab7fd09b3f184a9f211`。完整证据见
[验证](SEALED_CANONICAL_MODE_VERIFICATION.md)及
[结构化摘要](evidence/sealed-canonical-mode-0505.json)。因此该候选
`software_l3_pass=true`；原生ARM64执行、物理HDD及其余N门禁尚未关闭，故全产品
`execution_ready=false`。

该完整L3之后的当前功能候选为`eaa76972`/tree `07f9851d`。ADR-0506已完成授权快照
热更新与私有凭证文件来源，相关L2、全主库859通过/0失败/42忽略、daemon完整33项、
规定ARM64交叉以及远程持久ext4上的production daemon轮换/失败关闭/恢复/重启/脱敏
E2E均通过，见[验证](AUTHORIZATION_RELOAD_VERIFICATION.md)及
[结构化摘要](evidence/authorization-reload-0506.json)。该候选没有移记第十二根的完整
L3成绩；当前候选`software_l3_pass=false`、全产品`execution_ready=false`，下一稳定
批次仍需从零执行一次完整L3。

该候选之后的安全交付继续演进至入站TLS撤销/轮换候选`666867ff`/tree `b8b73b33`。其间短期
签名治理、远程OIDC来源与故障长稳smoke、入站TLS 1.3/mTLS服务端、六SDK/MCP客户端接入、四类
各10,000连接资源门禁均有专项记录；ADR-0518再完成CRL激活/到期/防回滚、同一物理HTTP/2连接
代际栅栏及两CA/服务端/客户端材料联合轮换与重启。最新TLS crate 24项、daemon2项、API1项、
既有E2E2项、新状态机1项、strict/architecture/formal及规定ARM64全workspace交叉退出0，见
[入站TLS验证](INBOUND_TLS_VERIFICATION.md)和[客户端mTLS验证](CLIENT_MTLS_VERIFICATION.md)。
这些专项不移记第十二根完整L3或原生ARM64/物理HDD/完整非功能成绩；当前功能候选仍为
`software_l3_pass=false`、全产品`execution_ready=false`。

第十一个全新远程软件L3虽在旧验证合同下退出0，但后置inode审计发现成员模式为
`0500`；该根只保留为规范模式逃逸的历史反例，不能覆盖第十二根证据。下述0485～0504
段落记录的是形成第十二根之前的失败隔离、准入和修复演进，不再表示当前“下一步”。

最新软件组合批次按[ADR-0485](adr/0485-retention-test-admission-stable-batch-l3.md)
冻结`17ee06f8`并执行一次：preflight/L0/strict/完整测试编译通过，workspace
默认并发在`cognivium-client`六项HTTP合同时因受限执行环境拒绝
`TcpListener::bind(127.0.0.1:0)`而退出101；此前失败前缀38通过/0失败/2忽略，
后续ARM64/production/SDK/E2E均未执行，见
[终态](INTEGRATION_0485_VERIFICATION.md)。该harness未进入产品行为，不能把
环境拒绝记为产品通过或失败，也不能续接。下一步已由
[ADR-0486](adr/0486-loopback-capability-qualified-software-l3.md)先行设计：先用
原SHA程序在获准本机loopback边界资格验证，再以带双向回环preflight的全新
证据根完整执行，不上云、不降并发。A资格现已按冻结程序一次6通过/0失败/
0忽略，双向探针及容量守卫通过，见
[资格记录](LOOPBACK_CAPABILITY_0486_VERIFICATION.md)；该结果不拼接为L3，
新的完整B批次仍尚未执行。

0486 B首次新批次实际启动时I/O PSI full avg10已反弹至13.84%，preflight在
任何loopback/Cargo阶段前正确拒绝；源码、工具链、ext4、legacy和约196.6 GiB
可用空间无漂移，见[终态](INTEGRATION_0486_PREFLIGHT_VERIFICATION.md)。这不是
产品失败，也不能原地重跑。下一步按
[ADR-0487](adr/0487-stable-pressure-admission-for-software-l3.md)先由同一获准进程
等待三个连续达标样本，再无间隙`exec`全新runner；5%阈值和完整范围均不放宽。

ADR-0487 launcher实际等待50秒并连续三次达标，新runner的preflight、loopback、
L0、strict及完整编译通过；workspace默认并发599.267秒后以1,861通过/1失败/
45忽略的前缀终止。唯一失败是Paged Retention测试在1秒原期限内尚未抵达预定
第5次scan，产品已正确返回`IO_OPERATION_DEADLINE`；后续全部未执行，见
[终态](INTEGRATION_0487_VERIFICATION.md)。下一步按
[ADR-0488](adr/0488-paged-retention-test-load-admission.md)先用冻结程序开启既有
阶段trace隔离一次，再决定完整crate物理构建test-only FIFO准入；不增加产品或
测试deadline，不续接0487。

ADR-0488 A已复用0487冻结程序一次隔离通过：resident/external分别在原期限
尚余989,806/958,890 us时抵达第5次scan，均等到原期限到期、返回
`IO_OPERATION_DEADLINE`并完成恢复；1通过/0失败，见
[诊断记录](PAGED_RETENTION_TEST_ADMISSION_DIAGNOSIS.md)。由此确认完整harness
负载竞态并授权B的crate内test-only FIFO准入。B现已由`4c5849af`实施：容量1、
有界FIFO、RAII和129次fixture级准入均只存在于测试构建；原1秒精确项通过，
默认并发Paged Retention取得129单元测试及2契约测试通过/0失败，ticket
0～128、peak active1/waiting31，见
[验证记录](PAGED_RETENTION_TEST_LOAD_ADMISSION_VERIFICATION.md)。testkit 41、
整仓strict Clippy、规定GCC 14.2.0 ARM64全工作区交叉和静态门禁均通过；这只
关闭新候选的相关L2并授权设计全新L3，不改变0487失败或全部开放N门禁，
`execution_ready=false`。

下一步已按[ADR-0489](adr/0489-dual-retention-test-admission-software-l3.md)先行
设计：冻结`4c5849af`/`44064926`为产品/测试候选，以全新的稳定压力launcher
和runner从零执行29阶段软件链；root Retention容量2与Paged Retention容量1
准入均保持原设计，不改deadline、资源帽或libtest默认线程。该L3尚未执行，
不得继承0487前缀或0488相关L2成绩。

此前[ADR-0483](adr/0483-l3-failure-separation-and-diagnosis.md)完成长路径
test-only夹具修复及四项冻结程序隔离，[ADR-0484](adr/0484-retention-intensive-test-admission.md)
实现容量2的有界FIFO测试准入并在默认并发Retention L2取得138通过/0失败/
7忽略、peak active2/waiting9；生产deadline、资源帽和libtest默认线程未改。
这些结果形成`17ee06f8`候选，但不覆盖0482或0485失败。所有物理HDD、双原生、
规模/RSS/P99、安全和长稳N门禁保持开放，`execution_ready=false`。

ADR-0481按184e60f7先设计、8b7879ec实现provider-neutral物理观察、Paged
checked聚合、Engine进程内透传、独立真实配对actor/series和严格离线裁决。
testkit35、runtime18、Paged129、Engine build31、HTTP3、Python8通过，strict
Clippy、原ARM64 musl交叉及静态门禁通过；冻结`f281ffea`的production三类
各30对共180 actor也已完整退出0，制品/查询/replay/verify、68次run sync差分
与全部物理恒等式成立，见
[验证记录](RETENTION_RECOMPUTABLE_PAIRED_VERIFICATION.md)及
[逐样本证据](evidence/retention-recomputable-paired-0481.json)。external区间
[-69.33%, -64.96%]且P95改善64.80%，但两个无run控制组失败，系列I/O PSI
full avg60最高30.60%，主机为非独占Virtual Disk，严格裁决仍为
numeric/default false。物理HDD、双原生、规模/RSS/P99/干扰/断电及全L3/N
开放，默认Durable，execution_ready=false，未上云/合主线/发布。

稳定批次已按[ADR-0482](adr/0482-retention-durability-stable-batch-l3.md)冻结
`98faa366`并执行一次L3：preflight/L0/strict/完整测试编译通过，workspace阶段
以3,314通过/5失败/121忽略、退出101停止，后续全部未执行，见
[终态](INTEGRATION_0482_VERIFICATION.md)。一个失败是设备身份长路径夹具，四个
为Retention pause/原期限失败；不自动重跑或继承旧成绩。下一步已由
[ADR-0483](adr/0483-l3-failure-separation-and-diagnosis.md)先行设计分层修复与
冻结程序隔离诊断；历史失败及全部N门禁保持开放。

### 上一软件策略交付（ADR-0480当时边界）

ADR-0480按7c5af3e0先设计、ac667381实现plan-bound Recomputable run；默认
摘要/耐久不变，非默认只供固定authority全量重建。External Sort47/fault4/
Paged129/Engine5/CLI3及双架构静态门禁通过，见
[软件验证](RETENTION_RECOMPUTABLE_RUNS_VERIFICATION.md)。当时没有真实A/B；
该缺口现由上方0481交付严格基础设施、smoke及production 30对formal，但本机
数值候选被控制组/PSI拒绝，硬件认证仍开放。

### 上一路径归因交付（ADR-0479当时边界）

ADR-0479按37c3e0f3先设计、7b1f6956实现严格外排同步归因。新增工具9、
复用工具22项通过，实际f71ed3ef普通production六臂完整；外排每臂精确
4个workspace×17个run=68次run同步，累计12.629/14.451秒，是本次高
I/O压力trace中的主要成本线索，见[归因记录](RETENTION_EXTERNAL_SYNC_ATTRIBUTION.md)。
诊断受ptrace/共享Virtual Disk影响，不替代0478原30对或性能认证；生产
Rust源码完全未改，默认策略仍Immediate/Durable。当时要求下一单元先设计显式
plan-bound Recomputable策略，默认共通消费者/owner/root/最终制品耐久和
原故障合同保持，不能直接删sync；该单元现由上方ADR-0480交付软件实现，
但默认/性能裁决仍开放。目标HDD/双原生/规模与原全部L3/N、旧
三失败仍开放，execution_ready=false；未专门清盘/上云/合主线/发布。

### 上一真实配对交付（ADR-0478当时边界）

ADR-0478按123853e5先设计、f71ed3ef实现共通进程RSS及模块化真实Engine
配对测量/离线裁决。相关软件合同30及显式测量合同1不同通过（16新/15相关）；
三类各30对、180独立进程完整，源码/实际production程序/八文件/查询/
原账本校验通过，但外排95%区间跨零且P95约回退2.96%，整体数值门槛
未通过，见[实际记录](RETENTION_PUBLICATION_PAIRED_VERIFICATION.md)。
启动前空default组/Cargo标记oracle错误保留，只续未执行正式测量，未
重编译或重跑已通过L2；工具收尾仅反例/同系列离线重放。默认Immediate
保持，不挑绿，不把持久Virtual Disk当物理HDD，未专门清盘或上云。
C目标介质/规模/RSS/混合尾延迟、原三项期限失败/历史慢尾、双原生及全
L3/N仍开放，execution_ready=false；完整产品目标不缩减。

### 上一发布策略交付（ADR-0477当时边界）

ADR-0477按379ba7b6先设计，977235e6实施B2：绑定具体store的不可替换
发布对象、原limits/父账户的精确增强峰值、费用漂移拒绝、Engine可选
策略及独立CLI/env。一次相关L2 122通过/2ignored，复用源码未变的两项
新矩阵，共124不同通过（14新/110相关），见[记录](RETENTION_PUBLICATION_POLICY_VERIFICATION.md)。
新旧策略各20 WAL/33独立进程场景通过，strict/default/原cross/static
通过；旧oracle/Clippy失败保留，未重复全SDK/26E2E/workspace软件链。
默认逐文件同步保持；C原30对/默认裁决、原三项期限失败/历史慢尾和全
L3/N/双原生/物理HDD仍开放。交叉编译不替代原生，未宣称性能加速或
完整生产认证，execution_ready=false；未专门清盘/上云/合主线/发布或
改用户main .gitignore，原完整产品目标保持。

### 上一存储接线交付（ADR-0476当时边界）

ADR-0476先ee197cb6设计、39d58614实现B1显式存储耐久SPI及Local发布接线，
有限原FD/原写账本/预付父费，全部joined同步在Manifest之前。一次API49/
Local188通过、7ignored；历史瞬态IO映射丢retryable经反例确认后，
3096f534/b3b5d7e8仅修映射、定向18及strict/default/原cross/static通过。
本轮去重238（13新/225相关），见[记录](WORKSPACE_DURABILITY_PUBLICATION.md)；
不把两个候选拼成最终完整模块。未知adapter明确拒绝，原默认逐文件同步
保持。当时待实现的B2已由后续0477专项交付，C性能/默认裁决待验。
原三项期限失败/历史慢尾和全部
L3/N/双原生/物理HDD仍开放，execution_ready=false；不宣称端到端提速，
未专门清盘/上云/合主线/发布或改用户main .gitignore，完整目标保持。

### 上一共通组件交付（ADR-0475当时边界）

ADR-0475按b4bd2b34/65bcf8ac先设计，a8455f14实现共通有界耐久屏障与原账户
strict捕获；复用既有capture而非新建账本。一次治理模块123通过/4ignored，
strict/default/原cross/static通过；4336ec17仅加固测试门闩，补受影响两项/
新缺peer及component严格/原cross，不重复整链。本轮去重124通过（14新/
110相关），见[接口与验证](GOVERNED_DURABILITY_BARRIER.md)。真实八文件同步、
原累计帽/父费/只读/封印/期限、spawn失败零I/O、错误/unwind等待全部worker
及缺peer不悬挂均覆盖。Local发布接线和默认策略/性能裁决仍待B/C单元；
未将共通组件成功算作旧期限失败修复或端到端加速。原三项期限失败/历史
慢尾、全L3/N/双原生/HDD仍开放，execution_ready=false；未清盘/上云/
合主线/发布或改用户main .gitignore，原完整产品目标保持。

### 上一默认并发诊断与历史边界

ADR-0474先8e03e824设计、2fb65705实现实例绑定原子快照，仅改测试观测。
局部11Rust与20工具、strict/default/原cross/static通过后一次原默认并发
Retention：202通过/1失败/5ignored。新失败为catch-up进程矩阵Ready准备
原30秒IO_OPERATION_DEADLINE；九次文件同步观测累计29.405371秒，原两项
未复现不关闭。原解析器拒绝故障子进程无返回值同步后，9cd47fcd先补设计、
c5e47d58实现显式终止记录，25工具/同一原迹线离线重放通过；产品未重跑。
本轮去重227通过（14新/213相关），另1失败，完整相关L2仍未通过；root
编译877/ignored/内部矩阵场景不加数。见[最新并发诊断与优化边界](RETENTION_CONCURRENT_SYNC_DIAGNOSTIC.md)。
原失败、新30秒失败、全L3/N/双原生/物理HDD仍开放，execution_ready=false。
下一步先设计有界共通同步屏障/合批优化，再按耐久和原累计预算验证实施，
不删同步/放宽期限/默认并发/挑绿。未专门清盘/上云/合主线/发布或改用户main。

### 上一Go/Java追平单元与历史边界

ADR-0473先98801c37设计/旧surface反例，ef921a4a实施Go/Java七helper，
def99a89完整模块受测、becbaba4仅修实际health观察身份。1045不同合同
（203新/842相关）：Go272叶、Java742含四真实TLS、工具25及六普通daemon
链通过，见[最新验证](RETENTION_GO_JAVA_CATCH_UP_VERIFICATION.md)及
[使用](RETENTION_GO_JAVA_CATCH_UP.md)。完整原prepare保存恢复/显式CAS/
精确u64、finite lease/原累计预算、跨语言suffix/消费/刷新/取消、TERM后
旧session404及普通原key/完整初始参数确认已验证。原GCC/ARM cross、
strict/default/架构/正式文档通过，未重复其他SDK/未变Engine原生矩阵。
Go live skip1/无测试cmd包不计，root编译874不是执行，closed26实际六链。
五SDK/MCP本组七入口现接齐，原native两期限失败/历史慢尾根因、稳定全26/
全SDK/workspace/production L3及全部N/双原生/物理HDD仍开放；未合主线/
发布，execution_ready=false。未上云/专门清盘/改用户main .gitignore，
原完整生产目标不缩减，下一步推进未关闭原生失败与稳定批次集成。

### 上一Python/TypeScript追平单元与历史边界

ADR-0472按ae53f177先设计、1a59eb75旧Python同步/异步与TS surface反例，
37f37428实施七helper，b2543a86仅修坏响应序列化夹具，a913b8ec增加实际
语言消费者。431不同合同（51新/380相关）：Python323、TS80、工具24及
新旧四普通daemon进程链通过；完整语言strict/可复现包/离线安装、root
strict/default/原cross/static通过，见[最新验证](RETENTION_LANGUAGE_CATCH_UP_VERIFICATION.md)
及[使用](RETENTION_LANGUAGE_CATCH_UP.md)。原有限期限/累计预算、精确int/
bigint/闭合输入、await前快照、跨客户端suffix及prepared消费、刷新/取消、
TERM后旧session404/普通原key完整参数确认及审计不重放已验证。
两live skip不计、编译873不当执行，closed inventory25本轮实际4项。
Go/Java追平、原两期限失败/历史慢尾、稳定全25/全SDK/workspace/production
L3和原全部N/双原生/HDD仍开放；未合主线或发布，execution_ready=false。
未专门清盘/上云/修改main用户.gitignore，原完整产品目标不缩减。

### 上一Rust SDK/MCP追平单元与历史边界

ADR-0471按9757fabc先设计、88a4519d两个旧surface失败反例，325b3df9实施
Rust SDK和默认关闭MCP追平七入口；最终6da2e97d。181不同合同（18新/
163相关）通过：Client68、MCP84、工具23及新旧六普通产品真实进程链。
支持跨客户端suffix推进/消费、Active刷新/取消、TERM后旧session404与
普通原key/完整初始limits/CAS确认原commit/trace；大整数/闭合schema/
raw重复拒绝/预算/单次调用和错误脱敏已验证，见
[最新验证](RETENTION_CATCH_UP_CLIENT_VERIFICATION.md)及
[使用](RETENTION_CATCH_UP_CLIENT.md)。strict/default/原cross/static通过；
SDK soft skip1/MCP ignored1/root仅编译872不计，closed inventory24本轮
只实际执行6项。Python/TS/Go/Java追平、原两条期限失败及历史paged慢尾
根因、稳定全24/全SDK/workspace/production L3和原全部N、双原生/HDD仍
开放；未合主线/发布，execution_ready=false。未专门清盘/上云/修改main
用户.gitignore，原完整生产目标不缩减。

### 上一HTTP追平及诊断单元与历史边界

ADR-0468按a06613e4先设计及真实七路404反例，ad2ce5fb实施，最终e8ca600e
显式化等价授权签名。HTTP已真正持有跨请求候选，实现prepare/status/advance、
prepared激活/回滚、Active刷新和等待实际所有权释放的取消；原期限/累计
预算不续期、不补额。380不同合同通过（25新/355相关），**另1项关联构建
期限回归失败开放，完整相关L2未通过**。HTTP91、DTO34、工具22、恢复/
backup/回收、当前普通daemon新旧四E2E及strict/default/原cross/static通过，
新HTTP40 WAL与相关native40/66/66场内部矩阵通过但不重复加数；见
[最新验证与失败](RETENTION_HTTP_CATCH_UP_VERIFICATION.md)及[HTTP用法](RETENTION_HTTP_CATCH_UP.md)。
29 ignored/编译864/L1重复不计，closed inventory23仅实际执行相关4条。
0469已实施测试侧诊断并仅做一次原默认并发组合：195通过/1失败/5ignored，
原prepared期限失败本轮未复现，另一个既有持久化构建在原10秒下的publish-open
返回PAGED_RETENTION_BUILD_CLEANUP，约11.82秒时原期限已尽；两条失败分别
保持开放，不能由未复现关闭根因，见[当前诊断](RETENTION_PREPARED_DEADLINE_DIAGNOSTIC.md)。
0470进一步实现仅开关启用的八槽墙钟关联，复用严格同步解析器；23不同
专项合同通过（10新/13相关）、strict/default/原cross/static通过。精确
用例一次实际诊断通过，publish-open约169.56毫秒，13次同步重叠140.553
毫秒；未复现原11.82秒失败，不能据此关闭根因或删除同步，见
[最新同步诊断](RETENTION_PUBLISH_SYNC_DIAGNOSTIC.md)。生产代码未改，复用
未变HTTP/E2E专项；不放宽期限/默认并发/资源帽或反复挑绿。当轮五SDK/MCP追平、
原paged慢尾根因、稳定全23/production/全SDK L3、全部N与双原生/HDD仍开放；
未合主线/发布，execution_ready=false。未专门清盘/上云/改main用户.gitignore。

### 上一原生追平单元与历史边界

ADR-0467按e2a30aae先设计及旧公共surface反例，ca8291c9实施，最终
b2dcdbb0补齐边界并实际验证。公开原生catch-up现在持有真实实例/读lease/
共享昂贵permit与累计预算，支持Ready/Active/Retired、同head零重复扫描/
I/O、suffix推进、直接激活/回滚以及不写WAL的已认证Active刷新。
去重339不同合同（30新/309相关），含新40场WAL、66场真实进程中断及
原cold66场，现有HTTP与恢复/备份/回收直接消费者均实际回归；当前源码
重建普通daemon三相关E2E、strict/default/原cross/static通过，见
[最新验证](RETENTION_NATIVE_CATCH_UP_VERIFICATION.md)与
[用法](RETENTION_NATIVE_CATCH_UP.md)。28个ignored不计、编译843不等于
执行843，closed inventory22本轮只运行相关3条。HTTP跨请求有界拥有/
取消及五SDK/MCP追平入口、原慢尾根因、稳定全22/production/全SDK L3、
全部N和双原生/物理HDD仍开放；未合主线/发布，execution_ready=false。
未专门清盘/上云/修改main用户.gitignore。

### 上一Go/Java单元与历史边界

ADR-0466按d96be119先设计及旧Go/Java surface缺失反例，11876b3c实施，
f0ff7e9a仅修测试夹具，最终f700d709实际验证。Go/Java三helper、完整规范
参数持久化、私有快照/不可变值及跨客户端原key/TERM重放已专项交付：
去重839不同合同（102新/737相关），Go223/Java590/tool21与新旧五条实际
普通daemon链，vet/race/release8/TLS/root strict/default/原cross/static通过，
见[最新验证](RETENTION_GO_JAVA_RECLAMATION_VERIFICATION.md)。失败日志保留，
Go live跳过1不计。三个helper现覆盖五SDK/MCP，closed inventory22只运行
相关5项，不冒充完整管理面/全产品认证。独立公开catch-up、原慢尾根因、
稳定全22/production/全SDK L3及全部N、双原生/物理HDD仍开放；未合主线/
发布，execution_ready=false。未专门清盘/上云/修改main用户.gitignore。

### 上一Python/TypeScript单元与历史边界

ADR-0465按686ea0be先设计/852db9af旧三客户端surface缺失反例，6cc2ccc8
实施Python sync/async及TypeScript规划/回收/Failed废弃与完整请求持久化；
最终受测0de7352d。去重378不同合同（49新/329相关）通过：Python283/
TS71/tool20及新旧四条实际普通daemon链；strict/default/原cross/static、
可复现包与离线安装通过，见[最新验证](RETENTION_LANGUAGE_RECLAMATION_VERIFICATION.md)。
夹具/类型/lint/原型和身份收集失败保留，两项live跳过不计。closed inventory
当轮21、本轮实际4项；0466后续补Go/Java及inventory22。独立公开catch-up、
原慢尾根因、最新production/L3及全部N仍开放；未合主线/发布，execution_ready=false。
未专门清盘/上云/修改main用户.gitignore。

### 上一Rust SDK/MCP单元与历史边界

ADR-0464按61ee7e61先设计/51a5eaaf旧SDK编译与MCP注册反例，54bb8380/
08cd0a17实现Rust SDK及默认关闭MCP规划/回收/Failed废弃。c02c5be2/
1179c2c1只修E2E读取身份及并发背压oracle，生产不变。去重161不同合同
（22新/139相关）通过：Client60/MCP77/tool19及新旧五条普通产品真实链；
strict/default/原cross/static通过，见[最新验证](RETENTION_RECLAMATION_CLIENT_VERIFICATION.md)。
E0283、沙箱EPERM及首并发oracle失败均保留，soft skip1/ignored1不计。
当轮closed process inventory为20，完整20项未在该轮运行。Python/TS后续0465、Go/Java后续0466已接；
独立catch-up、原慢尾根因、最新production/L3与全部N仍开放；未合主线/
发布，execution_ready=false。未专门清盘/上云/修改main用户.gitignore。

### 上一HTTP规划及终态单元与历史边界

ADR-0463按108c7df5先设计/72229f11真实三路由404反例，f557f332实现HTTP
规划/显式回收/Failed废弃。661e82ea只修正测试私有引用边界，共通真实pin/
readonly重开，不扩大生产可见性；最终冻结137不同case（18新/119相关）
通过，含实际普通daemon新生命周期TERM重放及原build/switch/scrub四HTTP。
strict/default/原ARM64 cross/static通过，见[最新验证](RETENTION_HTTP_RECLAMATION_VERIFICATION.md)。
旧404/编译失败留存，1ignored不计；closed inventory现19，全19仍待稳定L3。
五SDK/MCP新helper、独立catch-up、原慢尾根因、最新production/L3及全部N
仍开放；未合主线/发布，execution_ready=false。未专门清盘/上云/改变main用户.gitignore。

### 上一原生只读规划单元与历史边界

ADR-0462按e21143f2先设计/8cdf1568旧公共surface反例，实施42d724e7/
2d06323e/56c915ee，交付原生有界只读reclaim-plan及共通物理探测SPI。
最终源码冻结L1/L2去重698不同case（17新/681相关）通过，含真正独立pin、
释放/TERM/KILL、只读副本、head/revision交错与普通daemon三HTTP；strict/
default/原ARM64 cross/static通过，见[最新验证](RETENTION_RECLAMATION_PLAN_VERIFICATION.md)。
原分页夹具失败留存，25样本/原building16帽不变，14ignored不计；共通锁
消费者实际重新验收，没有以旧成功代替。plan/回收/废弃HTTP三入口及五SDK/
MCP、独立catch-up、原慢尾根因、完整18项L3/production及全部N仍开放；
未合主线/发布，execution_ready=false。未专门清盘/上云/改变main用户.gitignore。

### 上一原生显式终态单元与历史边界

ADR-0461按2ec0a0f6先设计/9433852d旧公共surface编译反例，8194ff8b实现
原生显式Retired回收及Failed废弃，08985ceb完成边界，15e0772f仅修正测试
feature接线。去重292不同合同（16新/276相关）通过，含新入口40场WAL
故障/60场独立进程恢复及普通daemon三HTTP直接消费者；strict/default/
原ARM64 cross/static通过，见[最新验证](RETENTION_NATIVE_TERMINAL_VERIFICATION.md)。
原默认编译、清单输入及沙箱bind失败留存，按影响仅续未完成检查/进程，
7项ignored不计。只读reclaim-plan、HTTP/五SDK/MCP回收/废弃、独立catch-up、
原paged慢尾根因、完整18项L3/production及全部N仍开放；未合主线/发布，
execution_ready=false。未专门清盘/上云/改变main用户.gitignore。

### 上一类型化I/O单元与历史边界

ADR-0460按0596c33f先设计/83512136六个真实旧边界反例，实现bb0662a4/e8403198，
最终d2df93df仅移动两个cfg(test)模块。六处统一共通I/O mapper，保留内嵌
code/message/retryable及OS容量/瞬态分类。去重304不同合同通过（8新/296相关）：
paged122/runtime30/control78/HTTP53/common1/governor17及普通daemon三HTTP
进程；strict/default/原ARM64 cross/static通过，见[最新验证](PAGED_TYPED_IO_ERRORS_VERIFICATION.md)。
Clippy模块顺序及沙箱bind失败保留，按影响续跑而非重启全部链；ignored3及
未执行15条进程不计。原两个paged慢尾根因、公开catch-up/reclaim、完整18项
L3/production及全部N仍开放；未合主线/发布，execution_ready=false。

### 上一原并发阶段诊断与历史边界

ADR-0459按0cb92be7先设计/e545dbf7补测试侧阶段观测和严格trace工具；原默认
并发paged116/0失败/0ignored、工具8通过，strict/default/原cross/static通过，
见[诊断裁决](adr/0459-paged-deadline-concurrent-stage-diagnostic.md)。641对并发
unfinished/resumed全部关联；两原失败本次未重现，不关闭旧30秒/1秒慢尾根因。
原清单格式runner失败保留，后续仅续未执行阶段。另发现resident到期返回
ARTIFACT_WRITE及六处flatten类型化I/O错误边界，已由0460续设计/反例/修复；该轮
没有生产改动，不以124项诊断当修复验收或新性能认证，execution_ready=false。

### 最近Go与Java scrub交付与边界

ADR-0458按6ac30d90先设计/2fb9f5a2旧接口反例，8e1efa36实现Go与Java fresh
scrub。735不同合同通过（139新/596相关）：Go184、Java529、工具17及实际
普通daemon五进程；Go父test/race重复、未配置live跳过1不计。vet/race、严格
Java8/major52/TLS、root strict/default/原ARM64 cross/static通过，见
[最新验证](RETENTION_GO_JAVA_SCRUB_VERIFICATION.md)。构建/沙箱/夹具失败均保留；
仅修正测试夹具，未放宽产品预算或期限。inventory17扩18，完整18仍待L3。
五SDK/MCP scrub专项接线已齐全；公开独立catch-up/reclaim、原两个paged期限
组合失败/历史慢尾、新完整production/L3及全部N仍开放；未合主线/未发布，
execution_ready=false。未专门清盘/上云/改main用户.gitignore。

### 上一Python与TypeScript scrub单元与历史边界

ADR-0457按27165a44先设计/c299bc56旧接口反例，7b3d6d46实现Python sync/
async与TypeScript fresh scrub，最终49accb28仅修复保存报告的测试原型比较。
327不同合同通过（28新/299相关）：Python247、TS60、工具16及普通daemon
四进程；两项未配置live跳过不计。严格类型/可复现制品/strict/default/原
cross/static通过，见[最新验证](RETENTION_LANGUAGE_SCRUB_VERIFICATION.md)。
沙箱/cwd/原型夹具失败保留，原生产代码与程序摘要核验后按影响续跑，不
重复全模块。inventory16扩为17，完整17项组合尚待L3。Go/Java新scrub、
独立公开catch-up/reclaim、原两个paged期限组合失败/历史慢尾、新完整
production/L3及全部N仍开放；未合主线/未发布，execution_ready=false。
未专门清盘/上云/改main用户.gitignore。

### 上一Rust SDK与MCP scrub单元与历史边界

ADR-0456按db3a0d73先设计、5c464e6b旧工具反例后，以cc9b8c94实现Rust SDK/
默认关闭MCP显式scrub，共通精确资源限额与schema供switch复用。最终同源码
137不同合同通过（17新/120相关）：SDK48、MCP69、工具15及正常daemon/MCP
新旧五进程；strict/default/原cross/static通过，见[最新验证](RETENTION_SCRUB_CLIENT_VERIFICATION.md)。
live-service未配地址及独立性能ignored明确不计，inventory15扩为16，但完整
16项组合尚待L3。Python/TS/Go/Java新scrub、独立公开catch-up/reclaim、原
两个paged期限组合失败/历史慢尾、新production/L3及全部N仍开放。
未合主线/未发布，execution_ready=false；未专门清盘/上云/改main用户.gitignore。

### 上一HTTP scrub单元与历史边界

ADR-0455按f2e4b172/9b1d329d先设计、真实旧Router404反例后，以6b570dc0
实现显式HTTP scrub，16b0d4d2/edb9678d修正编译接线及metadata观测夹具。
最终edb9678d去重113不同合同通过（12新/101相关）：默认并发API56、原生17、
DTO21、工具14及实际普通daemon新旧五HTTP/TERM；strict/default/OpenAPI/
static/原cross通过，见[最新验证](RETENTION_HTTP_SCRUB_VERIFICATION.md)。
HTTP单元L1/L2通过，常规closed inventory14扩为15，完整15项组合尚待L3。
0453原组合两项期限失败仍开放；0454原参数syscall诊断两项通过不冲销失败。
五SDK/MCP新scrub、独立公开catch-up/reclaim、历史慢尾、新production/L3及
全部N仍开放。未合主线/未发布，execution_ready=false；未专门清盘/上云/
改main用户.gitignore。

### 上一原生scrub单元与历史边界

ADR-0453按077238d4先设计，9ec92ba2实现模块化原生FullArtifact scrub，
29213b43补父费生命周期/尾字节损坏/Reclaimed拒绝，3f752559等价修正测试
Clippy。21新增合同（DTO4、原生17）全部通过；精确去重435通过/2失败/10忽略，
原Engine控制默认并发78及runtime29、真实旧HTTP四项、strict/default/static/
原cross通过，见[最新验证](RETENTION_GENERATION_SCRUB_VERIFICATION.md)。
相关paged两项原期限失败仍开放，因此完整L2不通过；续跑clean检查的本runner
Python缓存已移入证据，末态身份核验通过，原exit1保留，不重跑产品冒充通过。
新能力限定不可变base，不写WAL/安装/修复/清fence；HTTP/五SDK/MCP scrub、
独立公开catch-up/reclaim、历史慢尾、新production/L3及全部N仍开放。
未合主线/未发布，execution_ready=false；未专门清盘/上云/改main用户.gitignore。

### 上一常规客户端门禁单元与历史边界

ADR-0452按ff087255先设计并取得工具/入口缺失反例，b18ab668首轮14项dev
组合通过但服务误带测试features；6deeb054补设计/配置失败反例，最终2f8edda4
改用正常daemon/MCP特性并核实实际Cargo profile。最终39不同合同通过：工具25、
真实HTTP四项/Rust SDK-MCP三项/Python-TS三项/Go-Java四项；已接verify.sh与
CI双原生quality各一次。末handle3876于09:36:04 UTC终态0，详见
[最新组合验证](RETENTION_CONTROL_CLIENT_GATE_VERIFICATION.md)。未改生产源码/依赖/
格式/限额；原特性缺陷和历史慢尾保留。常规门禁已交付，production分支/完整
稳定批次L3/远程双原生仍未验收；独立公开catch-up/scrub/reclaim及全部N开放。
未合主线/未发布，execution_ready=false；未清盘/上云/改main用户.gitignore。

### 上一Go/Java切换单元与历史边界

ADR-0451按7f397eb1先设计/旧公共surface反例，08bc09f8实现Go/Java切换；
a60a194d先补请求持久化设计并取得丢CAS反例，最终cefa4dce。580不同用例
通过（183新/397相关）：Go176、Java400、真实switch/write/read/core四进程链；
Go vet/race、严格Java8编译、真实TLS、root strict/default/static/原cross通过。
末handle50807于09:15:09 UTC终态0，见[最新专项](RETENTION_GO_JAVA_SWITCH_VERIFICATION.md)。
五SDK/MCP的register/build/fail/activate/rollback均已专项交付；常规Retention
进程组合门禁尚待接入，稳定批次L3仍待验收。独立公开catch-up/scrub/reclaim、
历史慢尾/长稳预检、新production与全部N仍开放；未合主线/未发布，
execution_ready=false。未清盘/上云/改main用户.gitignore；cross非双原生/HDD。

### 上一Python/TypeScript切换单元与历史边界

ADR-0450按b9285348先设计并取得旧公共surface两反例，454d0e99实现Python
同步/异步及TypeScript显式activate/rollback；组件受测44ef5f79，最终实际组合
1064d647。284不同用例通过（52新/232相关）：Python229、TS52、真实语言
switch/write/read三进程链；严格类型/可复现包/离线安装/root strict/default/
static/原cross通过。末handle86910于08:48:04 UTC终态0，见[最新专项](RETENTION_LANGUAGE_SWITCH_VERIFICATION.md)。
地址/精确编码/对象原型/类型夹具、沙箱Node、最小权限403及runner路径失败均
保留；只补受影响阶段，不叠加L1子集或两个未配live。HTTP、Rust/MCP及Python/
TS切换已专项交付，Go/Java仍待接线；独立公开catch-up/scrub/reclaim、历史
慢尾/长稳预检、新L3/production与全部N仍开放。未合主线/未发布，
execution_ready=false；未清盘/上云/改main用户.gitignore，交叉不替代双原生/HDD。

### 上一Rust/MCP切换单元与历史边界

ADR-0449按9b9840d8先设计，4b45a578旧MCP工具反例，53321192实现Rust SDK/
显式MCP activate/rollback、共通闭合schema及原始JSON严格预解码。最终ffd7a556
修正测试检查器的端点缓存合同；109不同用例通过（22新/87相关）：SDK41、
MCP61、诊断4及真实switch/write/read三进程链。strict/default/static/原cross
通过，末handle63510于07:51:31 UTC终态0，见[最新专项](RETENTION_SWITCH_CLIENT_VERIFICATION.md)。
原反例/编译/精确字节夹具/沙箱bind/错误测试合同及现场均保留；未变模块按
差异/程序/归档复用，不重复计数，未配live及N ignored不计。HTTP与Rust SDK/
MCP切换已专项交付，Python/TS/Go/Java切换尚未接线；独立公开catch-up/scrub/
reclaim、历史慢尾/长稳预检、新L3/production及全部N仍开放。未合主线/未发布，
execution_ready=false；未清盘/上云/改main用户.gitignore，cross不是原生双架构/
HDD认证，不据单次通过关闭历史超时根因。

### 上一HTTP切换单元与历史边界

ADR-0448按ddbef03c先设计，e806f851取得旧公开切换路由404授权反例，
15767022实现HTTP activate/rollback、严格显式CAS body及共通有限failure内核。
71不同用例通过（16新/55相关）：DTO17、默认并发API45、原生直接消费者5、
真实daemon switch/write/build/read四项E2E。strict/default/static/原cross通过；
handle58506持久终态06:43:40 UTC exit0，见[该轮专项](RETENTION_HTTP_SWITCH_VERIFICATION.md)。
两代切换/回滚、审计、TERM原收据、队列绝对期限、abort持费及真实WAL异常已
专项验证；11 ignored不计。HTTP切换已交付，五SDK/MCP切换helper尚未接线；
独立公开catch-up/scrub/reclaim、长稳预检/历史慢尾、新L3/production与全部N
仍开放。未合主线/未发布，execution_ready=false；未清盘/上云/改main用户
.gitignore，cross不替代原生ARM64/HDD，不据单次成功关闭历史超时根因。

### 上一控制面单元与历史边界

ADR-0447按9865eabf先设计，9124e0f6取得真实同步handler阻塞反例，084bfe0c
实现共通blocking dispatch及register/fail接线，0a6db822补抽取引用/夹具；
392a0ece先补真实WAL异常验证设计、9bd2309e实施，最终81c4f5d4修正准备
metrics自身I/O的baseline。41不同用例通过（14新/27相关）：testkit5、默认
并发API33及实际daemon write/build/read三项原期限E2E。strict/default/static/
原cross通过，末handle92534于04:19:16 UTC终态0。当前相关HTTP已通过，但
不能据单次成功关闭0446历史慢同步/超时根因；原编译/夹具/HTTP失败均保留，
详见[该轮专项](RETENTION_HTTP_DISPATCH_VERIFICATION.md)。本单元L1/L2完成，
未合主线/未发布，execution_ready=false；新切换HTTP/SDK/MCP、独立公开
catch-up/scrub/reclaim、长稳窗口/历史慢尾、新L3/production及全部N仍开放。
未专门清盘/上云/改main用户.gitignore；交叉编译不替代原生ARM64/HDD。

### 上一算法批次及历史边界

ADR-0446按488abf87先设计，13064c22实现共通有界驻留排序，54bf5a43固定槽位
预分配；58d1b84f先补恢复矩阵设计、28ab9fd3扩展resident/真实multi-run两支，
最终a51a92a7受测。342不同用例有通过证据（12新/330相关）；原默认并发root
132通过/0失败/4忽略，含99实际进程与60 WAL嵌套场景，原0445的7项本次
通过但历史间歇仍保留。同期HTTP build触发原5秒超时、write返回408，该轮
不可集成；后续0447当前三项HTTP通过，仍未发布。相同完整用例同步225→197、无sort
目录；虚拟盘同步时间反而更长，不宣称正式时延加速。详细身份、分段复用、
原夹具2失败/错误过滤器0项及该轮HTTP失败见[算法验证](RETENTION_RESIDENT_SORT_VERIFICATION.md)。
strict/default/static/原cross通过，非原生ARM64/HDD认证；未专门清盘/上云/
改main用户.gitignore。其余原始功能、新L3/production与全部N仍开放。

ADR-0445按ba30811b先设计，88d71bce实现原生activate/rollback及线性前缀证明；
a663cebd先细化不透明安装证书、提交锁外析构与66进程场景，9132cebd加固，
c74422f5为最终受测生产源码。193不同用例有通过证据（26新/167相关），含
66真实Exit/TERM/KILL与40 WAL错误/异常场景（嵌套不重复累加）；原HTTP两项
真实daemon、strict/default/static及原cross通过。该轮较大默认并发L2为123通过/
7失败/4忽略，原生隔离通过不关闭该组合或历史间歇根因；详见
[该轮验证及失败](RETENTION_NATIVE_SWITCH_VERIFICATION.md)。当前最新组合见0446；不能合主线/发布，
execution_ready=false。新切换HTTP/SDK/MCP、独立公开catch-up/scrub/reclaim、
新L3/production与全部N仍开放；未专门清盘/上云/改main用户.gitignore。

ADR-0443/0444 Go/Java三项管理写及Java模块化单次传输专项L1/L2通过。
da1dfe83先设计、998f3ba3实施；旧真实两SDK消费POST后各重发两次，Go清除
GetBody修复。Java固定长度streaming丢失401的原L2失败保留；1621e1e0先
设计SPI/HTTP1/deadline/socket分层再实施。7b78ad47先补TLS取消设计，
cbb5b79a取得原raw未关闭与真实TLS阻塞写失败，65e17d93先终止TCP最终修复。
Go100、Java294、真实进程3，共397不同有效用例（235新/162相关）；原Java
main另外通过不臆造内部计数，Go live1跳过不计。严格Java8编译/84个class52、
Go vet/race、实际管理权限/进展/审计/原收据TERM重放、原读及Java core持久
读回通过；Rust strict/default/static/原cross绑定未变源码复用。末handle58700
于01:39:07 UTC终态0，见[专项验证](RETENTION_NATIVE_MANAGEMENT_VERIFICATION.md)。
最低原生运行时、新传输完整安全/并发/资源/性能矩阵、其余生命周期、长稳
预检/历史间歇根因、新L3/production及全部N仍开放；未合主线/未发布，
execution_ready=false。未专门清盘/上云/改main用户.gitignore。

ADR-0442按117b0c24先设计，87ec519a实现Python sync/async与TypeScript三项
管理helper/原options/精确整数/有界原收据/独立进展及共通编码端口。7a358a5e
关闭None generation错误发网；4f4c7c02先补巨整数timeout设计/六项真实失败，
96977cc4先范围后finite修复。Python194、TS36、新旧实际语言进程2项，共232
不同用例有效通过（95新增/137相关），两项无地址live跳过不计。原反例/类型/
lint/cwd失败保留，只补受影响与未执行阶段；新写E2E权限/物理失败进展/九
提交审计/Failed后原Ready/TERM重放/离线verify通过。双构建可复现包/离线安装、
strict/static/原cross通过，末handle56696于23:38:25 UTC（10月9日）终态0，
见[语言管理写验证](RETENTION_LANGUAGE_MANAGEMENT_VERIFICATION.md)。
Rust SDK/MCP及Python sync/async/TypeScript的register/build/fail已专项交付；
Go/Java后续0443/0444专项通过，其余生命周期、长稳预检/历史间歇根因、新L3/production及
全部N仍开放。未合主线/未发布，execution_ready=false；未专门清盘/上云/
改main用户.gitignore，cross不替代原生ARM64或物理HDD。

### 历史推进记录

下面保留各次验收当时的状态；当前状态以上述最新摘要及矩阵为准，不回写旧失败。

ADR-0441按18f7e859先设计，aa3c3ac3取得真实MCP旧工具未开放反例，ae3f2362
实现Rust typed register/build/fail与默认off MCP管理写、精确u64/原options/
有限原收据/独立进展、共通decimal和新旧错误结果限额。93a159a8补真实交叉
调用，e1309cd4仅修测试strict初始化；20新/64相关共84不同用例有效成功，
含实际SDK/MCP→daemon两代权限/物理失败进展/审计/Failed后原Ready/TERM重放。
旧live_service未配地址直接return及1项性能ignored明确不算覆盖。原帧夹具、
沙箱bind及strict失败保留；末handle45413于14:25:10 UTC终态0，strict/static/
原cross通过，见[管理客户端验证](RETENTION_MANAGEMENT_CLIENT_VERIFICATION.md)。
Rust SDK/MCP三项管理写已专项交付；Python sync/async、TypeScript、Go、Java
管理helper、其余生命周期、长稳预检/历史间歇根因、新L3/production及全部N
仍开放。未合主线/未发布，execution_ready=false；未清盘/上云/改main用户.gitignore。

ADR-0440按0c1f298e先设计并取得真实HTTP旧路由404反例，09640670实施
有界blocking build→Ready、原父费排队/断连所有权及有限预付物理失败进展，
并拆分接近3000行的api.rs。最终受测ec0bb1b9：12新/89相关共101不同用例
成功，含真实daemon HTTP/审计/Failed后原收据/TERM重启、实际队列期限零I/O、
abort持费、WAL错误/unwind与strict/static/原cross。末handle77631于13:42:50 UTC
终态0，编译夹具及沙箱bind失败均保留，见[HTTP构建验证](RETENTION_HTTP_BUILD_VERIFICATION.md)。
HTTP register/fail/build已专项交付；五SDK/MCP管理写和其余生命周期、长稳
窗口预检、原间歇根因、新L3/production及全部N仍开放。未合主线/未发布，
execution_ready=false；未清盘/上云/改main用户.gitignore。

ADR-0439按53caa14a先设计并取得真实零I/O反例失败，bd41c29d实施共通
ensure_candidates、可选source预检及实际Engine/runtime接线；源预算耗尽时
不再先做工作区I/O，41次metadata及136字节额外I/O降为0，不取消任何必要
sync/原scan收费。5新增/209相关共214不同用例成功；当前候选原默认并发
runtime29及原Ready20/33/3矩阵、strict/static/原cross通过。末handle28906
于13:04:15 UTC终态0，见[预检验证](RETENTION_REPLAY_PREFLIGHT_VERIFICATION.md)。
关闭确定的额外I/O反例，不从一次新候选通过推断所有历史间歇根因已消失。
HTTP build/其余生命周期/五SDK/MCP写、长稳预检、原间歇根因和新L3/production/
全部N仍开放；未合主线，execution_ready=false；未清盘/上云/改main用户.gitignore。

ADR-0438按0abb7e83/6113598d先设计，6589f157实现原生固定源build→Ready，
ed821f74拆分物理恢复与重建阶段，016587df补精准边界/公开DTO导出。22新增
具名测试通过，含WAL20/真实进程33/Storage prepare后到期3场景；其余172相关
回归通过，runtime默认并发28通过/1项原10秒期限失败。原失败、夹具失配和
所有终态保留，旧/新隔离2.94/2.78秒通过仅诊断、不关闭根因；strict/static/
原cross通过，末handle42732于12:43:39 UTC终态0不覆盖handle81467的exit101，
见[原生Ready验证](RETENTION_BUILD_READY_VERIFICATION.md)。关闭0436精准prepare
交错及原生Ready20/33矩阵缺口；当时L2失败保留，后续0439当前受影响L2通过，HTTP build及其余生命周期/
五SDK/MCP写、长稳预检、原间歇根因和L3/production/全部N仍开放。未合主线，
execution_ready=false；未专门清盘或上云，main用户.gitignore保持原样。

ADR-0437按9797fba5先设计，eef8ce68真实并发重开反例失败后，b3cc7938实现
每DB共享非排队昂贵permit、Active重开及error/unwind安全attempt清理；
30825884只追加测试。14新增/151相关共165不同用例有效成功，真实分页制品
重验Err/panic、旧handle保留和held permit期间业务delta/reaper通过；
strict/static/原cross通过，行为链handle12641于11:53:59 UTC终态0，
仅身份补录handle25614于11:55:09终态0，见[验证](RETENTION_OPERATION_ADMISSION_VERIFICATION.md)。
本单元当时只接入Active重开；后续0438已接原生build/Ready，其默认并发失败及其余生命周期/
五SDK/MCP写、长稳预检、原间歇根因和L3/production/全部N仍开放；未合主线，
execution_ready=false。未专门清盘或使用云服务器。

ADR-0436按313bf88a/96f95de0先设计，f516a8c6真实公开登记405反例失败后，
fa4acb6e实现Rust/HTTP register/fail、可扩展规范选项SPI、父费收据、管理身份、
短try-commit gate及原幂等/审计/期限/WAL接线。新增32/相关261共293不同用例
有效成功，含实际daemon HTTP写/audit/TERM重启、checkpoint/backup、完整WAL
frame不确定结果重放和慢body期限；strict/static/原cross通过。编译/夹具/沙箱
失败均保留，仅精确补验及续跑，生产逻辑未为旧期望放宽。末handle9758于
11:27:42 UTC终态0，见[登记/失败验证](RETENTION_REGISTRATION_FAILURE_VERIFICATION.md)。
两公开写基础已接通；后续0438补齐精准Storage prepare后交错及原生Ready矩阵，HTTP build、
其余写生命周期及五SDK/MCP写、长稳窗口预检、原间歇根因和L3/production/全部N
仍开放，未合主线，execution_ready=false。未专门清盘或使用云服务器。

ADR-0435按1e49f02e先设计，72a1e014真实越界登记反例失败后，以15fe0dad
实现历史/live/Building/config四项有限硬限制、WAL前O(1)准入、policy绑定及
恢复终态seal、daemon配置/metrics。新增21和相关128共149不同用例有效成功，
含真实WAL前零耐久副作用、重启/verify/checkpoint/backup及实际daemon verify。
实进程原LOCK oracle失败保留；4efa6b5d先补设计，b20519d2严格独立证明父/
child PID后比较其余全部文件，生产逻辑未改。strict/static/原cross通过，最后
handle40993于10:31:54 UTC终态0，见[验证](RETENTION_CATALOG_LIMITS_VERIFICATION.md)。
目录数量/config策略已专项交付；公开全部写生命周期、长稳窗口预检、完整Ready
进程矩阵、原间歇根因、L3/production及全部N仍开放，未合主线，execution_ready=false。

ADR-0434按5bbcec3a先设计，d2d2e763真实八文件重试反例失败后，以4a743085
实施可选exact-seed独占claim/共享安全Manifest parser及Runtime显式隔离、原源
重建。新增18及相关408共426不同用例取得有效成功，含35个物理Error/panic/
exit/TERM/KILL场景、实际Engine Building/原head冻结/Ready WAL/重启与backup。
strict/static/原cross通过，末handle23793于10:02:29 UTC终态0，见[恢复验证](RETENTION_INTERRUPTED_PUBLICATION_VERIFICATION.md)。
Local原172通过/1旧超时计量oracle失败保留，328e438a先设计后67c7ff2d仅修
期望计数+1，精确补验并续跑未执行项，不重跑2048目录门禁或全产品链。
内部恢复不等于公共Ready控制面；历史数量/config、公开写生命周期、完整Ready
进程矩阵、原间歇根因、L3/production及全部N仍开放，未合主线，execution_ready=false。

ADR-0433按5dfb34f3先设计，2b01fce9真实Engine/WAL未收费反例失败后，
469414e0实施StoredRecord历史父费、不可Clone/revision绑定准备对象、WAL前
Register/Ready/Fail准入及startup/verify原父池；共通游标保留元数据至最后owner。
新增17及相关209共226不同用例取得有效成功，含真实Storage/WAL退款、恢复低
Catalog预算与online verify压力、实际当前daemon重启；strict/static/原cross通过。
旧归档程序精确重现4项消费者oracle失配，f19ebfcf先补设计再以9b3d5ae4加强
恢复后联合清单与原位置断言；不改生产启动补偿、故障点/样本/期限/并发。原编译、
真实反例、L2旧失败及沙箱bind失败保留，最后handle88851于09:07:11 UTC终态0，
见[常驻目录验证](RETENTION_RESIDENT_CATALOG_VERIFICATION.md)。历史数量/config
策略、全生命周期/Ready恢复、原间歇根因、完整L3/production及全部N仍开放，
未合主线，execution_ready=false；不以本单元替代全部Engine/RSS治理或生产认证。

ADR-0432按5b2d5b81先设计，9b46ee9d实现Go/Java固定typed list/get/health，
uint64/BigInteger保留u64精度、闭合有界JSON/token及传输层operation cap；
c277b38a只加Java分配前长度预检和SDK反例。Go72叶列项（63新增/9相关）、
Java89具名及实际daemon E2E1共162不同用例获得有效通过，另原Java合同通过；
Go全tests/vet/race、Java8严格编译/全部class major52、root strict/static/
原cross通过。原cwd/沙箱失败保留；末次只补变化范围，不重复Rust/完整Go，
实际handle2427于06:32:32 UTC终态0，见[Go/Java验证](RETENTION_GO_JAVA_VERIFICATION.md)。
三Building实服务、分页/get/health/空filter/403及TERM重启旧token409通过。
五种网络SDK及显式MCP新增读取已专项交付，不是全部语言完整管理面；
完整写生命周期/历史预算/Ready、原间歇根因、新L3/production/双原生/物理HDD/
全部N仍开放，未合主线，execution_ready=false。

ADR-0431按f0d28907先设计，782ed5fe实现Python sync/async与TypeScript有界
typed list/get/health、精确int/bigint、不透明token与闭合逻辑合同；新69
（Python57参数化场景、TS11具名及实际daemon E2E1）和相关68，共137个
不同用例通过，旧live2跳过不计覆盖。两语言完整严格/打包/离线安装通过；
真实三客户端重启旧token409，原环境/cwd/沙箱/unused-import失败保留。
a5a95c11仅删除未使用导入，root strict/static/原cross于04:59:07 UTC
实际handle10209终态0，详见[语言SDK验证](RETENTION_LANGUAGE_SDK_VERIFICATION.md)。
当时新增读取五消费者已专项交付，Go/Java新增读取、全部写生命周期/历史预算/
Ready、原间歇根因、新L3/production及全部N仍开放；未合主线，
execution_ready=false。包README更新后d0140c47双构建/离线安装及已安装包
精确u64读回已于05:06:41 UTC实际handle99222终态0，不重复行为测试。

ADR-0430按67221a80先设计，14dd9ed9接通Rust SDK严格typed list/get/health、
Transport前字节收紧及解析前复核、显式续页；MCP三项管理读取默认关闭、
服务端scope/权限不绕过，u64十进制字符串及不透明续页保护精度。20新增
（含实际Rust Client/MCP进程到daemon、重启旧token拒绝）与44相关，共64
唯一用例通过。strict首次条件写法失败保留；14bd148a只作等价style/测试guard
作用域修正，6项精确重测及两种strict/static/原cross于03:16:52 UTC实际
handle61677终态0，详见[客户端证据](RETENTION_CLIENT_MCP_VERIFICATION.md)。
当时Python sync/async、TypeScript及其他语言新增读取、全部写生命周期/历史预算/
Ready、原间歇性根因、新L3/production及全部N仍开放；未合入主线，
execution_ready=false，不把读取单元通过等同完整原始生产目标完成。

ADR-0429按f094bd75先设计，548432da接通独立control DTO、Engine与HTTP
list/get/health；追加retention.read与真实system scope、主体/policy/context
scoped MAC、解析前限额、try-read及原父池body-last费用，共通JSON原语供
query/control复用。新26（含真实daemon重放/分页/TERM/重启旧token409）与
相关107项通过，两种strict/static/原cross通过；真实handle34404于02:14:33
UTC终态0，见[公开读取验证](RETENTION_PUBLIC_READ_VERIFICATION.md)。首夹具
编译失败及本机沙箱bind拒绝保留；修复仅涉及测试且复用原编译程序续跑。
该轮未含SDK/MCP；Rust/MCP及共享扩展fixture后续ADR-0430专项通过。
Python/TypeScript新增读取、完整写生命周期/历史预算/Ready、新L3及全部N
仍开放，未合入主线，execution_ready=false；不将只读接口等同完整生产实现。

ADR-0428按760eaf31先设计，00ee277d将生命周期/compact metadata下沉逻辑API，
Catalog保留re-export；新增非阻塞紧凑读取、单锁summary/active和带epoch/
revision/filter/after/MAC的可传输续页，恢复原私有游标及全部page边界。
新14/相关94共108项通过、1 child入口ignored，两种strict/static/原cross
于01:36:37 UTC真实终态0，见[读取基础证据](RETENTION_READ_FOUNDATION_VERIFICATION.md)。
没有公开HTTP/SDK/MCP端点，不把实际WAL/Checkpoint消费者称为公开E2E；
专属鉴权、父费用wire、各SDK/MCP仍是下一依赖。历史预算/Ready/完整生命周期、
原间歇性失败及新L3/N仍开放，未合入主线，execution_ready=false。

ADR-0427按f2bbc615先设计，93573ff9旧公共acquire反例真实失败，18a3216e
补齐未入队及交付前过期的timed_out_total，退队与计量分离，共通交付检查
保留原期限/退款/取消/唤醒，不增加成功路径时钟或计数操作。新增8、原
governor102/RecoveryPack21/WAL46共177项通过，9项ignored不计覆盖；两种
strict/static/原cross于01:16:02 UTC真实终态0，见[计量证据](ADMISSION_TIMEOUT_ACCOUNTING_VERIFICATION.md)。
原namespace1ms用例未改，本次通过不抵消原间歇性组合失败，也未证明当时
线程抢占时点。仅准入超时漏计关闭；原1ms/Retired根因、控制/持久清理
与完整L3/N仍开放。未合入主线，execution_ready=false，完整生产目标不变。

ADR-0426按1ff6e36c先设计，1c00c6b4旧真实锁反例失败，3b4ff88c实现后台
已修改树原父费独占保护跨窗口保留、原opened identity纯getter及候选绑定；
namespace仍逐窗释放，未修改busy仍defer，严格oldest合同不变。279f6bbf
Local59/实际Engine14通过；21399966仅移除无调用包装并补两种strict/static/
原cross、新daemon，实际worker1于00:59:20 UTC终态0（2.86秒），见[保护证据](BACKGROUND_MUTATION_PROTECTION_VERIFICATION.md)。
新增6及相关68分别取得有效结果，不拼为全产品L3；编译/真实反例/strict失败
保留，不因lint重跑73项。协作后到reader进入部分删除树的阻塞已关闭；永久
namespace锁、未协作raw修改、退出/取消后的持久逐成员计量及完整控制仍开放。
未合入主线，默认disabled，execution_ready=false；全部原生产目标保持不变。

ADR-0425按4e946059先设计，1e1d9a57真实旧路径反例metadata=24而非26；
2a71fc9f统一普通/绑定隔离的rename前flat扫描，保留原账户/可选期限，删除
唯一checked_tree_bytes调用及树Vec实现。d6d806a5仅修拒绝夹具边界，新增5及
相关48项分阶段通过，实际handle11901于2026-10-08 23:55:07 UTC终态0，
两种strict/static/原cross通过，见[统一清单证据](QUARANTINE_INVENTORY_VERIFICATION.md)。
原类型编译、真实漏计及夹具失败保留；未重跑无关后台/SDK/完整产品链。
旧普通moved_bytes未治理树回退已移除，不代表历史常驻父费、完整公平清理、
公开生命周期、原主线根因或L3/N关闭。未合入主线，execution_ready=false。

ADR-0424按3d1a58ff先设计，d5bf6596接线后台可选SPI/单遍分批/原账户owner、
Engine空rebuild维护及真实daemon串行worker，252e5069修正独立CLI参数身份。
新21及受影响59项分别取得有效结果，最后两项实际daemon E2E经批准本机
loopback于2026-10-08 23:34:10 UTC终态0；四组件两种strict/static/原cross
通过，见[后台专项证据](BACKGROUND_ARTIFACT_PURGE_VERIFICATION.md)及[运维](BACKGROUND_ARTIFACT_PURGE.md)。
失败及跨阶段范围保留，不拼为同一HEAD全产品L3。默认显式关闭；未修改busy
候选延后不挡后续批次；后到协作lease的部分删除阻塞后续见ADR-0426，完整账户
生命周期、持久逐代grace、公开Retention HTTP/SDK/MCP、历史
预算/Ready恢复、原主线根因及新L3/N仍开放。未合入主线，execution_ready=false。

ADR-0423按7582a428先设计，5daa195b实现Send+'static owned sweep SPI、
原父预付操作句柄、原设备/计数器/故障hook共享及纯progress；原store释放
后可跨线程work=1续跑，不新建资源账户或延长sealed scope。9项新增及29项
受影响/实际Engine消费者于19:17:15 UTC终态0，三组件两种strict/static/
原ARM64 cross通过，见[长期句柄证据](OWNED_QUARANTINE_SWEEP_VERIFICATION.md)。
当时没有全workspace/production/N；后续后台长期槽/分批busy延后、全局grace
与实际维护接线以上方ADR-0424为准，不以所有权前提证明全部后台能力完成。
未合入主线，全部原生产目标及
未关闭根因保持不变，execution_ready=false。

ADR-0422按b6adba57先设计，dc3a4981实现Sweep SPI、原父费有限最大堆/
ReadDir及pending续跑、根/候选identity复核和逐窗口锁释放；实际旧sweep
已替换根全量候选Vec/sort与未治理读取，不只是新增未接线工具。首11项
10通过/1历史peak夹具失败保留；5c6801fb仅修测试后原失败/消费者20项、
三组件两种strict/static/原cross于18:44:00 UTC通过。93f009f0仅新增
256项age/name独立oracle，work=1/7/64专项及Local两种strict通过；未重复
原已通过范围，见[根游标证据](QUARANTINE_ROOT_SWEEP_VERIFICATION.md)。
相同limit下32/2048目录原父峰值相同且<1MiB；不是allocator RSS/HDD收益。
长期owned句柄见ADR-0423，后台有限分批/维护接线见ADR-0424；完整账户生命周期、
部分删除后协作lease阻塞见ADR-0426，持久逐代grace、公开
Retention HTTP/SDK/MCP、历史常驻父费、
原主线1ms/Retired并发超时根因、新L3及全部N仍开放，未合入主线，
execution_ready=false；不宣称全局公平purge或全产品生产完成。

ADR-0421按1f301019/9aad89ea先设计，693558fc实现原父费/累计预算的单树
完整校验、后序逐成员治理删除、marker最后及根/父sync；已替换实际Local
sweep删除分支。真实域切换仍删除1成员/5字节反例ee87e38b保留，8e288203
先补绑定设计后f8b5d264修复。db2cbc3b受影响19项（进程父含9场真实
Exit/TERM/KILL）、三组件all-feature strict/static/原cross通过；cdb1906b
仅新增目录打开窗口期限合同，2项及db2实际Local只读1项补缺、三组件
default strict于18:21:39 UTC通过，见[逐成员清理证据](QUARANTINE_TREE_CLEANUP_VERIFICATION.md)。
首夹具、真实反例、格式失败及证据归档纠正均保留；分段成绩不拼成全链。
当时根全量Vec/sort与根游标尚未替换，后续以ADR-0422为准；旧递归fallback、
后台分批接线后续见ADR-0424；完整公平性/公开控制面、新L3及全部N仍开放，未合入主线，
execution_ready=false；不以单树能力证明全局bounded purge。

ADR-0420按cf435c61先设计，03d12110实现共通目录原累计candidate/deadline窗口：
逐尝试扣费、首次EOF收费、零预算/过期零推进、句柄期限不可延长、错误fence。
首runner jq选择器失败保留，复用同源码成功构建后，新8/原目录7/清理6/
staging18/排序namespace5共44项、三包strict和静态于17:31:26 UTC通过，见
[目录窗口证据](DIRECTORY_WINDOW_VERIFICATION.md)。这是原purge前置，当时旧Local
全目录Vec/sort、递归计数/remove_dir_all和Engine调用尚未替换；后续单树实现
以上方ADR-0421/0422为准；后台分批接线见ADR-0424。完整公平性、L3/N未关闭。

ADR-0418按392e8972先设计，b4c07951实现共通borrowed window及两个Catalog
分页。150项通过/4忽略，公开请求Debug的strict失败保留；2fc3871a仅修正
声明后三个crate严格/静态补缺于16:09:29 UTC通过，没有重跑150项，见
[分页基础证据](BORROWED_RECLAMATION_WINDOW_VERIFICATION.md)。
ADR-0419按89ae7840先设计，9b8aac3f接线可写启动/历史Index/空队列维护、
两个域固定upper游标、原父identity费用/累计预算、只读完整分页与budgeted
presence。原编译及五页启动准入失败保留；8d6cbf5f修正后五页5、原屏障5、
启动/请求/维护22、Retention12、制品内存7及strict/静态通过。真实worker
rename unwind反例c27e4264保留，c6e1d21b修复后runtime5/1 child忽略、
公开消费者2、all-feature strict/default23通过；be74c872仅收紧故障helper
cfg，补default strict/静态/原cross于17:03:18 UTC通过，见[全局债务证据](ENGINE_GLOBAL_ARTIFACT_DEBT_VERIFICATION.md)。
已移除恢复路径的全历史Record clone与State锁跨I/O，本功能专项已验证；
不同阶段不拼整链，不宣称全局purge、L3或生产完成。bounded purge、历史
常驻预算、公开生命周期、原主线1ms/Retired并发超时根因及全部N仍开放，
execution_ready=false；仍未合入主线，不继承旧主线完整软件成绩。

以下为前一实际受测候选的证据和未关闭失败，不移记为本轮接线通过。

独立分支按ADR-0417 f35669d6/25909ed1先设计，5c0be914/1586b8b7实现原父
收费、捕获原账户的恢复session与所有quarantine写路径共通双父namespace
协议，3a0da8fc接线Engine Catalog-bound恢复。c63bc314 Local11/原失败2/
消费者31/API44及strict通过；原编译和Local105通过/2失败保留。
234aceaf旧Engine缺失源反例pending=1而非2真实失败，815c319b新5合同及
原batch/完整88场矩阵14通过/1 child忽略，Retention11通过/1期限失败。
同程序精确单项诊断通过不关闭原12项并发组合超时；补缺启动/请求16、
默认18、两种strict/架构/正式文档及原ARM64 cross于15:31:04 UTC通过。
见[恢复会话证据](RECLAMATION_RECOVERY_SESSION_VERIFICATION.md)。未合入主线，
Engine旧全历史clone/State锁跨I/O、Retention全局债务、有界分页续跑与purge、
Ready/控制面、原主线1ms失败、上述并发超时、新L3及全部N仍开放。
不以补缺链0覆盖原失败或宣称全局有界/可集成，execution_ready=false。

独立分支按ADR-0416 e799303a先设计，9b937963接线真实claim/rename/双父sync
故障边界；7fdb574a修正新增夹具后，generic Failed Error/Panic、公共持久
Index Error和Failed子进程Exit/TERM/KILL共84场（5项）、20项直接消费者及
Local模块107项/4忽略、all-feature strict通过。先前9b937963独立读者4场
通过但其余5项夹具失败保留；不是新HEAD一次全88场。default strict既有
soak lint失败经36b5a78f先设计、9783c573零大小构造修复后，3项消费者、
default strict及原ARM64 cross于14:11:47 UTC通过；见[矩阵证据](RECLAMATION_TRANSITION_MATRIX_VERIFICATION.md)。
不重复未受影响库回归，不相加冒充全workspace；仍未合入主线。有界物理
债务账本/双父sync恢复、其他生命周期组合、历史预算、Ready恢复、公开
Retention HTTP/SDK/MCP、新主线L3及全部N仍开放，execution_ready=false。

独立分支按fad94ce2/df936055先设计，83b13ed0实现generic Retention Retired/
Failed及Index回收的WAL前all-or-error绑定claim、有界原父费用集合、借用式
selected Catalog读取、统一绝对期限、canonical排序及精确收据合并。
ef73e544首轮289通过/9忽略及五包strict，原8aeeaf3c读者仍提交反例和后续
零副作用/同key重试/隔离断言已实际通过。55d277bd健康真实分页双Retired/
Active/checkpoint/backup/restore专项通过，但新Storage fence反例仍错误隔离
6,230字节；35f9ae69改用完整is_ready后，51项受影响/补缺消费者、strict及
原ARM64 cross于13:35:48 UTC通过。原两次编译和真实测试失败保留，不相加
冒充新HEAD全workspace；见[整批准入验证](RECLAMATION_BATCH_ADMISSION_VERIFICATION.md)。
尚未合入主线；当时generic批次进程退出/真实隔离fault矩阵尚未执行，后续
有限矩阵以上方最新摘要为准；有界全局债务/历史预算、Ready恢复、公开
Retention HTTP/SDK/MCP和全部N认证仍开放，execution_ready=false。

独立分支按5916906d/8ddea44e先细节设计，再f30af05c实现真实绑定key/
canonical Manifest的exclusive claim、共享Manifest parser、原deadline/
escaped scoped账本及消费不自锁的有界平面隔离inventory。f30af05c模块/
实际消费者374通过/9忽略，strict表达式失败保留；40b9877b仅补充3项
边界和缺失strict/原ARM64 cross于12:35:15 UTC通过，未重复完整回归。
随后8aeeaf3c精确generic Failed混合批次反例于12:48:17 UTC真实失败：
独立逃逸source仍活着却提交seq7。初次反例构建101也保留；当时后续零副作用/
重试/隔离断言未执行、逻辑WAL前接线未完成，feature不得合入或宣称通过。
这是实现前历史证据；后续修复以本页最新摘要为准，见[旧绑定claim与逻辑缺口](BOUND_RECLAMATION_CLAIM_VERIFICATION.md)。

独立feat/retention-runtime-spi按3510499f先设计、5bb883d4实现共通绝对
deadline reader/metadata，b0c679d6修正测试spy类型；实际模块及直接消费者
217通过/10忽略、四模块strict于12:06:20 UTC终态0。首次构建101保留；
单次原程序诊断通过不关闭主线间歇性失败。见[共通期限验证](SHARED_DEADLINE_STREAM_VERIFICATION.md)。
主线48540a1e只更新失败状态文档，以45138a8e无冲突合入feature；本工具
尚未合入主线，不是全产品通过。工具阶段没有实现claim；现在物理Stage1
按上方历史记录通过，generic整批准入随后按ADR-0415实现并专项验证；公开
控制面及完整生产认证仍开放，不把工具/物理SPI证据当作整个生命周期完成。

最新完整软件L3受测ab409263，真实handle7291于11:49:29 UTC终态101。
fmt/architecture/formal/gate-tools/全workspace strict与no-run build通过；
实际执行前缀68 target为1006通过/1失败/29忽略。RecoveryPack namespace
成功路径出现IO_ADMISSION_TIMEOUT，原1毫秒夹具期限保持，根因尚未证明。
后续cross/production/SDK/ABI/MCP/E2E未执行，不算完整通过、不继承旧成绩；
见[本批次实际终态](INTEGRATION_0411_VERIFICATION.md)。独立分支的新claim/
deadline工具不属于此受测源码；公开控制面和全部未关闭生产门禁保持开放。

按bea47efb先行集成计划以753e18a0合入分支b5a4f998。ADR-0408按5fe73630/740aad98先设计，再c68a678f/c21f5519实现共通目录
shared/exclusive物理保护、独立range source真实内存保留和BackupPlan父预算
owner持有。旧逃逸source反例101保留；物理13项、备份7项L1及strict分别通过，
见[共享保护验证](SHARED_ARTIFACT_PROTECTION_VERIFICATION.md)。已合入，模块/
跨进程与实际消费者L2现已完成；双原生及全产品未关闭项不变，不替代逻辑preWAL claim。
按8f937781先设计并66e04d78组合主线收据修复，真实退出/exit/SIGKILL通过；
首轮artifact88/1失败及补充Engine110/1失败保留。ADR-0410修正真实瞬时费用
夹具；ADR-0411按1a0552e1设计、52c4b019实现原父池预付隔离SPI，修复1字节
压力下二次申请清理内存的真实缺口。52c4b019模块/消费者共283通过/5忽略、
strict/原ARM64交叉11:19:31 UTC终态0；完整新组合L3已失败，不拼旧成绩。
冻结候选后一次完整软件链，见[本批次计划](INTEGRATION_0411_VERIFICATION.md)。
下方保留原主线失败。主线新组合74e5d6ab已于10:29:21 UTC workspace退出101
（528通过/5迁移失败/6忽略）；b9bc978e按ADR-0409修复真实清理完成账本，主线
排序36/Authority42+1忽略/实际故障3及strict/cross专项通过，原脚本误计ignored
终态1保留并只补未执行项。0408按8f937781先行计划纳入0183f5aa修复，
模块组合283通过不替代完整软件L3；见[模块闭环计划](SHARED_ARTIFACT_L2_PLAN.md)。

本节是当前状态；下方历史推进保留原失败及旧基线，不能用旧通过替代新源码验收。

按4147e144先行计划以5a83d22d集成分支1a888847，纳入ADR-0403/0404/0406/0407四项相关
终态合同、测试诊断及耐久I/O改动；新组合受测74e5d6ab workspace于10:29:21 UTC
阶段/runner终态101：主库528通过/5迁移失败/6忽略，后续交叉/production/SDK/E2E
未执行。ADR-0409按4b9be23d先设计，再b9bc978e实现真实ParentSynced完成收据；
排序36、默认Authority42/1忽略及实际故障3、strict/原交叉专项通过。原module
脚本误计ignored终态1保留，仅补未执行项，新源码完整L3待验；见
[清理完成验证](SORT_CLEANUP_COMPLETION_VERIFICATION.md)与
[本批次集成记录](INTEGRATION_0407_VERIFICATION.md)。实际生产实现6d2fc4ae的
组件/故障矩阵/consumer41及严格/交叉通过，默认Retention共3轮各42通过/1忽略；
metadata382→369，读写/父peak不变，非性能认证。两个初始过滤器0项不记覆盖，
已按实际inventory补齐，见[耐久I/O验证](RETENTION_DURABILITY_IO_VERIFICATION.md)。
4952cbaf的Catalog48及新2项写前拒绝、旧默认39通过/3失败/1忽略与单独10秒
期限失败均保留，后续通过绑定新源码，不证明旧阻塞根因消失；见
[回收预检验证](RETENTION_RECLAMATION_PREFLIGHT_VERIFICATION.md)。逻辑回收不
等于物理删除，公开控制、shared lease及全部非功能未关闭项不变。

最近已通过的主线完整软件基线受测ff9cc1b8：software.pgRORgPw已于2026-10-08 08:28:35 UTC
退出0，完整workspace/严格检查、固定ARM64交叉、production、五SDK/C ABI/MCP合同
及SDK/八配置daemon/MCP E2E全部通过，见[组合终态](INTEGRATION_0401_VERIFICATION.md)。
主库524通过/5忽略、soak142通过/16忽略；ignored非功能门禁不计通过。
按先行计划468b9b52，以063d3308合入ADR-0405回归策略，仅文档/开发规则；不修改
CI自动触发，未重跑全量，结果仍绑定原受测源码。完整产品execution_ready=false。
该完整通过不覆盖新增ADR-0403/0404/0406/0407；新组合冻结后集中一次L3，不为
每个补丁重跑全产品，也不继承旧整链成绩。CI自动分层仍待实施。

### 合入与失败历史（保持原受测身份）

上一主线组合以9d6eae04合入分支d2c51baa，遵循先行计划b0a4d561：ADR-0393静态登记绑定、
ADR-0394真实构建工厂/冻结计划/共享校验账本/最终重开和ADR-0395同步I/O作用域均已合入。
分支专项分别为255、302和459项通过；这些是不同阶段的覆盖，不相加冒充完整workspace。
新增组合受测8a7559d4的完整软件链已于2026-10-07 17:04:10 UTC（北京时间10月8日
01:04:10）退出0：workspace、ARM64交叉、production、五SDK、C ABI/MCP合同及SDK/
八配置daemon/MCP E2E全部通过，见[本次集成记录](INTEGRATION_0395_VERIFICATION.md)。

上一轮完整基础软件链绑定b33c907b：workspace、ARM64交叉、production、五SDK、
C ABI/MCP合同及SDK/八配置daemon/MCP E2E于14:19:33 UTC退出0，覆盖ADR-0391固定源
与ADR-0392预算修复，见[上一组合终态](INTEGRATION_0392_VERIFICATION.md)。它不覆盖新增代码。
更早1af82bb7的失败原样保留，不当作尚在运行或尚未修复。

本轮按c3ab4855先行集成计划以b486fa9e合入分支9954a616，新增ADR-0396固定源累计工作准入
（d19ae33b，203项专项）和ADR-0397共通
有界目录枚举/同步额度与期限耗尽后的独立清理恢复（9f2e64ea，323项专项；16:43:22 UTC
退出0）；分支证据分别见[源工作验证](RETENTION_SOURCE_WORK_VERIFICATION.md)
和[有界清理验证](BOUNDED_DIRECTORY_RECOVERY_VERIFICATION.md)，不移记为主线整链覆盖。
ADR-0398 ee4ed7a1同时合入逐成员治理、owner-last及预付Drop清理，428项专项
（含真实exit/SIGTERM/SIGKILL）和严格/交叉门禁于23:36:57 UTC退出0；见
[逐成员验证](MEMBER_GOVERNED_CLEANUP_VERIFICATION.md)。受测753e4742首轮workspace于
01:14:45 UTC退出101，主库518通过/1失败/5忽略；原在线1字节内存夹具在新启动清理
准入处拒绝，后续交叉/production/SDK/ABI/E2E未执行，不再标运行中。按ADR-0400先
设计分开启动与真实发布后的压力阶段，原生产cap/有效1字节阈值及隔离/同key重试
断言不放宽。已以3065e17d修正夹具并通过151项专项及严格/交叉门禁；新完整组合待重验，见
[本轮集成记录](INTEGRATION_0399_VERIFICATION.md)。内部构建已验证，但公开生命周期、控制面强制预算、
投影/排序CPU、真实设备断电、Ready前恢复、历史预算及共享lease仍开放。
ADR-0395的30对选择器CPU分项不是数据库端到端性能认证；原生ARM64、物理HDD、真实模型、
新policy配对性能、安全与长稳门禁独立未关闭，完整生产profile仍为execution_ready=false。

ADR-0399在独立分支按547e2a83/191b2e6a先设计并证明旧实现刚隔离即删除的反例，再以
c4de2038修复稳定转换年龄、未知年龄保留及原子无覆盖rename。443项专项和严格/交叉
门禁于01:09:20 UTC退出0，见[隔离年龄验证](ARTIFACT_QUARANTINE_AGE_VERIFICATION.md)。
已按INTEGRATION_0400计划以4a0f3cf5合入分支6135a7fd；新组合验收尚未通过。原受测753e4742的
完整软件链不含本实现。quarantine有界扫描/父预算/
逐成员树删除、未知年龄债务报告和共享lease仍待实现；7项定向复核不重复计入443项。

ADR-0400按d7276bfe先设计后以3065e17d实现；同一实际制品账本借用、真实发布后1字节
压力及独立空库启动拒绝已验证，见[内存边界验证](ARTIFACT_MEMORY_BOUNDARY_VERIFICATION.md)。
151项专项和严格/交叉/静态/工具门禁通过；零Catalog/WAL提交、隔离、费用释放与同key
重试断言保留。按[新集成计划](INTEGRATION_0400_VERIFICATION.md)冻结后独立重验新组合，
新完整链受测3dc95d0c已于04:10:48 UTC退出101：resource-governor容量夹具错误比较
两个独立采样，66通过/1失败/4忽略；主库及后续交叉/production/SDK/E2E尚未执行。
已按ADR-0402先设计后以4a2ab512修正，220项专项及严格/交叉/静态/工具门禁于
05:16:29 UTC全部通过，见[容量观测验证](FILESYSTEM_CAPACITY_OBSERVATION_VERIFICATION.md)。
新完整组合待重验；原151项和新220项不移记为完整链通过，原失败与源码/产物保留。

ADR-0401按db3cc384先设计后以1b87e2dc实现，并按c97645d6先行集成计划以0149b599
无冲突合入a4a34005。真实Ready/Active/Retired候选复用实际工厂、FullArtifact和连续
catch-up，借用调用方原预算/绝对期限，不伪造Active、不自动安装或提交；230项
专项及严格/交叉/静态/工具门禁于05:36:45 UTC退出0，见[候选验证](RETENTION_CANDIDATE_OPEN_VERIFICATION.md)。
前四轮实际失败保留，未以放宽期限、增cap或删除零I/O断言换取通过。合并后完整软件
新组合按[先行计划](INTEGRATION_0401_VERIFICATION.md)以ff9cc1b8冻结重验；独立
software.pgRORgPw已于08:28:35 UTC完整软件链终态0，主线文档在整链期间保持
冻结。它不覆盖之后新增的本批次源码，不是全产品生产完成；公开生命周期和共享lease仍开放。

### 历史基线与逐项证据

独立feat/retention-runtime-spi按ADR-0403先设计后以4bd4ba0e实现有界Failed→Reclaimed
逻辑合同、只读preflight及独立WAL事件；新增Catalog6项/真实耐久3项通过，完整组件
Catalog43/paged105/跨crate2/runtime12项通过。两轮默认Retention均32通过/1失败，
分别06:21:33和06:28:04 UTC退出101；原Active fixture最终重开在原10秒期限拒绝。
相同程序的单用例定向通过不能覆盖默认并发失败；41项资源/内存/索引/幂等及严格/
固定ARM64交叉/静态/工具补充门禁于06:38:08 UTC退出0，见[废弃验证](RETENTION_FAILED_DISCARD_VERIFICATION.md)。
ADR-0404新源码ecb01b5b默认Retention37项（含4个诊断测试）及废弃3、组件/41项
回归和严格/交叉/工具于07:46:19 UTC通过；旧源码两轮失败不抹除或宣称根因修复。
尚未合入，不记为公开生命周期或物理删除完成；主线ff9cc1b8完整链独立
冻结运行，不包含本实现，也不能以本分支失败或通过替代它的实际结果。

ADR-0404按9dfd5d33先设计、b00ef04b实现共通固定栈阶段记录器与原构建夹具的
实际账本观察，原10秒/512 MiB/I/O/预算耗尽反例和默认并发不变。共通4项及实际
账本4项通过；首轮严格Clippy07:25:19 UTC退出101与冻结漂移拒绝保留。先按
c6b51b97细化静态快照后以ecb01b5b实施，原期限/默认37、组件/41项回归及严格/
交叉/工具07:46:19 UTC通过，见[阶段验证](RETENTION_BUILD_PHASE_VERIFICATION.md)。
ed4a1c29冻结的cpu.7vtP1fjB默认3轮37通过/1忽略及production CPU30对07:58:16 UTC
退出0；平均观察增量66.9627775 ns/条，相对简单调用方基线增加3120.4833%，不是
数据库端到端性能认证。未合入，不声称旧期限失败根因
修复或主线完整链已通过，全产品execution_ready=false。

分支ADR-0401的230项专项覆盖原分支源码，现已随0149b599合入；主线ADR-0402的
220项专项和3dc95d0c完整链失败分别记账，新合并不改写原终态或相加冒充全workspace。

先行集成计划 `11673a3f` 后，主线以 `609f7c2d` 合并分支 `fd4c8f39`，纳入 ADR-0373/0376～0386/0388 的实现，并保留主线 `d8268777` 的 Retention 基础合同。以下专项成绩仍绑定原受测源码；受测59457c3b的持久盘workspace/ARM64交叉/production/SDK/ABI/MCP合同及SDK/daemon/MCP E2E基础软件整链已于08:29:31 UTC退出0；真实模型专项和性能独立记账，见[集成记录](INTEGRATION_0388_VERIFICATION.md)。

核对基线：最近通过的基础软件整链受测为 `8a7559d4`，覆盖ADR-0391～0395；不覆盖本轮新增ADR-0396～0398，也不包含显式忽略的真实模型专项或新版配对性能。下方历史基线和旧失败保留原范围。
带真实模型专项的历史基线为 `75d95455`，包含第八槽合并、ADR-0374隐私准入/HTTP夹具和ADR-0375边界修复；其模型成绩不移记新源码。
旧组合`578ca85e`的真实模型Engine/HTTP/33窗口通过，但workspace于08:38:50 UTC退出101，production/SDK/ABI/E2E未执行。
该旧链已经停止。`75d95455`新的真实模型Engine/HTTP/33窗口顺序验收已通过（20.25/26.91/259.11秒），
完整workspace/all-target/all-feature于10:19:00 UTC退出0；主库486项/5忽略及660场故障矩阵13项通过。
production全目标/全特性构建于11:17:31 UTC退出0；SDK、C ABI及SDK/daemon/MCP三组E2E随后全部退出0，完整顺序链于11:23:00 UTC通过。
日志独立保存于`target/verification/adr-0375/`；未结束阶段不标通过，旧通过不移记给新组合。
“已实现 / 已合入 / 专项通过 / 完整组合通过 / 生产认证”分别记账，不用一个Partial掩盖实际进度。
下方需求条目的旧软件成绩只适用于其注明的源码；当前组合及非功能结论以本节和各验证记录为准。

| 范围 | 当前完成层级 | 尚未关闭 |
|---|---|---|
| 合并前主线 `0d7b6c4e` | 完整workspace、production全目标/全特性、五语言SDK、C ABI及SDK/daemon/MCP三组E2E整链通过，07:32:20 UTC退出0 | 仅该源码的软件基线，不关闭后续合并、隐私或非功能门禁 |
| 第八槽 `5881d204` | 已随`1a44e08e`合入；分支真实模型33窗口、完整soak 49项/2忽略及原规模production-profile持久投影通过；历史基线`75d95455`真实模型33窗口重验通过（259.11秒） | 旧`578ca85e`workspace两项顺序断言失败保留；ADR-0375修复后的完整workspace已通过，production、SDK、C ABI及三组E2E均已通过，完整软件顺序链关闭；非功能认证仍开放 |
| 八槽末态独立清单 `5881d204` | 先行设计 `3f154409` 后实现；负例等2项及真实模型33窗口通过（185.69秒）；格式/架构/严格Clippy/固定GCC ARM64交叉通过 | 不代表原生ARM64执行、物理HDD或完整profile验收 |
| 周期图分析维护 ADR-0373 / 激活状态 ADR-0376 | 独立分支共享计时专项已通过（受测`18293c49`，P95增量39 ns/次）；周期worker与完整请求绑定已实现。ADR-0376先设计再修复旧代维护状态，`7c3fc6c9`完整主库490项/5忽略通过；`722add46`夹具修正后两项专项通过，含新增12个周期提交前缀与29窗口Memory temporal恢复 | 已合入；59457c3b基础软件整链通过，真实模型及非功能另验；原7项周期失败及后续2项夹具失败日志保留。源码`722add46`完整soak 65项/2忽略通过（214.84秒），随后真实模型65窗口在向量基座身份/物理扫描证明处失败（7.08秒），链11:13:33 UTC退出101；现场保留；`b1401d52`有界诊断复现head 191的向量预算拒绝（身份正确、扫描为零），已定位结果100派生工作200小于质心比较256，ADR-0377已在独立分支实现共享显式工作预算，原失败不改写，Clippy/ARM64交叉后续未执行；性能、非默认周期、双原生、物理HDD及长稳仍开放 |
| 共享索引工作预算 ADR-0377 | 先设计`163a8573`/`92f4569b`，再实现`35319817`；独立共享账本接入稀疏/全文/向量/图，SDK/MCP及计划绑定已实现；旧代码两项真实HTTP反例失败，新代码检索9项/计划1项、Python/TypeScript合同打包及MCP测试通过，见[验证记录](RETRIEVAL_INDEX_WORK_VERIFICATION.md) | 已合入；59457c3b基础软件整链通过，真实模型及非功能另验；源码`35319817`主库494项/5忽略及全workspace严格Clippy通过；真实65窗口首次测试根缺失保留；补建目录后191.02秒失败于第64窗口head 1495的第二次稀疏构建超时，已越过原head 191失败；独立全soak 66项/2忽略通过（200.92秒），固定GCC ARM64交叉通过（24.07秒），均不覆盖真实模型超时，不移记主线软件通过；显式真实模型新组合、物理介质/双原生、端到端预算与非功能认证待验收 |
| 原生推理遥测隐私 ADR-0374 | 实现`60b343eb`及夹具修复`578ca85e`已推送；adapter 16项单元/1项进程、supervisor 1项、Engine/config 18项、配置进程4项及HTTP命令/readiness 2项通过；取消CI豁免的固定模型轨迹通过；历史基线`75d95455`的Engine/HTTP/33窗口顺序链通过；严格Clippy/格式/架构/文档/ARM64交叉通过 | 初次HTTP与旧workspace失败及现场保留；ADR-0375修复后的完整workspace已通过，production、SDK、C ABI及三组E2E均已通过，该源码完整软件顺序链关闭；非功能发布门禁仍开放；交叉及固定二进制专项不替代原生ARM64或独立安全审计 |
| 稀疏构建源诊断与有界批推理 ADR-0378 | 先设计`d569ba02`，实测后细化`d3cb03d5`；`d55d3d24`交付失败源计数与固定备份复测，`9bac3905`交付独立流式批源和完整推理临时内存准入；12项投影专项、20项runtime及全workspace严格Clippy通过，见[批推理验证](SPARSE_GENERATION_BATCH_VERIFICATION.md) | 已合入；59457c3b基础软件整链通过，真实模型及非功能另验；旧逐条源60.027秒/237条失败保留，新批源固定快照仍在60.679秒超时（232/256条、源60.558秒、session获取30次）。链12:43:47 UTC退出101，后续真实模型数值/65窗口/主库/soak/交叉尚未执行；原60秒/4 GiB不变。ADR-0379先设计池化内核优化，不把调用减少记为性能通过 |
| 单调稀疏池化内核 ADR-0379 | 先设计`8001631b`，旧oracle/CPU夹具`f3173d60`，再实现`f662c755`；18项组件测试含2,048组随机bit对照通过；30对production-profile CPU消融中128-token混合输入新/旧P50比0.2140，全workspace严格Clippy通过，见[池化验证](SPARSE_POOLING_KERNEL_VERIFICATION.md) | 已合入；59457c3b基础软件整链通过，真实模型及非功能另验；真实固定快照仍在60.891秒失败（192/256条、source 56.024秒、最大pull 6.525秒），链12:54:34 UTC退出101。真实模型数值/Engine生命周期独立专项通过（43.60秒）；主库501通过/1失败/5忽略，失败为compaction故障矩阵续页DeadlineExceeded，13:03:06 UTC退出101；原期限隔离复核7.38秒通过但不覆盖完整主库失败；独立soak 66通过/3忽略、固定GCC ARM64交叉及静态门禁通过，诊断观察器P95增加37.530 ns/次。当前源码真实模型65窗口/六前缀尚未完成。全masked P95比1.1510，不宣称所有路径或真实模型加速；双原生、RSS和HDD仍开放 |
| 稀疏推理分阶段观测 ADR-0380 | 先设计`bb0d74e5`，再实现`9265bbbb`/`1a2060bb`；21项adapter单元/1项隐私进程、12项Engine/config、真实模型Engine专项（28.46秒）、严格Clippy、固定GCC ARM64交叉与静态门禁通过，见[阶段观测验证](SPARSE_INFERENCE_PHASE_VERIFICATION.md) | 已合入；59457c3b基础软件整链通过，真实模型及非功能另验；初轮夹具Clippy失败保留。固定重建60.928秒超时，240/256条；forward 52.493秒占source约90.4%，尚未修复。30对CPU测量四阶段观测新增P50/P95 171.862/389.775 ns/批，不代表模型SLA。链13:40:37 UTC终态退出1；原60秒/4 GiB不变，当前源码真实模型65窗口/六前缀及非功能门禁仍开放 |
| 文档稀疏结果复用 ADR-0381 | 先设计ade1c429/3fafd251，再以3dcd1a97实现独立producer装饰器、能力声明、Engine可选配置和指标；17项cache/14项Engine配置、真实模型专项、固定备份启用臂31.508秒/256条、65窗口/六前缀538.91秒通过；完整主库504项/5忽略、soak 66项/5忽略及严格Clippy/ARM64交叉/静态门禁通过，见[复用验证](SPARSE_DOCUMENT_REUSE_VERIFICATION.md) | 已合入，默认关闭；59457c3b基础软件整链通过，真实模型及非功能另验。同源码关闭臂固定重建61.429秒超时（248/256条），失败保留。启用臂命中128条，模型输入减半但forward批次仍32；不以暖缓存宣称全冷SLA，不改变60秒/4 GiB。ADR-0382新增production优化pilot：关闭/启用臂53.491/26.441秒均通过，不回写debug失败；每臂bundle路径不同，非严格单变量配对。历史组合曾因磁盘容量中止（退出130），当时后续阶段未运行；重复性能、双原生/HDD/RSS/P99/长稳仍开放 |
| 实际产物绑定与发布配置验收 ADR-0382 | 先设计c87b8980，再以cb05b9a5实现共通Cargo产物入口、流式有界解析、实际路径/SHA256及SDK/ABI/E2E/benchmark接线；9项解析/失败路径、真实离线Cargo/FFI/test合同及gate-tools通过；production优化固定备份两臂pilot通过，见[产物绑定验收](ARTIFACT_BOUND_ACCEPTANCE_VERIFICATION.md) | 已合入；59457c3b基础软件整链通过，真实模型及非功能另验；该专项当时的数据库Rust源码为3dcd1a97。初次可选计时工具缺失退出127，独立复核15:18:19 UTC通过；完整workspace编译因磁盘低于8 GiB安全线主动中止、退出130，production/SDK/ABI/HTTP/E2E均未运行；非严格配对/重复性能、真实服务、双原生/HDD/RSS/长稳仍待验收 |
| 阶段内容量保护 ADR-0383 | 先设计9c39d16d，再以1760464f实现独立采样保护及拥有进程组清理；15项实际进程/错误路径与完整gate-tools通过；真实低容量准入退出75且未启动命令，见[容量保护验证](CAPACITY_GUARD_VERIFICATION.md) | 已合入，仅验收工具；59457c3b基础软件整链通过。不是磁盘配额/空间预留，不替代数据库容量治理。曾报告硬盘零可用空间，未清理共享缓存；2026-10-07容量恢复后已完成ADR-0385持久盘功能验证，并重跑两轮真实模型pilot：dc9854b1失败、771ffb90通过，均保留原始证据。正式30对已完整结束；旧功能summary成功，但独立审计发现两次build超60秒，性能门禁失败；59457c3b基础软件整链已通过，当前源码真实模型专项尚未重跑。ADR-0384的tmpfs功能/编译检查不替代持久盘验收；双原生/物理HDD/真实服务/重复性能/长稳仍开放 |
| 严格配对准入、执行与资源观察 ADR-0384 | 先设计9bf72eb2/c57adba0/b4e7a938/8a805937；6e5e9fe6准入/资源观察、9f1591b3执行/同步收据/失败保留后，85a65442/0e325e36接通源Manifest冻结、完整provenance、实际产物及原生持久根/容量准入的真实入口；新源码tmpfs备份18项、配对26项、工具门禁、全workspace严格Clippy/固定GCC ARM64交叉/静态门禁通过，完整soak功能95通过/6忽略（35.50秒），见[配对验证](SPARSE_PAIRED_ACCEPTANCE_VERIFICATION.md) | 已合入；59457c3b基础软件整链通过，真实模型及非功能另验；真实入口在持久卷零可用空间下被SPARSE_PAIR_CAPACITY拒绝（退出2），未启动编译或模型；dc9854b1的production优化真实pilot已于2026-10-06 23:51:53 UTC退出101：关闭复用60.173秒、240/256条后DEADLINE_EXCEEDED；恢复填充复用29.333秒、256/256条通过，两臂关闭后资源账本归零，整组失败且现场保留；后续771ffb90严格pilot两臂52.475/25.762秒通过、资源归零，不能覆盖旧失败或证明SLA；正式30对已结束，60臂功能成功但两臂wall超60秒；详见[正式采样审计](SPARSE_FORMAL_REPEAT_VERIFICATION.md)。旧完整soak71通过/17容量失败/5忽略原样保留，tmpfs功能复核不替代持久盘失败。本次资源账本归零不等于RSS回收；当前源码真实模型/正式配对/双原生/物理HDD/质量/RSS/P99/长稳均未关闭 |
| SDK Memory类型化响应 ADR-0385 | 先设计737e64ac，75badab1实现独立模型/共通wire校验/十一项Python sync+async及TypeScript helper；44fae97d修正真实TTL夹具后Rust wire对拍、Python53项/TypeScript15项单元、严格类型/可复现制品、Clippy/ARM64交叉及dev-profile持久ext4双SDK服务E2E通过；verify valid=true、head22，见[验证记录](SDK_TYPED_MEMORY_VERIFICATION.md) | 已合入；59457c3b基础软件整链通过，真实模型及非功能另验；初次监听权限及两次TTL夹具失败保留。其他领域typed接口/typed request、最低运行时、当前源码真实模型专项、原生ARM64、性能/物理HDD/安全仍开放；不移记主线或全产品认证 |
| 原生稀疏推理期限取消 ADR-0386 | 先设计dba256e1/68efcade，再实现d9c721d2；4a511f6f设计预算修正后a0c4d5e3将控制开销纳入原驻留总额。33项adapter单元/1项隐私进程、Engine指标、Clippy/ARM64交叉/静态门禁通过；持久ext4真实取消三次及session复用、原模型数值/Engine生命周期、文档复用数值/生命周期均通过，见[验证记录](NATIVE_SPARSE_CANCELLATION_VERIFICATION.md) | 已合入；59457c3b基础软件整链通过，真实模型及非功能另验；首轮Engine内存拒绝保留。协作取消不是硬实时保证或吞吐优化；771ffb90的production固定快照pilot两臂52.475/25.762秒通过且资源归零；当前源码真实模型专项、正式配对、原生ARM64/物理HDD/RSS/P99/长稳仍开放；原60秒/4 GiB不变 |
| Retention可扩展公开代际控制 ADR-0387 | 目录/容量、工厂/claim/启动、历史父费/恢复及管理写/切换/scrub/终态/plan已有专项证据；0464～0466补五SDK/MCP终态helper，0467/0468补公开原生及HTTP真实跨请求catch-up/消费/刷新/取消。0471～0473本组七入口覆盖五SDK/MCP；最新Go/Java1045不同合同及六相关真实链通过，见[最新验证](RETENTION_GO_JAVA_CATCH_UP_VERIFICATION.md)。closed inventory现26 | 原相关native L2两期限失败及历史paged慢尾根因分别开放，客户端专项不能关闭原失败；长稳预检/目录性能、稳定全26/全SDK/workspace/production L3、双原生/HDD与全部N仍开放，见[原诊断](RETENTION_PREPARED_DEADLINE_DIAGNOSTIC.md)。未合主线/发布，execution_ready=false |
| 配对build wall双门禁 ADR-0388 | 先设计efd332c2，再以61f861ae实现固定60秒policy、功能/wall分别计数、综合失败现场保留和启动器逐帧校验；隔离旧反例确定性失败，新配对27项、持久盘完整soak99项/6忽略、Python9项、严格Clippy/ARM64交叉/静态与工具门禁通过，见[验证记录](PAIRED_WALL_ACCEPTANCE_VERIFICATION.md) | 已合入；59457c3b基础软件整链通过，真实模型及非功能另验；首次共享target编译失败单独保留，不冒充负例。修复判定不是性能优化；新版真实模型pilot/30对、构建阶段归因、真实模型新组合与原生双架构/物理HDD/RSS/P99/长稳仍开放 |
| 上一主线组合 `609f7c2d` / 受测 `59457c3b` | 按11673a3f计划合并；持久盘fmt/架构/正式文档/gate-tools/严格Clippy、完整workspace、ARM64交叉、production、五SDK/C ABI/MCP合同及SDK/八配置daemon/MCP E2E整链通过，08:29:31 UTC退出0，见[集成记录](INTEGRATION_0388_VERIFICATION.md) | 首轮容量退出75保留；显式真实模型专项、新policy真实pilot/30对及生产认证未关闭。历史CI run37561380935因账户限制steps=0，不计双原生通过 |
| Retention逻辑合同与可变SPI ADR-0389 | 独立分支feat/retention-runtime-spi实现5d15a885/ca62a535；逻辑合同、受治理准备、共享lineage、可变SPI及真实catch-up/提交同步已实现，API20/分页80/跨crate2/Engine18项及严格Clippy/ARM64交叉通过；见[专项验证](RETENTION_DELTA_SPI_VERIFICATION.md) | 已随39ab5add合入主线，合并首轮workspace失败；ADR-0392修复后b33c907b完整软件链通过，旧失败保留；8a7559d4新增组合基础软件整链通过；完整公开生命周期、历史预算、共享lease及控制面仍待实现 |
| Retention打开工厂与动态装配 ADR-0390 | 4611b5ef/4fa9b56a/baba8e0e先行设计；独立分支08d23376实现中立registry/真实分页adapter/Engine动态接线；API20/分页80/跨crate2/runtime9/Engine19项共130项、严格Clippy/ARM64交叉及静态门禁通过；见[专项验证](RETENTION_OPEN_FACTORY_VERIFICATION.md) | 已随39ab5add合入，合并首轮workspace失败；ADR-0392修复后b33c907b完整软件链通过；首轮Engine夹具失败、预算竞争及操作峰值反例保留。ADR-0394构建工厂已合入并通过专项，8a7559d4完整基础软件链已通过；真实Ready/Retired候选已由ADR-0401实现并专项验证、随0149b599合入，新完整组合待验；共享lease和完整公开生命周期仍未完成 |
| 旧主线Retention组合 `39ab5add` / 受测 `1af82bb7` | 静态/工具/严格Clippy及测试编译通过；完整workspace于11:19:46 UTC退出101，主库510通过/1失败/5忽略，见[集成记录](INTEGRATION_0390_VERIFICATION.md) | Retention常驻费误入codec会话池，原失败保留；该链后续ARM64/production/SDK/ABI/E2E未执行。ADR-0392修复后b33c907b完整软件链通过；本行仍是旧源码失败终态，不覆盖9d6eae04新增组合 |
| Retention预算域 ADR-0392 | 先设计d0fb63d1，再实现a9126e7c；父链身份/子池原cap/失败回滚/最终释放及Engine原反例等239项、严格Clippy/ARM64交叉/静态门禁通过，11:35:36 UTC退出0，见[验证记录](RETENTION_MEMORY_DOMAIN_VERIFICATION.md) | 已提交主线；b33c907b完整基础软件链已通过；原专项和整链分别绑定源码，不是全产品生产认证 |
| Retention固定源与融合profile ADR-0391 | 先设计a0818b21，88f91021实现第一步；API21/分页84/跨crate2/runtime9/Engine22共138项、严格Clippy/ARM64交叉通过，见[专项记录](RETENTION_FIXED_SOURCE_VERIFICATION.md) | 已随59e37fe5合入主线；原分支专项不含ADR-0392修复，b33c907b合并组合基础软件整链已通过。统一build工厂及同步I/O作用域已随ADR-0394/0395合入并通过专项；累计源预算与耗尽恢复已按INTEGRATION_0399计划合入，新完整组合待验；公开生命周期与共享lease仍待实现 |
| 上一主线固定源与预算组合 `59e37fe5` | 按7d363f52计划无冲突合入fd8a4cee；主线保留预算分域a9126e7c，见[集成验收](INTEGRATION_0392_VERIFICATION.md) | 受测b33c907b完整workspace、ARM64交叉、production、SDK/ABI/MCP及三组E2E于14:19:33 UTC整链通过；239项和138项原专项不相加冒充整链，真实模型/性能及生产认证仍未完成 |
| Retention静态登记绑定 ADR-0393 | ef8df145/c444f1d5先行设计，独立分支8f1f15df实现；同一注册表、无身份注入选项、规范配置及静态构建布局复核；255项专项、严格Clippy/ARM64交叉通过，见[验证](RETENTION_CONFIGURATION_BINDING_VERIFICATION.md) | 已随9d6eae04合入，8a7559d4完整基础软件链已通过；两项旧布局反例失败保留。内部build执行/同步I/O分别由ADR-0394/0395专项验证；累计源预算已按INTEGRATION_0399计划合入，新完整组合待验；Ready恢复、共享lease及HTTP/SDK/MCP公开生命周期仍待实现 |
| Retention构建工厂与最终验证 ADR-0394 | 0fea1be0/a867e310/2cf066ae先设计，3d3a6fd2实现中立prepare/publish/final-open及共享校验账本、真实四表/空代际/篡改/预算/只读/所有权边界；302项专项、严格Clippy/ARM64交叉及工具门禁通过，见[验证](RETENTION_BUILD_FACTORY_VERIFICATION.md) | 已随9d6eae04合入，8a7559d4完整基础软件链已通过；首轮Clippy、空代反例和工具procfs竞态失败均保留，后者先设计再以b56b345f修复。source/sort/构建写入同步I/O账本由ADR-0395专项覆盖；累计源预算已按INTEGRATION_0399计划合入，新完整组合待验；控制面强制接入、Ready前恢复、历史预算、共享lease及完整公开生命周期仍未完成；不移记主线整链或生产认证 |
| 跨阶段同步构建I/O ADR-0395 | 629014e7先设计，7d6637e6实现共享作用域，b91082fa补充production 30对选择器CPU分项；459项专项、严格Clippy/ARM64交叉/工具门禁通过，见[验证](SCOPED_BUILD_IO_VERIFICATION.md) | 已随9d6eae04合入，8a7559d4完整基础软件链已通过；公开控制面强制接入仍未完成；源工作准入及耗尽恢复已按INTEGRATION_0399计划合入，新完整组合待验；无observer选择器平均增加约1.57 ns/次，不等于端到端回归结论；原生双架构/物理HDD/性能/生产认证仍开放 |
| 固定源累计工作准入 ADR-0396 | 680dc2a4/26a5c55d先设计，d19ae33b实现；固定源共享账本、完整物理输入预准入、期限收紧与实际profile/排序拒绝发布；storage 176项、Engine 27项及严格Clippy/ARM64交叉/静态与工具门禁通过，见[验证](RETENTION_SOURCE_WORK_VERIFICATION.md) | 已按INTEGRATION_0399计划合入；新完整组合待验。提前停止仍按整次扫描保守计费，不是实际CPU计数。三次原失败保留；耗尽恢复由ADR-0397/0398专项覆盖，公开控制强制接线、投影/排序CPU及非功能门禁仍开放 |
| 有界目录与耗尽清理 ADR-0397 | 2962b38d/cc4ccee2/ece71f21先设计，9f2e64ea实现共通64项批次、父内存预付与两遍清理；323项专项、全workspace严格Clippy、ARM64交叉及静态/工具门禁通过，16:43:22 UTC退出0，见[验证](BOUNDED_DIRECTORY_RECOVERY_VERIFICATION.md) | 已按INTEGRATION_0399计划合入；新完整组合待验。同步预算/期限耗尽及部分目录清理重试已覆盖；ADR-0398进一步接通逐成员账本及真实进程中断恢复，不回写本行旧专项成绩。真实设备断电、控制面、Ready恢复及非功能门禁仍开放 |
| 最近完整软件基线 ADR-0393～0395 / 受测8a7559d4 | 完整workspace、严格Clippy、ARM64交叉、production、五SDK/C ABI/MCP合同及SDK/八配置daemon/MCP E2E通过，17:04:10 UTC退出0，见[集成记录](INTEGRATION_0395_VERIFICATION.md) | 不覆盖本轮新增ADR-0396～0398；真实模型、新policy配对性能、双原生/物理HDD、安全与长稳仍开放 |
| 逐成员owner-last清理 ADR-0398 | 40ecf359/36e225f7/e3746f13先设计，ee4ed7a1实现共通扁平清理、祖先token拆分、实际启动/创建失败/Drop接线；428项专项、严格Clippy/ARM64交叉及静态/工具门禁通过，见[验证](MEMBER_GOVERNED_CLEANUP_VERIFICATION.md) | 已按INTEGRATION_0399计划合入；新完整组合待验。原编译、两golden及旧切点失败保留；81个真实进程矩阵场景不等于设备断电。公开控制与非功能门禁仍开放 |
| 当前主线组合 ADR-0396～0398 | 按c3ab4855先行计划以b486fa9e合入分支9954a616；受测753e4742静态/工具/严格Clippy与完整测试编译通过，workspace主库518通过/1失败/5忽略，见[集成记录](INTEGRATION_0399_VERIFICATION.md) | 01:14:45 UTC workspace退出101，后续交叉/production/SDK/ABI/MCP/E2E未执行；ADR-0400以3065e17d修复并通过专项，新完整组合待重验，不继承8a7559d4旧整链通过 |
| 隔离转换年龄 ADR-0399 | 547e2a83先设计，191b2e6a确定性反例，c4de2038实现；443项专项、全workspace严格Clippy、ARM64交叉及静态/工具门禁通过，见[验证](ARTIFACT_QUARANTINE_AGE_VERIFICATION.md) | 已按INTEGRATION_0400以4a0f3cf5合入6135a7fd，新组合待验；旧mtime反例退出101保留。不改变Manifest/Catalog/分页格式；quarantine有界扫描/内存/树删除、债务报告、共享lease及完整组合/生产门禁仍开放 |
| 分阶段真实制品内存边界 ADR-0400 | d7276bfe先行设计，3065e17d实现；151项专项、全workspace严格Clippy、固定ARM64交叉及静态/工具门禁通过，见[验证](ARTIFACT_MEMORY_BOUNDARY_VERIFICATION.md)和[新集成计划](INTEGRATION_0400_VERIFICATION.md) | 新完整组合待验；不提高生产cap、不移除实际1字节拒绝、隔离、零提交及同key重试断言；生产认证和非功能门禁独立开放 |
| 本轮完整组合 / 受测3dc95d0c | 静态/工具/严格Clippy及全workspace测试编译通过；workspace已停止，见[终态](INTEGRATION_0400_VERIFICATION.md) | 04:10:48 UTC阶段/runner退出101，容量夹具跨采样相等断言失败；resource-governor 66通过/1失败/4忽略；主库及后续交叉/production/SDK/ABI/MCP/E2E未执行 |
| 单样本容量语义 ADR-0402 | e25f6f7c先行设计，4a2ab512实现唯一checked转换；220项专项、严格Clippy、原ARM64交叉及静态/工具门禁通过，见[验证](FILESYSTEM_CAPACITY_OBSERVATION_VERIFICATION.md) | 新完整组合待验；真实两个公开API和absent path仍执行；不缓存旧样本、不放宽容量/ENOSPC或性能门禁 |
| 真实生命周期候选 ADR-0401 | db3cc384先行设计，1b87e2dc实现并以0149b599合入a4a34005；230项专项与严格Clippy/固定ARM64交叉/静态/工具门禁通过，见[验证](RETENTION_CANDIDATE_OPEN_VERIFICATION.md) | 新完整组合待验；不是完整公开控制面，shared lease、Ready恢复/历史父预算、verified-prefix和HTTP/SDK/MCP lifecycle仍开放 |
| 失败代际耐久废弃 ADR-0403 | 2bf68cc9/a00d4b61先行设计，4bd4ba0e实现；新合同/组件及41项回归通过；后续6d2fc4ae默认Retention3轮各42/1忽略通过，见[耐久I/O验证](RETENTION_DURABILITY_IO_VERIFICATION.md) | 随本批次合入，新组合L3待验；旧两轮默认32通过/1失败保留，不宣称根因修复；公开控制/lease/物理协调仍开放 |
| 有界构建阶段诊断 ADR-0404 | 9dfd5d33先设计，b00ef04b/ecb01b5b实施；共通4/实际账本4、原期限/默认37、组件/41项回归及严格/交叉/工具通过；ed4a1c29默认3轮及production CPU30对终态0，平均增量66.9627775 ns/条 | 随本批次合入，新组合L3待验；首轮Clippy及冻结漂移拒绝保留；相对简单基线增加3120.4833%，不记产品性能或旧根因关闭 |
| 全产品生产验收 | 未完成，完整profile仍为 `execution_ready=false` | 原生ARM64/双向互换、物理HDD、真实模型质量/RSS/尾延迟、故障与24h/7d/30d长稳、独立安全门禁等仍开放 |
| 可移植固定工具链与远程L3 ADR-0494 | Implemented L2/remote exercised：dee136ce交付共通GCC根SPI；第九个全新远程ext4根从源码再次通过preflight、strict Clippy、workspace build/tests、ARM64交叉及production build，见[验证](PORTABLE_TOOLCHAIN_ROOT_VERIFICATION.md)及[摘要](evidence/portable-toolchain-root-0494.json) | 根1～8各自失败/中断终态保留；根9在更后的制品身份最终校验失败。不得续跑/拼接，第十根待执行；远程虚拟盘不替代原生ARM64、双向互换、物理HDD及全部N认证，execution_ready=false |
| 可移植工具链自测合同 ADR-0495 | Implemented L2/remote passed stage：c9f738f6先设计，e412948d修正effective-root自测；默认/显式真实根专项和gate-tools通过，第七至第九根及ADR-0502定向远程完整gate-tools均退出0，见[验证](PORTABLE_TOOLCHAIN_SELF_TEST_VERIFICATION.md)及[摘要](evidence/portable-toolchain-self-test-0495.json) | 根1/2原失败保留；阶段通过不等于完整L3。第九根稍后在最终制品身份校验失败，第十根必须从setup重新执行，execution_ready=false |
| 可移植native宿主ABI ADR-0496 | Implemented/remote build chain passed：固定glibc 2.36 multiarch ABI、7项SHA及最小ELF；第九根strict Clippy、workspace build及production build均退出0，证明zstd/native链继续贯通，见[验证](PORTABLE_NATIVE_HOST_ABI_VERIFICATION.md)及[摘要](evidence/portable-native-host-abi-0496.json) | 第三根ABI失败及后续各根失败/中断均保留；ARM64阶段继续清除宿主路径。第九根稍后在最终制品身份校验失败，第十根待执行，execution_ready=false |
| 文件系统身份与proof reuse ADR-0497 | Implemented L2/remote workspace passed relevant test：041d50e0先设计，60b87ae4冻结O(1) proof-reuse边界；本地2定向、组件178、strict/static、远程定向及第七至第九根workspace测试通过，见[验证](FILESYSTEM_IDENTITY_PROOF_REUSE_VERIFICATION.md)及[摘要](evidence/filesystem-identity-proof-reuse-0497.json) | O(1)身份不声称检测保留全部元数据的原地写；内容仍由BLAKE3/Merkle覆盖证明。旧失败保留；第九根最终校验失败，原生ARM64/HDD/N门禁开放，execution_ready=false |
| Soak authority精确尾部边界 ADR-0498 | Implemented remote workspace passed：12e6450d先设计，c5b6c0fb以最多六次精确探测覆盖后继与刚提交pending；远程新合同1、原失败2及Soak组件78通过/0失败，第七至第九根workspace阶段均越过原失败点，见[验证](SOAK_AUTHORITY_TAIL_BOUNDARY_VERIFICATION.md)及[摘要](evidence/soak-authority-tail-boundary-0498.json) | DirectoryStamp不是唯一未变化证明；任何成员存在回退inventory/reconcile。第五根失败保留；第九根稍后在最终校验失败，原生ARM64/HDD/N门禁开放，execution_ready=false |
| Java源码编码门禁 ADR-0499 | Implemented remote full-stage passed：17056b82先设计，18dceb04交付唯一严格编译helper；`LC_ALL=C`远程编码合同、gate-tools和完整client SDK定向通过，第八、九根client SDK分别199/196秒退出0，见[验证](REMOTE_SDK_PORTABILITY_VERIFICATION.md)及[摘要](evidence/remote-sdk-portability-0499-0501.json) | 第七根94个不可映射字符失败保留；第九根稍后在最终校验失败，不能续接为L3。最低Java运行、双原生/HDD/N仍开放，execution_ready=false |
| Python wheel许可证布局 ADR-0500 | Implemented remote full-stage passed：400a6629先设计，a47e660c实现legacy/规范化布局唯一选择、源许可证内容绑定及5项正反合同；本地/远程setuptools 82双构建可复现，第八、九根完整client SDK通过，见[验证](REMOTE_SDK_PORTABILITY_VERIFICATION.md) | 不按工具版本分支、不放宽成员安全边界；弃用提示保留。第九根稍后在最终校验失败，发布矩阵/N门禁开放，execution_ready=false |
| Python wheel隔离烟测 ADR-0501 | Implemented remote full-stage passed：f2383830先设计，0a3276ed以离线`pip --target`、`python -I`和导入来源证明移除隐式venv依赖；无`python3-venv`远程环境定向及第八、九根完整client SDK均退出0，见[验证](REMOTE_SDK_PORTABILITY_VERIFICATION.md) | 不改变SDK依赖或放宽打包门禁；第九根稍后在最终校验失败，双原生/HDD和全部N仍开放，execution_ready=false |
| 固定源码tree身份合同 ADR-0502 | Implemented remote full-stage passed：955d5b3d先设计，263a6e10实现共通只读tree/clean/gitlink验证、legacy接线及持久fixture；本地自测/gate-tools/static与远程定向通过，第九根legacy writer 123秒退出0，见[验证](PINNED_SOURCE_TREE_IDENTITY_VERIFICATION.md)及[摘要](evidence/pinned-source-tree-identity-0502.json) | 第八根commit-envelope误拒绝及定向harness 126原终态保留；第九根稍后在最终制品身份校验失败，不拼接为L3。双原生/HDD/N仍开放，execution_ready=false |
| 封存生产制品与精确消费合同 ADR-0503 | Implemented remote exercised：b7aa3eac先设计，eddfb335实现原子封存、闭合清单、显式路径+摘要resolver、运行时接线及固定收据闭合；第十一根14份消费收据闭合且旧final verify通过，见[验证](SEALED_PRODUCTION_ARTIFACT_VERIFICATION.md)及[摘要](evidence/sealed-production-artifact-0503.json) | 第九根摘要漂移、第十根umask失败均保留；第十一根后置审计暴露来源模式传播，须由0505新候选重跑第十二根。双原生/HDD及全部N仍开放，execution_ready=false |
| 封存制品umask独立性 ADR-0504 | Implemented / superseded gap：dbc2fe63先设计，27acbeb5以staging显式0700及fd级模式落实；第十一根旧合同完整退出0，但远程`0500`来源仍传播为`0500`成员，证明本地`0755`来源覆盖不足，见[验证](SEALED_ARTIFACT_UMASK_VERIFICATION.md) | 第十根失败终态保留；来源模式独立由ADR-0505修复。第十一根不能作为固定`0555`证据，双原生/HDD及全部N仍开放，execution_ready=false |
| 封存可执行制品规范模式 ADR-0505 | Implemented / remote software L3 passed：d4efe229先设计、761bef9c澄清、2beb554d实现固定`0555`写入/清单/验证；本地13项双umask、4×3模式矩阵、`0500`产品流通过。第十二根74dfb378从setup完整执行并退出0，final verify及独立审计确认根/daemon/MCP/manifest为`0555/0555/0555/0444`，14份消费收据闭合，见[验证](SEALED_CANONICAL_MODE_VERIFICATION.md)及[摘要](evidence/sealed-canonical-mode-0505.json) | 第十一根旧合同通过但实际成员`0500`的失败证据保留；第十二根独立关闭该软件缺口。原生ARM64、双向互换、物理HDD及全部N仍开放，software_l3_pass=true、全产品execution_ready=false |
| 授权快照热更新与私有凭证来源 ADR-0506 | Implemented L2 / production daemon E2E passed：bc1949cf先设计，eaa76972实现共享不可变authorizer快照、严格单调generation、失败关闭/同内容恢复、跨代指标、私有文件no-follow读取和有界轮询；本地相关11项、daemon完整33项、主库859/0/42、strict/静态门禁及规定ARM64交叉通过。远程x86-64持久ext4 production制品完成旧key→N+1撤销、坏配置503、N+2恢复、重启与秘密扫描，见[验证](AUTHORIZATION_RELOAD_VERIFICATION.md)及[摘要](evidence/authorization-reload-0506.json) | 当前候选晚于第十二个完整L3，不能移记历史成绩；完整新L3及soak编排、mTLS/OIDC/短期token、对象/关系级ABAC、KMS、外部审计、break-glass、原生ARM64和全部N门禁仍开放，current-candidate software_l3_pass=false、execution_ready=false |
| 短期签名capability token ADR-0507 | Partial / 内核/provider/daemon来源及客户端/MCP安全交付：b1992211核心18项与provider11项通过、strict/规定GCC ARM64交叉和fuzz target编译；baf75fbb实现object-safe两codec/唯一轮询、三来源互斥、私有多行JSON和跨代指标sink；c7065d76/4a470d59关闭HTTP、Rust与五语言SDK的8～16,384字节主/审批合同；9acbe7f1/ac446f8d交付MCP私有审批SPI/grant快照；5717000c/66557bf1以单provider lease和真实双production进程关闭Rust/MCP范围，ADR-0511再关闭Rust/Go/Java 8/Python sync+async/TypeScript六通道签名治理、真实Deletion Ledger、重放/重启/最小权限和秘密扫描，见[设计](adr/0507-short-lived-signed-capability-tokens.md)、[内核/provider](AUTHORIZATION_SIGNED_TOKEN_VERIFICATION.md)、[来源](AUTHORIZATION_SIGNED_TOKEN_SOURCE_VERIFICATION.md)、[客户端](AUTHORIZATION_BEARER_SDK_VERIFICATION.md)、[MCP验证](SIGNED_DUAL_APPROVAL_PRODUCTION_VERIFICATION.md)与[SDK组合](SIGNED_SDK_GOVERNANCE_VERIFICATION.md) | 旧相关API组合141通过/5失败/26ignored的Retention期限失败仍保留；当前MCP/SDK production签名组合通过不覆盖该历史完整L2。coverage-guided campaign、算法性能、双原生运行及完整L3仍开放；远程OIDC已由ADR-0512独立交付scoped门禁，TLS/mTLS仍另行设计，execution_ready=false |
| 有界Bearer、五语言治理SDK与MCP私有审批 ADR-0508 A/B/C/D | Partial / scoped gates passed：A/B统一Rust/HTTP/Python sync+async/TypeScript/Go/Java的ASCII 8～16,384字节主/审批合同、治理helper、transport前拒绝与脱敏；C完成共通私有文件、ApprovalProvider、不可变grant、规范摘要/CSPRNG引用、独立并发和默认关闭治理工具；D先以同一provider lease和真实production daemon/MCP完成随机Ed25519、真实删除记录、负例、重试、两次TERM重启、trust失败关闭/升代撤钥和秘密扫描，再由ADR-0511以独立三凭据关闭六条SDK通道、中点重启及全局提交序号语义。当前完整客户端门禁、MCP常规101项、production子门禁3项、SDK production组合及规定GCC 14.2.0 ARM64全workspace交叉通过，见[SDK验证](AUTHORIZATION_BEARER_SDK_VERIFICATION.md)、[C设计](adr/0509-mcp-private-approval-broker.md)、[MCP production](SIGNED_DUAL_APPROVAL_PRODUCTION_VERIFICATION.md)与[SDK组合](SIGNED_SDK_GOVERNANCE_VERIFICATION.md) | 完整L3、性能/fuzz、credential轮换soak和原生ARM64运行仍开放；TLS/mTLS与远程OIDC不由本组合替代，execution_ready=false |
| 五语言SDK签名双审批production组合 ADR-0511 | Implemented / scoped production gates passed：共通测试签发器由MCP与SDK E2E复用且不进入生产依赖；六个隔离执行通道（Rust/Go/Java 8/Python sync/Python async/TypeScript）各使用独立initiator/approver/reader签名token及真实DeletionRecord，完成建立/重放/解除/重放；一次原子六记录reap避免水位漂移，中途TERM重启后逐字段保持；0600场景、30秒/2 MiB runner边界和统一秘密扫描通过。完整客户端门禁、MCP回归、production组合、strict语言门禁及固定GCC 14.2.0 ARM64 workspace交叉退出0，见[设计](adr/0511-five-language-signed-governance-e2e.md)与[验证](SIGNED_SDK_GOVERNANCE_VERIFICATION.md) | 不替代TLS/mTLS、远程OIDC、原生ARM64运行、物理HDD性能、外部审批/WORM、完整L3或长稳；全产品execution_ready=false |
| 有界远程OIDC Discovery/JWKS来源 ADR-0512 | Partial / scoped production E2E and deterministic nonfunctional gates passed：完成严格config/discovery/compose、双槽耐久单调cache、TLS 1.3/无redirect/无proxy/DNS固定的production fetch、全issuer原子refresh、双时钟陈旧窗口、指数退避/确定性抖动、固定指标和daemon第四互斥授权源；本地配置/CA热更新按“完整验证→cache fsync+原子rename→provider切换”，请求路径零网络。相关crate 24项、daemon 42项、授权API 8项、testkit 43项、真实production TLS E2E 2项及规定GCC ARM64交叉通过。production持久盘门禁以32 issuer/8并发/20轮完成1,280次200/304 fetch，最新P99 89.340毫秒、RSS增量294,912字节、FD 7→7；10,000次unknown-kid共21.111毫秒且fetch增量0。ADR-0513又完成10,000失败round资源/cache不变性、65次虚拟退避、30对静态trust性能、本机clean有限ASan/Miri及远程x86-64有限LSan门禁，见[设计](adr/0512-bounded-remote-oidc-jwks-source.md)与[验证](OIDC_AUTHORIZATION_SOURCE_VERIFICATION.md) | 真实wall-clock持续失败daemon长稳、ARM64 LSan、双原生定时长期job实际成功、原生ARM64与双原生TLS/cache/换钥E2E及完整L3仍待完成；不提供token签发/登录，不替代入站TLS/mTLS、KMS、外部审计或完整IAM，execution_ready=false |
| OIDC持续失败与解析器Fuzz ADR-0513 | Partial / deterministic and clean x86-64 gates passed：32 issuer首次成功后10,000失败round共160,000 fetch，峰值8、P99 67微秒、线程CPU 0.435秒、RSS增量77,824字节、FD归还，cache字节/sequence/generation/semantic digest不变；一小时虚拟退避65次并精确失败关闭。初测发现并修复错误返回前未drain已abort future。静态trust与OIDC composition的30对AB/BA wall P95比0.9764，paired wall/CPU 95%上界+0.3343%/+0.0254%。三个authorization target直接调用生产token/config/discovery/JWKS/cache解析，提交含有效/重复/私钥/127～129字节边界语料；`ee9e049a` clean树上ASan各100,000次，Miri严格provenance/alignment 1+2项通过；远程clean `4ca0c5ec`原生x86-64/ext4/GCC 14.2.0隔离容器再以LSan开启各100,000次，总300,000次、零sanitizer错误/artifact。共通runner旧MCP入口2,000次回归通过；双原生每周job已接线且nightly日期/commit错配已失败关闭修正，见[ADR](adr/0513-oidc-adversarial-nonfunctional-and-parser-fuzz.md)与[验证](OIDC_AUTHORIZATION_SOURCE_VERIFICATION.md) | ARM64 LSan、定时job实际成功、长期campaign、原生ARM64和真实wall-clock daemon长稳仍开放；execution_ready=false |
| OIDC真实墙钟Daemon故障长稳 ADR-0514 | Implemented / scoped clean smoke passed：完成模块化共通TLS IdP/daemon/probe、production runner、十阶段真实墙钟状态机、不可变计划与摘要链segment、计划重读、cache树摘要、`/proc`资源/线性漂移观测、失败checkpoint、秘密扫描及进程内Git/工具链认证复核；首轮后按每小时重启/每四轮换钥，避免高频重启掩盖漂移。开发smoke识别并修复陈旧cache启动退出及304早于慢盘持久发布的竞态：stale仅构造unavailable authorizer，状态机同时等待refresh success/cache publication。定向E2E 2/2、harness 14/14、strict Clippy及规定ARM64交叉通过；clean `e3b0f164` x86-64持久盘120秒smoke完成1周期/3段/129样本，十阶段全覆盖、授权P99 1.0793毫秒，报告按不可升级规则为`certified=false`，见[设计](adr/0514-oidc-wall-clock-daemon-soak.md)、[验证](OIDC_WALL_CLOCK_SOAK_VERIFICATION.md)及[摘要](evidence/oidc-wall-clock-soak-0514-smoke.json) | x86-64与ARM64各自原生24小时认证尚未执行；交叉编译/虚拟时间/中断run/短smoke/云虚拟盘均不能替代，完整L3与物理HDD门禁独立开放；execution_ready=false |
| 入站TLS 1.3、mTLS与工作负载身份 ADR-0515 | Partial / 服务端、客户端、连接资源及撤销轮换专项通过：7ea99673先设计，db656e6e实现独立transport-tls crate、严格配置/材料、TLS 1.3 server与mandatory-mTLS、唯一规范SPIFFE URI SAN、identity×Bearer交集、单调整体热更新、请求级generation门禁、readiness/metrics和daemon接入；ADR-0516关闭六SDK/MCP一致安全TLS配置及同一production daemon真实组合，ADR-0517关闭连接全生命周期与四类各10,000次资源门禁，ADR-0518关闭CRL真实撤销/到期、防回滚、同socket HTTP2代际栅栏及两CA联合轮换/重启，见[服务端验证](INBOUND_TLS_VERIFICATION.md)与[客户端验证](CLIENT_MTLS_VERIFICATION.md) | 已验证协议/身份/权限/热更新/资源/撤销/联合换根主要正反路径。配置/PEM/DER/SAN fuzz、握手/复用性能A/B、原生双架构运行、24小时轮换及完整L3仍开放；不以当前OIDC soak替代，execution_ready=false |
| 客户端mTLS与MCP传输安全 ADR-0516 | Implemented / scoped production gates passed：cd633962先设计，cb45c510按六通道/MCP统一四字段交付TLS1.3 only、显式CA唯一根、client cert/key配对、server-name与URL host一致性、私有稳定有界文件、默认transport与自定义transport互斥、热路径零文件读取及分语言模块。Rust 75项、Go test/vet/race、Java 8 strict/TLS、Python lint/mypy/tests、TypeScript strict/lint/tests和67成员可复现npm包的完整SDK门禁退出0；MCP常规101项/2忽略及production专项、同一mandatory-mTLS production daemon七通道真实读写、数据库verify/秘密扫描、规定ARM64 workspace交叉和architecture/formal门禁通过，见[设计](adr/0516-client-mtls-and-mcp-transport.md)与[验证](CLIENT_MTLS_VERIFICATION.md) | 关闭ADR-0515客户端接入缺口，不关闭10,000连接/RSS/FD、握手与复用性能、fuzz、HTTP2/CRL/联合轮换、原生双架构、24小时、物理HDD或完整L3；execution_ready=false |
| 入站TLS全生命周期准入与10,000连接资源门禁 ADR-0517 | Implemented / scoped clean production gate passed：4b3ec4d7完成严格连接配置、Linux FD余量与跨代有效全局硬上限、listener/快照双层permit、规范IP配额、贯穿HTTP生命周期的RAII owner、取消安全握手终态、守恒指标、共通PID采样与持久盘runner。clean production正式门禁四类各10,000次accept全部通过，总86.251秒；最终FD 13→13、线程33→34、RSS增长4,816,896字节，连接/握手/队列峰值32/16/1，合同失败0且释放后可信握手恢复，见[设计](adr/0517-inbound-tls-lifetime-admission-and-load-gate.md)、[验证](INBOUND_TLS_VERIFICATION.md)与[证据](evidence/inbound-tls-load-0517.json) | 关闭ADR-0515的10,000连接/RSS/FD/permit/队列恢复缺口；不声称性能改善。握手/复用性能A/B、parser fuzz、双原生、24小时轮换、物理HDD和完整L3保持独立开放，execution_ready=false |
| CRL单调撤销、HTTP/2代际栅栏与联合轮换 ADR-0518 | Implemented / scoped clean production gate passed：672adba7先设计；2f094de4实现独立RevocationState、激活前完整DER/freshness/当前CA签名/scope/number、subject+SPKI authority连续性、相交trust防回滚、真实到期统一失败关闭；7843a373交付失败候选watch去重、裸h2同socket状态机、两CA联合轮换/重启；960a7767/666867ff增加提交/二进制绑定并固定GCC 14.2.0。TLS 24项、daemon2项、API1项、既有E2E2项、新状态机1项、load编译、strict/architecture/formal和ARM64全workspace交叉退出0，见[设计](adr/0518-crl-monotonicity-http2-and-joint-rotation.md)、[验证](INBOUND_TLS_VERIFICATION.md)与[证据](evidence/inbound-tls-rotation-0518.json) | clean状态机13.416秒；4条物理h2连接200→503，撤销/未撤销、错误候选、真实nextUpdate、fresh恢复、完全换根和重启通过；reload failure=2、错误候选日志=1、连接12=11+1、合同失败0。fuzz、性能A/B、双原生、24小时、物理HDD及完整L3仍开放，execution_ready=false |
| 远程冻结Soak诊断 ADR-0493 | Diagnostic passed：同一SHA `3d185ac7...f3c9`冻结ELF经远端依赖/28项清单预检后，默认/单线程/默认A-B-A分别28/28、wall 1/2/1秒且运行期零污染；45个准入样本中一次CPU突发正确清零，见[验证](INTEGRATION_0493_VERIFICATION.md)及[脱敏摘要](evidence/integration-0493-success.json) | 低负载远端未复现0491，不支持默认并发必然失败；环境参与更可信但非唯一证明，产品/测试代码不改。5个原始文件含账户home前缀，私有原件不改写/不发布且公开摘要哈希绑定；地址/认证材料零出现。不是本机L3、原生构建、ARM64或物理HDD认证；execution_ready=false |
| Soak进程deadline诊断 ADR-0492 | 本机准入未通过且零测试执行：保持0491失败及375284bc产品候选不变；同一SHA `3d185ac7...f3c9`的冻结测试二进制原计划按默认/单线程诊断/默认A-B-A各一次并逐秒记录运行期PSI，见[设计与终态](adr/0492-soak-process-deadline-diagnosis.md) | 连续75个以上联合样本期间I/O full反复越过5%，在任何A1命令创建前有界停止；不是测试失败或通过，不改代码/deadline/断言/矩阵、不循环碰绿。经授权转ADR-0493远程诊断；execution_ready=false |
| Java连接修复稳定批次L3 ADR-0491 | Failed：冻结375284bc/tree 4ee71826；联合PSI连续12样本、preflight/loopback/静态/严格Clippy/完整测试编译通过。workspace前缀1,997/10/47，唯一失败harness `cognivium-soak-process`为18/10/0且10项被deadline遮蔽，见[终态](INTEGRATION_0491_VERIFICATION.md)及[摘要](evidence/integration-0491-failure.json) | 同一冻结测试二进制在0489默认并发28/28、1.62秒通过；本次16.28秒且失败后I/O PSI高，但缺运行期序列，根因未闭合。ARM64及后续production/SDK/Retention/E2E未执行，不续接或拼接；按ADR-0492先诊断，execution_ready=false |
| Java HTTP错误连接处置 ADR-0490 | Implemented（相关L2）：8b1ce5f7先设计，b29e35fb实现仅2xx可复用；39增/3删且无API/服务端/重试变化。Java8严格编译、137个major52 class、740具名合同、socket/TLS及原case13/22真实daemon精确链全部通过，见[验证](JAVA_HTTP_ERROR_CONNECTION_VERIFICATION.md)及[证据](evidence/java-http-error-connection-0490.json) | 0489原失败保留且不得续接；完整Java最低版本原生运行、新完整L3、双原生/HDD/性能/安全/断电/长稳仍开放，execution_ready=false |
| 双Retention测试准入软件L3 ADR-0489 | Failed：冻结4c5849af/tree 44064926，稳定PSI等待391秒后准入；preflight/loopback/静态、workspace 3,526/0/135、ARM64交叉、production、五SDK/C ABI/MCP及五SDK daemon E2E均通过。Retention控制26项24通过/2失败，见[终态](INTEGRATION_0489_VERIFICATION.md)及[摘要](evidence/integration-0489-failure.json) | case13/22均为Java同连接首个403后复用、第二个管理写`Broken pipe`；鉴权前置及禁止写自动重试不变。后续publication/legacy/八daemon/MCP E2E/final未执行，不拼接前缀，execution_ready=false |
| Retention测试准入稳定批次L3 ADR-0485 | Designed：冻结17ee06f8/tree 13c4b32c；在0483夹具修复和0484默认并发L2通过后，只执行一次默认线程完整软件链，见[设计](adr/0485-retention-test-admission-stable-batch-l3.md) | 尚未执行；不得续接0482、改线程/期限/gate或拼接旧成绩。即使通过也不覆盖双原生/物理HDD/性能/安全/长稳N门禁，execution_ready=false |
| Retention耗盘矩阵并发准入 ADR-0484 | Implemented（test-only L1/L2）：0482冻结程序两组二路4/4一次通过；共通safe Rust FIFO容量2/有界队列/10分钟失败关闭已接全部11个WAL/process外层矩阵。gate6、testkit41及默认并发Retention 138/0/7通过，真实tickets 0～10、peak active2/waiting9；strict与原ARM64交叉通过，见[验证](RETENTION_TEST_LOAD_ADMISSION_VERIFICATION.md)及[证据](evidence/retention-test-load-admission-0484.json) | 产品期限/矩阵/默认线程/独立runtime合同均不变，不是生产host governor或性能门禁。0482原L3仍失败；test-only修复已形成新稳定批次，下一步只启动一次新L3，execution_ready=false |
| Retention L3失败分层 ADR-0483 | Implemented/diagnosed：源码修改前以0482冻结程序在PSI 3.34%下将四个Retention失败各隔离一次，4/4通过；随后test-only设备resolver保持128字节生产边界、改用唯一UTF-8 basename，精确1/1、模块7/7及workspace strict Clippy通过，见[验证](L3_FAILURE_DIAGNOSIS_0483_VERIFICATION.md)及[证据](evidence/l3-failure-diagnosis-0483.json) | 隔离测试自身把PSI最高推至23.39%，只能确认本轮单项未复现/与默认并发组合相关，不能关闭0482失败或证明单一环境根因；未改期限/线程/矩阵/帽。下一步先量化跨实例I/O和排队，新稳定候选前不得重启L3，execution_ready=false |
| Retention耐久优化稳定批次L3 ADR-0482 | Failed：冻结98faa366的一次链在preflight/L0/strict/测试编译通过后，workspace实际前缀3,314通过/5失败/121忽略并退出101，见[终态](INTEGRATION_0482_VERIFICATION.md)及[摘要](evidence/integration-0482-failure.json) | 一个设备身份长路径夹具失败，四个Retention pause/原期限失败；后续cross/production/SDK/ABI/MCP/E2E未执行，不继承旧成绩、不重跑同候选。默认Durable，execution_ready=false |
| Retention可重算run真实配对 ADR-0481 | Implemented（软件L1/L2与formal）：184e60f7先设计、8b7879ec实现；testkit35/runtime18/Paged129/Engine31/HTTP3/Python8、strict Clippy、原ARM64交叉及静态门禁通过；冻结f281ffea的production三类各30对、180 actor完整，见[验证](RETENTION_RECOMPUTABLE_PAIRED_VERIFICATION.md)及[证据](evidence/retention-recomputable-paired-0481.json) | 四表68次run sync与metadata差分被30次实际证明；external CI全负且P95改善64.80%，但两个无run控制组及PSI资格失败，numeric/default false。HDD/双原生/规模/RSS/P99/断电/L3/N开放，默认Durable，execution_ready=false |
| Retention可重算中间run ADR-0480 | Implemented（软件L1/L2）：7c5af3e0先设计、ac667381实现；External Sort47/fault4/Retention Paged129/Engine5/CLI3通过，strict Clippy、原ARM64交叉及静态门禁通过，见[验证](RETENTION_RECOMPUTABLE_RUNS_VERIFICATION.md) | 默认Durable与旧摘要/故障语义不变；显式Recomputable只供固定authority全量重建，精确sync/skip及摘要绑定。0481已完成production 30对但因控制组/PSI未获数值资格；物理HDD/双原生/规模/RSS/P99/断电及L3/N开放，默认false，execution_ready=false |
| Retention外排同步归因 ADR-0479 | Implemented（诊断）：37c3e0f3先设计、7b1f6956实现；新9/复用22工具合同、静态门禁及实际普通production六臂通过，Rust源码相对受测f71ed3ef为空，见[记录](RETENTION_EXTERNAL_SYNC_ATTRIBUTION.md) | 外排每臂4 workspace/68 run sync，累计12.629/14.451秒；只证明本次高压trace的路径和量级，不是性能认证。后续0480已交付显式Recomputable软件路径但未获默认资格；默认Durable/Immediate及全部硬件/L3/N门禁开放 |
| Retention真实配对测量 ADR-0478 | Implemented（测量基础设施）：123853e5先设计、f71ed3ef实现；31不同合同通过（16新/15相关），strict/default/原cross/static通过，实际普通production三类各30对共180独立进程完整，见[记录](RETENTION_PUBLICATION_PAIRED_VERIFICATION.md)及[原始样本精简证据](evidence/retention-publication-paired-0478.json) | 整体数值未通过：外排区间跨零/P95回退2.96%；退出2保留，不挑绿，默认Immediate。后续0479定位逐run同步为主要线索，但未优化/改默认；物理HDD/独占/规模/双原生/其余C和原全部L3/N、旧三失败仍开放，execution_ready=false |
| Retention绑定发布策略 ADR-0477 | Implemented（B2相关L1/L2通过）：379ba7b6先设计、977235e6实现具体store借用绑定/独立冻结plan/精确构建加费用与final-open峰值/原limits与父费/漂移拒绝、Engine及CLI显式配置。124不同通过（14新/110相关）/2ignored，新旧各20 WAL与33独立进程，strict/default/原cross/static通过，见[记录](RETENTION_PUBLICATION_POLICY_VERIFICATION.md) | 未变新矩阵以原程序/源差异复用，不重复重型链；未知store/零费/原帽/缺scope拒绝，默认仍逐文件同步，无格式或SDK请求变化。后续0478本机原30对完整但外排数值拒绝；C默认/目标硬件及旧三项期限失败/慢尾和L3/N/双原生/HDD仍开放，execution_ready=false |
| 工作区耐久合批 ADR-0476 | Implemented（B1存储组件）：ee197cb6设计、39d58614实现规划/显式执行SPI/原FD有界集合/预付原父费/Manifest前joined屏障；3096f534反例确认历史retryable丢失、b3b5d7e8修复。原模块237/7、最终定向18及strict/default/原cross/static通过，去重238（13新/225相关），见[记录](WORKSPACE_DURABILITY_PUBLICATION.md) | B2后续0477已专项交付，0478本机原30对完整但外排数值拒绝；C默认/目标硬件仍待验；默认逐文件同步保持，不把存储SPI交付当端到端加速。原三项期限失败/历史慢尾及全部L3/N/双原生/HDD开放，execution_ready=false |
| 共通有界耐久屏障 ADR-0475 | Implemented（组件L1/L2通过）：b4bd2b34/65bcf8ac设计、a8455f14实施strict原账户捕获/同步backend SPI/借用FD/最多八参与者/原父费/启动门闩/必须join；4336ec17仅测试防悬挂。124不同通过（14新/110相关）、4ignored，strict/default/原cross/static通过，见[验证](GOVERNED_DURABILITY_BARRIER.md) | A组件交付；后续0476已接Local显式SPI，B2后续0477已专项交付；C默认/性能裁决待验。原sync_all语义/原账户/期限保持，无新默认或io_uring宣称。旧三项期限失败/历史慢尾及L3/N/双原生/HDD仍开放，execution_ready=false |
| Retention并发同步实例归因 ADR-0474 | Implemented（诊断交付，产品失败开放）：8e03e824/2fb65705先设计再实现原子owned快照；9cd47fcd/c5e47d58补显式终止状态机，旧严格接口不降级；227不同通过（14新/213相关），另1失败/5ignored，strict/default/原cross/static通过，见[验证](RETENTION_CONCURRENT_SYNC_DIAGNOSTIC.md) | 默认并发202/1/5，原两项未复现不关闭；新增catch-up进程Ready准备原30秒IO_OPERATION_DEADLINE，九文件sync累计29.405371秒。原工具1保留，仅离线恢复解析，不重跑产品；后续0475～0477已交付屏障、Local SPI及B2真实策略接线；C性能裁决待验；相关产品L2及L3/N未完成，execution_ready=false |
| Retention Go/Java追平 ADR-0473 | Implemented（本客户端L1/L2通过）：98801c37先设计/旧surface反例、ef921a4a实施、def99a89完整模块、becbaba4仅修实际健康观察身份；1045不同合同（203新/842相关），Go272/Java742含TLS4/tool25及六普通进程通过；strict/default/原cross/static通过，见[验证](RETENTION_GO_JAVA_CATCH_UP_VERIFICATION.md) | 精确u64/不可变值或标量快照/复制CAS、完整prepare持久化、有限会话/预算/七入口、跨语言suffix/消费/刷新/取消和TERM后原key确认/审计不重复已验证。Go skip1/无测试包/编译874不计，inventory26非全运行；本组五SDK/MCP接齐，原native失败/慢尾及全L3/N/双原生/HDD仍开放，execution_ready=false |
| Retention Python/TypeScript追平 ADR-0472 | Implemented（本语言L1/L2通过）：ae53f177设计、1a59eb75旧surface反例、37f37428实施、a913b8ec真实消费者；431不同合同（51新/380相关），Python323/TS80/tool24及新旧四普通进程通过；严格/包/原cross/static通过，见[验证](RETENTION_LANGUAGE_CATCH_UP_VERIFICATION.md) | 精确int/bigint/frozen、七固定入口/原预算/闭合输入、跨客户端suffix/prepared消费/Active刷新/取消、TERM后原key完整参数确认/审计不重复已验证。两live skip/编译873不计，inventory25当轮非全运行；后续0473补Go/Java，原native失败/慢尾、全L3/N/双原生/HDD仍开放，execution_ready=false |
| Retention Rust SDK/MCP追平 ADR-0471 | Implemented（本客户端L1/L2通过）：9757fabc设计、88a4519d旧surface反例、325b3df9实施、6da2e97d最终受测；181不同合同（18新/163相关），Client68/MCP84/tool23及六普通进程通过，见[验证](RETENTION_CATCH_UP_CLIENT_VERIFICATION.md) | 七typed/helper工具默认显式启用、精确整数/闭合schema/预算/单次调用、跨客户端/TERM及原key确认已验证；soft skip/ignored/编译872不计，inventory24当轮非全运行。后续0472补Python/TS；原失败/慢尾及全L3/N仍开放，execution_ready=false |
| Retention构建同步等待归因 ADR-0470 | Partial：ce3f3975先设计/a9049f05测试侧实施，固定八槽可关闭墙钟关联/精确身份，复用严格同步解析器；23不同通过（10新/13相关）、strict/default/原cross/static通过，见[验证](RETENTION_PUBLISH_SYNC_DIAGNOSTIC.md) | 原10秒精确用例实际一次通过，publish-open约169.56毫秒/13sync重叠140.553毫秒，原并发失败未复现不关闭；首次沙箱ptrace拒绝未执行产品，原终态保留。生产差异为空，非无扰动性能/物理HDD/原生ARM64认证；两条Engine失败及历史慢尾/L3/N仍开放，execution_ready=false |
| Retention构建期限阶段诊断 ADR-0469 | Partial：先设计后实施cfg(test)有界错误tag/code/progress/真实边界及原期限观测；L1三个新合同与原隔离通过，一次原默认并发组合195通过/1失败/5ignored；strict/default/原cross/static通过，见[验证](RETENTION_PREPARED_DEADLINE_DIAGNOSTIC.md) | 原0468失败本轮未复现不关闭；另一个原10秒持久化构建publish-open出现PAGED_RETENTION_BUILD_CLEANUP/IO_OPERATION_DEADLINE，阶段11.823680301秒；0470隔离同步归因未重现旧慢尾，不关闭等待原因；不放宽期限/并发/资源帽/断言或修改生产错误映射；execution_ready=false |
| Retention HTTP有界追平 ADR-0468 | Partial（功能已实现，关联验收未关闭）：a06613e4设计/真实七404，ad2ce5fb实施；0b5e5a51关联验证、e8ca600e最终等价显式签名。380不同通过（25新/355相关），另1构建期限回归失败；HTTP91/DTO34/tool22、新40 WAL、当前普通daemon新旧四E2E及strict/default/原cross/static通过，见[验证](RETENTION_HTTP_CATCH_UP_VERIFICATION.md) | 真实候选/lease/permit/预算跨请求拥有，七路授权/闭合输入、不可续期、取消实际释放、suffix/prepared消费/no-WAL刷新及原key/TERM验证；原失败日志保留，L2未全通过。inventory23非全23运行，ignored29/编译864/重复不计。五SDK/MCP追平、慢尾/L3/production/N/双原生/HDD仍开放；未合主线/发布，execution_ready=false |
| Retention原生线性追平与消费 ADR-0467 | Implemented（原生相关L1/L2通过）：e2a30aae设计/旧surface反例，ca8291c9实施，b2dcdbb0最终受测；339不同合同（30新/309相关），新40 WAL/66独立进程、原cold66及当前普通daemon三相关E2E；strict/default/原cross/static通过，见[验证](RETENTION_NATIVE_CATCH_UP_VERIFICATION.md) | 真实Ready/Retired/Active候选/lease/父费/permit、不可复制或serde、同head零扫描/I/O、累计suffix、原switch提交者/原key重开确认、observed证书与无WAL Active刷新、只读/预算/损坏/漂移/锁外析构验证。ignored28/编译/重复不计；HTTP/五SDK/MCP追平、原慢尾、全22 L3/production/N/双原生/HDD仍开放；未合主线/发布，execution_ready=false |
| Retention Go/Java规划及终态 ADR-0466 | Implemented（相关L1/L2通过）：d96be119设计/旧缺失反例，11876b3c实施，f0ff7e9a夹具修正，f700d709最终受测；839不同合同（102新/737相关），Go223/Java590/tool21及新旧5真实进程；vet/race/release8/TLS/strict/default/原cross/static通过，见[验证](RETENTION_GO_JAVA_RECLAMATION_VERIFICATION.md) | 模块化共通合同、精确u64、Go私有快照/atomic decode、Java不可变/防御复制、完整CAS/grace/limits持久化、跨客户端原key/TERM/旧token409、权限/审计/WAL已验证。失败保留、Go live跳过1不计；inventory22仅运行相关5。独立catch-up/慢尾/全22 L3/production/全SDK/N/双原生/HDD仍开放；未合主线/发布，execution_ready=false |
| Retention Python/TypeScript规划及终态 ADR-0465 | Implemented（相关L1/L2通过）：686ea0be设计/852db9af旧缺失反例，6cc2ccc8实施、0de7352d最终受测；378不同合同（49新/329相关），Python283/TS71/tool20及新旧4真实进程；严格/可复现包/离线安装/default/原cross/static通过，见[验证](RETENTION_LANGUAGE_RECLAMATION_VERIFICATION.md) | 模块化共通合同、精确u64、闭合深快照/实际frozen、完整CAS/grace/limits持久化、跨客户端原key/TERM/旧token409、权限/审计/零额外WAL均验证。失败保留、两live跳过不计。inventory21当轮仅运行相关4；0466后续补Go/Java及inventory22。catch-up/慢尾/L3/N/双原生/HDD仍开放；未合主线/发布，execution_ready=false |
| Retention Rust SDK/MCP规划及终态 ADR-0464 | Implemented（相关L1/L2通过）：61ee7e61先设计/51a5eaaf旧SDK编译及MCP注册反例，54bb8380/08cd0a17实施，1179c2c1最终cfg(test)受测；161不同合同（22新/139相关），Client60/MCP77/tool19及5实际普通产品进程；strict/default/原cross/static通过，见[验证](RETENTION_RECLAMATION_CLIENT_VERIFICATION.md) | 显式管理/默认关闭工具、精确整数/完整收据/闭合预算/单次调用、跨客户端原key及TERM已验证。E0283/沙箱/首并发oracle失败保留，并发未删除，原try-lock背压保持。0465后续补Python/TS，Go/Java/catch-up/慢尾/L3/N/双原生/HDD仍开放；未合主线/发布，execution_ready=false |
| Retention原生显式回收/失败废弃 ADR-0461 | Implemented（原生专项L1/L2通过）：2ec0a0f6设计/9433852d旧surface反例，8194ff8b实现，08985ceb相关模块受测、15e0772f测试cfg修正；292合同（16新/276相关），含40/60新故障场景、普通daemon三HTTP，strict/default/原cross/static通过，见[验证](RETENTION_NATIVE_TERMINAL_VERIFICATION.md) | 显式有界集合/CAS/grace、全批claim、原账本/父费、单点原始回执和逻辑/physical pending分离；原默认编译/清单/沙箱失败保留，ignored7不计。原生plan/HTTP后续0462/0463已完成；五SDK/MCP新helper、独立catch-up、旧慢尾/L3/N/双原生/HDD仍开放；未合主线/发布，execution_ready=false |
| Retention有界只读回收计划 ADR-0462 | Implemented（原生专项L1/L2通过）：e21143f2设计/8cdf1568旧surface反例，42d724e7/2d06323e/56c915ee实现；698不同合同（17新/681相关），只读probe SPI/真实跨Store及进程pin/冻结head分页/只读副本/原普通daemon三HTTP，strict/default/原cross/static通过，见[验证](RETENTION_RECLAMATION_PLAN_VERIFICATION.md) | 瞬时advisory不是claim/scrub/预约，实际终态重新复核CAS/grace；原夹具失败保留且25样本/原building16帽不变，14ignored不计。HTTP后续0463完成；五SDK/MCP新helper、独立catch-up、旧慢尾/L3/N/双原生/HDD仍开放；未合主线/发布，execution_ready=false |
| Retention规划/显式终态HTTP ADR-0463 | Implemented（HTTP专项L1/L2通过）：108c7df5设计/72229f11旧三404，f557f332实施/661e82ea测试接线修正；137不同合同（18新/119相关），含原生及HTTP预算/异步所有权/实际pin/WAL故障与普通daemon四HTTP、TERM原键重放/null物理进展/旧token409；strict/default/原cross/static通过，见[验证](RETENTION_HTTP_RECLAMATION_VERIFICATION.md) | strict真system管理、原body/deadline/caps、借用逻辑收据与本次物理进展分离；旧404/编译失败保留，ignored1不计。closed19仅执行其中4；五SDK/MCP新helper、独立catch-up、原慢尾/L3/production/全部N及双原生/HDD仍开放；未合主线/发布，execution_ready=false |
| 分页类型化I/O边界 ADR-0460 | Implemented（专项L1/L2通过）：0596c33f先设计/83512136六红反例，最终d2df93df；去重304合同（8新/296相关），paged122/runtime30/control78/HTTP53/common1/governor17/普通daemon三HTTP；strict/default/原cross/static通过，见[验证](PAGED_TYPED_IO_ERRORS_VERIFICATION.md) | 保留原code/message/retryable、容量/瞬态与永久分类、计费/短写/原scope恢复；Clippy/沙箱失败留存，ignored3不计，完整18进程未执行。原慢尾/catch-up/reclaim/L3/N/双原生/HDD开放；未合主线/发布，execution_ready=false |
| Retention原并发期限阶段诊断 ADR-0459 | Diagnostic：0cb92be7先设计、e545dbf7仅测试/工具；原默认并发paged116/0失败/0ignored、工具8通过；完整14阶段/2137sync/641 unfinished-resumed对关联，strict/default/原cross/static通过，见[裁决](adr/0459-paged-deadline-concurrent-stage-diagnostic.md) | 旧失败未重现，原30秒/1秒根因不关闭；清单格式runner失败保留。该轮未修复resident类型化I/O错误flatten，0460已续确定性反例/修复；没有生产策略/期限/同步改变或性能认证，execution_ready=false |
| Retention Go/Java显式scrub ADR-0458 | Implemented（专项L1/L2通过）：6ac30d90先设计/2fb9f5a2反例，8e1efa36实现；735不同合同通过（139新/596相关），Go184/Java529/工具17及实际普通daemon五进程，vet/race/Java8/TLS/strict/default/原cross/static通过，见[验证](RETENTION_GO_JAVA_SCRUB_VERIFICATION.md) | 精确u64、Go标量快照/持久化atomic、Java不可变六入口、无key单次fresh、closed完整证明/预算、真实损坏/还原/TERM均验证；失败保留，live跳过不计。inventory18完整组合尚未执行；原期限根因/catch-up/reclaim/L3/N/双原生/HDD开放；未合主线/未发布，execution_ready=false |
| Retention Python/TypeScript显式scrub ADR-0457 | Implemented（专项L1/L2通过）：27165a44先设计/c299bc56反例，7b3d6d46实现，49accb28仅TS夹具修正；327不同合同通过（28新/299相关），Python247/TS60/工具16/普通daemon四进程，类型/制品/strict/default/原cross/static通过，见[验证](RETENTION_LANGUAGE_SCRUB_VERIFICATION.md) | 精确u64、closed快照/无key、完整证明/预算、真实损坏/还原/TERM及原read/write/switch均验证；沙箱/cwd/原型失败保留，两live跳过不计。原inventory17快照保留，0458已补Go/Java及inventory18；原期限根因/catch-up/reclaim/L3/N/双原生/HDD开放；未合主线/未发布，execution_ready=false |
| Retention Rust SDK/MCP显式scrub ADR-0456 | Implemented（专项L1/L2通过）：db3a0d73先设计/旧工具反例，最终实现受测cc9b8c94；137不同合同通过（17新/120相关），SDK48/MCP69/工具15及实际普通daemon/MCP五进程、strict/default/static/原cross，见[验证](RETENTION_SCRUB_CLIENT_VERIFICATION.md) | 无key单次fresh检查、精确u64、默认关闭/管理权限、closed/原始重复帧、响应与预算校验、错误脱敏及TERM均验证；共通限额供switch复用，原切换回归通过。原inventory16快照保留，0457已补Python/TS及inventory17；Go/Java新scrub、原期限根因/catch-up/reclaim/L3/N/双原生/HDD开放；未合主线/未发布，execution_ready=false |
| Retention HTTP显式代际scrub ADR-0455 | Implemented（HTTP单元L1/L2通过）：f2e4b172/9b1d329d先设计、旧404反例，6b570dc0实现，最终edb9678d；113不同合同通过（12新/101相关），含默认并发API56/原生17/DTO21/工具14及实际普通daemon五HTTP、OpenAPI/strict/default/static/原cross，见[验证](RETENTION_HTTP_SCRUB_VERIFICATION.md) | fresh base检查、授权先行、无key/query、不写WAL/修复/清fence；真实队列/metadata暂停/abort父费及TERM已验证。原inventory15快照保留，0456已补Rust/MCP及inventory16；另四语言新scrub、原期限根因、公开catch-up/reclaim、完整L3/N及双原生/HDD仍开放；未合主线/未发布，execution_ready=false |
| Retention期限慢尾/阶段可达性诊断 ADR-0454 | Diagnostic（原组合失败未关闭）：90db12e8先设计，f2e4b172记录原参数syscall结果；两项隔离诊断分别1.00/2.41秒通过，见[诊断](adr/0454-retention-deadline-tail-and-phase-reachability.md) | 初轮ptrace沙箱拒绝保留；未改期限/并发/同步策略，不把隔离通过计入0453或冒充慢尾根因修复，execution_ready=false |
| Retention原生代际scrub ADR-0453 | Implemented（原生专项通过，完整相关L2未通过）：077238d4先设计、9ec92ba2实现，共通inspection/factory/read-only observer/真实pin与父费；最终受测3f752559，21新合同全通过，去重435通过/2失败/10忽略，见[验证](RETENTION_GENERATION_SCRUB_VERIFICATION.md) | scope仅不可变base；不写WAL/安装/修复/清fence。Engine control78/runtime29及四旧HTTP通过，strict/default/static/原cross通过；两项paged期限失败及runner原exit1保留，缓存移存后的末态身份核验不冒充产品通过。0455已补HTTP专项；五SDK/MCP新scrub、公开catch-up/reclaim、完整L3/N、双原生/HDD及历史慢尾开放；未合主线/未发布，execution_ready=false |
| Retention控制客户端组合门禁 ADR-0452 | Implemented（专项L1/L2通过）：ff087255先设计/工具反例，b18ab668首轮后6deeb054先补普通服务特性设计/配置反例，最终2f8edda4；25工具合同与14项真实HTTP/五SDK/MCP合同共39不同用例通过，已接verify/双原生quality各一次，见[验证](RETENTION_CONTROL_CLIENT_GATE_VERIFICATION.md) | dev普通服务features实际通过，初轮测试features证据保留；不改生产源码/限额，inventory/0项/ignored/程序身份失配拒绝。新production分支/完整L3/远程双原生、历史间歇根因、独立catch-up/scrub/reclaim及全部N开放；未合主线/未发布，execution_ready=false |
| Retention Go/Java切换 ADR-0451 | Implemented（专项L1/L2通过）：7f397eb1先设计/旧surface反例，08bc09f8实施；a60a194d先补持久化设计/丢CAS反例，最终cefa4dce。580不同用例通过（183新/397相关），含Go176/Java400及真实四进程链、vet/race/严格Java8/TLS/root strict/default/static/原cross，见[验证](RETENTION_GO_JAVA_SWITCH_VERIFICATION.md) | 显式CAS、严格原请求JSON、原key/limits/期限/帽及单次交换不变；TERM原Active重放/权限/审计实际通过。反例保留，race不重复累计/live跳过不计；0452已接常规组合门禁；独立catch-up/scrub/reclaim、新L3/production与全部N开放；未合主线/未发布，execution_ready=false |
| Retention Python/TypeScript切换 ADR-0450 | Implemented（专项L1/L2通过）：b9285348先设计/旧surface反例，454d0e99实施，组件44ef5f79、最终实际1064d647；284不同用例通过（52新/232相关），含Python229/TS52/真实三语言switch/write/read三进程链、可复现包/严格类型/root strict/default/static/原cross，见[验证](RETENTION_LANGUAGE_SWITCH_VERIFICATION.md) | required CAS、原key/limits、响应帽/期限、最小权限及原Active收据TERM恢复不变；夹具/沙箱/类型/403/runner失败保留，两个live跳过不计。0451已补Go/Java；0452已接常规组合门禁；独立catch-up/scrub/reclaim、历史慢尾/长稳、新L3/production与全部N开放；未合主线/未发布，execution_ready=false |
| Retention Rust SDK/MCP切换及严格输入 ADR-0449 | Implemented（专项L1/L2通过）：9b9840d8先设计、4b45a578旧工具反例、53321192实施，最终受测ffd7a556；109不同用例通过（22新/87相关），含SDK41/MCP61、诊断4、实际三进程链及strict/default/static/原cross，见[验证](RETENTION_SWITCH_CLIENT_VERIFICATION.md) | 精确CAS/原key/原期限/cap/默认off不变；原始重复字段、转义等价、shape/帧上限及TERM恢复有实际证据。旧编译/夹具/沙箱/合同失败保留；0450已补Python/TS，0451已补Go/Java；独立catch-up/scrub/reclaim、L3/production与全部N仍开放；未合主线/未发布，execution_ready=false |
| Retention HTTP激活/回滚 ADR-0448 | Implemented（专项L1/L2通过）：ddbef03c先设计、e806f851旧404反例、15767022实现；71不同用例通过（16新/55相关），含默认并发API45与四项实际daemon E2E、strict/default/static/原cross，见[验证](RETENTION_HTTP_SWITCH_VERIFICATION.md) | 原期限/cap/默认并发不变，精确CAS、独立幂等键、abort持费及原收据恢复；Engine/WAL/格式未改。0449已补Rust SDK/MCP、0450已补Python/TS切换；0451已补Go/Java；独立catch-up/scrub/reclaim、历史慢尾/长稳、新L3/production与全部N开放；未合主线/未发布，execution_ready=false |
| Retention HTTP共通有界调度 ADR-0447 | Implemented（专项L1/L2通过）：9865eabf先设计、9124e0f6真实阻塞反例、084bfe0c/0a6db822实施；392a0ece先补真实WAL异常设计、9bd2309e实施，最终81c4f5d4；41不同用例通过（14新/27相关），含默认并发API33、真实daemon读/写/build三E2E、strict/default/static/原cross，见[验证](RETENTION_HTTP_DISPATCH_VERIFICATION.md) | 原期限/父费/有限准入不变，abort持费及排队过期零I/O实际验证；后续0448接HTTP切换，当前通过不抹去历史慢尾。未合主线/未发布，后续0449 Rust/MCP及0450 Python/TS已接，0451已补Go/Java；独立catch-up/scrub/reclaim、L3/production与全部N仍开放，execution_ready=false |
| 有界驻留排序 ADR-0446 | Implemented / 验收Partial：488abf87先设计，最终a51a92a7；342不同用例有正例证据（12新/330相关），含字节等价/scrub、真实multi-run债务恢复、默认并发132通过/4忽略及99进程/60 WAL嵌套场景；同步225→197但非正式时延加速，见[验证](RETENTION_RESIDENT_SORT_VERIFICATION.md) | 原夹具2失败已扩展双路径验证；错误过滤器0项补成实际15项。该轮HTTP build原5秒超时和write 408保留，后续0447当前三HTTP E2E通过；不取消final同步，不宣称历史间歇全关闭。新L3/production、HDD/双原生/30对及全部N开放，execution_ready=false |
| Retention原生激活/回滚及前缀证明 ADR-0445 | Implemented / 验收Partial：ba30811b先设计，a663cebd先补安装类型/锁外析构/进程矩阵，最终c74422f5；193不同用例通过（26新/167相关），见[该轮验证](RETENTION_NATIVE_SWITCH_VERIFICATION.md)。后续0446新原生默认并发132通过/4忽略，含原7失败项与99进程/60 WAL场景，见[验证](RETENTION_RESIDENT_SORT_VERIFICATION.md) | 原123通过/7失败/4忽略及0446 HTTP失败保留；0447当前三HTTP E2E通过，历史间歇不据单次关闭，批次L3未验。cold/scrub仍全验证，prefix非磁盘健康证书；后续0448 HTTP/0449 Rust/MCP/0450 Python/TS已接；0451已补Go/Java；独立catch-up/scrub/reclaim、性能/HDD/双原生/新L3及全部N开放，execution_ready=false |
| Retention Go/Java管理写 ADR-0443 | Implemented（专项L1/L2通过）：da1dfe83先设计、998f3ba3实施，Go Unicode与有body重发修复；Java最终65e17d93。与0444合计235新/162相关共397不同用例通过，含Go100/vet/race、Java294及真实管理/原读/core重启3项；见[验证](RETENTION_NATIVE_MANAGEMENT_VERIFICATION.md) | 原surface/Unicode/自动重发/401/夹具/TLS取消失败全部保留，Java原main另通过不累计，Go live1跳过不计；84个class52不是Java8原生，未变Rust严格/交叉以SHA/差异复用。其他生命周期及最新L3/production/全部N开放，未合主线/未发布，execution_ready=false |
| Java单次交换传输 SPI ADR-0444 | Implemented（专项L1/L2通过）：1621e1e0先设计，ae422190分离SPI/DTO、HTTP1 codec、共享有界DNS/deadline和idle池；7b78ad47先补设计/真实TLS反例后65e17d93改为raw TCP优先取消。原401/407正文、actual fresh/reused断连、恶意帧/慢流/真实阻塞write、TLS正负及三实际daemon消费者通过；计数包含在0443共397内，不重复相加，见[验证](RETENTION_NATIVE_MANAGEMENT_VERIFICATION.md) | 默认直连/HTTP1、系统信任根/HTTPS hostname；该历史基线允许TLS1.2+，当前实现已由ADR-0516收紧为TLS1.3 only并增加mTLS。无全局JVM重试设置；一万次有界突变仅1项smoke。Java8原生/长期并发/资源/DNS饱和/完整fuzz/独立安全/TLS性能待验；Go无body安全读底层重试另审计。Rust原cross非原生ARM64，execution_ready=false |
| Retention Python/TypeScript管理写 ADR-0442 | Implemented（专项L1/L2通过）：117b0c24先设计，87ec519a实施、7a358a5e真实None修复；4f4c7c02先补超大timeout反例/设计，96977cc4最终修复及受测。95新增/137相关共232不同用例成功，含实际sync/async/Node→daemon三代权限/物理失败进展/审计/TERM原收据；严格/可复现包/离线安装/static/原cross通过，见[验证](RETENTION_LANGUAGE_MANAGEMENT_VERIFICATION.md) | 公共surface、None、lint/type/cwd及六项OverflowError反例保留；两项live跳过不计，程序/输入相同的未变结果复用有SHA与差异证明。Go/Java后续0443/0444专项通过；其他生命周期、长稳预检/历史间歇根因、新L3/production及全部N仍开放，未合主线/未发布，execution_ready=false |
| Retention Rust SDK/MCP管理写 ADR-0441 | Implemented（专项L1/L2通过）：18f7e859先设计/真实旧工具反例，ae3f2362实施、e1309cd4最终受测；20新/64相关共84不同用例，实际SDK/MCP交叉操作/权限/物理失败进展/审计/TERM重放及strict/static/原cross通过，见[验证](RETENTION_MANAGEMENT_CLIENT_VERIFICATION.md) | 帧/沙箱/strict失败保留；后续Python/TS已由0442专项交付，不计入本行84项。Go/Java后续0443/0444专项通过；其他生命周期、长稳预检/历史间歇根因、新组合L3/production和全部N仍开放，未合主线/未发布，execution_ready=false |
| Retention HTTP build→Ready ADR-0440 | Implemented（专项L1/L2通过）：0c1f298e先设计/真实404反例，09640670实施、ec0bb1b9最终受测；12新/89相关共101不同用例成功，含有界排队/abort持费/实际失败进展、真实daemon审计/TERM重启、strict/static/原cross，见[验证](RETENTION_HTTP_BUILD_VERIFICATION.md) | 编译夹具/沙箱失败保留；Rust/MCP与Python/TS管理写后续见0441/0442；Go/Java后续0443/0444专项通过；其他生命周期、长稳预检、原间歇根因、新组合L3/production及全部N仍开放，未合主线/未发布，execution_ready=false |
| Retention源回放无副作用预检 ADR-0439 | Implemented（本优化专项通过）：53caa14a先设计及真实Engine零I/O反例，bd41c29d实施共通只读candidate检查/可选逻辑source SPI/原Engine账本与Prepared构建接线；5新/209相关共214不同用例通过，含原默认并发runtime29、Ready20/33/3矩阵、strict/static/原cross，见[验证](RETENTION_REPLAY_PREFLIGHT_VERIFICATION.md) | 确定的无效workspace I/O归零，不宣称完整工作计划/健康证明或所有历史超时根因已修复；HTTP build已由0440专项交付；其余生命周期/五SDK/MCP写/长稳预检/新L3/production及全部N仍开放，未合主线，execution_ready=false |
| Retention原生build→Ready ADR-0438 | Partial（原生已实现、后续0439所选L2通过）：0abb7e83/6113598d先设计，6589f157/ed821f74实施实际固定源/共享预算与permit/精确隔离/最终FullArtifact/原Ready幂等提交；016587df边界与导出。22新测试含WAL20/进程33/prepare后到期3场景通过，其余172相关及strict/static/原cross通过，见[验证及历史失败](RETENTION_BUILD_READY_VERIFICATION.md) | 原runtime默认并发28通过/1失败保留；后续0439确定优化及新候选runtime29/所选L2通过，不追溯改写旧失败或宣称全部间歇根因关闭。HTTP build见0440专项；其余生命周期/五SDK/MCP写/长稳预检/新L3及全部N开放，未合主线，execution_ready=false |
| Retention昂贵操作共享准入 ADR-0437 | Implemented（原Active专项；0438已接原生build）：9797fba5先设计，真实并发反例后b3cc7938实现单AtomicBool/RAII permit、重开接线及error/unwind清理；14新增/151相关共165不同用例有效成功，含真实分页制品、旧handle保留和held permit期间业务delta/reaper，strict/static/原cross通过，见[验证](RETENTION_OPERATION_ADMISSION_VERIFICATION.md) | 低层算法内核不含Engine锁；0438原生build/Ready及精准prepare交错/WAL20/进程33已有专项证据，但其默认并发失败未关闭；HTTP build见0440专项；其余生命周期及五SDK/MCP写、原间歇根因、长稳预检与L3/production/全部N仍开放，未合主线，execution_ready=false |
| WAL前绑定回收整批准入 ADR-0412/0415/0416 | Partial：83b13ed0统一generic Retired/Failed/Index claim、原父费用、借用选择及精确receipt；35f9ae69关闭真实Storage fence错误隔离；ADR-0416七边界88场分阶段覆盖，7fdb574a的84场/20项消费者/Local107项+4忽略及all-feature strict通过，9783c573补缺default strict/soak3项/原cross通过，见[整批准入](RECLAMATION_BATCH_ADMISSION_VERIFICATION.md)及[实际矩阵](RECLAMATION_TRANSITION_MATRIX_VERIFICATION.md) | 独立分支未合入；其他生命周期组合、物理pending持久账本/双父sync恢复、有界全局债务/历史预算、Ready收养、公开HTTP/SDK/MCP及主线L3/N待完成；全部历史真实错误、夹具和default strict失败保留，不以不同源码零散成功替代完整生产认证 |
| 原账户恢复会话/Engine双父屏障 ADR-0417 | Partial：共通namespace try-lock、原费用/累计预算/捕获期限、FD身份与双sync、AbsentAfterBarrier及Catalog-bound原位claim已实现；原专项及失败见[验证](RECLAMATION_RECOVERY_SESSION_VERIFICATION.md)；0418/0419补齐借用分页、全局Index/Retention启动/维护续跑、历史Index原父费及锁外IO，并有实际专项/消费者/原cross证据 | 原Retired消费者期限失败根因仍开放；本轮12项通过不关闭旧失败。未合入；bounded purge、常驻历史预算、Ready/公开控制及新L3/N未完成，旧源反例/失败不移记 |
| 借用式回收分页 ADR-0418 | Partial：固定upper/完整context/实例identity、256 examined上限、原父费用游标及两个Catalog实际借用实现；150通过/4忽略，2fc3871a Debug修正strict/静态补缺通过，见[验证](BORROWED_RECLAMATION_WINDOW_VERIFICATION.md)；实际Engine消费者按0419接线验证 | 不以基础SPI替代全部产品；原Debug失败保留，未重跑无关workspace/SDK/生产N；历史常驻预算与bounded purge仍开放 |
| 全局制品债务协调 ADR-0419 | Partial：真实双域公平续页、可写启动/无rebuild维护/有界scoped槽、只读完整页与governed presence、锁外FS、真实worker unwind重试及费用释放；专项/直接消费者/两种strict与原cross通过，见[验证](ENGINE_GLOBAL_ARTIFACT_DEBT_VERIFICATION.md) | 原编译、五页启动准入、poison反例与default lint失败保留；后续0433以旧程序证实4个回收测试oracle未跟随启动补偿，先设计再加强恢复后精确隔离/联合内容断言，19项回收模块通过。不关闭原间歇性根因/L3/N；后台purge后续0421～0426已专项接线，完整持久公平计量仍开放 |
| 累计预算目录窗口 ADR-0420 | Partial：共通reader显式句柄期限和1..=64累计candidate窗口，前扣费/EOF/拒绝零推进/执行错误fence；03d12110专项及直接消费者44项、strict/静态通过，见[验证](DIRECTORY_WINDOW_VERIFICATION.md) | 首runner失败保留，没有重编/重复通过用例；后续Local单树/根接线见ADR-0421/0422。后台公平续跑/完整收据、背景接线、双原生/物理HDD及L3/N仍开放 |
| 单树治理后序清理 ADR-0421 | Partial：完整嵌套校验后逐成员unlink/rmdir、原父费/累计预算、marker最后/父sync完整收据；Local实际删除分支替换递归计数及remove_dir_all，原域/显式账户绑定；db2受影响19项（含9真实进程中断）、strict/static/原cross，后续期限/只读3项及default strict补缺通过，见[验证](QUARANTINE_TREE_CLEANUP_VERIFICATION.md) | 首夹具/真实域反例/格式失败及归档纠正保留，不相加为当前整链。后续根owner见ADR-0422；旧moved_bytes fallback/后台公平purge、公开控制、原主线1ms/Retired并发根因、双原生/真实HDD/断电/L3/N仍开放；未合入主线 |
| 有界隔离根owner ADR-0422 | Partial：原父费O(limit)最老候选堆、ReadDir/pending累计窗口、完整根安全校验后删除、父/候选identity、逐窗口释放保护、同owner ParentSync收据续跑；真实旧sweep已替换全N候选驻留和未治理读取，12新合同及19消费者分段通过，两种strict/static/原cross通过，见[验证](QUARANTINE_ROOT_SWEEP_VERIFICATION.md) | 原历史peak夹具失败保留；无全workspace/production/N。owned能力后续见ADR-0423；后台账户生命周期、busy公平周期/backoff、grace、公开Retention控制、旧fallback/历史预算、原间歇性根因、双原生/真实HDD/断电/L3/N仍开放；未合入主线 |
| 长期隔离游标操作句柄 ADR-0423 | Partial：先行设计7582a428后5daa195b实现可选 owned SPI、原父预付私有句柄和纯累计progress，store drop/跨线程续跑、extra fee拒绝、Error/panic父屏障、sealed和两窗口账户；38项新/受影响及真实Engine消费者、两种strict/static/原cross通过，见[验证](OWNED_QUARANTINE_SWEEP_VERIFICATION.md) | 后台长期槽、分批busy延后/backoff、全局grace与维护接线后续见ADR-0424，不把static能力当作全部后台能力完成；公开控制/旧fallback/历史预算、原间歇性根因、双原生/真实HDD/断电/L3/N仍开放；未合入主线 |
| 后台隔离清理与真实维护接线 ADR-0424 | Partial：3d1a58ff先设计，d5bf6596实施；单遍有限批次、未修改busy延后、原账户owned coordinator/纯progress差额、空rebuild维护、五项严格配置和实际daemon worker；新21/相关59项分别通过，四组件两种strict/static/原cross通过，最后实际daemon两项E2E于23:34:10 UTC终态0，见[验证](BACKGROUND_ARTIFACT_PURGE_VERIFICATION.md) | 默认disabled，失败保留且跨阶段不拼全产品通过；协作后到lease的部分删除阻塞后续见ADR-0426；cancel/reset、持久逐代grace、公开Retention HTTP/SDK/MCP、历史预算/Ready、原间歇性根因、新L3/production/N仍开放；旧fallback后续见ADR-0425；未合入主线，execution_ready=false |
| Retention公开登记/失败转换 ADR-0436 | Partial（两项写与共通基础已实现并专项验证）：313bf88a/96f95de0先设计，405反例后fa4acb6e实施Rust/HTTP register/fail、规范化SPI/父费owner、实际管理身份/精确幂等、非排队gate/原WAL期限；32新增/261相关共293不同用例有效成功，含真实daemon写/audit/TERM重启、strict/static/原cross，见[验证](RETENTION_REGISTRATION_FAILURE_VERIFICATION.md) | 编译/错误码及凭据夹具/沙箱失败保留。0438已补齐三入口Storage prepare后精准过期交错及原生Ready20/33矩阵，不泛化为所有路线完整信号矩阵；其默认并发历史失败保留，0439当前受影响L2通过，HTTP build见0440；其余生命周期/五SDK/MCP管理写、长稳预检、原间歇根因及L3/production/全部N仍开放，未合主线，execution_ready=false |
| Retention历史目录硬限制 ADR-0435 | Implemented（专项通过、生产组合待验）：1e49f02e先设计、72a1e014真实反例、15fe0dad实施四项有限配额/O(1)预WAL准入/policy绑定/恢复最终head准入及CLI/metrics；21新增/128相关共149不同用例有效成功，strict/static/原cross通过，见[验证](RETENTION_CATALOG_LIMITS_VERIFICATION.md) | 原行为反例及进程LOCK oracle失败保留；先补设计再仅加强真实PID/其余完整文件断言，生产逻辑不变。公开写生命周期、长稳窗口预检、完整Ready进程矩阵、原间歇根因及L3/production/全部N仍开放；未合主线，execution_ready=false |
| Ready前中断发布恢复 ADR-0434 | Implemented（内部专项、公开编排待验）：5bbcec3a先设计，d2d2e763真实反例，4a743085实现exact-seed独占claim/共享parser/原账户显式隔离与同源重建；18新增/408相关共426不同用例有效成功，含35个物理故障场景及真实Engine Ready/重启/backup；strict/static/原cross通过，见[验证](RETENTION_INTERRUPTED_PUBLICATION_VERIFICATION.md) | 原编译/行为反例/旧计量oracle失败保留；328e438a先设计再67c7ff2d只修超时计数期望，不改生产计量/期限/并发。历史数量/config后续0435专项交付；公开单permit/短gate/幂等编排及全部写生命周期、完整Ready进程矩阵、原间歇根因、新L3/production/全部N仍开放；未合主线，execution_ready=false |
| Retention常驻历史/WAL前准入 ADR-0433 | Implemented（专项通过、生产组合待验）：5dfb34f3先设计、469414e0实现原父费StoredRecord/非Clone准备对象/三种扩展写前置准入/实际startup与verify，共通身份owner复用；新增17/相关209共226不同用例取得有效成功，实际daemon及strict/static/原cross通过，见[验证](RETENTION_RESIDENT_CATALOG_VERIFICATION.md) | 4项旧消费者失败先在旧归档重现，再按f19ebfcf设计只修测试oracle；编译/反例/失败链及沙箱bind终态保留。历史数量/config后续0435、内部Ready恢复后续0434专项交付；输出/其余State、完整写生命周期、原间歇根因、L3/production/全部N仍开放；未合主线，execution_ready=false |
| Retention Go/Java读取 ADR-0432 | Partial：5b2d5b81先设计、9b46ee9d实现有界typed list/get/health、uint64/BigInteger精确模型、固定DTO/token闭合校验和网络operation cap；Go tests/vet/race、Java8严格/class major52、原Java合同及实际Go/Java/daemon重启通过；c277b38a只加token分配前长度预检及SDK反例，累计162不同列项取得有效成功；root strict/static/原cross通过，见[验证](RETENTION_GO_JAVA_VERIFICATION.md) | 新读取五种SDK/显式MCP交付不等同完整管理面；全部写生命周期/历史预算/Ready、原间歇根因、L3/production/最低运行时/双原生/HDD/性能/安全长稳仍开放；原cwd/沙箱失败与候选边界保留，未合主线，execution_ready=false |
| Retention Python/TypeScript读取 ADR-0431 | Partial：f0d28907先设计、782ed5fe实现同步/异步Python与TypeScript精确int/bigint模型、严格分页和续页、传输前/解析前响应上限；新69/相关68共137不同用例通过，含真实三客户端到daemon及重启旧token409；两语言严格/可复现包/离线安装通过，a5a95c11等价导入修正后root strict/static/原cross通过，见[验证](RETENTION_LANGUAGE_SDK_VERIFICATION.md) | Go/Java新读取后续0432已专项通过；完整写生命周期/历史预算/Ready、原间歇根因、最新L3/production/双原生/物理HDD/性能/安全长稳仍开放；环境/cwd/沙箱/strict失败保留；未合入，execution_ready=false |
| Retention Rust SDK与MCP读取 ADR-0430 | Partial：67221a80先设计、14dd9ed9实现类型化Client/显式续页、网络前单次bytes收紧与注入Transport复核、默认关闭MCP管理读取/闭合schema/u64字符串wire及共享扩展fixture；20新/44相关共64唯一用例通过，含真实Client/MCP/daemon重启旧token拒绝；14bd148a等价style后6项精确重测及两种strict/static/原cross通过，见[验证](RETENTION_CLIENT_MCP_VERIFICATION.md) | Python sync/async、TypeScript新读取后续0431已专项通过；Go/Java新读取后续0432已专项通过；完整写生命周期/历史预算/Ready、原间歇性根因、组合L3/production/双原生/HDD/性能/安全长稳仍开放；原strict失败与源码边界保留，未合入，execution_ready=false |
| Retention公共读取接口 ADR-0429 | Partial：f094bd75先设计、548432da实现独立逻辑control DTO、Engine/HTTP三项GET、追加专属能力/system scope、scoped MAC及父费用wire；26新/107相关通过，含真实daemon目录重放/跨页/TERM及重启后旧token拒绝；两种strict/static/原cross通过，见[验证](RETENTION_PUBLIC_READ_VERIFICATION.md) | Rust/MCP及共享扩展fixture后续0430已专项通过，Python sync/async与TypeScript新增读取后续0431已专项通过；Go/Java新增读取、全部写生命周期/历史预算/Ready、原间歇性失败、新L3/production/双原生/HDD/性能/安全长稳仍开放；原编译及沙箱失败保留，未合入，execution_ready=false |
| Retention公共读取基础 ADR-0428 | Partial：760eaf31先设计、00ee277d实现算法中立生命周期/compact metadata、try-read紧凑get/status及固定MAC续页，保留原Arc/reclamation/page；新14/相关94项通过、1 child ignored，两种strict/static/原cross通过，见[验证](RETENTION_READ_FOUNDATION_VERIFICATION.md) | 公共DTO/鉴权/Engine/HTTP/父费用wire及真实daemon后续0429已专项通过，Rust/MCP后续0430已专项通过。Python/TypeScript新增读取、历史预算/完整生命周期、原间歇性失败、新L3/production/双原生/HDD/N仍开放，未合入，execution_ready=false |
| 设备准入超时完整计量 ADR-0427 | Implemented（专项通过，生产集成待验）：f2bbc615先设计、93573ff9旧漏计反例、18a3216e未入队与共通交付前过期一次计超时，原queue ownership/退款/取消/唤醒不变；新8/相关169项通过、9 ignored，两种strict/static/原cross通过，见[验证](ADMISSION_TIMEOUT_ACCOUNTING_VERIFICATION.md) | 仅该计量缺陷关闭；原namespace1ms未改，单次通过不关闭原间歇性失败。新L3/production/双原生/HDD/性能/N仍开放，未合入，execution_ready=false |
| 后台已修改树跨窗保护 ADR-0426 | Partial：1ff6e36c先设计、1c00c6b4旧真实锁反例、3b4ff88c保留原父费独占inode至完整收据/父sync，原identity纯getter及候选绑定、未修改defer/严格oldest/逐窗namespace不变；新6/相关68分别通过、两种strict/static/原cross及实际新daemon worker通过，见[验证](BACKGROUND_MUTATION_PROTECTION_VERIFICATION.md) | 协作后到reader阻塞关闭，原编译/反例/strict失败保留；不宣称永久namespace锁、raw改动或退出/取消持久计量完成。公有生命周期/grace/历史预算/Ready、原间歇性根因、新L3/production/N仍开放，未合入，execution_ready=false |
| 统一治理隔离字节清单 ADR-0425 | Partial：4e946059先设计、1e1d9a57旧漏计反例、2a71fc9f统一rename前64项quantum/4097上限/原账户与可选期限；删除旧树遍历及错误吞没，精确flat或未认证0；新5/相关48分别通过、两种strict/static/原cross通过，最终23:55:07 UTC终态0，见[验证](QUARANTINE_INVENTORY_VERIFICATION.md) | 旧类型/真实反例/夹具失败保留，不拼为全workspace；无deadline仍是原每次准入语义，完整父预算/生命周期/原间歇性根因及新L3/production/N待完成；未合入主线，execution_ready=false |
| 风险分层回归策略 ADR-0405 | d0ea3b59先行设计；落地L0/L1小改动、L2功能单元、L3稳定批次及N认证调度，见[策略](REGRESSION_STRATEGY.md)；原纯文档差异/引用/链接检查通过。本次复核补充功能批次清单、失败后的影响重测和候选去重规则，本次L0差异/正式文档/链接目标检查通过 | 按468b9b52计划以063d3308合入；本次只细化策略/根规则/追踪，不修改workflow或产品源码，不启动新全量链。CI仍每次push/PR跑双原生quality，自动触发/分片/影响分析待实施；实际节约比例未测量，原测试门槛与全部生产未关闭项不变 |
| 有界Retired回收与实际WAL前预检 ADR-0406 | 505f2dfb先行设计，4952cbaf实现；Catalog48/runtime12及修正夹具后的Engine新2项通过；后续6d2fc4ae默认3轮通过，见[验证](RETENTION_RECLAMATION_PREFLIGHT_VERIFICATION.md) | 随本批次合入，新组合L3待验；旧默认39通过/3失败/1忽略及单独10秒期限失败保留；共享lease/grace/物理删除未关闭 |
| 成功清理/安装耐久I/O去重 ADR-0407 | 2ddbf42d/bb08efe6先设计，789d67ac旧反例101后6d2fc4ae实施；组件/故障/consumer41及strict/cross通过，默认Retention共3轮42/1忽略，metadata382→369，见[验证](RETENTION_DURABILITY_IO_VERIFICATION.md) | 随本批次合入，新组合L3待验；两个初始0项过滤器不记覆盖，已正确补齐；原失败不抹除，正式性能/双原生/HDD/长稳仍开放 |

ADR-0387设计以`d1a2684c`提交并推送，`e69461bc`先行细化分页/统计合同。主线`d8268777`已实现Catalog next-generation、
借用式制品枚举/备份接线、检查/输出/编码字节三重有界分页、实例/修订号绑定续页、返回页内存所有权和原子状态统计；
`e43ca14a`先设计非阻塞分页准入和有界竞争测试后，补充锁忙/poison及336组合完整目录对照；
新增28项目录测试及2项备份回归，并增强恢复统计断言；完整Catalog32项、Engine目录/备份5项和真实runtime1项通过，
严格Clippy、固定GCC ARM64交叉和静态门禁通过，链01:38:22 UTC退出0。实现已提交，不代表完整软件组合或生产认证。
正式模型30对受测分支固定c9f652ff，未因独立工作更改；本次目录测试于其01:35:43 UTC终态后顺序执行。

ADR-0375按设计`729bf651`补充反例后实现：修复unbounded自反比较，冻结公平夹具期限并以mutex内登记状态同步。
比较反例和全unbounded调度panic均先在旧实现确定性失败；common 64项/3忽略、resource-governor 44项/3忽略、
29项I/O测试连续30轮、严格Clippy及固定GCC ARM64交叉通过。实现`75d95455`的真实模型和完整workspace已通过，production、SDK、C ABI及三组E2E均已通过，完整软件顺序链已关闭，见[准入边界验证](IO_ADMISSION_BOUNDARY_VERIFICATION.md)。
隔离resource-governor 42项通过/3忽略不能抵消完整workspace的40通过/2失败/3忽略。

八槽检查复用同次完整verify收据，不对每个槽位重复全库hash。增强后的33窗口保留head 728/748、基座/增量、
整窗重放及重开/backup restore摘要、三个提交前缀收敛；不增加父内存或模型预留，功能通过不是物理HDD性能认证。
持久投影报告绑定仅有文档续更的 `e97d7240`，`source_dirty=true`（保留未归属的 `:memory:.ses`）；
四类运行时/查询/设备预留最终归零，并发设备容量峰值2,987,777,968 B。这是共享Virtual Disk上的容量证据，
不是干净工作树性能认证、RSS实测、长期时延分布或机械HDD证明。原始日志与报告在分支 `target/verification/adr-0372/`。

2026-10-07终态与在途状态：dc9854b1严格配对pilot整组失败；后续771ffb90的pilot两臂通过，不能覆盖旧失败或证明重复性能SLA。
正式30对绑定分支c9f652ff，于00:23:17 UTC启动，收据位于该分支`target/verification/adr-0386/formal.O8C83l/`；
01:35:43 UTC终态退出0、60臂齐全且旧功能summary成功；独立wall审计发现60.435/65.494秒两项超标，性能门禁失败。
详见[正式采样审计](SPARSE_FORMAL_REPEAT_VERIFICATION.md)；ADR-0388已实现双维度判定修正并纳入本次合并，不改写原始报告，也不等于性能通过。
详见ADR-0384与ADR-0386验证记录；原容量拒绝是历史证据，不再表述为当前尚未重跑。
分支dc9854b1对应CI运行37547961230的审计/x86-64/ARM64任务因账户付款或额度限制未启动，
后续771ffb90对应运行37551059864同样未启动、互换任务跳过，见[原生取消验证记录](NATIVE_SPARSE_CANCELLATION_VERIFICATION.md)。
这是已核实历史CI，不声称最新HEAD已经执行CI；不是代码测试失败，也不能将旧原生CI通过移记当前提交。完整产品仍未生产认证。

## 历史推进与证据边界

本开发分支早期记录（2026-10-06）：ADR-0368设计`e80ea4b3`后以`43d5122d`/`53151d7a`实现第八槽。[第八槽验收](SOAK_PRODUCTION_LEARNED_SPARSE_INDEX_LIFECYCLE_VERIFICATION.md)的严格Clippy和原七槽/21前缀soak回归通过（43通过/2忽略）；取得loopback执行权限后真实Engine/HTTP专项通过（13.47/13.55秒），但33窗口专项因索引内存准入失败，链于03:04:06 UTC退出101。该反例已按ADR-0371另行设计实现优化，新源码真实八槽须重新验证，旧结果不移记。主线另有TTL与会话池测试修复，不属于本分支源码；以下旧主线段落为分支创建时历史，不能误读为实时主线状态。未合入主线，不记作完整槽位或组合通过。

ADR-0371已按设计`250e2ef8`实现`1037e4c4`：[归并准入验证](FULLTEXT_MERGE_ADMISSION_VERIFICATION.md)用真实模型定位第4窗口head 88父预算拒绝，并用两个原失败单元反例证明一run计划过度预留。现按实际run上界收紧归并宽度，原记录/父池/模型预算不变；小计划逻辑预留减少76.10%，非RSS或HDD性能结论。62项组件及格式/架构/文档/严格Clippy通过，4项显式忽略；新真实Engine/HTTP通过（54.12/16.28秒），33窗口在图访问/扩展通道断言处失败，链于05:13:52 UTC退出101，后续ARM64交叉/持久投影未执行。失败现场保留，当前按先行诊断计划添加有界图trace上下文，原断言不变，真实八槽门禁未关闭。

ADR-0372（`Partial / implemented; real-model 33-window gate passed`）：设计`05bfd14b`/`1020bdfe`后以`4494515e`实现[有界饱和证明](SATURATED_GRAPH_PROOF_VERIFICATION.md)。可信tenant、固定snapshot与公开权威ID全集严格相等才接受零新增，保留非空扩展通道断言；查询预算共用、旧基座/恢复绑定及确定性摘要已接通。真实Database 4项、严格Clippy、格式/架构/正式文档及固定GCC ARM64交叉通过（1分21秒，不是原生执行）。新源码显式真实模型33窗口1项通过（192.26秒）：默认4 GiB父预算不变，head 728/748、八槽轮转、基座/增量、即时重放及重开/backup restore的查询/GraphRAG摘要、三个已提交前缀均通过。完整soak/all-features默认并发回归已退出0（47通过/0失败/2忽略，219.74秒），production-profile持久投影及合入后组合待验收。主线另一源码`0d7b6c4e`完整workspace已于06:28:24 UTC退出0并进入production构建；该结果不移记本分支。未合入，不关闭第八槽软件/非功能总验收。

ADR-0373（`Accepted / design only`，`470b62fb`）：[周期图分析维护设计](adr/0373-planned-periodic-graph-analytics-maintenance.md)确认graph维护已计入计划覆盖、但WindowProgram及worker尚无对应动作。已设计纯schedule、首次managed源初始化、通用三提交复用、同窗图分析刷新合并和fresh/stale/rebuild证明；不直接依赖易失自动维护队列。尚未实现，待当前`4494515e`八槽验收后推进；未增加任何完成项，execution_ready保持false。

最近同步：2026-10-06。前六个生产索引轮转槽已完成软件验收；第六槽实现提交`04cb03c`通过25窗口/18前缀专项、
strict Clippy、production build、SDK/E2E、ARM64交叉检查及完整workspace回归（含660场既有Core故障恢复矩阵）。
第七槽Memory temporal的29窗口/七槽21前缀专项及`c35f7e9d`组合软件回归已通过；learned-sparse第八槽尚未接入。完整profile、专属故障/性能、双原生和长稳门禁仍开放。
第七槽及目录优化合并代码此前已通过ARM64交叉、五语言SDK合同/打包、production全目标/全特性构建及SDK/daemon/MCP三组E2E。
首次完整workspace已退出101（既有deadline/spawn测试前提错误），不再标记运行中。后续发现并修复的管道读取工作量风险见ADR-0361；
该生产代码改动后，production全目标/全特性构建（44分33秒）、五语言SDK合同/打包及SDK/daemon/MCP三组E2E已重新通过；
上述`c35f7e9d`完整workspace已最终退出0，含660场既有Core故障矩阵。ADR-0361重复时延门禁仍失败，其他通过不能覆盖该失败。
ADR-0360与0362分别以`e5d0cce8`、`eed603a3`合入主线；其产品及门禁脚本基线`aea9abde`的[组合验收](IDENTITY_INTEGRATION_VERIFICATION.md)已经通过。
该旧基线的格式、架构/工具链、正式文档、全workspace strict Clippy及ARM64交叉检查通过；完整workspace已通过（主库471项/5忽略、soak 36项/1忽略、660场矩阵13项）；production续跑通过（47分22秒），五语言SDK及C ABI通过。SDK E2E首次本地连接失败（退出7）保留，按原门槛重检通过，随后daemon/MCP E2E通过；该功能重检不关闭重复时延/长稳门禁。
本次合入`feat/sparse-real-model-acceptance`的`29004c0a`，同时带入ADR-0363共用离线配置实现`a50536cf`。ADR-0364～0366真实模型专项发现并修复输出张量/opset、规范配置比较及不可满足查询预算三项问题；分支原生x86-64专项、68项组件与19项Engine/config回归、strict Clippy及固定GCC ARM64交叉通过。
新增实现的合并后完整组合验收尚未完成，按[稀疏组合验收记录](SPARSE_REAL_MODEL_INTEGRATION_VERIFICATION.md)独立推进；旧基线及分支结果不得移记为新组合通过。
新组合受测源码固定为`b436d9e2`：格式、架构/工具链、正式文档、全workspace strict Clippy和固定GCC ARM64交叉已通过；显式真实模型Engine专项1项通过（53.23秒）。首次完整workspace已退出101（主库481通过/2失败/5忽略），失败为维护分页过期及副本安装超时，日志保留；两项原门槛定向复核均通过。默认并发完整重检也已于2026-10-06 02:17:21 UTC退出101：原两项通过，另两项Memory TTL测试因创建时expiry不在未来而失败（主库481通过/2失败/5忽略）。不再标记运行中；后续production/SDK/ABI/E2E未执行，组合门禁仍失败，须先诊断TTL测试时间前提。
真实模型HTTP/daemon专项按ADR-0367在独立分支`feat/sparse-real-model-http`推进，设计提交`197df4d6`、实现`a6fcb8bd`；原生x86-64 test/debug-profile的HTTP专项与Engine/HTTP顺序脚本、7项配置进程回归、全workspace strict Clippy、固定GCC ARM64交叉及格式/架构/正式文档均通过，首次generation夹具断言失败及现场保留。未合入，不计作主线组合或production-profile通过。
交叉检查不代表原生ARM64执行，SDK合同/打包检查不代表服务端E2E。
ADR-0369已在设计`01b82e44`后以`133511fb`引入仅单元测试使用的隔离业务时钟，修正TTL夹具建立时限与功能断言混淆；产品SystemTime、Instant/deadline及过期准入规则不变。新[组合验收](MEMORY_TTL_TEST_CLOCK_VERIFICATION.md)的格式/架构/正式文档、全workspace严格Clippy、时钟2项及TTL完整11项已通过。完整workspace于02:47:04 UTC退出101：六项客户端HTTP合同测试在绑定loopback时被环境拒绝；取得沙箱外执行权限后HTTP六项全部通过，但完整重检于02:58:33 UTC因推理池30 ms排队观察测试失败而退出101。ADR-0370先设计状态化测试拆分，不提高期限或降低断言；历史失败保留，production/SDK/ABI/E2E未执行，完整组合尚未通过。
ADR-0368第八槽在独立`feat/soak-learned-sparse-rotation`分支按设计`e80ea4b3`实现（`43d5122d`/`53151d7a`），运行配置/plan绑定、三提交复用和独立稀疏查询证明已接入；严格Clippy通过，包含原七槽/21前缀的soak回归已退出0（43通过/2忽略，1479.82秒）。真实模型首次Engine通过、HTTP因loopback权限失败；取得权限后Engine/HTTP专项分别通过（13.47/13.55秒），33窗口专项于03:04:06 UTC所在链退出101：index provider memory budget exhausted，现场保留，尚未证明默认4 GiB父预算下八槽能完成。未合入主线，不能记作槽位验收关闭。下文第八槽未接入/未实现均指主线，不代表该独立分支没有实现。
ADR-0370按设计`5bc1ec59`以`0d7b6c4e`拆出生产队列准入内核并分离容量/真实超时/归还测试，不修改生产期限、FIFO或配额。[专项验证](SESSION_POOL_TEST_VERIFICATION.md)的adapter 14项、池8项连续30轮、格式/架构/正式文档、全workspace严格Clippy及固定GCC ARM64交叉均通过。完整workspace于05:12:40 UTC退出101：主库485通过/1失败/5忽略，TTL全部通过，唯一失败为compaction故障场景继续分页时DeadlineExceeded；原10,000 ms期限隔离复核通过（9.52秒），不替代完整组合，production/SDK/ABI/E2E未执行。第八槽优化仍在独立分支。
ADR-0371在第八槽独立分支先设计`250e2ef8`、再实现`1037e4c4`：真实模型反例定位第4窗口head 88全文构建的父预算拒绝；普通/profiled plan按run上界共用收紧归并宽度，一run保守预留减少76.10%，未改变4 GiB父预算、3 GiB模型预留或记录上限。62项组件通过（含两个旧内核失败回归、46项全文单元、外排故障矩阵和14项index-runtime），4项显式忽略；格式/架构/文档与严格Clippy通过。新真实Engine/HTTP通过（54.12/16.28秒），33窗口越过内存反例后在Claim图访问/扩展通道断言失败，链于05:13:52 UTC退出101；先补充有界诊断再设计，不删除原断言。后续ARM64交叉及production-profile持久投影对抗未执行。尚未合入，不是主线组合通过或RSS/HDD性能认证。
完整项目仍未达到全部需求验收完成。

最新续接：主线`0d7b6c4e`于06:28:24 UTC完整workspace/all-target/all-feature重检退出0，见[会话池组合记录](SESSION_POOL_TEST_VERIFICATION.md)。主库486通过/0失败/5忽略（84.42秒），原compaction分页失败用例按原期限通过；660-case矩阵13项全部通过（1357.96秒）。production构建随后启动，SDK/ABI/E2E待执行，旧失败仍保留。第八槽分支`4494515e`图饱和证明在真实Database 4项、严格Clippy、格式/架构/正式文档及固定GCC ARM64交叉通过后，显式真实模型33窗口专项也已退出0（192.26秒）：默认4 GiB父预算不变，head 728/748、基座/增量、整窗重放与重开/backup restore摘要、三个提交前缀收敛通过。分支完整soak/all-features默认并发回归已退出0（47通过/0失败/2忽略，219.74秒），production-profile持久投影及合入后组合仍待完成；未合入，不关闭第八槽软件验收或原生ARM64/物理性能门禁。

后续设计：第八槽分支已以`470b62fb`提交ADR-0373周期图分析维护设计，明确纯schedule、首次managed源初始化、通用三提交复用及同窗合并；当前只有设计，没有实现或验证通过。计划操作数中的graph维护尚不能由现有worker满足；完整profile继续execution_ready=false，须先完成当前八槽验收再实施，不收窄整体目标。

当前分页向量格式基线：ADR-0320/0328已经完成开发期单格式收敛。所有Provider/Engine生产入口只接受format 1.3，
只用External builder生成六文件；1.0～1.2 reader/writer及旧格式性能入口已经删除。下文涉及1.0～1.2的内容仅是
历史验证背景，不表示当前兼容能力。默认百万x86-64 production持久盘容量/RSS门禁已经通过；首次发布仍受物理HDD、
领域质量、长期性能分布、长期fuzz和x86-64/ARM64
双原生互产互读门禁约束。

## 2026-09-24 新增需求：量化、learned-sparse、SDK 与 MCP

以下项目按当前实现、自动化证据与开放门禁分别标记，不得从 ADR 或 SPI 的存在推断完整实现：

当前稀疏入口、真实模型HTTP/daemon专项及第八槽代码均已随 `1a44e08e` 合入主线；
ADR-0367的原生x86-64 test/debug专项和第八槽33窗口已在分支通过；合入并修复隐私与准入边界后的
主线`75d95455`真实模型Engine/HTTP/33窗口、完整workspace/production/SDK/ABI/E2E顺序链也已通过。
下列当前条目区分该主线软件通过与仍开放的非功能认证；ADR-0377/0378独立分支的新组合另验，不继承旧通过。ADR-0374本地证据见
[原生推理隐私验证](NATIVE_INFERENCE_PRIVACY_VERIFICATION.md)。

- ADR-0364/0365/0366，`Partial / merged; mainline software acceptance passed; nonfunctional gates open`：[真实模型验证](REAL_SPARSE_MODEL_VERIFICATION.md)以固定离线资产和本机原生库执行Rust推理、单条/不等长batch、独立f64 raw-logit oracle、错误张量/opset准入和内存归还，并通过公开Engine的build/activate、tenant隔离、增量/upsert/delete、替代generation/rollback、FullArtifact、重开追平及backup/restore。三个真实反例均先设计再修复并保留失败日志；最小查询计划静态准入复用Provider公式，收紧单extent上限而不增加查询配额。分支68项组件、19项Engine/config、strict Clippy和固定GCC ARM64交叉通过。主线`75d95455`的真实模型Engine/HTTP/33窗口及完整workspace/production/SDK/ABI/E2E顺序链已通过；ADR-0377/0378分支的新组合另行验收。原生ARM64、中文/领域质量、RSS/吞吐/P99、物理HDD、完整故障/长稳和完整profile仍开放。

- ADR-0363，`Partial / merged; mainline software acceptance passed; nonfunctional gates open`：分支`feat/sparse-runtime-config`实现`a50536cf`按先行设计`ff6060f6`及顺序细化`e5dc4501`交付共用离线配置合同、有界无符号链接读取、严格强类型JSON与规范运行摘要、daemon/维护命令/soak入口及锁内恢复前准入。配置相关12项、稀疏定向21项、控制组件68项/2项性能忽略、六组件及集成目标185项/4项性能忽略、完整soak 40项/1项性能忽略和daemon 19项通过；不同过滤组有重叠，不累加为唯一测试总数。首次进程E2E 6通过/1失败保留为反例；修复pending报告封存检查先于身份准入的顺序后，7项进程E2E全部通过，未放宽封存保护或错误断言。全workspace strict Clippy、架构/正式文档与固定GCC ARM64交叉重检通过。分支验证记录为`SPARSE_RUNTIME_CONFIGURATION_VERIFICATION.md`；本次随`29004c0a`合入主线，真实模型Engine生命周期另由ADR-0364～0366通过隔离专项。主线`75d95455`的真实模型HTTP/第八槽及完整软件组合已通过；后续独立分支不可沿用此成绩。质量/RSS、物理介质/双原生长稳及完整profile仍开放。

- [ADR-0362](adr/0362-learned-sparse-pipeline-identity.md)，`Partial / merged; identity baseline software gates passed`：[完整管线身份验证](SPARSE_PIPELINE_IDENTITY_VERIFICATION.md)记录分支`feat/sparse-pipeline-identity`实现`fcbbf6fa`：必填规范BLAKE3绑定全部模型文件角色、推理limits及ONNX合同，共通identity所有权公式覆盖adapter输出与分页构建/驻留/增量，分页sparse descriptor/meta单一格式为1.1；dense vector 1.3与根格式不变。六个组件127项通过、1项性能测试显式忽略，Engine sparse定向15项通过；包含完整重新封装后的辅助配置/token限制漂移拒绝、父内存释放、新库无authority发布及已有库文件内容不变。全workspace strict Clippy、架构/正式文档及固定GCC ARM64交叉通过；不代表原生ARM64运行。已通过`eed603a3`合入主线；`aea9abde`组合软件重检已通过，首次SDK E2E失败和重检均保留。本次新增runtime及真实模型修复后的组合验收、质量/RSS及第八槽轮转仍开放。

- [ADR-0361](adr/0361-bounded-process-pipe-drain-work.md)，`Partial / implemented; repeat latency gate failed`：实现`c35f7e9d`的共用capture内核限制每pipe每轮8次非阻塞读取（64 KiB），EINTR计费、首次越界让出，保留前缀hash、EOF及既有错误优先级。旧内核3项确定性反例全部失败，修复后组件默认并发28项、全workspace strict Clippy、架构/正式文档与固定GCC ARM64交叉检查通过。20轮重复在第11轮触发1秒wall失败；随后追踪第14轮复现单次fsync约5秒、尚未进入worker的时限失败，不能把它归为读取循环修复已通过全部性能门禁。真实进程测试的发布预算与活跃TERM/KILL前提已分层；失败日志保留，sync/deadline/时限门槛不放宽。详见[管道有界工作验证](SOAK_PIPE_DRAIN_VERIFICATION.md)。修复后的production构建通过（44分33秒），五语言SDK合同/打包及SDK/daemon/MCP三组E2E重检通过；完整workspace已最终退出0，含660场既有Core故障矩阵；这是`c35f7e9d`基线，不代表整体长稳或后续身份组合验收。

- [ADR-0360](adr/0360-authoritative-soak-format-descriptors.md)，`Partial / merged; combined software gates passed`：[控制格式身份验证](SOAK_FORMAT_IDENTITY_VERIFICATION.md)记录分支`feat/soak-format-identity`实现`93cb79e2`：九类控制格式的typed单一来源（含major-only Owner）、真实header/golden对拍、数据库根实际FORMAT摘要及writer锁内恢复前准入。控制组件66项通过/2项性能测试忽略，全workspace strict Clippy与架构/正式文档通过；产品摘要单元2项及真实命令E2E 4项通过，固定GCC ARM64交叉检查通过（2分19秒）。现已通过`e5d0cce8`合入主线并删除旧plan 1.0/event 1.1硬编码摘要标签；旧标签拒绝零改写的分支产品验证已通过，`aea9abde`身份组合软件重检已通过；后续实现合并须重新验证。数据库与分页向量1.3物理格式不变。

- [ADR-0359](adr/0359-live-generation-watermark-frontier.md)，`Partial / software baseline verified; nonfunctional gates open`：[目录推进验证](INDEX_CATALOG_FRONTIER_VERIFICATION.md)已实现按consistency分桶的存活generation集合、跨桶all-or-error推进、单索引BTreeMap范围访问及有deadline的显式完整审计，并以`909944f4`合入主线。目录13项测试、3,072步随机oracle、全workspace strict Clippy、架构/正式文档和固定GCC ARM64交叉检查通过。clean `079484d0`的0/4,096/65,536历史各30对CPU基准通过，后两组配对平均CPU降低94.75%/99.94%，小目录P95增加约198 ns/commit，明确保留回归取舍；key内存下界344字节不等于RSS。合入后七槽35项soak测试通过，当前production构建与三组E2E通过，首次完整workspace退出101（deadline测试前提）；ADR-0361修复后的`c35f7e9d`完整workspace最终退出0（含660场Core故障矩阵），目录/第七槽组合软件基线已通过；新增稀疏runtime/真实模型组合需重新验收；非独占CPU/虚拟盘结果不关闭物理HDD、总RSS、前台干扰、原生ARM64和长稳门禁。

- [ADR-0357](adr/0357-production-memory-fulltext-rotation.md)，`Partial / sixth slot software slice complete`：[Memory全文轮转验证](SOAK_PRODUCTION_MEMORY_FULLTEXT_INDEX_LIFECYCLE_VERIFICATION.md)已交付计划派生Memory witness、七类公开typed查询、24窗口基座/25窗口增量及六槽共18个已提交前缀恢复。Memory全文generation 2/base 543/delta 546→566，原库重开和backup/restore通过。普通提交的目录覆盖点推进统一到三类apply尾部，包含Synchronous/DeltaAware并保留stale图分析；向量基座新增首窗口计划锚及独立量化读取证明。strict Clippy、production build、架构/正式文档、SDK及三组E2E、ARM64交叉检查通过；本轮workspace中主库468项通过/5项忽略，soak已为32项通过/1项忽略；完整workspace/all-target/all-feature和660场既有Core故障矩阵最终退出0，关闭本槽软件验收；专属故障/性能、物理介质、双原生和长稳仍开放。

- [ADR-0358](adr/0358-production-memory-temporal-rotation.md)，`Partial / seventh slot software baseline verified`：[Memory时间索引验证](SOAK_PRODUCTION_MEMORY_TEMPORAL_INDEX_LIFECYCLE_VERIFICATION.md)记录实现`52b1a5a8`：复用ScalarV1、独立七请求时间/属性矩阵及共通FullText/Temporal/Historical响应校验；第28/29窗口head 637/657、generation 2/base 634，旧基座/新增量及重开/backup/restore通过。七槽21个已提交前缀、无artifact且Structural scrub、纯时间矩阵无全文I/O、旧全文基座实际读取、缺失witness和伪造trace拒绝均通过；soak 35项通过/1项忽略，strict Clippy及引擎图分析/Memory/verify定向回归通过，固定GCC ARM64交叉检查及五语言SDK合同/打包检查通过；production全目标/全特性构建和三组E2E通过，首次完整workspace退出101（deadline测试前提）；ADR-0361修复后的`c35f7e9d`构建、SDK/E2E与完整workspace（含660场Core故障矩阵）均通过；新增稀疏runtime/真实模型组合完整门禁另行重检。第八槽、专属故障/性能及非功能硬门禁仍开放。

- [ADR-0350](adr/0350-modular-production-complete-soak-profile.md)，`Partial`：[基础验证](SOAK_PRODUCTION_PROFILE_FOUNDATION_VERIFICATION.md)已交付不可替换双profile注册表、profile专属typed默认值、非Smoke全覆盖计算和纯函数`WindowProgram`；[业务Bundle验证](SOAK_PRODUCTION_BUSINESS_BUNDLE_VERIFICATION.md)完成worker模块拆分、确定性Provenance/ExecutionReceipt ID，以及首窗口Knowledge/Resource/Provenance/ExecutionReceipt与持久/到期Memory真实提交和同key重放。默认4个业务bundle和2个Memory bundle首次及整窗重放精确收敛head 20，固定snapshot的Memory联合查询、current/historical/strict hybrid retrieval和非零邻接GraphRAG通过typed oracle与full verify。[ADR-0351](adr/0351-atomic-idempotent-memory-ttl-batch.md)与[原子批验证](MEMORY_TTL_ATOMIC_BATCH_VERIFICATION.md)进一步把第二个TTL到期窗口实现为每tenant一个单WAL原子批：4个tenant提交后head由40精确到44，同key即时/重启重放保持44；零候选也有稳定收据，请求漂移、候选冲突、WAL不确定性和批内后项损坏均失败关闭且不暴露部分批。[ADR-0352](adr/0352-production-index-lifecycle-rotation.md)及六份[首槽](SOAK_PRODUCTION_INDEX_LIFECYCLE_VERIFICATION.md)、[分页向量](SOAK_PRODUCTION_VECTOR_INDEX_LIFECYCLE_VERIFICATION.md)、[Claim图](SOAK_PRODUCTION_CLAIM_GRAPH_INDEX_LIFECYCLE_VERIFICATION.md)、[图分析](SOAK_PRODUCTION_GRAPH_ANALYTICS_INDEX_LIFECYCLE_VERIFICATION.md)、[Resource Scalar](SOAK_PRODUCTION_RESOURCE_SCALAR_INDEX_LIFECYCLE_VERIFICATION.md)、[Memory全文](SOAK_PRODUCTION_MEMORY_FULLTEXT_INDEX_LIFECYCLE_VERIFICATION.md)验证记录已实现八槽注册表和前六个索引生命周期：第四窗口分页全文精确到head 91，第八窗口计划绑定format 1.3分页向量精确到head 182，第12窗口计划绑定CSR/CSC图精确到head 273，第16窗口计划/source双重绑定图分析精确到head 364，第20窗口Resource Scalar精确到head 455，第24/25窗口Memory全文精确到head 546/566；前四个持久槽各三个提交前缀重开、累计typed oracle和FullArtifact verify通过；第五个驻留槽四种物理查询、Structural scrub及六槽共18个前缀通过，向量/图/图分析组合另证明量化、真实图扩展、PageRank/WCC分页、原库重开和同窗backup/restore。图分析固定source snapshot 361后的Claim提交到head 365还以`RebuildPending`失败关闭旧结果。全workspace/all-target/all-feature测试、660场Core故障矩阵、strict Clippy、production build、正式文档/架构、五语言SDK/E2E、MCP E2E及GCC 14.2.0 ARM64交叉门禁通过。ADR-0357第六槽25窗口、六槽18前缀及重开/backup/restore专项和完整workspace回归均已通过；ADR-0358第七槽已实现，29窗口/七槽21前缀专项及`c35f7e9d`完整组合回归通过；learned-sparse第八槽现已随`1a44e08e`合入，`75d95455`完整软件顺序链已通过；前述槽位数字为历史切片，不代表当前缺失第八槽。其余门禁包括图分析周期重建、完整retention、typed恢复、容量/daemon、双原生与长期物理证据仍开放，完整profile继续在控制目录发布前失败关闭。

- [ADR-0352](adr/0352-production-index-lifecycle-rotation.md)，`Partial / first six slots software slices complete`：八类逻辑索引的版本化有界注册表、非Smoke完整轮转窗口下限、provider-neutral三提交执行器和精确请求摘要已经落地。前六槽分别在第四、第八、第12、第16、第20和第24窗口构建/激活/回收generation 2，精确收敛head 91、182、273、364、455、546；第25窗口继续推进Memory全文增量到566且base保持543。六槽共18个已提交前缀恢复、即时/重启幂等、累计typed oracle及原库重开/backup/restore通过；五个持久槽要求FullArtifact，第五槽驻留Resource Scalar要求无artifact且Structural scrub。主库468项通过/5项显式忽略、soak 32项通过/1项显式忽略，全workspace、660场既有Core故障矩阵、strict Clippy、production build、架构/正式文档、五语言SDK/MCP E2E和固定GCC 14.2.0 ARM64交叉检查通过。证据见[第六槽验证](SOAK_PRODUCTION_MEMORY_FULLTEXT_INDEX_LIFECYCLE_VERIFICATION.md)。新增稀疏runtime/真实模型组合回归、learned-sparse第八槽、图分析周期重建、完整supervisor轮转、索引专属故障/性能、物理介质、双原生和长稳仍开放。

- [ADR-0353](adr/0353-production-paged-vector-rotation.md)，`Partial / second slot software slice complete`：第二个Claim分页向量槽已经按先设计后实现交付计划绑定format 1.3配置、centroid分区、segmented RaBitQ4候选、FP32最终重排和独立typed query/metrics oracle。分页全文与向量各三个已提交前缀均能重开收敛；八窗口精确head为182，量化query/record/page/byte计数非零且无预算/期限中止，六文件FullArtifact、原库重开和同窗backup/restore后typed检索均通过。第三、第四槽已经由ADR-0354、0355关闭软件切片；第五槽已由ADR-0356关闭软件切片，第六槽已由ADR-0357关闭软件切片；新增稀疏runtime/真实模型组合回归、learned-sparse第八槽、向量专属进程故障矩阵、独立性能报告、物理HDD/NVMe、双原生和长稳仍开放，因此状态不是Complete。

- [ADR-0354](adr/0354-production-claim-graph-rotation.md)，`Partial / third slot software slice complete`：[Claim图轮转验证](SOAK_PRODUCTION_CLAIM_GRAPH_INDEX_LIFECYCLE_VERIFICATION.md)已交付计划绑定边/顶点/邻接/overlay/query配置、三文件预算化`FullArtifact`、最多八项累计typed expectations及全文/量化向量/图三通道联合oracle。Claim图build/activate/reclaim三个已提交前缀均能重开补齐；12窗口精确head为273，三个active generation 2、真实`CsrCscGraphExpand`、非零邻接/扩展/图通道、原库重开和同窗backup/restore均通过。第四槽已经由ADR-0355关闭软件切片；第五槽已由ADR-0356关闭软件切片，第六槽已由ADR-0357关闭软件切片；新增稀疏runtime/真实模型组合回归、learned-sparse第八槽、图槽专属进程故障矩阵、独立性能报告、物理HDD/NVMe、双原生和长稳仍开放，因此状态不是Complete。

- [ADR-0355](adr/0355-production-graph-analytics-rotation.md)，`Partial / fourth slot software slice complete`：[专项验证](SOAK_PRODUCTION_GRAPH_ANALYTICS_INDEX_LIFECYCLE_VERIFICATION.md)证明`claim-graph-analytics`配置同时绑定不可变计划和active Claim图source generation，PageRank score与WCC membership分别经过两页公开typed查询；第16窗口精确head 364、format 2.0、source snapshot 361、六文件FullArtifact scrub、四槽共12个已提交前缀恢复、原库重开和同窗backup/restore通过。后续Claim提交到head 365时runtime watermark 365、catalog watermark 364并以`GRAPH_ANALYTICS_STALE_AT_365`失败关闭，没有读取旧结果。ADR-0356进一步证明Resource轮换后catalog仍为364、runtime为455、trigger仍为365；周期重建、新增稀疏runtime/真实模型组合回归、learned-sparse第八槽和非功能硬门禁仍开放。
- [ADR-0356](adr/0356-production-resource-scalar-rotation.md)，`Partial / fifth slot software slice complete`：[Resource Scalar轮转验证](SOAK_PRODUCTION_RESOURCE_SCALAR_INDEX_LIFECYCLE_VERIFICATION.md)已交付显式`ScalarV1`规范空配置、确定性数值/半开valid-time Resource字段、Exact/数值Range/Prefix/Temporal四通道公开typed oracle、无artifact且必须Structural scrub的完整性合同。第20窗口精确收敛head 455/base snapshot 452/delta watermark 455；五槽共15个已提交前缀、原库重开和backup/restore通过。consistency-aware目录推进及首次stale trigger稳定性修复，保证Resource轮换后图分析catalog watermark 364、runtime 455、trigger 365。全工作区测试、strict Clippy、production build、架构/正式文档、五语言SDK、MCP E2E及ARM64交叉检查通过。新增稀疏runtime/真实模型组合回归、learned-sparse第八槽、图分析周期重建、Scalar专属故障/性能、双原生和长稳仍开放。

- [ADR-0349](adr/0349-core-durable-business-boundary-fault-matrix.md)，`Complete`（软件故障恢复范围）：实现提交`8a842ea`已交付backup/restore确定性私有staging、受限清理、完整验证、`RENAME_NOREPLACE`目录发布、父目录sync和最终复核，并以真实supervisor/worker覆盖部分ingest、checkpoint、backup、restore。5个业务case、93个下层首occurrence和34个可重复中间/末次case分别覆盖Error、panic、独立`Exit(86)`、SIGTERM、SIGKILL，共660个进程恢复场景；另有14个代际Error/panic模块用例、真实进程组rendezvous冒烟及错误PID负例。每个case均证明失败diagnostic、唯一恢复event、精确head/操作计数、backup/restore摘要和无staging残留。默认feature不链接testkit且不暴露fault参数；strict Clippy、全workspace测试、production构建、架构/正式文档和GCC 14.2.0 ARM64交叉门禁通过。证据见[业务持久边界验证](SOAK_BUSINESS_BOUNDARY_VERIFICATION.md)。该Complete不代表硬件断电、物理HDD、原生双架构长稳或完整production profile完成，故“长稳和升级”仍为`Partial`。

- [ADR-0341](adr/0341-resumable-production-soak-certification.md)，`Partial`：[长稳认证控制面验证](SOAK_CERTIFICATION_VERIFICATION.md)已交付独立safe Rust控制crate：不可变计划与工作负载、固定小端CRC+BLAKE3 plan/workload/request/receipt/diagnostic/event wire、event/head及失败attempt摘要链、单写者锁、create-new+hard-link no-replace发布、目录sync、尾部pending恢复、最新成员幂等重试、对象安全单attempt runner、共享锁只读inspect、非权威双槽authority加速、O(1)运行期聚合，以及smoke永不升级和24h/7d/30d精确门槛。控制crate现有61项普通测试和2项显式持久盘性能测试，Process executor现有14项独立进程/恢复测试。ADR-0344～0349已接入真实Database Core Durable worker、不可变最终报告、三类可合并逐操作延迟证据、PLAN绑定的尾部重放/周期全扫、10点状态发布故障矩阵和660-case业务/下层持久边界进程矩阵，并完成非tmpfs三窗口smoke、收据丢失重放和128-event 30对持久ext4加速消融；完整production操作集合及真实时长仍未实现。首次正式发布前真实N-1升级/回滚仍是不适用而非通过，分页向量长稳只使用format 1.3。

- [ADR-0342](adr/0342-process-isolated-soak-supervisor-and-worker.md)，`Partial`：plan对workload与Database配置的强摘要绑定、固定`WORKLOAD.bin`、对象安全且有界不可替换的工作负载注册表、固定请求/收据/诊断wire、唯一event v1.2证据投影、失败attempt持久摘要链、诊断预算、尾部pending协调、成功event attempt与失败前缀绑定、单attempt runner及零协调只读inspect已经实现。ADR-0343实现耐久请求复用、有界stdout/stderr、环境清除、进程组deadline、TERM/KILL/wait和后代pipe drain；ADR-0344～0349进一步交付`cognivium-soak`、无锁worker身份读取、稳定业务幂等身份、Database纵向切片、最终report、逐操作延迟authority和业务持久边界五动作矩阵。worker不能写认证authority，监督器不打开Database。完整production profile、硬件断电、物理HDD与双原生仍开放。

- [ADR-0343](adr/0343-bounded-soak-process-executor.md)，`Partial`：[Process Executor验证](SOAK_PROCESS_EXECUTOR_VERIFICATION.md)已交付独立`cognivium-soak-process` crate：严格0600请求namespace、崩溃恢复与原请求digest复用、常量内存非阻塞pipe采集、显式环境allowlist、独立进程组、单调deadline、TERM/KILL/wait、后代pipe drain及typed失败映射。14项测试新增worker请求控制根归属、逃逸和symlink拒绝；根命令、真实业务worker与非tmpfs多窗口E2E由ADR-0344接通，业务提交/backup/restore软件故障矩阵由ADR-0349关闭。原生双架构、硬件断电与物理介质长稳仍开放。

- [ADR-0344](adr/0344-root-soak-command-and-core-durable-worker.md)，`Partial`：[根长稳Worker验证](SOAK_PRODUCT_WORKER_VERIFICATION.md)已交付模块化`cognivium-soak init/run/inspect/worker/report`、四根及介质准入、运行时配置/format摘要、无锁双读worker身份、严格请求归属、稳定业务身份、业务与资源oracle，以及`core-durable@1.0`真实Database窗口。持久ext4三窗口E2E覆盖6次ingest、6次current/retrieval、3次历史查询、3次checkpoint/verify和一次backup/verified seed/恢复库独占与只读重开，并在最终报告中证明query/write/maintenance样本为9/6/8；另一个进程E2E证明完整业务提交后丢失收据可由attempt 2重放收敛且只计最终成功attempt。ADR-0349又完成部分ingest及checkpoint/backup/restore业务与下层边界的660-case五动作恢复矩阵。该profile只允许Smoke且设备为Virtual Disk；Memory/Graph/index/retention/fault完整集合、物理HDD、原生双架构和真实24h/7d/30d仍开放。

- [ADR-0345](adr/0345-immutable-soak-final-report-and-seal.md)，`Partial`：[最终报告验证](SOAK_FINAL_REPORT_VERIFICATION.md)已交付最终报告的独占锁内单遍authority重算、typed规范JSON和domain-separated seal、128 KiB有界namespace、content-addressed pending崩溃恢复、no-replace发布、封存后监督器/worker拒写、只读inspect，以及构建rustc、native machine、mount和有界leaf-device证据。ADR-0346进一步把receipt v1.1/event v1.2的三类直方图纳入同一单遍authority聚合并升级report v1.1；截至ADR-0346的控制crate 51项普通测试、1项显式性能测试及真实workspace ext4多进程`init/run/report/inspect/reject-run/re-report` E2E通过，当前总量见ADR-0341。Virtual Disk、未注入构建revision及物理I/O不可用仍形成稳定blocker，Smoke报告保持`certified=false`。完整production profile、外部物理设备attestation/计数、双原生真实时长与签名仍开放。

- [ADR-0346](adr/0346-mergeable-operation-latency-evidence.md)，`Complete`：[逐操作延迟验证](SOAK_OPERATION_LATENCY_VERIFICATION.md)已实现query/write/maintenance三类逻辑操作映射、1,024桶整数可合并直方图、62,500 ppm误差上界、13,312字节receipt v1.1/event v1.2、report v1.1 authority推导、单遍O(3×1,024)聚合及开发期旧minor拒绝。worker计时、runner不变投影、最终报告样本数复核、随机排序oracle、u32/u64溢出all-or-error、三窗口/收据丢失E2E均已覆盖；x86-64 production记录开销P95为36 ns/op，持久ext4 event发布P95为75.626203 ms。该完成状态只指本ADR软件合同；Virtual Disk不能关闭整个长稳profile的物理HDD、原生ARM64、完整业务集合和真实时长门禁。

- [ADR-0347](adr/0347-dual-slot-soak-authority-accelerator.md)，`Partial`：[专项验证](SOAK_AUTHORITY_ACCELERATOR_VERIFICATION.md)已交付非权威双槽状态、PLAN v1.1绑定的尾部重放/全链复核上限、固定1,024字节CRC+BLAKE3 wire、相邻generation选择、终端锚定与下一成员探测、共享typed状态转换、运行期O(1)聚合及final-first/state-after持久顺序。状态损坏、缺失、落后、奇偶/前驱/代际错误均回退合法旧槽或原始authority；`inspect`、最终`report`和到期全链复核仍读取原始authority。Merkle不能在不读历史leaf时证明旧文件健康，因此不作为本场景替代方案。绑定提交`dfc56c4`的128-event、30对持久ext4报告显示快速重开和aggregate P50相对完整路径约54.2×和2,492×，逐次输出一致；物理读取为0，设备为Virtual Disk。ADR-0348已关闭10个状态清理/发布边界的Error、panic和独立进程exit软件矩阵；原生双架构和物理HDD cold/warm认证仍开放，因此整体非功能状态不是`Complete`。

- [ADR-0348](adr/0348-soak-authority-state-publication-fault-matrix.md)，`Complete`：实现提交`5d5c35a`已接入双槽损坏集合清理与后继状态发布的10个动作后故障点，以及仅test/显式feature存在的controller。10×Error、10×panic crate矩阵和10×独立进程`Exit(86)`矩阵全部证明已提交authority不丢失、正常重开与完整inspect一致且同一根可继续写入；7个后继case还证明原句柄poison，并以generation 0/1真实双槽覆盖已有目标槽。默认生产依赖图不链接controller；strict Clippy、全workspace all-target/all-feature测试和production构建、正式文档、架构及固定GCC 14.2.0 ARM64交叉门禁通过。独立exit不冒充硬件掉电，本ADR的`Complete`也不关闭ADR-0347的物理HDD和双原生非功能门禁。

- [ADR-0340](adr/0340-segmented-whole-quantizer-adapter.md)，`Partial`：[热层向量量化通用适配器验证](HOT_VECTOR_QUANTIZER_ADAPTER_VERIFICATION.md)已交付算法无关的segmented-to-whole量化适配器、256字节强校验container、仅限进程内且Debug脱敏的typed prepared query、默认失败关闭的固定码语义验证端口及显式资源合同。PQ/OPQ/Binary三个整库provider和热图algorithm已通过build、Recall激活、FP32精排查询、重启与备份恢复E2E；全工作区测试、strict Clippy、架构/正式文档门禁及ARM64交叉检查通过。默认ANN不变。独立热图领域Recall/NDCG、总RSS分解、物理介质、长期fuzz及原生双架构互产互读仍开放，不得标记Complete。

- [ADR-0339](adr/0339-product-opq-binary-quantization.md)，`Partial`：[PQ、Block-OPQ与Binary候选量化验证](PRODUCT_QUANTIZATION_VERIFICATION.md)已交付PQ8-d12、48维块OPQ8-d12与centered FHT sign-scale Binary三个独立分段provider。有界确定性训练、训练集摘要、模型/page强校验wire、固定宽码、四metric ADC/sign-scale oracle、资源合同和不可替换registry均已实现；三个provider已通过format 1.3六文件build、activate、量化查询、FP32精排、FullArtifact scrub和重启E2E。绑定`c2f28f8`的4,096×96 x86-64持久ext4合成profile中，model+codes/raw为0.08350/0.09521/0.05257，PQ/OPQ/Binary Recall@10为0.7875/0.8625/0.7750；完整路径加上FP32 authority后为1.08350/1.09521/1.05257。该设备是共享云块设备，领域质量、物理HDD/NVMe、双原生互产互读、长期fuzz和独立故障矩阵仍开放；默认仍为RaBitQ4，故不得标记Complete。

- [ADR-0338](adr/0338-mcp-coverage-guided-fuzzing.md)，`Partial`：MCP line-length生产状态机和JSON validator已直接接入钉住工具链的ASan coverage-guided target，独立workspace、lockfile、可审计seed corpus、持久介质runner和双原生每周workflow已交付。绑定干净提交`6081a1a`的本地x86-64有限campaign为每target 1,000,000次，共2,000,000次、零failure artifact；framing为97 edges/462 features，JSON validation为985 edges/4,198 features。本地WSL2沙箱显式关闭LSan但保留ASan与coverage，故默认LSan、远程x86-64/ARM64原生成功记录与长期持续fuzz仍开放。

- [ADR-0278](adr/0278-portable-rabitq-quantization.md)/[ADR-0294](adr/0294-extended-rabitq-quantization.md)/[ADR-0295](adr/0295-extended-rabitq-query-kernels.md)/[ADR-0296](adr/0296-segmented-vector-quantization-cold-scan.md)，`Partial`：[RaBitQ 1-bit foundation 验证](RABITQ_1BIT_FOUNDATION_VERIFICATION.md)、[Extended RaBitQ验证](EXTENDED_RABITQ_VERIFICATION.md)、[查询内核验证](RABITQ_QUERY_KERNEL_VERIFICATION.md)与[分段量化验证](SEGMENTED_VECTOR_QUANTIZATION_VERIFICATION.md)已实现可扩展整体/分段量化 SPI 和非替换 registry、portable 1/4/7-bit codec/估计器、独立强校验 artifact、共用量化候选图，以及隔离unsafe的AVX2/NEON运行时内核。分段SPI使用可重放训练源、一次共享模型、模型摘要绑定的独立码页与类型安全prepared query；Extended 4/7-bit model/page格式和跨架构golden已冻结。历史format 1.2集成曾验证共享模型、候选扫描和FP32精排方法，但其磁盘reader/writer已经由ADR-0328删除；当前只通过format 1.3六文件路径复用算法SPI与运行时内核。近似值不作为公开最终分数，overlay插入/更新/删除参与精确重排。x86-64 production的100对整体artifact profile中4/7-bit Auto与portable逐结果bit-exact，P50加速4.39×/6.07×，故生产Engine对Extended使用Auto；公开portable仍是oracle，ANN与分页量化均由FP32精排与Recall门禁保护。ARM64交叉编译已过，但原生NEON差分/性能、真实领域质量集和物理HDD cold/warm/mixed仍未完成，故不宣称已完成冷层性能认证；压缩收益须按总artifact/常驻内存实测，不使用理论位载荷冒充整索引收益。
  [ADR-0297](adr/0297-paged-vector-quantization-quality-performance-gate.md)进一步交付三臂持久基准、FP32分数逐bit复核、Recall/NDCG门禁、完整制品/内存/I/O/尾延迟报告，以及默认0兼容的有界gap-aware extent planner。提交`f39a6d1`的100k×64、64质量query、30样本结果中4/7-bit合成Recall@25均1.000，总source bytes减少63.47%/55.18%，但artifact增加24.80%/33.10%、每查询仍约196.7个离散extent，warm P95回退4.49×/7.31×；设备为共享Virtual Disk且physical read为0，因此明确拒绝默认激活，领域金标、语义局部性布局、物理HDD与双原生继续保持Partial。
  [ADR-0298](adr/0298-partitioned-locality-vector-cold-layout.md)，`Partial`：[向量分区基础验证](VECTOR_PARTITION_FOUNDATION_VERIFICATION.md)已交付独立`VectorPartitioner`/model SPI、不可替换registry、模型摘要绑定prepared query、固定宽度locality key、训练/打开内存合同，以及L2/Cosine portable deterministic centroid provider。固定seed有界priority sample、固定迭代/空簇语义、规范小端模型、header/payload CRC、完整BLAKE3身份、稳定距离/ordinal tie-break和候选预算少1失败关闭已由golden/损坏/模型错配/空源测试覆盖。[ADR-0299](adr/0299-vector-point-route-format.md)进一步冻结精确复合键、单记录locator、后序前缀压缩B+tree、流式构建、共享node批量定位、双向scrub、故障矩阵与性能激活合同；[Point Route格式基础验证](VECTOR_POINT_ROUTE_FORMAT_VERIFICATION.md)已交付其独立节点codec、前缀/restart、叶/内部语义、双CRC、完整node CRC、逐字节损坏矩阵和跨架构golden，绑定FP32长度/model/layout/节点摘要/末尾root的256字节文件header与唯一空文件，以及有界逐层staging writer、叶链、末尾root、节点区最终readback和buffered/streaming逐字节oracle。正式build plan由前置shape冻结保证fanout、树高、node/final/readback上界和writer peak，并由writer逐条/finish复核；External typed cursor再以保持tuple顺序的规范key、固定CRC locator value和单record解码连接第二sort输出；`ArtifactByteSource`批量reader已补齐候选预扣、显式内存上界、逐层物理offset顺序、同node去重、逐node I/O/deadline、parent fence/count交叉验证、all-or-error结果、并发隔离和独立metrics；structural scrub再以顺序I/O、节点区BLAKE3、后序proof stack、leaf全局顺序/链、唯一root归约和有序visitor证明树自身完整，且其类型不冒充`FullArtifact`。ADR-0300～0302已补齐Store-owned seekable staging、受治理source cursor、第二External sort及精确shape/组合容量/结构scrub/成功回收的独立PointRoute生产构建内核；ADR-0303再交付规范分区配置、partitioner registry依赖注入、Engine内置provider注册及禁止伪1.3发布的版本硬闸；ADR-0304已交付partition directory的数值复合键、双数据范围、前缀压缩node、身份绑定header、双CRC、跨架构golden、正式shape/容量/内存计划、有界流式树、批量reader和structural scrub，双文件覆盖、parent fence/count、leaf chain、后序归约与nodes摘要失败关闭；跨数据页组合scrub已由FullArtifact链路关闭。分页format 1.3 external producer已从最终merge authority训练双模型，经单一locality run生成量化码/FP32同分区连续布局及六文件，并通过Store发布/重开、查询/overlay与FP32反向交叉scrub E2E；完整数据库backup/restore已由[format 1.3备份恢复验证](VECTOR_FORMAT_1_3_BACKUP_RESTORE_VERIFICATION.md)关闭，[ADR-0324](adr/0324-format-1-3-external-fault-matrix.md)及[验证记录](VECTOR_FORMAT_1_3_FAULT_MATRIX_VERIFICATION.md)关闭真实Provider/Store软件组合故障矩阵；[ADR-0325](adr/0325-format-1-3-adversarial-mutation-gate.md)及[验证记录](VECTOR_FORMAT_1_3_MUTATION_VERIFICATION.md)关闭2,034-case确定性格式变异门禁。1.3唯一格式切换已完成；默认百万规模x86-64 production持久盘容量/RSS门禁已通过；长期coverage-guided fuzz、百万规模长期RSS/性能分布、领域质量、物理HDD与双原生互换仍未完成，不计作可发布冷层功能。
- [ADR-0305](adr/0305-partition-locality-run-and-shared-artifact-sort.md)，`Partial`：[Locality Run验证](VECTOR_PARTITION_LOCALITY_RUN_VERIFICATION.md)已交付typed locality record、与tenant/数值ordinal/locality/resource tuple同序的规范External Sort key、FP32逐bit value、完整key摘要绑定、CRC、精确same-record shape、Reject/Raw plan验证和verified run cursor。Artifact-workspace spill/固定fan-in归并/run验证/scratch守恒已抽为算法无关私有内核，point-route与locality均通过typed adapter复用；locality的143-run/5-pass E2E、跨run重复、shape漂移、空输入、全字节损坏、key/value互换、非有限值、identity/assignment/shape边界及跨架构golden已覆盖。独立assignment source与最终merge-run factory已接入1.3 external producer；同一locality run驱动FP32和量化数据，成功路径回收全部scratch。
- [ADR-0306](adr/0306-replayable-partition-assignment-source.md)，`Partial`：已交付常量空间`PartitionLocalityShapeAccumulator`、可重放`PartitionLocalityAuthorityFactory`、严格有序typed profiler、规范训练内存计划及预算化assignment source；每次provider visit都重开并复核数量/顺序/FP32，训练产物绑定count/dimension/partition/locality宽度，篡改plan失败关闭。统一helper直接执行profile→assignment→精确Reject/Raw locality sort，真实portable centroid多run/multipass E2E无全量assigned集合；最终merge-run factory、双模型训练和1.3组合workspace保守/精确两级计划已完成接线，精确计划必须证明不超过source消费前准入。
- [ADR-0307](adr/0307-partition-model-file-envelope.md)，`Partial`：[分区模型文件验证](VECTOR_PARTITION_MODEL_FILE_VERIFICATION.md)已交付固定256字节跨架构header、provider identity/spec/model shape/private artifact全绑定、body BLAKE3、artifact BLAKE3、header CRC、全零reserved、精确长度、consume-once流式emitter和零复制inspect view。零scratch精确workspace计划、Store-owned final写入、64 KiB常量内存完整readback、Artifact元数据交叉验证、真实持久Manifest原子发布与range重开已覆盖；真实模型重开assignment、L2/Cosine全文件逐字节损坏矩阵、身份/shape/artifact/metric负例与固定golden通过。registry/config错配、format 1.3跨文件组合scrub及external producer模型写入均已接线；激活非功能门禁仍开放。
- [ADR-0308](adr/0308-partition-local-vector-data-pages.md)/[ADR-0309](adr/0309-fixed-width-vector-code-model-port.md)/[ADR-0310](adr/0310-partition-data-page-observation-port.md)，`Partial`：[分区数据页与文件验证](VECTOR_PARTITION_DATA_PAGE_VERIFICATION.md)、[固定宽向量码端口验证](VECTOR_FIXED_WIDTH_CODE_VERIFICATION.md)和[数据页派生观察验证](VECTOR_PARTITION_DERIVATION_VERIFICATION.md)已交付算法无关的FP32/量化双表示typed record、通用page/file wire、可重放精确plan、consume-once emitter及顺序语义readback。256字节文件header绑定representation/page/codec策略、双模型摘要、layout/page-region摘要和精确计数；page固定前缀、UTF-8完整fence、offset/ordinal链、header/encoded/decoded CRC、有限FP32、固定表示宽度、最小payload预检、最大decoded bytes和解压倍率均失败关闭。Raw/LZ4/Zstandard走共享可扩展codec runtime；provider-neutral固定宽码端口让RaBitQ 4/7-bit adapter复用既有模型、prepared query与portable/Auto kernel，两种representation的tuple layout摘要与精确计数相同。最终writer页观察与FP32复合scratch把真实locator接入Point Route External Sort/tree；量化data、partition directory及双模型的同代际接线、六文件发布后跨文件scrub和查询range读取已由ADR-0312～0315关闭。查询、Provider restart与external build生命周期已完成；完整数据库backup/restore已关闭，非功能门禁未关闭，format 1.3不可发布。
- [ADR-0315](adr/0315-partition-query-and-six-file-lifecycle.md)，`Partial`：[分区向量查询验证](VECTOR_PARTITION_QUERY_VERIFICATION.md)冻结并实现可查询六文件代际的不可变base数据流：固定`nprobe`且唯一有序的probe、tenant-bound directory批量定位、量化range按物理offset顺扫、fixed-width provider prepaid计费、受限approximate TopK、Point Route批量定位及唯一FP32页精排。`PartitionDataExtentReader`在payload I/O前完整预检、页内存有界并闭合ordinal/tenant/partition/首CRC/总pages/records/bytes；量化模型final纳入精确workspace/retained memory、完整readback、全故障矩阵及发布后registry/spec/shape/fixed-width/resident验证。overlay模块在base I/O前预付tenant change工作，以`k + overlay_count`保证delete/update补位，容量不足明确拒绝，delete遮蔽且insert/update精确评分；真实RaBitQ 4-bit六文件base与三类overlay E2E均逐bit等于全量FP32 oracle，缺失tenant保持隔离。Provider/Engine range-open与external build生命周期已接通；完整数据库backup/restore与1.3唯一格式切换已关闭，正式发布非功能证据仍开放。
- [ADR-0316](adr/0316-self-describing-partition-data-read-plan.md)，`Partial`：[自描述ReadPlan验证](VECTOR_PARTITION_READ_PLAN_VERIFICATION.md)把单页最大记录数、tenant和Resource ID字节写入CRC保护的固定header minor 1，`PartitionDataReadPlan`仅凭range source、实际长度和codec registry重建identity/summary及checked读内存上界；逐bit损坏、source少1、codec缺失、BuildPlan交叉验证和跨架构golden通过。FP32精排与目录/路由header view已由ADR-0317接线，Provider/Engine restart已由ADR-0319关闭，完整数据库backup/restore已关闭，非功能门禁仍开放。
- [ADR-0317](adr/0317-self-describing-partition-query-open.md)，`Partial`：Partition Directory和Point Route新增自验证`FileHeader`及`open_self_describing`，FP32精排改持ReadPlan；六文件查询组合根在发布对象前交叉绑定双模型摘要、representation、dimension、partition count、code width、双data长度和locality layout。真实base/overlay oracle E2E已不再传递data/directory/route BuildPlan；Provider/Engine restart与FullArtifact scrub已关闭，完整数据库backup/restore已关闭，非功能门禁仍开放。
- [ADR-0318](adr/0318-self-describing-partition-full-scrub.md)，`Partial`：新增自描述FullArtifact配置、header-only阶段峰值内存计划及完整执行器，不依赖`PartitionedGenerationPlan`完成Manifest强摘要、双模型registry重开、双data等势、逐record assignment、directory双向覆盖和Point Route→FP32等势单射。真实六文件报告与构建期路径一致，错误seed前置拒绝及data预算少1失败关闭通过；Provider/Engine restart已关闭，完整数据库backup/restore已关闭，非功能门禁仍开放。
- [ADR-0319](adr/0319-partitioned-provider-open-lifecycle.md)/[ADR-0320](adr/0320-pre-release-single-index-format.md)/[ADR-0322](adr/0322-format-1-3-backup-restore-gate.md)～[ADR-0328](adr/0328-format-1-3-single-production-path.md)，`Partial`：[分区Runtime Open验证](VECTOR_PARTITION_RUNTIME_OPEN_VERIFICATION.md)已交付独立header-only打开规划、配置化双模型file/resident硬上限、发布前自描述FullArtifact scrub、模型/reader重开，以及format 1.3 KNN、FP32 rerank、delta overlay和再次管理scrub。partitioner SPI声明每条assignment候选工作量，通用runtime不再假定centroid成本；真实六文件Store发布/restart E2E通过，同长度模型单bit损坏在Index发布前拒绝。Provider external producer从最终去重/删除后的merge authority生成精确六文件，空/非空Store publish/reopen/query E2E通过，buffered入口稳定失败关闭；Poincaré/Lorentz以可插拔single-partition + exact-FP32 provider贯通同一生命周期、逐bitoracle、Engine激活/重启和查询I/O观测。真实多run Provider/Store组合覆盖每个有限workspace occurrence、高基数首中末、partial/corrupt read以及Error/panic/独立进程退出，证明失败代际不可见、旧代际不变、资源归零和同generation重试。真实Store生成的六文件基线又以重签外层摘要的2,034个分层bit、字段极值、长度、随机内容及拓扑变异贯穿正式open路径，全部无panic失败关闭且读取受硬上限约束。完整数据库backup/restore、软件组合故障矩阵、确定性格式变异、preferred原子切换、普通最小配置、旧生产分支删除和x86-64默认百万RSS均已关闭；长期coverage-guided fuzz、领域质量、长期性能分布、双原生架构和物理HDD门禁仍开放，因此整体状态保持Partial。
- [ADR-0326](adr/0326-format-1-3-million-scale-rss-and-hdd-gate.md)/[ADR-0327](adr/0327-vector-source-key-projection.md)/[ADR-0329](adr/0329-governed-artifact-run-read-buffer.md)，`Partial`：[规模/RSS验证](VECTOR_FORMAT_1_3_SCALE_VERIFICATION.md)已交付O(1)生成来源、独立build/query子进程RSS、六文件/FullArtifact/自命中/资源守恒及物理认证失败关闭。通用projection新增来源键总量/最大值，向量profiler绑定完整记录bit；计划和builder复核同一证明，消除百万短键被4 KiB协议上限虚假拒绝的问题。绑定`9fcfb01`的默认1,000,000×64 x86-64 production持久ext4运行已通过：57个spill run、2轮merge、六文件412,120,644 B、build HWM增长35,475,456 B、查询内存峰值10,039,180 B且所有资源归零。ADR-0329再以不改变format的统一受治理reader关闭小调用放大：绑定`492148b`的同形状A/B将scratch read calls从48,056,587降至87,628（-99.8177%），build wall改善21.639%，六文件及查询摘要不变，内存峰值未增加且资源归零。共享Virtual Disk、cache不受控且主机非独占，故物理HDD结论仍被拒绝；物理HDD cold/warm、长期分布及原生ARM64仍开放，整体不能记为Complete。
- [ADR-0311](adr/0311-composite-fp32-route-spool.md)，`Partial`：[Point Route Spool验证](VECTOR_POINT_ROUTE_SPOOL_VERIFICATION.md)已交付固定spool header、规范frame、共享encoder/cursor、精确复合/workspace计划、顺序block emitter、FP32 extraction及语义route cursor。复合scratch使用`header + FP32 data header + (block header + page + route frames)* + footer`，不打洞、不零填充、不重复编码页；route cursor单页解码并逐locator反向匹配authority后接入Reject-duplicate External Sort/tree。header/block/frame/key/value/page/footer CRC、FP32/page/route/block BLAKE3、长度/计数/EOF均失败关闭。真实93条多block、唯一空scratch与持久`LocalArtifactStore`双final E2E通过，FP32 final语义重开、tree scratch/final双scrub、Manifest原子发布和scratch守恒已覆盖；每个真实workspace调用的error/panic/进程退出均证明不可见、可协调及同generation可重试。完整generation已接入format 1.3 external producer，组合故障矩阵已由ADR-0324关闭；物理门禁仍未完成。
- [ADR-0312](adr/0312-partitioned-data-generation-pipeline.md)/[ADR-0313](adr/0313-partition-model-generation-binding.md)/[ADR-0314](adr/0314-partitioned-full-artifact-scrub.md)，`Partial`：[六文件Generation验证](VECTOR_PARTITION_GENERATION_VERIFICATION.md)与[六文件FullArtifact验证](VECTOR_PARTITION_FULL_ARTIFACT_VERIFICATION.md)已把partition model、quantization model、FP32、量化data、Point Route与Partition Directory纳入同一精确workspace计划和Store-owned generation，并从发布后的range snapshot独立完成完整证明。有界双range cursor允许不同分页边界，与directory visitor逐字段锁步；两个registry重开真实模型，partition model逐record重算assignment，量化模型复核fixed-width code shape，有界route batch再精确反向命中FP32 page/record。Manifest seed、恰好六文件、全文件BLAKE3、双模型身份/内存、目录双向覆盖及Point Route↔FP32等势单射全部通过，空/非空E2E、六文件golden、scratch守恒、全部workspace故障矩阵及2,034-case确定性格式变异门禁仍成立。查询、Provider restart、external producer、完整数据库backup/restore和x86-64默认百万RSS均已关闭；长期coverage-guided fuzz、双原生与物理HDD随机读门禁尚未完成。
- [ADR-0279](adr/0279-rust-learned-sparse-retrieval.md)/[ADR-0293](adr/0293-bounded-fair-learned-sparse-inference.md)，`Partial`：[learned-sparse foundation 验证](LEARNED_SPARSE_FOUNDATION_VERIFICATION.md)已实现独立producer registry、规范稀疏输出、对象安全batch SPI、启动时预付资源的有界session pool、FIFO公平/队列上限/同deadline/RAII归还、统一metrics无敏感信息快照、provider-neutral typed query/document/mutation与fail-closed index扩展、runtime内存治理、Rust SPLADE后处理、离线模型bundle、受治理Rust推理adapter、resident/分页加权posting/base+delta、四文件artifact、External generation和完整Engine lifecycle。在线/catch-up连续upsert会切成有界batch，Delete保持顺序屏障。BM25/dense/learned-sparse预融合生成图种子，graph proximity独立排名后再做四通道有界RRF，并提供typed `strict | best_effort`完整性模式。生产路径不含Python、远程推理或模型下载。ADR-0364～0366已通过原生x86-64真实模型Engine全生命周期分支专项；主线`75d95455`的真实模型HTTP/第八槽和完整软件组合已通过；当前ADR-0378分支在同期限、同父预算下另验两轮稀疏构建。native allocation/RSS、目标语种质量/性能和双原生仍开放。
- [ADR-0280](adr/0280-python-typescript-sdk.md)/[ADR-0287](adr/0287-sdk-typed-retrieval-response.md)/[ADR-0335](adr/0335-live-agent-memory-workflow-e2e.md)，`Partial`：Python 3.10+ sync/async与Node.js 20+ TypeScript ESM已交付共享端点清单、严格配置/错误/凭据边界、可注入transport、redirect/retry关闭、受限流式读取、semantic export二进制证明和受限分页；Python wheel/sdist与零运行时依赖npm tarball均通过双构建逐字节对拍、成员allowlist和离线安装。两者的GraphRAG现返回运行时验证的完整EvidenceBundle/Claim/Evidence/contradiction/trace类型，公开learned-sparse候选、generation、watermark与降级来源，未知字段通过raw保真；Python拒绝bool-as-int，TypeScript拒绝unsafe integer。两者在同一production daemon的写入、typed GraphRAG、真实continuation、Memory、Outbox、Context/Semantic Document和两种semantic export E2E已通过；普通/reviewed feedback、GET/search、Lesson巩固、proof/派生Memory读回及同key幂等重放也已通过，Python async复核相同耐久记录。其他成功响应的完整typed覆盖、全部旧SDK清单覆盖、SBOM/签名及当前提交双原生结果仍开放。
- [ADR-0281](adr/0281-agent-mcp-server.md)/[ADR-0335](adr/0335-live-agent-memory-workflow-e2e.md)/[ADR-0336](adr/0336-mcp-stdio-admission-and-adversarial-framing.md)/[ADR-0337](adr/0337-mcp-real-process-rss-and-throughput-gate.md)，`Partial`：[MCP Server验证](MCP_SERVER_VERIFICATION.md)已冻结 MCP `2026-07-28`与官方Rust SDK版本，交付独立stdio binary、无状态discover/逐请求元数据、只读默认/写入显式allowlist、写入幂等键、单帧/JSON复杂度/响应字节/deadline/显式取消、脱敏审计，以及capability/tool-schema/动态readiness resource。最大并发现为tool/动态health共用的非阻塞硬准入，超载返回可重试`SERVER_BUSY`且不保留等待future；正常EOF允许默认2秒的有界响应排空，读取错误、帧超限或reader drop立即取消上游。1,024组字节/read分片、256组畸形/合法stdio交错和2,048请求突发门禁已通过，deadline/cancel/fatal断连均证明上游drop及槽位复用。干净提交上的60个独立production进程又证明122,880个饱和响应全集、逐样本上游peak 8、最大12.64 MiB RSS增量及无secret/major-fault/physical-read。query、带proof校验的semantic export及Memory feedback/consolidation真实production daemon E2E已通过；Memory链路还覆盖两类authority、同key retry、数据库verify和同目录重启读回，且架构门禁禁止依赖Engine/storage/index。长时间coverage-guided fuzz/长稳、远程transport、独占主机SLA、制品SBOM/签名及当前提交原生ARM64仍开放。
- [ADR-0282](adr/0282-learned-sparse-paged-artifact.md)/[ADR-0283](adr/0283-paged-sparse-delta-provider.md)/[ADR-0284](adr/0284-learned-sparse-provider-adapter.md)/[ADR-0285](adr/0285-learned-sparse-full-semantic-scrub.md)/[ADR-0291](adr/0291-learned-sparse-external-generation.md)/[ADR-0292](adr/0292-index-artifact-staging-recovery.md)，`Partial`：已实现独立raw weighted-posting page、term/document小根分页目录、连续extent、双层I/O预算、canonical meta、buffered四文件oracle、跨架构golden，以及带共享父池内存所有权、连续原子apply、base遮蔽和resident逐bitoracle的分页base+delta语义层；生产构建使用typed逐条source、受限multi-run/multi-pass、CRC+BLAKE3、配置化顺序readahead和四文件流式final，并在source前冻结memory/scratch/final/workspace。Store私有staging、两遍启动协调、no-replace安装和一次旧布局迁移已实现；真实多run构建的20个Error、8个panic、16个独立进程退出case覆盖source/scratch/final/readback，并验证旧代、不可见失败代、资源归零和重试。10k×16的持久ext4 30样本中，窗口把scratch calls减少99.979%，build P50/P95改善46.9%/45.2%，但Virtual Disk与physical-read近零不关闭物理HDD门禁。通用typed query/apply合同、range Provider、Engine lifecycle和`FullArtifact`交叉语义scrub已交付。ADR-0364～0366已通过真实模型Engine生命周期分支专项；主线`75d95455`的真实模型HTTP/第八槽及完整软件组合已通过；后续ADR-0378流式批源仅在独立分支，专项进度见表头。双原生和物理介质证据仍开放。
- [ADR-0286](adr/0286-engine-learned-sparse-generation.md)，`Partial`：已交付可选离线Rust模型runtime（静态配置在目录副作用前校验，动态bundle/完整身份在bootstrap后、数据库恢复前校验）、摘要固定ONNX Runtime与bundle的共用加载预算、共享父内存下的inference/query/generation/mutation/catch-up子域、模型身份绑定、`builtin.sparse.paged`条件注册、O(1)额外内存的typed Claim shape pass与逐条推理source，以及`claim-sparse`的显式snapshot水位、External build、原子发布、verified-range重开、FullArtifact后Ready、激活/同模型回滚、逐commit在线同步、受限restart追平与当前快照typed查询。候选经两阶段有界四通道RRF、typed strict/best_effort完整性语义与权威复核。默认disabled保持零模型I/O；ADR-0287已关闭Python/TypeScript GraphRAG typed explain/provenance，ADR-0292已关闭External软件故障矩阵。ADR-0364～0366已通过真实模型Engine生命周期分支专项，ADR-0363已交付共用离线runtime入口；主线`75d95455`的真实模型HTTP/第八槽及完整软件组合已通过；ADR-0378在独立分支将generation改为受父预算治理的有界批源，新两轮组合须另验。非功能证据仍开放。
- [ADR-0288](adr/0288-hyperbolic-vector-metrics.md)/[ADR-0323](adr/0323-format-1-3-hyperbolic-exact-baseline.md)，`Partial`：[双曲向量验证](HYPERBOLIC_VECTOR_VERIFICATION.md)已交付独立 metric kernel SPI、Poincaré Ball/Lorentz Hyperboloid严格验证、可配置曲率、稳定精确测地距离、模型等距互转、真实双曲距离图 ANN，以及format 1.3可插拔single-partition/exact-FP32候选、六文件external build、重开、delta、Engine激活/重启和FullArtifact scrub；曲率进入spec/artifact/prepared-query身份，RaBitQ仍对双曲配置在准入前失败关闭。该基线无候选漏召回，但增加接近一份FP32存储并执行tenant全候选扫描，不冒充压缩ANN。当前x86-64持久ext4旧精确扫描warm smoke显示Poincaré/Lorentz P50分别为Cosine的1.94x/1.73x；设备为共享Virtual Disk且physical read为0。原生ARM64、物理HDD cold/warm、领域层级质量集、SIMD消融和高压缩双曲候选仍开放。
- [ADR-0289](adr/0289-complete-p0-vector-distance-semantics.md)，`Partial`：[P0 向量距离验证](P0_VECTOR_METRIC_VERIFICATION.md)已补齐 L2-square、Inner Product 与四种显式 normalization，统一 scalar/页字节 authority，并贯通图 ANN、FP32 精排、分页 external/range/delta、v1/v2 图兼容和量化失败关闭。全工作区测试、strict Clippy、架构/正式文档门禁通过；持久 ext production smoke 覆盖七种 metric/策略 case，但环境为共享 x86-64 Virtual Disk、physical read 为零。原生 ARM64、物理 HDD cold/warm/mixed、领域质量和硬件 kernel 消融仍开放。
- [ADR-0290](adr/0290-portable-fp16-bf16-sq8-quantizers.md)，`Partial`：[可移植标量量化验证](SCALAR_QUANTIZATION_VERIFICATION.md)已交付 FP16/BF16 ties-to-even 与 generation-segment SQ8、统一小端强校验 artifact、四种欧氏 metric、无分配估计、内存合同、独立量化图和 ANN FP32 精排/Recall 门禁。本机 4,096×128 production profile 的完整 artifact/raw 为 0.5001/0.5001/0.2505，合成 mean Recall@10 为 1.000/1.000/0.975；portable 全扫描均慢于 exact FP32，因此不宣称查询加速。PQ/OPQ/Binary现由ADR-0339独立软件切片交付；本项的真实领域质量、原生 ARM64、物理介质和 SIMD 仍开放。

所有新增生产代码继续使用 Rust 1.98.1；Linux x86-64 与原生 ARM64 是发布硬门禁。持久性能测试不得位于 `/tmp`/tmpfs，物理 HDD 结论必须来自物理机械盘 cold/warm/mixed 证据。

ADR-0187及[整数块编码验证](INTEGER_CODEC_VERIFICATION.md)新增独立、可扩展的整数codec/kernel架构：
128-value FOR-BitPack/Raw64独立块、块级encoded/decoded CRC、容器强摘要、选择性解码、typed v1/v2兼容
和高熵完整成本回退均已实现。x86-64持久Virtual Disk五分布×30对证明可压缩分布减少46.05%～96.05%
字节，但portable encode/decode CPU和普遍write+sync收益门禁失败，故默认仍为FixedWidth且Hardware失败关闭。
该证据不关闭物理HDD cold/warm/mixed、原生ARM64/NEON、跨架构互换或默认启用门禁；也不授权
Direct I/O或`io_uring`。

ADR-0177 的[Engine Typed 分页验证](ENGINE_TYPED_PAGINATION_VERIFICATION.md)已将固定 storage snapshot
分页串联到 Resource/Claim authority 查询，COUNT 不保留行，默认顺序用逻辑 ID 全局 Top-N，显式
排序继续受 `max_sort_rows` 限制；跨页 work 求和、内存峰值、backend unknown 和 continuation trace
均有独立合同。300 行高位 `SKIP` 回归及全量测试通过；4,096 行三 codec×七场景×30 对持久虚拟盘
报告实际形成2～5页且无 admission fallback。ADR-0272再交付有界HTTP结果分页：只执行一次原子查询，
在既有结果父池内持有最终有序结果，以tenant绑定、绝对TTL、容量上限、幂等重放和两代token回收的随机
capability切片；默认顺序、显式排序、关系、聚合与SKIP/LIMIT均与原查询一致，wire编码失败回滚新会话。
ADR-0273再交付失败安全的分层read observer、Storage phase收据、Engine跨页聚合及普通/分页首请求HTTP
`query_receipt_v1`；失败不返回业务行、不发布capability，校验/认证失败不伪造执行工作。该项仍为 Partial：
ADR-0274已增加独立受治理的追加式逻辑身份AVL目录、连续commit水位和固定root，符合资格的单一
Claim/Resource查询可按逻辑ID进行常量结果内存流式分页；authority固定快照逐项复核完整语义，SKIP/LIMIT、
扫描预算和绝对deadline跨页累计，续页失败返回部分工作收据，显式不合格请求失败关闭而auto只在源读取前
回退。ADR-0275将该目录固定为advisory index：retryable在线同步或启动重建失败不影响readiness与其他索引，
水位缺口不被越过，显式streaming稳定拒绝而auto在读取前回退；既有固定root会话跨目录降级以及checkpoint/
compaction全部9个Storage发布点的Error/Panic共36个故障场景保持逐值一致，低预算重启保持普通查询可用并可在
提高预算后完整重建。10,000行×30对持久ext4首页与完整40页报告已证明逐值等价、批量点查及结果池峰值降低
97.03%以上。ADR-0276进一步交付稳定`id@version`、对象安全Provider构建SPI、不可替换注册表、Runtime注入和
daemon显式选择；未知key在数据目录副作用前拒绝，rebuild/empty/apply的Provider身份及水位均在安装或推进时
复核，注入Provider的启动、提交、streaming、指标和低预算降级测试通过。当前提交原生ARM64及物理HDD
cold/mixed认证尚未完成。显式排序、聚合和关系仍使用有界
materialized路径，warm-cache `read_bytes=0`不冒充物理HDD证据。

ADR-0178 的[Authority Key-Space 准入验证](AUTHORITY_KEYSPACE_ADMISSION_VERIFICATION.md)将内部物理键
grammar和字节公式绑定到typed schema/version；未知合同在I/O前回退，collector继续核对实际分配。
4,096行、三codec、七场景、每臂30样本的持久复测保持全部结果、页链和逻辑/backend I/O不变，
candidate admitted由1,062,944 B降至33,145 B（-96.88%），retained仍为31,008 B。共享warm虚拟盘
跨轮P50波动不用于速度结论；物理HDD、当前提交双原生和全进程结果父池仍保持发布硬门禁。

ADR-0179 的[Engine 查询结果内存验证](ENGINE_QUERY_RESULT_MEMORY_VERIFICATION.md)以进程 retained-memory
父池的独立 child 治理最终结果树。typed、authority fallback、index、普通/双向索引 relationship、
Evidence 和 `RELATED` path 已统一进入先准入后投影的 `QueryRowCollector`；COUNT、全局逻辑 Top-N、
显式排序、父池竞争、失败守恒和 response 生命周期均有自动化门禁。该项仍为 Partial：当前提交原生
ARM64 尚未完成；HTTP encoder buffer、查询中间集合与调用方复制是独立
开放内存域，不能将本项描述为完整进程 RSS 或 HTTP response 上限。x86-64持久ext4的4,096源行、
两臂各30样本CPU驻留消融的P95比值为1.7231、绝对增量136 ns/源行，已通过P95≤2倍且
绝对增量≤250 ns/源行的组合门禁；该报告没有storage I/O，
不冒充物理HDD认证。

ADR-0180已实现查询HTTP wire buffer的独立父池子域、两遍计数/准入/有界编码、最后bytes owner释放、
稳定背压和指标合同。配置与CLI在创建目录前失败关闭；query handler保持JSON协议并设置精确长度，低额度、
并发body、收集后bytes生命周期和重试均有自动化测试。绑定`a5b3afc`的x86-64持久ext4 30对CPU消融
以2.0604倍P95与1 ns/encoded-byte增量通过组合门禁；原生ARM64门禁仍待关闭。其他HTTP endpoint、
socket/TLS buffer与客户端复制明确保持开放。

ADR-0181～0183及[索引故障与 Typed Pack 验证](INDEX_FAILURE_TYPED_PACK_VERIFICATION.md)关闭了索引可降级
故障直接跳回常驻全量 authority 的旁路：执行器释放索引锁后，在编译时固定 snapshot 上优先执行分页 typed
storage authority；deadline、损坏和资源上限不被伪装为可降级。小于等于64 KiB的typed pack使用一次受父级
内存准入的positioned read，大pack保持三段选择性读取；SelectiveV2仍只信任directory和目标entry的独立
CRC，未请求extent损坏不扩大故障域。4,096行三codec×七workload端到端报告将candidate source调用降低
40%；clean revision的3,220-byte pack同进程30对因果A/B将调用降低66.67%、字节增加126.76%，wall
paired均值改善4.66%，95%区间为-5.60%～-3.61%。该证据来自warm非独占Virtual Disk，真实物理HDD
cold/warm/mixed、QD 1/2/4、当前提交原生x86-64/ARM64和长稳仍保持发布硬门禁。

ADR-0057 的[有界恢复对照设计](adr/0057-bounded-recovery-proof-and-streamed-replay.md)新增共通分页摘要表与流式序列化摘要、打开前 visitor、checkpoint 顺扫核对及两遍历史重放，移除生产启动全量 payload 对照/排序；ADR-0058 再实现顺序不可变 recovery pack、WAL v3 anchor、pack+tail 重放/verify/backup、三方交叉证明和安全物理回收。ADR-0080 已治理索引原始 artifact 加载/交接，ADR-0081 继续治理 Provider 解码、构建、增量变更和常驻 handle；Engine State 与其他剩余 owner 仍非全进程有界。此项仍为 Partial：远端归档/PITR/CDC/legal-hold lease、真实 HDD 冷读和双原生完整验证必须单独提供。

前一阶段证据见[有界恢复验证](RECOVERY_STREAM_VERIFICATION.md)；新增 [recovery pack 验证](RECOVERY_PACK_VERIFICATION.md)覆盖 provider/WAL/Engine 故障、28 个独立进程退出点、旧 Manifest 建模分支、备份与三轮各 12 case×30 对持久路径性能报告。最终 x64 warm-cache 虚拟盘结果没有证明 Raw 全面回归；高度可压缩输入下 adaptive 空间约 -97.9% 且部分 case 更快，但不足以更改 Raw 默认。真实 HDD、ARM64 和双向互换仍未完成，CI 付款/额度外部阻塞不降低门禁。

ADR-0109 的[恢复包命名空间验证](RECOVERY_PACK_NAMESPACE_VERIFICATION.md)进一步覆盖 O(1) publisher inventory、64-entry metadata量子、reader verified open、先证后删reconcile和Engine专项指标。64/4,096/65,536项的30对持久虚拟ext4 warm A/B中，大目录算法状态模型降低98.44%/99.90%，35,040次metadata准入守恒；计时区间物理I/O为零，故物理HDD cold/reconcile/fsync、干扰和原生ARM64门禁仍为Partial。

ADR-0110 的[WAL 命名空间验证](WAL_NAMESPACE_VERIFICATION.md)进一步覆盖 WAL open/rotation/retention/verify 的 O(1) inventory、64-entry metadata 量子、verified open 以及 orphan segment/Manifest temporary 的先证后删 reconcile。64/4,096/65,536 项的 30 对持久虚拟 ext4 warm A/B 中，大目录状态模型降低 98.44%/99.90%，35,136 次 metadata admission 守恒；计时区间 physical I/O 为零，故物理 HDD cold/reconcile/fsync、干扰和当前提交原生 ARM64 门禁仍为 Partial。

ADR-0111 的[WAL 恢复内存验证](WAL_RECOVERY_MEMORY_VERIFICATION.md)将 reader buffer、原始 frame payload 和 compatibility collection 接入进程 retained-memory 父池；首遍 proof、二遍 replay、verify、backup 与 checkpoint 共用同一 capability，逐 frame reservation 随唯一 owner 保留。128 B～1 MiB 四组各 30 对持久虚拟 ext4 warm A/B 的内存守恒及 wall/CPU P95 门槛通过；physical I/O 为零，且 Engine State、解码后完整 record collection、物理 HDD cold 与当前提交原生 ARM64 仍为 Partial。

ADR-0113 的[Engine State 迁移验证](ENGINE_STATE_MIGRATION_VERIFICATION.md)先固定磁盘权威最终边界，并完成行为保持型领域拆分：组合根不再拥有单体业务集合，Knowledge、Semantic、Resource、Delivery、Catalog 分属独立模块。Resource/Claim 查询随后切换到对象安全、Provider-neutral 的 repository/snapshot capability。ADR-0114 再固定 Knowledge 对象/closure、epoch coverage、受治有界外排和 HDD/CPU 边界，并已将 Observation、Evidence、Claim 的在线写入纳入 DurableRecord 同批原子投影；promotion 和 Resource/Claim transition 前任均从固定磁盘快照读取。ADR-0115 的共通 external-sort crate 已交付 checked plan、带固定 golden digest/每记录 CRC/整 run digest/fence 的先验后读 codec，以及全操作内存/同设备容量预准入、受治 workspace、顺序 spill、固定 fan-in 多轮 merge、跨 run 重复策略、批量 sink、二阶段 transform 和 owned iterator。`ScratchRoot` 以 owner marker、独占 capability、固定父预算和两遍先证后删协调真实 `exit(86)` orphan，非保留文件不受影响并可同 root 重做。ADR-0116 再把同根 scratch 接入数据库写锁内的 startup，以 identity event→physical row 两阶段受限外排重建 Resource/Observation/Evidence/Claim 全历史和 closure，并将固定二进制 epoch-2 coverage、domain digest、source hash chain 与对象同一 Manifest 发布；在线提交和恢复 proof 均验证 source chain。ADR-0117 公开无业务标识的 A/B shape、plan digest、run/pass/live-file、pipeline memory/scratch 上界和耗时快照。ADR-0118 又为共通外排的13个排序和3个reconcile持久化边界完成Error/unwind/独立exit矩阵，任一点后均可回收并同根重做；真实 epoch-1 Base/checkpoint/WAL tail 的上层16-case进程矩阵也逐点恢复四域历史和coverage；控制器不进入默认依赖图。ADR-0119再以独立capability精确报告外排logical read/write、seek/flush、metadata、file/directory sync、生命周期和actual live-run peak，两阶段共享一个收据且不对全局governor做污染差分。该证据仍不关闭完整迁移/块设备physical I/O、上层全量切读、全历史内存恢复、超内存/cgroup、物理 HDD 和双原生认证。

ADR-0124 新增格式无关、无分配的共通 positioned-read 完整读取内核，并由 Storage 与 Index artifact 生产文件 source 复用；可控 seam 覆盖短进展、中断、零进展、EOF 与溢出，外层 max-request 分块测试证明 source logical、backend attempt 与 governor 三层守恒。Engine 指标兼容增加 backend calls/interrupts/short-progress，不能把 page-cache 命中的 syscall 当作 HDD seek 或 leaf block I/O。该实现不改变格式、CRC 或 codec 默认；物理 HDD cold/warm/mixed 30 对和原生 x86-64/ARM64 仍是 `io_uring`、Direct I/O 或其他后端进入生产前的硬门禁。

ADR-0125 将 LocalArtifactStore 创建的 verified-range 与 External scratch 文件 source 接入独立进程级总账本；logical call/bytes/error、backend call/interrupt/short-progress/failure 在 source/generation/Provider 释放后仍可由 Engine 嵌套指标观测。越界与 governor 拒绝不会伪造 backend failure，digest verify 失败前的真实工作不会因 fallback 丢失，计数饱和且无业务高基数标签。buffered eager、metadata/publish、远端 source 和 leaf block I/O 仍分层；物理 HDD 与双原生后端裁决保持 Partial。

ADR-0126 对 Range I/O 总账本增加零增量无 CAS 快路、八线程精确守恒与持久卷 30 对消融。32 KiB/1 MiB 的 mean wall 变化为 -0.240%/-1.329%，95% 上界 +1.727%/+0.755%，分别通过预设 +5%/+3% 门槛；两臂 checksum/backend 收据相同，candidate 31,680 calls 与 1.875 GiB 精确入账。schedstat 分辨率不足被明确记录，物理读取为零且介质是非独占 Virtual Disk，故只关闭 warm 软件开销，不改变物理 HDD、双原生或 I/O backend 的 Partial 状态。

ADR-0127 将外排序私有的 mount→partition-parent→slave→leaf 解析、设备属性、Linux block stat checked delta 和物理 HDD 通用拒绝条件抽为 testkit 共通模块，并接入 Range A/B。绑定 `9219beb` 的报告从 `8:49` 正确解析到 `sdd`，保存零 leaf physical reads，并因 Virtual model/非独占宿主稳定拒绝认证；32 KiB/1 MiB wall 上界 +1.887%/+1.837% 继续通过软件门禁。模块全部 target 的 ARM64 musl 交叉检查通过，但全 workspace 因本机缺少目标 C sysroot 未完成，物理 HDD/cold/mixed/完整双原生仍为 Partial。

ADR-0164及[Deadline设备I/O调度器验证记录](DEADLINE_IO_SCHEDULER_VERIFICATION.md)扩展“HDD存储与资源约束”“可观测/可复现”和“性能”行：同class现只比较各workload FIFO head，以最早deadline加可配置slack形成eligible窗口并在窗口内轮转；四个class使用严格受当前queue cap约束的ordered ticket索引，正常选择从扫描总waiter的`O(Q log W)`收敛为`O(W)`。snapshot新增slack和每class promotion计数。4,096 waiter的production resident-CPU 30对消融保留两轮回归原型；最终1/64/4,096 workload配对均值分别改善99.35%/99.39%/95.01%。该证据不含设备I/O，环境为非独占x86-64 Virtual Disk，因此原生ARM64、物理HDD queue depth 1/2/4、query+maintenance、deadline miss、cold-cache和长稳仍为Partial，也不授权默认压缩、手写SIMD、Direct I/O或io_uring。

ADR-0218新增可恢复复制的物理HDD精细门禁：16 KiB～16 MiB页、三codec/三熵、六条轮换durability arm，分离decode/CRC、append、payload sync、ledger发布、恢复重验与最终rename；25%/50%/75%重开及payload已sync但ledger未推进的精确故障arm都保存实际verified页和重传bytes。阶段observer已实现零时钟关闭快路、纳秒/bytes/成功事件和panic隔离，并通过恢复、exit与网络E2E回归。配对工具保存总wall原始样本、线程CPU、process I/O、leaf block delta、CRC backend与阶段分位，拒绝tmpfs/跨mount/覆盖报告及不完整认证声明；schema v2流式重建确定性Raw/LZ4/Zstandard×低/混合/高熵页，记录probe/编码、实际回退和压缩比，不缓存GiB package。64 MiB最大原子record以64 MiB+16 B frame独立默认case运行且不得拆分。认证另要求编译target、原生kernel与Rust host规范化后一致，未知或仿真身份进入platform拒绝。所有Virtual Disk smoke均只验证工具与守恒，不能冒充HDD结论。认证要求每case至少30对、1 GiB、真实rotational leaf、cache与干扰声明，以及原生x86-64/ARM64互换。额外SIMD、默认codec、Direct I/O与io_uring均有端到端P95/P99、CPU、写放大和故障恢复阈值；干扰、cold-cache及物理双架构报告完成前不授权生产开关。

双原生聚合器现严格验证两个有界非symlink报告的clean revision、互补原生身份、空拒绝、完整63×30×6矩阵和逐sample package digest等价，输入及矩阵以BLAKE3绑定并create-new输出。基础聚合状态仅为组件通过；认证入口还强制读取两份方向互补的artifact消费回执。独立warm/cold、idle/query/checkpoint三类干扰和部署SLO缺失时固定拒绝`production_hdd_certified`。

跨架构artifact协议现以生产store生成已发布package和真实中断ledger，控制清单绑定原生身份、clean revision、两个manifest及树摘要；consumer在打开store前验证树，随后逐record消费完整package、从对端ledger的三页前缀只续传后三页并再次全量验证，create-new回执保存恢复守恒。同架构状态机回归已通过，回执已接入聚合器；当前环境尚未取得真实双原生两向回执，因此生产认证仍关闭。

聚合器已要求两份互补方向回执与组件同revision、不同fixture树、有效package/tree摘要和非零恢复守恒；通过后只将artifact consumption标为完成。当前环境仍未产生真实双原生回执，且warm/cold、三类干扰与SLO未完成，生产认证继续关闭。

ADR-0219冻结下一门禁的模块与证据契约：基础矩阵只负责广度选型，确定性选择清单绑定当前默认与candidate；每个原生架构必须提供
`warm/cold × idle/query/checkpoint`六份独立报告。warm执行不计时预读强校验，cold要求独占Linux cache控制收据与实际leaf读；query/checkpoint使用真实数据库路径并保存正确性与逐操作延迟。部署方必须提供无默认放行值的版本化SLO，聚合器逐条保存actual/limit后才能决定生产状态。六条复制arm已抽取为共享执行内核，统一可恢复前缀、未入账尾页、重传、强校验和阶段事件，并提供不计入复制计时的失败关闭hook；原矩阵已切换到同一内核。真实query/checkpoint workload driver、独占cold控制器、单sample组合器、平衡配对矩阵协调器与严格六场景报告生成器均已实现，生产CLI和fixture生成已完成，真实双架构执行仍为Partial。

运行场景纯契约与SLO求值现已实现：有界非symlink输入、精确双架构六场景集合、36 case、至少30样本、选择配置/逻辑package/设备拓扑绑定及cache、恢复、前台守恒均机器校验；
求值采用每case最坏尾延迟和current/candidate逐样本配对回归，合成证据及多类mutation测试通过。真实query逐次oracle验证、真实事务+checkpoint并重开verify的workload driver已实现；warm预读和独占Linux cold控制器已实现强校验、显式授权、内核锁、root/mount namespace、syncfs、boot身份及leaf sector收据。单sample组合器已串联封闭持久package源、cache、ready/stop barrier、前台收据和六arm内核；持久源篡改在计时前失败且保留诊断现场。严格生成器要求完整36-case×30-sample、分别绑定逻辑/实际编码bytes、cache身份、工作量守恒及精确区间CPU/run-delay/I/O/sync测量，并以有界同目录create-new方式发布；合成报告已与独立读取器互认。完整矩阵协调器轮换arm/熵并交替current/candidate先后，checkpoint跨sample幂等键不复用。平台证据改为共享探测器采集原始target/kernel/Rust host、filesystem、mount和递归leaf topology；读取器重算摘要并拒绝cross-compile、非规范拓扑、非旋转或虚拟设备，不能再用调用参数自报。真实持久盘场景E2E和双原生实测仍未完成，因此状态保持Partial且当前不能生成生产认证。

最终合并状态机与opt-in脚本已实现：严格基础聚合、双向互换、选择清单、两个架构六场景全集和部署SLO全部成功时才允许生产标志为true；规范场景目录拒绝缺失、额外文件和
symlink，输出create-new且不得写入证据目录。生产运行CLI、逻辑package与超cache查询fixture生成均已完成，物理宿主运行尚未完成；当前没有真实报告可通过该状态机，整体仍为Partial。ADR-0221另增加受管副本离线seed/install/verify CLI，真实backup→seed→package apply→verify进程E2E与重复安装幂等已通过；ADR-0222再增加来源身份与摘要链绑定的耐久HTTP镜像、整包预算、单写者锁和单次/常驻CLI，真实服务→独立进程spool的首次、零包重复与后续推进E2E已通过。ADR-0223～0225继续交付在线query lease、多代认证Manifest链追赶、跨进程数据库锁pin、可恢复旧generation回收，以及namespace删除证明与完整payload scrub分层；这些能力仍不代表在线failover。

ADR-0227～0236已交付Generation V2、版本化分块Merkle sidecar、持久渐进scrub、分页reader、固定内存external builder、分层差异报告、generation动作计划、物理执行准入、耐久repair workspace，以及Flat/Merkle复用、替换、范围patch和混合恢复。ADR-0237继续交付常量空间attempt coverage、冻结文件身份、版本化语义profile/receipt、严格`VerifyingGeneration`/`ReadyToPublish`转换，以及workspace外journal的固定bootstrap、双槽状态机和本地最终发布/恢复；ADR-0265将execution plan升级为v7，新增固定最新audit原子发布/readback、journal私有rename、三成员有界删除、256项启动上限和认证后代迁移。同一尝试不重复payload强Hash，碰撞与重启各形成一次当前尝试完整证明；41个发布持久故障case均通过Error/panic/独立进程退出与幂等恢复。ADR-0260～0262进一步交付真实Engine适配器、远端Manifest/HTTP extent和有界Merkle规划。ADR-0263增加单一库/CLI编排、确定性workspace恢复和全局deadline约束，真实socket在首个extent中断后由独立CLI恢复并只读重开。ADR-0264又以6个执行故障点的Error/panic和36个独立进程exit case证明三个稀疏range、最终文件checkpoint及双槽边界均可恢复，并完成真实HTTP range执行/语义证明/发布。ADR-0266新增生产语义认证入口和有界syscall审计；远端原生x86-64 ext4的正常/损坏/锁负路径零写矩阵通过。ADR-0267再把CURRENT/Manifest/generation完整性读取纳入独立只读observer。ADR-0268继续封印完整repair的本地规划/workspace/publication读写、来源extent逻辑传输和父内存峰值；真实socket覆盖恢复发布、幂等零写及data/metadata/内存少一。ADR-0269再将Manifest/extent的HTTP应用层请求body、响应header/body、非密钥配置摘要和layer/配置漂移门禁纳入版本2资源回执。ADR-0270进一步以有界bootstrap capability封印repair与Engine语义子操作的首次设备身份解析，并将域建立后的解析接入同一observer；资源回执升级为版本3并分别保存resolver和bootstrap总量。ADR-0271再以发送前硬上限和v2 transfer receipt封印Manifest/extent的Request HeaderMap，顶层资源回执升级为版本4。Host/代理自动字段、HTTP framing、DNS、socket/TLS/TCP、普通堆、非repair直接metadata仍未形成全产品认证；ARM64同门禁因CI账户付款/额度阻塞没有获得runner。生产启用还必须取得物理HDD 30对及x86-64/ARM64双原生门禁证据。

ADR-0238/0239已把只读WAL、索引artifact和Storage打开接入Engine，WAL尾部改为受限内存重放；本机
持久卷测试对正常候选执行打开、verify、查询前后的完整目录树内容与成员对拍，低内存、orphan、非空
quarantine、符号链接和不可恢复尾部均失败关闭且不执行清理。ADR-0240又使活动索引缺失/损坏和
已回收artifact残留在只读启动时失败关闭，同时保持可写恢复的隔离与回退。ADR-0241使物理备份按
IndexCatalog非回收artifact枚举，Memory全文索引备份恢复E2E已验证；受管副本只读打开与安装前
双向比较provider权威物理清单和generation Manifest的路径、长度、head及已有摘要，不重复全量
payload Hash。ADR-0242为一次性受管副本验证提供只读共享root锁，本机持久卷V2独立进程
`verify`的clean、缺失/符号链接root锁全线程系统调用跟踪与候选目录树对拍通过；此证据不覆盖
repair workspace或WAL/索引损坏分支。ADR-0243交付同设备域独立操作I/O账本、累计准入硬上限、
operation deadline及外部父内存数据库根；同设备bootstrap治理I/O可通过严格operation runtime归属，
本机只读Engine注入和极小预算拒绝测试通过。ADR-0260已接入真实repair workspace语义适配器；ADR-0270再把repair
顶层和Engine语义子操作的resolver bootstrap纳入有deadline的次数上限，并让设备域建立后的再次解析进入observer。
非repair入口、其他直接metadata/直接I/O、双原生及物理HDD门禁仍未完成，故此需求域仍为Partial。
ADR-0254把 generation/repair 候选清单枚举从整棵目录一次元数据计费改为目录打开、
每次迭代、类型与长度查询逐操作准入；持久路径的预算少一拒绝、候选字节不变及
全工作区回归通过。这只覆盖清单的受控逻辑元数据操作；repair resolver已由ADR-0270独立分层，其他Engine直接
元数据调用、内存峰值或物理 syscall 收据仍不能由该清单计数替代。
ADR-0255进一步将 Engine 物理成员冻结的路径元数据、只读打开、fd 元数据分别准入；
持久路径精确 3/2 元数据配额、长度/符号链接拒绝和全工作区回归通过。物理备份计划
其他来源枚举仍含直接元数据访问，不将此局部改动记为完整 repair 收据。
ADR-0256把物理备份计划中无上游完整性证明的WAL来源长度读取改为源设备操作级
元数据准入，拒绝符号链接/特殊文件；带可信证明的来源不增加冗余stat。持久路径的
一次额度与后续少一拒绝、真实repair候选及全工作区回归通过。其他provider视图、
计划内存、Engine打开/查询的资源归属与最终语义receipt继续保持开放。
ADR-0244进一步将已验证artifact的`INDEX_DELTA_LIMIT`与损坏分开，只读模式受预算降级，
本机持久卷定向测试逐字节证明候选树不变，完整E2E通过最终backup→seed→只读服务；
未知catch-up错误和artifact损坏仍失败关闭，不将容量降级推广成任意错误吞没。
ADR-0245将governed设备数据按read/write/unclassified分账，并在只读观测句柄的设备
准入前拒绝write与unclassified；真实只读Engine测试的已完成governed数据均为read。
这仍未覆盖metadata写系统调用、resolver和直接I/O，不能将该局部read计数充作完整repair
`backend_read_bytes`或零写入认证。
ADR-0246已把repair admission的整笔resident预留转换为原父预算赞助的预付费子账本，
正常验证、恢复和同名碰撞共享同一父能力而每次调用独立计量峰值；通用端口拒绝独立根、
低报峰值或验证器返回后仍持有allocation。common及replication-local单元和发布故障
矩阵验证此合同。真实Engine验证器的所有堆分配、metadata和直接I/O尚未接入完整收据，
故不能据此认定全链路资源或生产级repair已完成。
ADR-0247进一步交付内部只读Engine候选核心证明：复用候选namespace校验、单次receiver
envelope校验、真实Engine verify、installed head和provider权威数据库清单双向比较，
最后封闭同一governor操作账本。本机持久卷真实backup→seed测试对正常与失败分支的
候选目录树做字节对拍。ADR-0248在同一预检中加入固定head的Resource/Claim权威
见证、两个领域的空域证明、资源索引`Exact(id)`候选复核及版本化摘要，本机持久卷
真实seed覆盖正例、全空、限额及目录树对拍。ADR-0249进一步把真实格式、
Manifest中已验证数据库成员、Engine/索引scrub和查询见证绑定为版本化数据库
权威身份，仅增量Hash成员元数据。该核心证明仍不包含repair-control内容验证、全部
metadata/直接I/O与实际堆分配计费；ADR-0260虽将它封装为发布所需语义收据，该收据仍不是
全链路资源认证。
ADR-0250将repair核心预检的同一绝对deadline传播到索引scrub、Storage活跃文件、
观察到期表及WAL/pack历史记录循环；打开阶段和单页CPU仍需单独覆盖。

ADR-0237的资源准入切片现已进一步落地，ADR-0265再将execution plan升级为v7：固定768-byte bootstrap v3完整绑定语义
profile；resident峰值、backend读取、metadata和elapsed上限分别进入父内存、设备I/O、操作数和全程deadline
门禁，resume在解析可变JSON前恢复同一profile；640-byte journal、双槽、CURRENT和最坏恢复pass已逐项进入
allocation与设备读写上界；v7再计入audit旧值/读回、独立写入及回收metadata，不再使用固定余量。ADR-0260已完成真实Engine适配；全资源、物理/双原生性能认证仍未完成。

ADR-0257新增持读租约的本地generation repair extent来源：请求必须匹配Manifest成员身份，
payload/sidecar按治理I/O流式读取，Merkle范围以固定buffer预计算声明摘要，流末复核
文件身份与内容；两个独立受管root上的真实repair workspace文件执行及覆盖检查已通过。
这只是可复用来源SPI的本地实现；ADR-0259/0260已分别补充远端HTTP extent和真实Engine
语义验证；ADR-0261已用二者完成真实socket Flat repair发布E2E，ADR-0262又完成远端Merkle差异
规划和稀疏range选择，ADR-0263完成可恢复的一次调用编排，ADR-0264完成跨进程range故障矩阵和真实HTTP稀疏range发布；这些证据仍不等于物理HDD性能或ARM64生产认证。
ADR-0258进一步增加显式批次读会话，把同一批extent的root布局枚举与Manifest读取
从逐请求降为一次；Reader独立延长租约直到准确EOF或关闭。持久路径三次同一extent请求的
受观测元数据操作数严格少于逐请求打开，跨root workspace已使用批次会话。
尚未取得真实物理HDD延迟分布、会话空闲阻塞策略或远端HTTP故障矩阵证据。
ADR-0259已加入仅受管只读副本当前服务代可用的repair extent HTTP端点和严格
同步流客户端；Bearer `replication.read`在JSON解析前门禁，extent响应不全量收集入内存，
每流固定64 KiB读槽、两个通道槽及发送中分块由共享transfer池预留256 KiB，
并与package传输共用非排队并发上限。真实loopback socket覆盖Flat、Merkle
range/sidecar、错误权限/generation、主库拒绝、错误摘要、重复/超限头、截断和
超时，并逐字节证明源root不变。ADR-0260已独立交付来源代绑定的真实Engine语义
适配器：资源child策略进入profile摘要，本地完整Flat repair从head 1发布至2并只读重开，
来源generation逐字节不变。ADR-0261又交付与服务handle同代的严格Manifest发现，并在同一
真实socket E2E中组合远端extent、真实语义收据和最终发布；ADR-0262在相同严格extent客户端上
增加有界远端Merkle sidecar规划；ADR-0263再交付库/CLI自动运行入口和确定性workspace恢复。ADR-0266已取得x86-64真实repair语义验证的系统调用零写证明，ADR-0267已封印认证入口的generation读取与父内存资源，ADR-0268已封印完整repair的本地读写和extent逻辑传输，ADR-0269/0271已封印Manifest/extent的HTTP应用层请求header/body与响应header/body分项，ADR-0270已封印repair resolver bootstrap和域内后续解析；这些证据不替代跨主机TLS/证书运营、Host/代理自动字段、HTTP framing、DNS/socket/TLS/TCP资源、物理HDD吞吐/尾延迟或ARM64认证。

repair发布准备进一步以完整namespace文件身份摘要包围语义调用，拒绝验证器增删改候选；Manifest通过唯一
`GENERATION.json.next`执行create/write/sync、no-replace安装和目录sync，五个Error/panic边界均可重开恢复。
Ready ledger严格接续Verifying，重开Ready必须重做语义验证，但不会在同一尝试重复payload内容Hash。
workspace外journal通过固定bootstrap与严格双槽推进到`CurrentVisible`；control删除、generation移动与
CURRENT切换的合法一阶段事实领先窗口可由真实重开恢复。对目标同名碰撞先校验Manifest/namespace，再对
内容和语义形成独立完整证明；同长度损坏与跨两阶段跳跃拒绝切换CURRENT。ADR-0265已以固定最新audit、
原子replace/readback和严格私有GC关闭终态journal的无界累积，并覆盖41个Error/panic/exit发布case、损坏负例与认证后代迁移。

## 功能验收

| 需求域 | 状态 | 当前证据 | 下一硬门禁 |
|---|---|---|---|
| Engine 查询结果内存 | Partial | ADR-0179：默认256 MiB独立child共享进程父池；不可复制response lease；typed/authority/index/relationship/Evidence/path统一collector；源对象上界先准入、owned JSON递归缩账；COUNT零扫描行、全局逻辑Top-N、显式排序前置上限；配置、精确边界、并发竞争、失败/替换/drop守恒及源码旁路门禁；x86-64持久ext4 4,096源行×30对CPU消融通过组合门禁；ADR-0180另行治理query HTTP wire | 当前提交原生ARM64 accounting golden与E2E；join/frontier/access candidate等中间集合治理；物理HDD完整查询、cgroup/RSS长稳 |
| 查询 HTTP wire buffer | Partial | ADR-0180：默认256 MiB独立child共享进程父池；无输出精确计数、两倍容量上界预准入、固定slice第二遍编码；不可复制owner把reservation绑定到最后body/Bytes；配置/CLI/metrics、精确字节/header、1-byte-short、并发竞争、503稳定错误、失败/drop守恒测试；x86-64持久ext4 4,096行×30对CPU消融以P95 2.0604倍、1 ns/encoded-byte通过组合门禁 | 当前提交原生x86-64/ARM64相同golden、完整测试/build/E2E；取消/unwind进程级门禁；其他endpoint、socket/TLS和客户端复制另行治理 |
| WAL 恢复内存 | Partial | ADR-0111：默认128 MiB、最大1 GiB父级child；reader与frame在payload allocation/read前准入，reservation-owned不可复制frame、fallible payload/collection allocation；Engine proof/replay/verify/backup/checkpoint同域，配置前置失败、父子竞争/拒绝重试/drop守恒；四payload×30对clean x86-64持久warm A/B全部通过，合计401,920次frame admission且峰值精确为reader+单frame | Engine State、完整`Vec<DurableRecord>`及Manifest owner父级治理；超内存/cgroup-RSS；物理HDD cold/warm/多segment/尾修复/混合干扰；当前提交原生x86-64与ARM64功能、格式互换、性能和E2E |
| 恢复证明内存 | Partial | ADR-0112：proof目录/page及8 KiB borrowed canonical buffer先准入后fallible allocation；prefix/tail与open/checkpoint共享父级child，配置建目录前校验；父池竞争同实例重试、drop两级归零、实时/启动指标；recovery拆为协调/proof/memory三模块；1～262,144 entries×30对持久ext4消融通过绝对/相对wall与线程CPU门禁，首次错误微比例门禁失败证据保留 | Engine State、解码对象/集合、Manifest与cgroup/RSS组合超内存；物理HDD WAL-only/pack+tail cold/warm及混合干扰；当前提交原生x86-64/ARM64功能、互换、E2E与性能 |
| Engine State 磁盘权威 | Partial | ADR-0113～0122：磁盘权威、受治外排、故障认证与操作级 I/O 收据已实现；块式可扩展 run codec、共享 PageCodecRuntime、Raw/LZ4/Zstandard 自适应准入、分层 CRC/强摘要与候选级 HDD 认证工具已接入生产迁移。干净提交的持久虚拟 ext4 四分布×三臂×30样本保持输出一致，压缩分布 logical scratch write 降低78.43%～95.30%，高熵不增加；wall 有噪声回归且介质为 Virtual Disk，故默认不变且不能声称物理 HDD 认证 | 原生双架构 golden/收据/故障矩阵；完整 Engine 与块设备 physical I/O、独占物理 HDD cold/warm 消融；Evidence/Claim 上层全量切读；其余领域投影；全历史父预算、cgroup 与长稳认证 |
| Claim/Evidence/Observation 账本 | Complete | durable transaction、状态迁移、证据回读、恢复测试 | 继续扩展质量维度 |
| Resource/Entity/Artifact/Chunk 生命周期 | Partial | durable object、乐观版本、tombstone、历史快照、Chunk→Artifact 同租户约束；ADR-0133增加Evidence→Artifact的tenant-local精确版本绑定；ADR-0134～0157交付typed retention deadline、四表HDD generation/runtime、原子worker/API/SDK/E2E、与逻辑删除同一WAL/Storage批次的磁盘权威Deletion Intent、流式目标摘要、固定七域fail-closed obligation和跨重启精确点查、Catalog引用制品及Ledger一致备份恢复；共通revision内核强制intent不变、revision/commit严格单调、单域ack、proof不可回退/替换及future-proof拒绝；内部durable CAS及可扩展proof registry绑定domain/provider/kind、固定head、target digest、deadline和I/O工作量，只有verified token可提交；同批六域有序pending schedule及ack后6→5/其余revision推进通过WAL、重启和备份恢复E2E；ADR-0158增加Columnar/Delta真实lower-bound、MVCC安全半开范围和受rows/bytes/deadline约束的Storage分页基础；ADR-0159增加物理域/due半开范围、固定head选择、锁外I/O及逐项Ledger revision交叉证明；ADR-0160以同一请求observer覆盖schedule range与Ledger point并返回分层source/backend/CRC/codec收据；ADR-0161增加单域有界自动sweep、固定候选head/revision复核、耐久retry overlay、指数退避、双worker CAS、备份恢复、ack同批清理和聚合I/O/provider收据；ADR-0162增加legal hold建立/解除、单变化revision、reason摘要、schedule/retry原子冻结、幂等管理内核、备份恢复和hold/provider竞态head fence；ADR-0163增加独立`deletion.govern`、同tenant/同policy generation的双主体授权、HTTP/OpenAPI、Rust/Go/Java 8 SDK与C ABI v1.5建立/解除入口 | authority/WAL/index/cache/lease/backup六个实际物理provider、production socket级hold正向E2E、外部工单/签章与WORM审计、backup inventory与restore-before-read、leaf-device物理I/O证据、物理HDD及当前提交双原生门禁 |
| 双时态当前与历史读 | Complete | Claim version interval 与 snapshot/valid-time 测试 | 新资源类型复用相同语义 |
| staging/review/晋升/撤销/替代 | Partial | review、promotion、单项 claim transition 已持久化；ADR-0123 抽离六状态/十合法边的共通转换内核，在线、replay、authority 与 migration 同规则 fail closed，补齐 `Contested -> Verified`，replacement 限同租户当前 active 同事实槽；ADR-0185交付最多64项的原子批量拒绝/失效；ADR-0186再交付稳定Contradiction关系、显式support/refute Evidence、Open/reopen/三类resolution、多开放关系状态保护和端点有界目录，关系/必要Claim/audit/Outbox以一个commit/WAL/authority batch提交，replay、retention、migration、固定快照、备份、HTTP和三语言SDK已通过；ADR-0188/0189交付ReviewRequired/Rejected绝对TTL、tenant/time有序持久schedule、固定head分页、磁盘CAS、Expired逻辑终态、独立`knowledge.manage`、最多256项原子batch及双向verify；3,000条×30页持久ext4复测P95改善98.75%、完整运行进程写入减少46.12% | batch/关系/TTL路径的物理HDD cold/warm、百万级混合干扰、长稳及当前提交原生ARM64认证；物理字节擦除仍由Deletion治理独立完成 |
| JSON-LD/Context/Shape/Ontology | Partial | tenant Context 编译证明、named-node safe-profile、ShapeSet 门禁；Ontology DAG/闭包/alias/same-as/domain/range 推理；versioned canonical document、派生证明；ProjectionSet shadow build、failed/ready/active/retired、CAS、typed rows、A/B read、WAL/checkpoint/backup recovery；ADR-0277增加固定历史Context的确定性compaction、再展开canonical/digest复核、named-node排序N-Quads、严格转义、输出/deadline硬上限、真实媒体类型与proof headers，kernel/Engine/HTTP/restart/E2E覆盖 | 标准全量用例、blank-node dataset canonicalization、完整 Shape Core/标准语法、选定规则增量 dependency tracking、全库流式与derived provenance graph导出、独立共享内存owner |
| 图/中文全文/向量/标量/时间联合检索 | Partial | 可注册 Analyzer、VectorAlgorithm、IndexProvider；中文 unigram/bigram 与 Latin position/offset；持久 eager BM25 tenant postings/Any/All/Phrase/base+delta；独立分页BM25组件具备共享确定性核心、三文件分层目录、term extent/document metadata、range open、Raw/LZ4/Zstandard双CRC、合并读取、查询/设备预算和有界overlay，并与eager score bits对拍；分页BM25生产External入口具备source/run/directory外排、固定fan-in归并、流式三文件final、Analyzer/source内存shape和失败不发布合同，并已接入Claim/Memory generation、追平、fallback、独立内存/I/O指标、backup/restart及HTTP管理/检索E2E；clean-tree 1m Raw单样本在默认2 GiB Runtime内以65.03 MiB峰值完成83 runs/3 passes并保持scratch/final守恒；持久 ANN tenant 分层图、独立精确向量表、exact rerank/Recall gate/base+delta；可扩展 exact/string-range/numeric-range/prefix/temporal provider；独立 `graph-topology` 的可验证 CSR/CSC 与持久 Claim graph provider，覆盖 tenant/type/valid-time、source-only、自环、多重边、双向 base+delta 稳定展开、artifact reopen、GraphRAG current-snapshot 接入、权威历史/故障回退、generation 生命周期、HTTP restart E2E 和 100k oracle 基线；graph analytics v1覆盖PageRank/PPR/WCC/Louvain/Leiden、五类centrality、三类similarity、tenant隔离、source/config/seed身份、Raw/LZ4/Zstandard有界页双CRC、stale重建、HTTP、restart、backup/restore及零自动Claim；graph analytics v2已交付生产External入口、endpoint集合run/固定fan-in merge、全局ordinal双路join、CSR/CSC对称证明、磁盘算法、逐tenant有界执行、结果在线compaction、六文件写后全量回读/control封印、连续extent range-open、分页query、六文件摘要加四数据文件全页语义scrub和持久LocalArtifactStore发布/重开E2E，并覆盖空图完整代际、scoped作业查询、缺失tenant失败不发布、容量拒绝不读source、软件partial-write ENOSPC/short-write以及通用workspace各I/O阶段失败不发布；ADR-0206再将V2接入Engine注册/白名单、authority External source、provider-schema source generation绑定、显式查询I/O预算、build/activate/stale maintenance/restart/backup restore与HTTP E2E，同时保留V1兼容；所有已接入Engine的候选由权威状态复核 | v2真实near-full/延迟分配写回/断电、十亿边与cgroup超内存证明；分页BM25与图分析物理HDD cold/warm 30样本及当前提交双原生认证；任意 property graph schema、跨 domain 边、联合成本模型、偏斜高出度/冷缓存分层认证 |
| EvidenceBundle/answer verification | Complete | strict evidence linkage、conflict/missing/degradation、verify-answer；ADR-0186增加有界结构化Contradiction关系、refuting Claim IDs和关系IDs，同时保留旧字符串字段兼容 | 评测集持续回归；物理HDD及原生ARM64认证 |
| ExternalProvenanceRef/ExecutionReceipt | Complete | 不透明来源、digest/时间/快照校验、同租户引用、回读与恢复测试 | 持续做兼容回归 |
| durable Agent memory | Partial | ADR-0086～0088：Working/Episodic/Procedural/Reflective、TTL、来源、版本/tombstone/恢复；兼容event time和固定snapshot历史system-interval authority；独立Memory domain的`memory-fulltext`/`memory-temporal`可替换Provider、唯一delta投影、commit/catch-up/build/activate/rollback/restart；text any/all、agent/kind/event半开区间联合交集、稳定排序、deadline/candidate hard limit、整组故障从authority起点回退。ADR-0103交付tenant优先expiry目录与`O(log N+batch)`有界选择，100k×10%到期的四batch×30对中目录P95 wall/CPU最多为全扫描1.080%/1.095%；当前事务语义由ADR-0351取代旧逐项提交：显式`Idempotency-Key`冻结请求与候选摘要，每个tenant批次只写一个Integration/WAL commit并共享commit seq，零候选同样生成耐久typed收据，全批authority/history/expiry及容量在WAL前验证；即时/重启重放、漂移/冲突、并发同key、WAL不确定性和后项损坏均证明无部分提交；单批audit/Outbox、HTTP/OpenAPI、Rust/Go/Java/Python/TypeScript SDK、C ABI与production E2E通过。ADR-0330增加固定版本Memory/Claim/Evidence/QueryAnswer不可变feedback、credential派生主体/authority、主体唯一与256/target上限、有序分页，以及显式Lesson/Procedure策略；consolidation在单一WAL事务原子写proof、派生Memory、audit、Outbox和索引delta，完整feedback集合防隐藏负向证据，规范proof可重算，重启及backup/restore保持一致；HTTP/OpenAPI、Rust/Python/TypeScript SDK、MCP与C ABI v1.6已接入；ADR-0331增加默认512 MiB父池子域、两遍checked计划、借用ID去重、fallible materialization、流式proof摘要、低基数指标和authority prepare前64 MiB WAL精确门禁，1-byte拒绝零副作用/同key重试及256条重复Evidence去重测试通过；x86-64 production 64×256计划覆盖16,384 feedback/524,288 Evidence refs，30样本wall/CPU P95为18.095/16.977 ms、计划峰值39,846,182 bytes并释放归零；ADR-0332使恢复从持久record借用content/text/source并直接逐字段比较，移除恢复request、第二份期望record及两层规范JSON大buffer，字段级篡改oracle全部corruption失败关闭；ADR-0333以独立replay child治理规范ID工作集，精确额度/少1 byte和在线/重开/verify指标隔离oracle通过，x86-64 production 64×256回放30样本wall/CPU P95为19.727/18.749 ms、计划峰值43,765,516 bytes并在父子池归零；ADR-0334用正式API耐久建立64×256夹具，30次完整WAL/Storage事务wall/CPU P95为260.849/110.547 ms、physical writes 43,671,552 bytes，30次warm/mixed完整重开P95为2.752秒并通过proof/derivation与四点WAL不确定性oracle；ADR-0335使Python sync/async、TypeScript与MCP在真实production daemon完成两类feedback、查询、Lesson巩固、proof/派生Memory、幂等重放及MCP同目录重启读回 | TTL批的物理HDD cold/warm、连续sweep/前台干扰、故障注入后真实进程退出和原生x86-64/ARM64认证；feedback/consolidation的10k/100k/1m偏斜、64×256并发/deadline及完整启动受控RSS/cgroup、Storage publication与完整process-exit故障矩阵；Engine State与请求body全进程预算、法规可证明擦除及backup删除追踪 |
| CDC/Transactional Outbox | Complete | 与知识事务共提交、tenant+consumer cursor、单调幂等 ack、lag metric、恢复测试 | 持续做多消费者压测 |
| 活跃 memtable 共享快照与保留预算 | Partial | ADR-0046：独立 persistent-map、共享预算/RAII、O(1) root snapshot、MVCC floor、路径 AVL、失败原子性、共享 lazy row/cursor；维护不全量复制 delta payload，跨旧 reader 共用 retained hard limit。ADR-0047：WAL 前真实候选预留、owned permit、无二次 admission 发布、取消释放/维护互斥、HTTP 503 retryable；六类提交入口验证拒绝后 WAL byte/head/幂等不变及 ready 成功，pin 释放后同 key 重试；完整文件/E2E 与 30 样本 prepare/publish/cancel 分项 | 全 scan/维护并发与 30 样本回归、100k/超内存、ARM64 性能、全进程 governor；纯写入节点分配回退仍需优化 |
| 备份/恢复/校验/迁移 | Partial | 分段 WAL、checkpoint recovery pack、WAL v3 anchor/回收、持久索引 artifact 强校验复制、pack+tail backup/verify 与恢复 E2E；ADR-0105将allocation-unit payload、精确Manifest和namespace envelope接入目标device共享容量账本，容量拒绝先于目标根创建，同/跨设备归属与permit释放已验证；ADR-0108再以namespace guard和逐次allocation-growth permit治理恢复包顺序输出，容量背压保持旧WAL anchor且释放后checkpoint可重试；ADR-0109以O(1)最大id fold、64-entry metadata量子、verified open和先证后删reconcile治理恢复包namespace；ADR-0110以相同结构治理WAL open/rotation/retention/verify/reconcile，孤儿segment与Manifest temporary分项回收，未知项失败时零删除 | 专用 migrate、远端归档/PITR/CDC/legal-hold 保留策略、恢复包延迟分配/真实ENOSPC、WAL/恢复包物理HDD cold/reconcile/fsync、双原生认证 |
| Manifest 发布不确定性与恢复隔离 | Partial | ADR-0053：共通 sticky publication capability；五条发布的预检/安装协议、storage/Engine 准入隔离、非重试 503/readiness、恢复回收前文件与目录同步；180 个错误组合、20 个 unwind 组合、100 个进程 exit 组合、四组真实 HTTP、WAL 前后时序；默认 344 测试与六组 E2E 通过，30 对准入及重开成本详见发布验证记录 | 最终提交双原生架构门禁；真实断电、ENOSPC/介质错误、维护下点查 P99、WAL 自身和所有 artifact 发布协议仍独立待验 |
| Delta-LSM/列式基座/compaction | Partial | 独立`storage-columnar`/`storage-delta` foundation；Columnar Base v3与v2只读兼容、Delta Run v1、Manifest v6有序Base range/连续coverage及v1～v5只读迁移；v3稳定descriptor、object-safe codec registry、未知optional/required契约、32 KiB paged payload、encoded/decoded双CRC、raw/adaptive Zstandard/LZ4、1 MiB合并extent、MVCC安全延迟物化与可证明full-decode快路；有界原子memtable、incremental encoder、稳定k-way batch、流式compaction/multi-Base checkpoint、选择性point、有序group lower-bound、数据库级hard-budget cache、backpressure、backup/reader lease、orphan协调、两阶段回收与空间admission；ADR-0075增加兼容provider fallback、有界batch planner、同group metadata单读、共享页物化和不跨稀疏gap的extent合并；ADR-0158增加row-group目录与持久AVL的真实lower-bound、保留boundary版本的lazy k-way MVCC range merge、半开范围/exclusive cursor及LocalStorage rows/bytes/deadline硬门禁；ADR-0160增加并发隔离的range/point/filter/metadata/payload请求级I/O与CRC/codec收据；ADR-0165～0170增加Resource/Claim portable typed projection、pack v2选择性字段extent、独立强校验statistics pack、可扩展scalar predicate/may-match、有界物理扫描、候选/解码/I/O收据，新Base/Run canonical registry proof与旧/不匹配source的authority-only回退，及ordinal→ResourceID/fallback全补集、跨Base/Run/delta受预算去重、固定快照point winner和当前projector/predicate权威复算；ADR-0171进一步接入无relationship/no-access-path的Engine Resource/Claim scan，在锁外执行tenant typed候选并复用authority identity/历史closure，保留全部时态/谓词/投影门禁和分层成功收据；ADR-0172再提供三codec、七场景、30对交替、四层I/O证据和物理HDD fail-closed声明的Engine认证工具，本机最小production smoke完成1,260次oracle且如实暴露655/671 fallback和压缩只减字节未减wall；ADR-0173实现注册表/digest绑定的源schema剪枝、目标tombstone补集、保守admission及分项收据，同规模持久盘对拍将physical/fallback候选从671/655降至55/39；ADR-0174再从已校验authority派生32-type/8-KiB有界驻留摘要，覆盖Put/Delete、v2/v3 full/deferred与旧minor，整组负向证明接入candidate admission和Local/Engine收据；同规模两轮production smoke均跳过4组/512行，candidate source由14次/65,811 B降至10次/34,901 B，header由6次/59,351 B降至2次/28,441 B；ADR-0176新增绑定snapshot/Manifest/双registry/query摘要的进程内不透明typed continuation、单source逐group lower-bound/ID边界停止及跨Base/Run/delta全局K+1有界窗口，串页与原子authority oracle等价且后页不重扫完整游标前缀；三codec 30对持久warm A/B均将source calls由448降至19，第二页精确跳过2组/128行，Raw/LZ4/Zstandard bytes分别由1,409,024/397,874/381,670降至47,360/15,761/15,134；ADR-0181～0183进一步将可降级索引故障接到固定快照分页typed authority，并以64 KiB自适应整包读取将Engine candidate source calls降低40%；ADR-0273补齐Columnar短进度、Storage phase、Engine跨页与HTTP错误详情的失败部分工作收据；同进程持久A/B的单pack调用降低66.67%，wall paired 95%区间为-5.60%～-3.61%，同时保留大pack窄extent和未请求字段故障隔离；1m页尺寸、100k大payload选择率、批量点查、LZ4及typed剪枝30样本门禁已在持久工作盘通过 | continuation并发/受控冷缓存/更多故障点/磁盘满；首次打开元数据成为瓶颈后的联合持久目录；指定物理HDD与NVMe矩阵；adaptive压缩和typed扫描默认启用前的物理HDD与双原生架构性能认证 |
| Rust/Go/Java 8/Python/TypeScript SDK/C ABI | Partial | ADR-0077：服务端 `/v1` 双向 protocol header/未知版本前置拒绝；独立 Rust async SDK 与 Transport SPI、Go 1.22 context/net-http SDK、Java 8/major-52/AutoCloseable SDK；三者共享 golden path/error corpus，默认 HTTPS、无 redirect/retry、显式幂等、有界 request/response/deadline 和凭据脱敏；真实 production 服务上完成同实例 Resource 幂等/读回、Memory联合检索、Outbox/ack 与鉴权负路径，TTL维护、Artifact Retention逻辑回收及Deletion Ledger精确读raw helper/golden contract已同步；ADR-0163再加入双人hold typed helper、第二敏感Bearer、普通endpoint拒绝误带及路由到WAL/Storage的成功集成测试。ADR-0280增加Python 3.10+ sync/async与Node.js 20+ ESM SDK、可注入transport、共享端点清单、受限响应、稳定错误、核心helper、semantic export证明、受限分页、可复现wheel/sdist/npm tarball和真实服务写入/分页/Memory/Outbox/Context/Semantic Document/两种semantic export E2E；Rust/Python/TypeScript已增加Memory feedback/consolidation六个endpoint helper并同步共享端点清单，ADR-0335进一步使Python sync/async和TypeScript在真实production daemon完成普通/reviewed feedback、GET/search、Lesson巩固、proof/派生Memory及同key幂等重放，npm运行时零依赖且无安装脚本。ADR-0385在独立分支以75badab1为十一项Memory helper补齐Python同步/异步及TypeScript响应模型、共通wire校验、四类feedback目标、trace/TTL/derivation/proof和Rust共享golden；44fae97d的单元/严格类型/可复现包与dev-profile持久ext4真实服务E2E通过（含TTL正向回收、重放及删除），已随609f7c2d合入；59457c3b的production/五SDK/C ABI及E2E基础软件整链通过，旧专项结果仍绑定原源码。C ABI v1.6以尾部追加的25个稳定operation ID覆盖核心路径、双人hold和Memory feedback/consolidation，原1～19不变；opaque handle/受治理buffer/输入结果与retained hard limit、C11/C++17 header、symbol allowlist、shared/static consumer、并发close与sanitizer门禁均已落地；原生x86-64/ARM64 quality job同门禁 | GraphRAG/Memory之外的完整typed response、typed request、production socket级hold正向E2E、Arrow C Stream、全部管理 API typed model/helper、包仓SBOM/签名、跨版本 consumer fixture 与长期兼容矩阵；远端原生双架构新门禁需实际成功 |
| 范围局部 checkpoint | Partial | ADR-0052：共通不可变半开水位图、行头先选择的物理 merge、Manifest v5、Base/Run 唯一物理归属与独立全局连续覆盖；不相交冷 Base 复用、残余 Run/空覆盖、完整历史、预算/旧 pin/并发/备份/重开、全局维护兼容；独立 SPI/管理 CLI/指标；原生双向备份门禁使用非均匀 v5 | 全量验证及性能证据见局部维护记录；独立列组水位、历史 GC/冷段、热度调度、逐 fsync/断电/磁盘满与超缓存/真实 HDD/受控 ARM64/长期债务仍待完成 |
| 文件快照权威读与全进程内存预算 | Partial | ADR-0045：Resource/Claim 的规范化对象版本、closure 与 coverage 同 WAL 派生事务原子发布；通用有序历史增补/冲突 byte identity/流式 multi-Base 原子迁移，支持旧 record-only Base/Run/WAL tail；Resource 点查/索引候选复核/历史搜索及 Claim 当前历史列表接入固定文件快照；物理 commit/type/schema/tenant/ID 核对、storage lag 拒绝、释放 Engine guard 后 I/O、有界结果保留、清空内存历史测试；HTTP E2E 断言 Resource GET 的 storage point 增量 | 其余对象域、Cypher/GraphRAG/provider 共享文件权威；移除恢复/写入验证/索引构建的全量 payload 与历史引用排序；全局预算覆盖恢复、目录、payload、全文/图/向量/Schema/Catalog；超内存 HTTP E2E 和 cgroup 峰值门禁 |
| 查询语言/优化器/Explain | Partial | 独立 parser/binder/logical/physical-plan crate；typed `=`、`<`、`<=`、`>`、`>=`、`STARTS WITH` AST、参数类型门禁、digest 区分和统一 Claim/Resource/Evidence evaluator；可注入 StatisticsProvider/PhysicalPlanner SPI；durable-record 同步 tenant/versioned 增量目录以 checked delta 原子原地维护 domain rows、typed exact、string/number range/prefix weighted aggregates、Claim degree 与 typed valid-time start/end 有序聚合，typed scalar/时间输出基数均为 `O(log NDV)` 精确累计，覆盖类型隔离、Unicode 边界、旧状态字段级惰性补建、Claim/Resource、兼容回退、恢复 digest 对拍和 10k/100k 基线；current 字段范围规划、历史 scan 回退和统计来源 trace；Resource join 双策略；provider-neutral current Claim exact 及 Resource exact/string-range/numeric-range/prefix/temporal lookup 覆盖独立 `NumericRange` capability/watermark 门禁、精确十进制全序、类型隔离、同字段最严格上下界规范化与单次 bounded lookup、Unicode prefix typed ordered range seek、按租户增广 temporal interval tree、`O(log N + K)` 点刺访问、共享稳定 ID collector、budget/deadline 早停、租户/时态权威复核、旧代际回退、brute-force oracle、HTTP/restart E2E 与 10k/100k 基线；最多三路跨约束同 ID 域 `CandidateIntersect` 覆盖稳定成本枚举、每路 trace 和整组失败回退；结构化 `RelationshipAccessPlan` 已实现 `SUBJECT`/`OBJECT` Claim/Resource 双向端点 seek、ResourceID/canonical identity、旧 generation capability 回退、历史 authority、故障/预算整组回退和 10k+10k oracle/性能基线；另有 typed 关系、N≤8 路径、多键排序、SKIP、固定 JSON 全序、streaming count 和执行预算 | 完整兼容与更多 100k 关系/并发认证、统计驱动多索引联合成本模型 |
| 在线索引重建/generation 切换 | Partial | durable catalog、固定快照 shadow build、provider 配置摘要校验、CAS 激活、Arc reader lease/切换并发压力、retained rollback、durable reclaimed 终态、commit-age/保留数策略、两阶段 quarantine/purge、orphan 恢复、逐索引 sync failure 隔离、精确 fallback、合并 rebuild queue、有界自动/手动 maintenance、失败退避、provider artifact publish/open/verify、WAL/checkpoint/backup 恢复与 HTTP E2E；Memory fulltext/temporal接入相同build/activate/rollback/catch-up/restart生命周期；ADR-0209及[目录绑定索引制品恢复验证](INDEX_ARTIFACT_RECOVERY_VERIFICATION.md)把静态制品验证与增量追平类型化分离，追平容量失败不再物理隔离catalog绑定制品，低overlay自愈→继续写→重启→精确降级→最终备份/restore/副本seed全链路通过；ADR-0087/0088将100k组合构建声明peak从27.51 GB收敛至1.67 GB并通过默认2 GiB准入；ADR-0092完成1m分页全文External单样本容量/资源门禁；ADR-0352～0357新增八槽Production Complete轮转注册表、精确请求摘要和前五槽执行：分页全文第四窗口head 91、分页向量第八窗口head 182、CSR/CSC图第12窗口head 273、paged graph analytics第16窗口head 364、Resource Scalar第20窗口head 455；前四个持久槽各三个提交前缀重开、累计typed oracle与FullArtifact scrub通过；向量/图/图分析组合另证明计划绑定量化、图扩展、PageRank/WCC分页、stale失败关闭、原库重开和backup/restore；第五槽四种Resource物理查询、Structural scrub、五槽共15个已提交前缀、重开与backup/restore通过；固定快照派生代际watermark/trigger跨索引轮换保持稳定；ADR-0357第六槽Memory分页全文轮转已实现，第24/25窗口head为546/566、base为543，七类typed查询、六槽18个已提交前缀和重开/backup/restore专项通过；本轮完整workspace及660场既有Core故障矩阵最终退出0，第六槽软件验收已关闭；ADR-0358第七槽Memory temporal已实现并通过29窗口head 637/657、无artifact Structural scrub及七槽21个已提交前缀，`c35f7e9d`完整组合回归已通过；以上完整软件成绩属于各自历史基线。当前 `1a44e08e` 已合入ADR-0367真实模型HTTP和ADR-0368～0372第八槽；`5881d204`分支33窗口（head 728/748）、八槽独立末态清单、三个新提交前缀、重开/backup restore、完整soak 49项及原规模持久投影通过，详见[第八槽验收](SOAK_PRODUCTION_LEARNED_SPARSE_INDEX_LIFECYCLE_VERIFICATION.md)；合并前 `0d7b6c4e` 完整workspace/production/SDK/ABI/E2E通过，新合并和隐私修复后的`75d95455`完整软件顺序链于11:23:00 UTC通过；ADR-0373/0376的周期worker、请求绑定及恢复修复已在独立分支实现；ADR-0377共享工作预算和ADR-0381文档复用后，65窗口/六前缀两轮专项已通过；相关实现已随609f7c2d合入，59457c3b基础软件整链通过 | 当前源码显式真实模型专项、后续Retention合并组合重验（不移记历史模型专项成绩）；图分析周期非默认配置/性能与索引专属故障矩阵；偏斜/并发External全文、目录与隔离状态原子持久化、磁盘/数据规模admission backpressure、1k generation扫描与前台干扰基准、物理HDD与当前提交原生双架构认证 |
| 高可用/只读副本/分片 | Partial | ADR-0207～0226：[只读副本](READ_ONLY_REPLICA_VERIFICATION.md)、[连续复制](CONTINUOUS_REPLICATION_VERIFICATION.md)与[人工晋升](REPLICA_PROMOTION_VERIFICATION.md)已实现角色/写栅栏、验证后seed、断点下载、generation安装/在线切换、reader lease、旧代回收及外部authority绑定晋升；对应进程E2E与持久边界故障记录保留。ADR-0227～0237及0260～0271已进一步实现可扩展分块完整性树、[Generation V2生产接入](GENERATION_V2_INTEGRITY_VERIFICATION.md)、固定内存external builder、[持久渐进scrub](REPLICA_PROGRESSIVE_SCRUB_VERIFICATION.md)、分层差异报告、耐久repair workspace、Flat/Merkle复用/替换/范围patch、Engine语义认证、远端Manifest/HTTP extent、CLI中断续跑和最终发布/恢复；cursor六边界Error/panic/进程退出、repair执行与发布故障矩阵和真实socket场景均有专项证据。repair回执已覆盖本地规划/workspace/publication、来源extent、HTTP应用层header/body、设备解析和父内存峰值；同次尝试复用完整性证明，不重复全量payload强Hash。详见上方ADR-0227～0271实现汇总及各专项记录；这些历史源码专项不替代当前提交完整组合或生产认证 | 当前提交原生x86-64/ARM64互产互读、独占物理HDD至少30对及前台P99/长稳；TCP reset/跨主机backup/legal-hold引用协调、部署级旧主隔离和晋升完整进程退出矩阵；Host/代理自动字段、HTTP framing、DNS、socket/TLS/TCP及全进程RSS资源边界。Generation V2/渐进scrub保持显式选择，默认切换、压缩、额外SIMD、Direct I/O或io_uring仍须独立证据；mTLS客户端与双原生/长稳认证、同步复制、自动failover、共识和分片尚待实现 |
| x86-64/ARM64 平台兼容 | Partial | canonical little-endian 格式、checked arithmetic、portable scalar authority、固定 segment/run/Manifest digest；CI 使用 `ubuntu-24.04` x86-64 与原生 `ubuntu-24.04-arm` ARM64 阻断矩阵，两侧执行 architecture/fmt/strict Clippy/full test/locked production build/HTTP checkpoint/backup/restart E2E；ADR-0038 的双向 backup artifact producer/consumer DAG 已落地；ADR-0175再要求producer/consumer分别以kernel machine与Rust host双重自证，并将Rust质量命令收紧为workspace/all-targets/all-features；ADR-0205增加Graph Analytics V2双原生六文件producer、Manifest逐字节确定性比较、对端全页scrub和七类查询；本地x86 producer及模拟标签consumer控制流通过，但不冒充ARM64；文件随机访问source落地后的提交 `1b4b070` 在 2026-09-09 run `34312168465` 中两种原生 quality、audit与双向互换五项全部成功 | 包含ADR-0205的最终提交需在账户runner恢复后实际通过两种原生quality、audit、双向backup和Graph V2 consumer；旧版本→当前版本互换、受控双架构 nightly 性能 runner |

## 非功能验收

| 验收面 | 状态 | 当前证据 | 未完成门禁 |
|---|---|---|---|
| HDD 存储与资源约束 | Partial | ADR-0048/0049 的 positioned source、32 KiB 页、1 MiB extent、delta WAL 前真实预留与不可变 FileReadView；ADR-0104将包含audit/幂等/Outbox的exact WAL frame及rotation Manifest/envelope接入同device capacity账本，六类Engine提交容量拒绝零副作用，clean x86-64持久ext4的30对×2,048次门禁中governed P95 wall/CPU为2.352/2.228 µs且61,440次permit归零；ADR-0105将逐文件allocation-unit、精确Manifest和namespace envelope接入备份目标device，同设备共享竞争、跨设备目标归属及拒绝零副作用已验证，三个shape的governed P95 wall为1.100～3.231 µs且23,040次permit归零；ADR-0050 可选全键分区过滤与独立算法注册；ADR-0051 每完整 ID 的持久 Run 范围 soft/hard 与保留全历史归并；ADR-0059～0065 的进程 governor、有界流 I/O、备份/索引/根元数据和设备 identity；ADR-0066/0067 的版本化 codec、工作量账本和共享 session；ADR-0068/0069 的 row-group/filter/source/lazy 内存父预算；ADR-0070 的 writer buffered/scratch、decoded-byte 分组、全部 Base/Run 生产组合路径、启动预检、分片发射和失败精确释放；ADR-0071 的 Base/Run staging、storage Manifest、恢复 seal 全耐久边界治理；ADR-0072 的 storage path metadata、64-entry 有界目录量子、单遍 generation、容量与 orphan/quarantine/reclaim 分类治理；ADR-0073 的 `O(64)` 派生扫描、受父池计费的完整 preflight collection、255-byte name policy、配置预检及 memory metrics；ADR-0074 的操作级单遍 capacity/generation inventory、staged 前峰值准入、actual-byte 推进和 scan/admission/reuse metrics；ADR-0106再把Manifest guard与逐Base/Run真实文件系统容量permit接入同device账本，显式/自动维护拒绝语义、释放后重试及clean x86-64持久ext4的568,320次准入守恒已验证；ADR-0108以namespace guard和顺序allocation-growth permit补齐恢复包输出，容量拒绝保持旧WAL anchor且11,808,000次持久ext4准入守恒；ADR-0075 的有界批量点查、同 group metadata 单读、请求页共享物化和稀疏 gap 禁读；ADR-0078 的有界LZ4候选、恢复包适配、固定跨架构digest及持久盘30样本；ADR-0080/0081 分别治理索引原始制品与 Provider 解码/构建/操作内存。ADR-0084 已实现CRC绑定的v3 minor-1 metadata-prefix、minor-0兼容、受父预算连续tail read、full/deferred双重shape复核及Engine指标；ADR-0093分离External scratch/final与同时占盘workspace上界，ADR-0095再以可扩展O(1) profiler、Analyzer输出shape、source-bound Projection和构建期复核收紧分页全文生命周期计划；clean-tree 1m计划由50.06 GB降至7.50 GB并保持制品/查询摘要不变；ADR-0096的四类20k偏斜与双10k并发门禁证明Projection覆盖实际workspace、hot旧估算run硬帽不足、5.758 GB同设备permit确定性重叠并完整释放；ADR-0097以有界distinct-term证明在输出不变时将hot/multilingual/并发容量分别降低48.34%/95.29%/48.22%，并将shape临时内存接入父池。无filter新格式每group call由6降至3的自动化及持久虚拟ext4门禁通过，读取字节每group减少32 bytes。读写拒绝都先准入并可重试，resident/上游 owner 不伪造重复释放 | 完成ADR-0084物理HDD cold/warm、1,024-group、完整Database和双原生架构性能认证；验证恢复包延迟分配可见性和真实ENOSPC；继续接入其他组件path metadata、Engine State和部分eager中间列；复杂RAID/LVM拓扑映射、分级按需权威目录、专用冷索引/向量读取、1/2/4 GiB与超缓存规模、原生双架构及真实HDD冷热混合/维护干扰/24h-7d-30d债务有界认证 |
| 索引制品加载内存 | Partial | ADR-0080：Manifest 按实际 encoded length 瞬时准入，完整 snapshot 在首 payload byte 前按 checked charge 一次准入；opaque owner 跨 clone/provider 交接共享并在最后 drop 释放；配置在建目录前预检；`ARTIFACT_MEMORY` 可重试且启动不隔离健康 active generation；used/peak/limit、Manifest/snapshot admissions、rejections 指标；1/64/4,096 文件各 30 次持久 warm open 与父子 reservation 消融，P95 57.2～61.9 ns/次 | Engine State 与调用方输出的剩余全进程边界；原生 ARM64、目标物理 HDD cold/warm、超内存启动、query+rebuild 干扰与完整 RTO |
| Provider 索引内存 | Partial | ADR-0081：`index-api` 强制 build/open/apply 峰值/常驻合同，独立 `index-runtime` 在 Provider 调用前从进程父池准入；五类 Provider 完成 checked charge、`O(1)` 常驻查询、Noop 快路径与最后 owner 释放；Engine 启动/在线/激活/回滚/catch-up/apply 统一接入；图新格式的 shape header 受 decoder 分配前校验且兼容旧格式；x86-64 build/warm-open 性能门禁通过 | memory/scalar/graph 单条 apply 3% 尾部门禁；原生 ARM64、物理 HDD cold/warm、超内存 reopen、query+rebuild 干扰与长稳 |
| 索引外部构建 | Partial | ADR-0083：向后兼容的Buffered/External SPI、冻结source/plan/receipt、零retained峰值预留；source shape声明总records/bytes、最大单record和最大单text，Store逐条复核，Analyzer提供单调内存上界供source I/O前准入；本地Store同设备不透明scratch、受治理顺序I/O、文件/entry上界、final同步与Manifest no-replace发布；提前停止、伪造receipt、越界、逐I/O错误和panic均不产生可见generation且清理owned staging；Runtime在Provider/Store变更前绑定descriptor/config/generation/snapshot并预留父预算；分页向量Provider声明External，Raw run v1含完整键fence/页IEEE CRC/文件BLAKE3、受限chunk winner和固定fan-in多轮最小堆归并，最终去tombstone，不同chunk/fan-in结果同字节，reader调用为`2+2×pages`；checked计划器冻结run/merge轮数、scratch/final/entry和三阶段内存上界并由builder在I/O前重算绑定；最终data使用单记录有序cursor及流式tenant-location sink，最终归并内联常数级plan，layout/final两遍对完整data、location和统计摘要失败关闭；tenant layout/branch scratch逐页CRC/外层BLAKE3/严格重解析，direct与hierarchical链路均与Buffered多leaf目录逐字节相同；完整producer生成data/directory/metadata，三final复核后清理scratch，空路径零scratch，非空三文件差分和计划篡改前置拒绝通过；Raw/LZ4/Zstandard持久工作区build/publish/Manifest/range-open/query E2E通过；分页BM25也已声明External，tagged source/data/directory run、固定fan-in归并和流式data/directory/metadata与buffered oracle三文件逐字节一致，重复投影/shape低报/计划篡改均不发布，并已完成Claim/Memory Engine generation与backup/restart功能闭环；ADR-0095增加provider-neutral O(1) profiler/Projection扩展点、Unicode Analyzer输出shape、Provider/config/source摘要绑定和builder实际展开复核，分页全文按主run/目录run/final生命周期收紧workspace，缺少Projection时兼容回退；Engine用持有State读锁的两遍惰性source逐条计算shape/emit，External同步发布和range-open/verify/head catch-up成功后才提交Ready Catalog，激活/查询/重启及external admission E2E通过；Store在staging前单次观测文件系统可用空间，并按device identity共享workspace+Manifest+紧急余量RAII预留，容量拒绝不消费source且错误/unwind/成功后归零，Engine与registry快照暴露容量证据；Runtime snapshot累计成功发布收据的source/output、spill/merge、scratch峰值、final字节及成功/失败墙钟，失败不污染成功逻辑量；Store返回validated单workspace scratch write/open/read/remove calls/字节与final writes并由Runtime累计；1,000×64的六case×30持久虚拟盘smoke完成180次账本/查询oracle，Raw/LZ4/Zstandard结果一致；分页BM25 Projection clean-tree 1m在2 GiB Runtime内保持旧基线三文件、run-chain、查询摘要、83 runs/3 passes完全相同，workspace计划由50.06 GB降至7.50 GB并覆盖1.22 GB实际峰值；ADR-0096的四类20k门禁覆盖hot/unique/multilingual/Delete-Noop，双10k构建证明5.758 GB同设备容量同时预留并释放，hot实际30 runs证明有效Projection不能退回19-run旧估算；ADR-0097增加Analyzer distinct上界与shape临时内存合同、Engine父池准入及目录实际record/payload复核，保持输出不变并将hot/multilingual/双并发计划降低48.34%/95.29%/48.22%；ADR-0099/0100分别完成分页BM25真实故障矩阵与六阶段Provider构建账本；ADR-0107将buffered/streaming/External三类generation按allocation unit、Manifest与namespace统一准入，旧pin由`f_bavail`计入，新增长在staging/source前预留，Engine pin竞争拒绝保持Catalog/WAL/旧lease且同key可重试 | WAL/Outbox、备份目标、Storage维护/导入输出和generation增长已由ADR-0104～0107接入；更大偏斜三文件差分与阶段指标30对开关消融；物理HDD query+build干扰、真实ENOSPC、原生x86-64/ARM64格式互换及长稳 |
| HDD 分页向量冷层 | Partial | ADR-0082：Provider-neutral verified-range source、本地 governed positioned read、打开时有界 BLAKE3、页内双 CRC、tenant分级目录与连续页、Raw/LZ4/Zstandard、bounded exact top-k/overlay、查询内存预准入、流式 producer/publisher及 Engine generation/backup/restart E2E；direct root超过4 MiB自动使用minor-1 top→branch→leaf，minor-0字节兼容、top常驻与leaf总数解耦且branch/leaf分阶段预算；data minor-1用原始首末ResourceID、双摘要和整页头CRC绑定完整key fence并保留minor-0 fixture读取；Engine权威版本区间生成向量前置条件，O(log overlay)精确维护新增/替换/删除基数且缺失提示修改前失败；256 KiB～4 MiB顺序extent不跨tenant且保持逐页错误边界；Provider共享原子指标经Engine暴露目录/data extent、读取/成功验证页、编解码/CRC字节、页型、扫描量和预算/deadline/CRC失败；100k×64持久ext的30样本将scan calls从219降至2～29，fence增加字节精确可解释且不增加调用；本机auto CRC选择`x86_pclmulqdq`；ADR-0083已接入分页向量External构建；ADR-0128～0131所述旧格式实现仅保留为历史证据，当前生产入口由ADR-0320/0328收敛为format 1.3六文件；ADR-0353把计划绑定format 1.3、centroid、segmented RaBitQ4与FP32重排接入Production Complete第二槽，第八窗口head 182、量化计数、六文件FullArtifact、重开和backup/restore通过 | 超内存/偏斜维度/1-4-16并发/query+rebuild-backup、受控cold cache、物理HDD大目录、当前格式原生双架构性能和长稳 |
| 校验、压缩与硬件加速 | Partial | ADR-0048/0066/0067/0078：统一 common CRC-32/IEEE 内核、运行时 auto/portable/hardware、自检与 capability 失败、独立 slicing-by-8/逐 bit oracle；独立 `page-codec` SPI、有界版本注册表与可复用 session；安全LZ4 fast block `(3,1)`、16 KiB表计费、checked length、Columnar/recovery pack适配及旧Raw/Zstandard digest回归；WAL/Base/Run/恢复包校验收口，Raw 页一次 CRC 同时验证双声明，压缩页保留双校验，eager/lazy 共用有界 decoder；Columnar 与恢复包精确统计 Raw/压缩/回退页及 codec/CRC calls/bytes；codec 声明/实测 retained 契约、共享父子 reservation、并发/拒绝/unwind 零泄漏和 Engine peak 指标；CI扩为双架构 auto/portable × Raw/Zstandard/LZ4 E2E 与跨架构LZ4列式备份门禁；当前x86-64报告中`auto`选择PCLMULQDQ，4 KiB～1 MiB相对portable平均减少约96.5%～96.8% CPU时间且区间不跨零；ADR-0094的分页全文两分布×三codec clean-tree 100k×30矩阵完成180次，结果摘要/CRC/账本通过，但重复文本query和多样文本artifact/build门槛拒绝两候选成为默认 | 目标物理 HDD 和原生ARM64分项/端到端性能；字典压缩/整数 SIMD 的独立算法设计与对照；调用方输出缓冲治理、低频 CPU 阶段采样；未达到收益/回归阈值不得切换默认压缩或启用 io_uring/Direct I/O |
| 自适应压缩探测 | Partial | ADR-0079：object-safe版本化SPI、256项有界注册表、扩展ID隔离与共享前注册；Columnar/recovery pack共用 `(1,1)`，未知key在namespace/session前失败，reader不依赖探测器；无heap/unsafe/手写SIMD的常数有界算法；period251/mixed真实压缩，random保持Raw；calls/input/reject/attempt/accept/fallback完整计账；probe-only、完整writer CPU和持久ext4三份30对报告，随机writer均值≤3.37%、95%上界≤4.92% | 原生ARM64决策与性能、双向结构化备份消费、目标物理HDD cold/warm/超内存/并发维护/长稳；完成前默认保持Raw，不授权io_uring、Direct I/O或自定义SIMD |
| 经验证时序点查与负路径 | Partial | ADR-0049 全历史/并发/维护/损坏与 HTTP memtable 零文件读取门禁；ADR-0050 开关/预算不足/v2-v3/伪造 CRC 与强摘要/完整历史对拍；14 份每 case 30 样本的相同持久文件/构建 A/B：过滤预热的组内缺失读取 17→0，冷过滤页仍 17 次；六组 HTTP E2E；ADR-0051 将范围 cap 与全局文件数区分，并记录归并输入/输出/时间及规划预算；ADR-0075 覆盖 Delta/Run/Base、重复/顺序、tombstone、旧 pin、v2/v3、Raw/压缩、cache/filter、限额/deadline/损坏和稀疏 gap，并归档 30 对批量 A/B | 原热 cache 缺失/Base 回归继续追踪；新过滤命中、零预算与打开成本存在已记录回归，保持默认 off；目标 ARM64 性能、真实 HDD、超缓存规模与端到端尾延迟认证仍待完成 |
| strict commit/crash recovery | Partial | ADR-0054/0058：sticky I/O fence、完整 vectored frame、Manifest/head/帧数校验、恢复包三方证明、WAL v3 原子 anchor、pack+tail verify/backup、验证后 orphan/segment 回收；原 WAL 矩阵外新增 56 个 Engine Error/Panic 分支与 28 个进程退出/旧 Manifest 分支 | 最终提交双原生与双向 pack+WAL backup 门禁；真实 ENOSPC/设备写回失败、断电、远端保留 lease、全进程恢复预算、冷 HDD/并发 P99 |
| snapshot/read-your-writes/index lag | Partial | 单提交器、实际 handle watermark 校验、持久 base 后 delta catch-up、reader/activation 并发压测、delta 超限时精确替换并自动 shadow rebuild、损坏/落后时权威重建或查询回退 | 大规模 stale generation 与持续写入 rebuild 压测 |
| 安全与治理 | Partial | ADR-0085：object-safe AuthorizationProvider、静态摘要凭证、细粒度action/角色/allow/deny、token上下文、policy generation和pre-body授权；ADR-0506新增共享不可变授权快照、单调generation、私有来源、失败关闭/readiness、跨代指标与production轮换恢复；ADR-0507/0508新增三算法短期签名、provider-neutral trust、HTTP/Rust/五语言统一Bearer合同和MCP私有审批，并明确不绑定完整第三方IAM/IdP服务栈、个别基础库逐项准入和保持可替换。ADR-0510让双凭据共享一个不可变provider lease，并在真实production daemon/MCP完成签名双主体、真实Deletion Ledger、负例、幂等重放、TERM重启、reload/撤钥和秘密扫描；ADR-0511又让Rust/Go/Java 8、Python sync/async和TypeScript以独立三凭据完成同一production daemon六通道组合、中点重启、全局提交序号和统一秘密扫描；ADR-0512交付管理员准入的有界远程OIDC Discovery/JWKS来源、TLS 1.3生产适配、双槽耐久cache、原子全issuer刷新和请求路径零网络；ADR-0515进一步交付原生入站TLS 1.3 server/mandatory-mTLS、SPIFFE工作负载身份与Bearer交集、整体热更新和旧连接代际门禁；ADR-0516完成六SDK/MCP统一TLS客户端和同daemon七通道读写；ADR-0517完成连接生命周期/10,000连接资源门禁；ADR-0518完成CRL签名/时效/防回滚、同socket HTTP2栅栏、真实到期及两CA联合轮换/重启。固定`cargo-audit`版本并对提交lock执行deny-warnings扫描，历史远端run `34248253187`全绿 | 完整L3与credential轮换soak；入站TLS parser fuzz、握手/复用性能、双原生/24小时认证，OIDC真实墙钟失败长稳/双原生、对象/关系级ABAC与planner rewrite、加密/KMS、外部不可变审计、break-glass、SBOM/签名/渗透及原生ARM64运行证据 |
| 可观测/可复现 | Partial | 结构化trace、全文/向量/Claim图/Memory generation与watermark；Memory各路候选/交集/authority examined+matched/过期/fallback及search/plan/deadline/budget累计；Memory expiry目录entries、reaper run/candidate/reaped/concurrent-skip/deadline/failure及最后cutoff/sequence；artifact open/fallback/quarantine、artifact load memory used/peak/limit/Manifest与snapshot准入/rejection metrics、artifact buffered/streaming/external capacity admissions、rejections及最后/最大请求、Provider index memory used/peak/limit、build/open/apply admissions、rejections与contract violations、storage水位/run/debt/lease/quarantine/purge/活动与受管bytes/物理放大、metadata scan memory used/peak/limit/rejections、row-group cache occupancy及resident/transient memory used/peak/limit/load/rejection、filter cache parented used/peak/limit、v2/v3及file/memory/other reader数、source read calls/bytes/errors、lazy metadata calls/bytes、payload materializations/pages/extents/cache hits、encoded source bytes、decoded/available/materialized bytes和错误数；批量点查 request/input/unique/deduplicated/rejection/result bytes及lazy call/ID/group；Columnar与recovery pack的压缩预筛选/尝试/接受/回退、Raw/压缩页、codec/CRC calls/bytes/failures；recovery pack namespace/growth capacity admissions、rejections及最后/最大growth请求；WAL namespace inventory/reconcile passes、entries、quanta、verified opens、temporary删除与admission failures；page codec session used/peak/limit、reservation bytes、rejection和contract failure；分页全文External Provider总计及六阶段attempt/completion/failure/累计与最大墙钟；固定snapshot与benchmark payload/compression参数；共通严格Linux线程schedstat报告；Storage Manifest/file容量准入、拒绝、最后/最大请求与共享device容量归零指标 | 全链路与低频采样 CPU 阶段耗时、policy/config digest、其他Provider阶段计时、跨 reader 生命周期的持久累计导出 |
| 性能 | Partial | production profile索引基线及`/dev-data` ROTA=1持久工作盘100k/1m Columnar/Run；v3对1m的16/32/64 KiB page选择32 KiB，Base point P95为65 µs、scan P95为355.6 ms，相对v2 scan约回退3.1%；100k×4 KiB的1%类型选择率相对全选择率，Base scan P95从461.102降至23.401 ms、累计source bytes下降72.1%；adaptive Zstandard在可压缩4 KiB样本把Base约414.93 MB降至6.14 MB、checkpoint 4.330降至0.738 s、选择性payload读取196.608降至0.389 MB；LZ4对2.12 MB repeated group的16/32/64 KiB页文件约减97.8%/98.2%/98.4%，持久写+sync相对Raw均值改善49.98%/46.36%/46.69%，warm重开改善40.93%/44.61%/37.72%，但Zstandard压缩比更好且64 KiB整体更优；随机页回退raw后文件不膨胀；受治理codec session CPU A/B中成功压缩页16/32/64 KiB均值变化为+1.73%/+1.75%/+1.96%，95%区间上界均≤3.29%，Raw单CRC均值改善31.0%～36.8%；父预算cache复测覆盖20配置×30交替样本，resident峰值≤17,289,216 bytes、transient单组峰值≤540,288 bytes且drop归零，16-source 4 KiB planned P95为40.0～48.5 µs；100k-bound目录流式峰值从31,920,464降至20,416 B，4,096-entry延迟变化区间上界1.71%；批量点查dense 16/128/1,024的配对均值分别下降92.16%/98.41%/99.06%，sparse对应下降79.63%/93.41%/98.40%，单ID回退10.06%而保持独立单点路径；Provider内存治理的五类build与三类warm open过5%门禁，BM25/ANN单条apply过3%门禁，memory/scalar/graph仍未过；100k Memory联合查询30对resident A/B的P95加速46.86倍、authority复核0.1%，持久artifact build/publish/open与不利原型均归档；100k×10%到期TTL目录选择四batch×30对P95 wall/CPU最多为全扫描1.080%/1.095%，但不含当前原子批WAL sync；备份容量准入三个shape的P95 wall/CPU最高3.231/3.240 µs、相对raw最高1.224/1.226倍；Storage输出容量准入1/16/128文件的P95 wall/CPU最高1.202/1.210 µs、相对raw最高1.323/1.324倍；索引generation三路径×1/16/128/4,096文件的P95 wall/CPU最高2.633/2.649 µs、相对raw最高1.291/1.304倍；恢复包4 MiB～1 GiB三种模拟增长的P95 wall/CPU最高1.029/1.029 µs、相对raw最高1.225/1.225倍；四份容量报告都仅含warm metadata且physical I/O为0；默认仍raw | Memory默认2 GiB build admission、1m/低选择率/干扰；TTL物理HDD原子批完整sync/连续sweep/前台干扰；超内存/偏斜/并发/受控cold-cache、恢复包延迟分配、备份/compaction下P99、x86-64/ARM64分架构30样本与95%区间、指定目标HDD/NVMe SLA；通过门槛前不默认启用adaptive压缩、自有SIMD、mmap/direct I/O或io_uring |
| 长稳和升级 | Partial | ADR-0341～0357及对应验证记录：独立safe Rust控制crate已实现不可变plan/workload、固定控制wire、event/head/失败attempt摘要链、单写者与只读inspect，以及PLAN v1.1绑定的非权威双槽checkpoint、有界尾部重放、周期全扫和O(1)运行期聚合；独立Process executor已实现0600耐久请求、常量内存pipe、环境清除、进程组单调deadline与TERM/KILL/wait；根`cognivium-soak init/run/inspect/worker/report`及Core Durable真实Database worker已接通稳定ingest重放、current/historical/Strict retrieval、checkpoint、Full verify、backup/verified seed/恢复库重开。Production Complete基础已增加双profile注册表、确定性WindowProgram与模块化worker；首窗口Knowledge/Resource/Provenance/ExecutionReceipt、持久/到期Memory、联合Memory查询和GraphRAG首次/重放精确head 20；第二窗口16个业务与4个Memory提交后到head 40，再以4个tenant TTL原子批精确到44，同key即时/重启重放保持44且证明无部分批；第四窗口完成分页全文索引轮转并精确到head 91；第八窗口完成计划绑定format 1.3分页向量轮转并精确到head 182；第12窗口完成计划绑定CSR/CSC Claim图轮转并精确到head 273；第16窗口完成计划/source双重绑定paged graph analytics轮转并精确到head 364；第20窗口完成Resource Scalar四类物理路径及Structural scrub，精确到head 455，五槽共15个已提交前缀与重开/backup/restore通过。前四槽的三个提交前缀重开、请求漂移拒绝、累计typed oracle和FullArtifact verify通过，向量/图/图分析组合另通过量化、图扩展、PageRank/WCC分页、stale失败关闭、原库重开及同窗backup/restore。最终报告在独占锁内单遍重算authority，以typed canonical JSON+BLAKE3 seal和content-addressed pending无覆盖发布，记录构建/native/mount/leaf证据并封存后拒写；receipt v1.1/event v1.2持久化query/write/maintenance三类1,024桶整数直方图，report v1.1在同一authority扫描中checked merge且复核样本数。非tmpfs持久ext4三窗口、收据丢失重放及`report/inspect/reject-run/re-report` E2E通过；逐操作采样、13 KiB event发布和128-event双槽加速已有production性能报告，后者P50相对完整路径约54.2×/2,492×但物理读取为0；双槽状态的3个清理点和7个发布点已通过10×Error、10×panic和10×独立进程exit恢复矩阵。业务完成、下层首occurrence和可重复中间/末次边界又以660个真实进程场景覆盖Error、panic、独立exit、SIGTERM和SIGKILL，backup/restore稳定代际可恢复且不覆盖最终目录。全workspace/all-target/all-feature、production E2E、五语言SDK/MCP E2E、strict Clippy、正式文档/架构及固定GCC 14.2.0 ARM64交叉门禁通过；首次发布前没有真实N-1，分页向量只使用format 1.3；ADR-0357第六槽Memory分页全文轮转已实现，第24/25窗口head为546/566、base为543，七类typed查询、六槽18个已提交前缀和重开/backup/restore专项通过；本轮完整workspace及660场既有Core故障矩阵最终退出0，第六槽软件验收已关闭；ADR-0358第七槽Memory temporal已实现并通过29窗口head 637/657、无artifact Structural scrub及七槽21个已提交前缀，`c35f7e9d`完整组合回归已通过；以上完整软件成绩属于各自历史基线。当前 `1a44e08e` 已合入ADR-0367真实模型HTTP和ADR-0368～0372第八槽；`5881d204`分支33窗口（head 728/748）、八槽独立末态清单、三个新提交前缀、重开/backup restore、完整soak 49项及原规模持久投影通过，详见[第八槽验收](SOAK_PRODUCTION_LEARNED_SPARSE_INDEX_LIFECYCLE_VERIFICATION.md)；合并前 `0d7b6c4e` 完整workspace/production/SDK/ABI/E2E通过，新合并和隐私修复后的`75d95455`完整软件顺序链于11:23:00 UTC通过；ADR-0373共享计时已在独立分支专项验收通过，周期worker及请求绑定已实现，`722add46`完整soak 65项/2忽略通过，真实65窗口预算失败保留；ADR-0377共享工作预算及ADR-0381文档复用已实现，3dcd1a97的65窗口/六前缀两轮专项和主库/soak回归通过；ADR-0382优化pilot通过但非严格配对，新完整组合因容量不足中止；ADR-0383容量保护及ADR-0384配对准入/资源观察、9f1591b3单臂/收据/系列控制、85a65442/0e325e36受控真实入口已实现并通过相应功能检查；9f1591b3持久目录复核17项容量拒绝保留，0e325e36独立tmpfs完整soak功能95通过/6忽略，其后的dc9854b1持久盘production优化pilot已执行：关闭臂60.173秒超时、启用臂29.333秒通过、整组失败且两臂关闭账本归零；功能通过不覆盖这些失败；上述实现已随609f7c2d合入，59457c3b基础软件整链通过，但当前真实模型专项及新版配对性能未关闭，不代表完整生产profile通过 | ADR-0374隐私专项及主线`75d95455`真实模型/完整workspace已通过，production、SDK、C ABI及三组E2E均已通过；后续Retention合并组合重验、当前源码显式真实模型专项、周期图分析非默认配置/性能、严格配对真实模型实验、retention/fault完整production profile（execution_ready=false）；24h/7d/30d双原生物理介质与leaf计数；真实near-full/ENOSPC与硬件断电；daemon credential轮换；报告签名/发布聚合；首次发布后的真实N-1升级/回滚 |

长稳表中原“daemon credential轮换”开放项以ADR-0506当前证据为准：独立真实
production daemon的轮换、撤销、失败关闭、恢复、重启和脱敏E2E已经关闭；仍开放的是把
该场景接入完整production soak、长时间/故障编排及当前候选全新L3，而不是重新实现热更新。

ADR-0160新增[Storage请求级读收据验证记录](STORAGE_READ_RECEIPT_VERIFICATION.md)：request-owned observer并发隔离地覆盖range、point、membership filter、V2兼容读取、V3 metadata与延迟payload，LocalStorage页返回source/backend/lazy/CRC/codec分层收据，Deletion selector用同一账户覆盖schedule和Ledger验证。File backend精确汇总governor分块后的positioned-read进度，resident/Delta为已知零，未观测自定义source为unknown；全工作区回归通过。backend完成字节不是leaf-device物理读取，本批没有性能A/B，因此物理HDD、可靠设备层计量和原生双架构门禁仍保持开放。

ADR-0098补充“索引外部构建”容量证据：Projection驱动的run内存只在整个阶段可装入时收缩，大输出仍保持32 MiB且不增加run/pass；clean-tree四类20k复测保持制品、查询和并发结果不变，将Delete/Noop workspace计划降低54.88%，全部容量与父资源归零。该证据不改变物理HDD、cold-cache、原生双架构和长稳门禁的Partial状态。

ADR-0099关闭分页BM25的Provider专项逻辑故障矩阵：真实多run builder与Store组合覆盖13个source/scratch/final错误及1个unwind，旧generation始终可读、新generation不可见、owned staging清理且资源归零，随后健康重建成功。真实ENOSPC/设备写回故障、断电、物理HDD、原生ARM64及长期混合干扰仍保持未完成。

ADR-0100补充分页BM25 Provider内部构建阶段可观测性：既有Engine `paged_fulltext_io`快照兼容增加总账本及plan复核、source spill、source merge、目录布局、目录merge、final发射/复核/回收六阶段attempt/completion/failure/累计与最大微秒。真实多run健康、13个普通错误、1个unwind和Engine重启E2E已证明低频计量、错误归因与进程内语义；两轮clean-tree虚拟ext4 30对消融的CPU区间上界0.897%/0.850%通过单项门槛，逐样本阶段分布把非CPU长尾定位到final耐久写和Provider外Store/Manifest发布，但wall P95仍回归10.75%，组合门禁失败。独占物理HDD和原生双架构性能仍未完成，不能据此改变算法默认。

ADR-0101复用生产`DeviceIoGovernor`完成External构建耐久I/O归因，没有增加Store热路径计时器。第三轮clean-tree 30对保持每次1,941个data、35个metadata请求、105,558,123 completed bytes及制品/receipt/workspace完全相同，wait和错误/残留为零；CPU区间上界0.654%通过但100 Hz P95量化回归2.13%，wall P95仅回归0.20%但区间上界5.05%仍失败，device-service P95两侧接近且无固定长尾方向。schedstat CPU复测、指定物理HDD/NVMe独占wall复测、原生双架构及干扰矩阵继续作为硬门禁。

ADR-0102把Linux性能门禁CPU权威改为当前线程schedstat execution纳秒，严格解析/单调测试与v2报告已落地。clean-tree 30对精确CPU区间上界1.347%、P95回归2.942%，wall区间上界45.49%；最大wall长尾与3.125 s permit内device service同步而CPU/run-delay/wait正常。当前共享虚拟盘未通过1%门禁，独占物理HDD/NVMe、固定电源频率与原生x86-64/ARM64复测不得降级。

ADR-0103提供有界持久Memory TTL reaper的选择算法历史证据：tenant优先expiry目录由durable authority重建，绑定`e093b3a`的100k×10%到期、四batch×30对resident报告全部通过5倍门禁，最大batch的P95 wall/CPU仅为全扫描1.080%/1.095%。当前事务合同由ADR-0351和[原子批验证](MEMORY_TTL_ATOMIC_BATCH_VERIFICATION.md)定义：一个请求冻结候选并写一个WAL批，整批共享commit seq、audit与Outbox；显式幂等键支持即时和重启后typed replay，零候选也耐久提交，所有候选在WAL前完整验证，错误不留下部分批。单元/并发/故障测试、全workspace、production E2E、五语言SDK、C ABI和ARM64交叉门禁通过。既有算法计时physical I/O为零且设备是Virtual Disk，因此物理HDD原子批完整sync、扩大分布、长期干扰和双原生运行仍开放。

ADR-0105新增[备份目标设备容量验证记录](BACKUP_DEVICE_CAPACITY_VERIFICATION.md)：备份目标按allocation unit、精确Manifest和每namespace object 64 KiB包络做共享device capacity准入；目标满盘拒绝在namespace创建前，Engine源状态不变，同/跨设备归属、普通错误、unwind和重试均已验证。clean x86-64持久虚拟ext4三个shape各30对的governed P95 wall/CPU最高3.231/3.240 µs、相对raw最高1.224/1.226倍，23,040次permit归零。physical I/O为0且没有原生ARM64结果，因此物理HDD完整copy/fsync/readback、near-full与混合干扰、双原生和跨架构恢复保持Partial。

ADR-0106新增[Storage输出设备容量验证记录](STORAGE_OUTPUT_DEVICE_CAPACITY_VERIFICATION.md)：freeze、compaction、global/history/range checkpoint及导入触发的自动freeze共享操作期Manifest guard和逐Base/Run file permit，准入发生在本项namespace mutation前并持有到sync、重开验证与binding。确定性满盘、自动freeze、multi-Base、错误/unwind、Engine映射、配置/CLI/metrics和释放后重试已验证。clean x86-64持久虚拟ext4的1/16/128输出各30对中，governed P95 wall/CPU最高1.202/1.210 µs、相对raw最高1.323/1.324倍，568,320次permit归零。physical I/O为0且没有原生ARM64结果，因此物理HDD完整写入/sync/reopen、near-full、真实ENOSPC/断电、混合干扰和双原生仍保持Partial。

ADR-0108新增[恢复包输出设备容量验证记录](RECOVERY_PACK_OUTPUT_CAPACITY_VERIFICATION.md)：恢复包以发布期namespace guard和逐次allocation-growth permit共享同device账本，准入发生在目录/temporary/producer及每次真实内层write之前。确定性namespace/growth拒绝、orphan reconcile、全部Error/Panic故障点、Engine旧WAL anchor保持、配置/CLI/metrics及释放后重试已验证。clean x86-64持久虚拟ext4的三种增长形态各30对中，governed P95 wall/CPU最高1.029/1.029 µs、相对raw最高1.225/1.225倍，11,808,000次共享admission归零。physical I/O为0且未验证延迟分配或原生ARM64，因此物理HDD完整payload/fsync/reopen、near-full、真实ENOSPC/断电、混合干扰和双原生仍保持Partial。

ADR-0110新增[WAL 命名空间流式治理验证记录](WAL_NAMESPACE_VERIFICATION.md)：open、rotation、retention、verify 与 reconcile 使用 O(1) inventory、64-entry metadata 量子和 verified open；两遍 reconcile 在任何删除前完整验证 namespace，并分项处理孤儿 segment 与 Manifest temporary。clean x86-64 持久虚拟 ext4 的 64/4,096/65,536 项各 30 对中，大目录 governed/raw P95 wall 为 0.801/0.688，CPU 为 0.801/0.688，状态模型降低 98.438%/99.902%，35,136 次 metadata admission 归零。physical I/O 为零且当前提交无原生 ARM64 结果，因此物理 HDD cold/reconcile/fsync、混合干扰和双原生仍保持 Partial。

## 完成规则

ADR-0054 的[WAL 验证记录](WAL_RECOVERY_VERIFICATION.md)单独追踪日志自身的故障原子性、内核锁与顺序 I/O 成本；源码 `11e07f2` 的本地 368 默认测试、六组 E2E 和五项原生 CI 全部通过。128 B/4 KiB/64 KiB 各 30 对 strict 追加的均值区间均跨零，新路径样本 P95 更高，没有证明 HDD 提速；轮转、open/只读 verifier、实际进程 I/O 分项完整保留。ADR-0053 中原 WAL 待办由此续接，不代表所有 artifact、硬件耐久或全产品认证完成。

ADR-0055 的 [WAL v2 验证](WAL_V2_VERIFICATION.md)续接 v1 长度头缺少独立 CRC 的问题：新校验头/sequence、Manifest v2、旧分段 WAL 原子切换、旧尾部歧义拒绝、显式预算/版本指标、独立旧夹具、实际旧 writer 拒绝、历史幂等和备份门禁已实现。源码 `5fe39ac` 的 379 默认测试、六组 E2E 和五项原生 CI 通过；30 样本 v2 成本及原始数据独立归档，不能复用 v1 成绩。正常写调用 48→16/批，但三种 payload 的追加延迟区间均跨零，没有证明 HDD 提速；头 CRC/sequence 的 CPU 成本亦完整保留。真实设备故障、备份发布耐久性、WAL 保留/回收与全局恢复预算仍为 Partial，不因格式切换收窄全产品验收目标。

ADR-0053 的[发布恢复验证记录](PUBLICATION_RECOVERY_VERIFICATION.md)保留逐位置故障、独立进程与 HTTP、默认 feature 隔离和 30 样本的适用边界：正常准入增加约 2.1 ns/次，但不能据此推断维护锁下点查尾延迟或真实 HDD 成本已经通过。

ADR-0071 的 [Storage 发布验证记录](STORAGE_PUBLICATION_VERIFICATION.md)补齐 Base/Run staging、storage Manifest 和恢复 seal 的设备治理及 workload 分类。持久卷 4 KiB/1 MiB 各 30 对 raw/governed 样本保持相同调用和 physical write bytes，两个延迟区间均跨零；这不关闭原生 ARM64、物理机械盘和断电门禁。

ADR-0072 的 [Storage 元数据验证记录](STORAGE_METADATA_VERIFICATION.md)补齐 storage root/source/Manifest、目录量子、generation、容量与生命周期 metadata。持久卷 64/4,096 entries 的 30 对 warm A/B 区间跨零，空目录记录约 0.3 µs 固定治理成本；该证据不关闭其他组件 metadata/目录内存、原生双架构、真实 HDD cold/warm 与长期回收债务门禁。

ADR-0073 的 [Storage 目录内存验证记录](STORAGE_DIRECTORY_MEMORY_VERIFICATION.md)把 capacity/metrics/generation 收敛为单量子流式 fold，并对 startup/purge 的完整集合建立父级 reservation。100,000-entry 配置下峰值由 31,920,464 B 降至 20,416 B（1,563.5 倍），4,096-entry 配对平均延迟 +0.93%、95% 区间约 -0.005%～+1.71%；报告来自持久 ext4 的 warm cache，不关闭物理 HDD、原生 ARM64、其他组件目录和全进程剩余 owner 门禁。

ADR-0074 的 [Storage 容量清单验证记录](STORAGE_CAPACITY_INVENTORY_VERIFICATION.md)把每个维护操作的 capacity/generation 收敛为一次 root+quarantine scan，后续输出按实际 bytes 常数时间推进。4,096-entry 下 16/128 次准入的配对均值下降 91.73%/98.87%，metadata operation 由 2,001,840/16,231,680 降为 124,890；physical read bytes 为零，所以证据仅关闭持久 ext4 warm-cache metadata 重扫问题，不关闭物理 HDD cold/warm、混合干扰和原生 ARM64 门禁。

ADR-0075 的 [Storage 批量点查验证记录](STORAGE_POINT_BATCH_VERIFICATION.md)把 API fallback、MVCC source 路由、group metadata 和 payload page 物化拆为独立边界，以 4,096-row/256 MiB 默认上限约束 planner 与最终展开。持久 ext4 的 30 对 A/B 在 dense/sparse 16～1,024 ID 均满足区间门槛，同 group metadata 由逐 ID 降为每 group 一次且稀疏页不跨 gap；单 ID 固定开销约 10%，所以不替换 `get_row`。physical read bytes 为零，因此不关闭物理 HDD cold/warm、维护干扰、超内存和原生 ARM64 门禁。

ADR-0076 的 [Storage 延迟打开验证记录](STORAGE_DEFERRED_OPEN_VERIFICATION.md)扩展“Delta-LSM/列式基座”“HDD 存储与资源约束”“校验、压缩与硬件加速”“可观测/可复现”和“性能”行：Manifest-bound v3 Base/Run inner 只在 open 时读取强校验 metadata/page directory，命中页仍做双阶段 CRC，管理 verify/backup/publication 保持 full verification；指标区分 full/deferred 和跳过页/bytes。持久 ext4 30 对 A/B 的 16/128-group source bytes 为 full 的 Raw 0.94%/0.94%、adaptive 1.25%/1.24%，区间门槛通过；source calls 增至 5～5.85 倍且 physical read 为零，故真实 HDD cold/warm、完整 Engine RTO、分级目录、混合维护、超内存和原生 ARM64 仍为 Partial。

ADR-0078 的 [LZ4 页 codec 验证记录](LZ4_CODEC_VERIFICATION.md)扩展“Delta-LSM/列式基座”“HDD 存储与资源约束”“校验、压缩与硬件加速”和“性能”行：安全有界LZ4 `(3,1)` 已贯通Columnar、recovery pack、资源预检、CLI、固定digest和auto/portable CRC E2E。三份原始报告覆盖CPU和持久ext4每case 30样本；可压缩group显著减字节并改善本机写/重开，但该环境是WSL2 Virtual Disk且read physical bytes为零，未证明LZ4全面优于Zstandard，也不关闭物理HDD、原生ARM64、超缓存、维护干扰和长稳门禁，默认继续Raw。

ADR-0079 的[自适应压缩探测器验证记录](COMPRESSION_PROBE_VERIFICATION.md)新增独立验收行：共通版本化探测器已贯通Columnar/recovery pack并保持reader格式独立，period251/mixed文件减少15.7%～98.5%，随机页不调用codec。完整writer CPU六项均通过5%/10%门禁；首个约+23.9%回归原型被明确拒绝。完整本地生产门禁通过，但虚拟盘read physical bytes为零且没有本轮原生ARM64成功记录，因此物理HDD、双架构性能和默认策略仍为Partial/Raw。

ADR-0080 的[索引制品加载内存验证记录](INDEX_ARTIFACT_MEMORY_VERIFICATION.md)新增独立验收行：原始 Manifest/snapshot 已接入进程父池，预算拒绝先于内容/payload read，clone 只持有一次 charge，启动资源压力保留 active artifact，在线孤儿可用同一幂等键和 generation 重试。持久 ext4 的 1/64/4,096 文件各 30 次 warm open 保存完整样本，父子 reservation P95 为 57.2～61.9 ns/次；physical read 为零，因此原生 ARM64、物理 HDD、完整启动 RTO 和并发维护仍为 Partial。Provider 常驻内存由下述 ADR-0081 验收行继续追踪。

ADR-0081 的[索引 Provider 内存验证记录](INDEX_PROVIDER_MEMORY_VERIFICATION.md)新增独立验收行：原始制品与 decoded handle 拥有分离子池，build/open/apply 在 Provider 调用前准入，合同低报失败关闭，Engine 资源背压不隔离健康制品。持久 ext4 warm-cache 的五类 build 与三类 open 均过 5% 门禁，图 open estimator 由格式 shape header 降至约 0.6 µs；BM25/ANN 单条 apply 过 3% 门禁，memory/scalar/graph 仍未过。physical read bytes 为零，故原生 ARM64、物理 HDD cold/warm、超内存、并发重建和长稳仍为 Partial，也不授权启用 SIMD、io_uring 或 Direct I/O。

ADR-0051 的[范围来源预算验证记录](RANGE_SOURCE_VERIFICATION.md)保存实现 SHA、本地 317 项测试/六组 HTTP E2E、Raw/adaptive 各 30 对点查样本及一次文件形成全成本。缺失读取 17→5 与历史读取 2→2.125、形成时间 2.70×/2.18× 同时记录；这不改变本矩阵的生产性能、长稳或全局预算 `Partial/Missing` 状态。

局部范围覆盖的后续实现以 ADR-0052 和[局部维护记录](RANGE_CHECKPOINT_VERIFICATION.md)为准：全部列同步推进与物理唯一归属已接通，独立列组覆盖及上述生产门禁没有因此转为完成。HDD 行中原局部 coverage 待办由该独立验收行继续追踪。

局部维护实测绑定 `e18147f`：Raw/adaptive 各三组 30 对，热点复用 7/8 Base、平均耗时约 -64%/-62%；单大 Base 边界反而约 +43%/+53%，稠密组无全面收益。334 项本地测试与六组 E2E 通过。完整样本、进程写量、缓存/虚拟介质限制及 CI 证据均保存于上述记录，真实 HDD、内存和长期债务仍为未完成硬门禁。

1. 以本矩阵而非 README 功能列表判定范围。
2. 一个功能只有在正常路径、跨租户、幂等、恢复、损坏和限额测试都具备时才能转为 `Complete`。
3. 30 天 soak、独立安全审计和目标介质性能证据必须保留原始报告，不得用单元测试替代。
ADR-0056 的[备份验证记录](BACKUP_VERIFICATION.md)追踪独立有界 copy/readback、backup-local、metadata-only 索引导出、storage lease 文件证明、逐帧 WAL snapshot 校验和只读 `verify-backup`。393 项全量测试、六组 E2E、故障/进程/权限门禁及新增实际旧备份夹具通过；两层 30 样本数据完整归档，未证明延迟改善。源码 `1781600` 两种原生 quality 与 audit 通过，但双向互换任务因 GitHub 付款/消费额度限制未启动，最终五项门禁未完成。增量归档、外部对象一致性点、加密/删除策略、全局内存和真实介质 RPO/RTO 仍为 Partial，不收窄全产品要求。

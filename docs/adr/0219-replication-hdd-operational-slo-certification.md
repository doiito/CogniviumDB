# ADR-0219：可恢复复制HDD运行场景与部署SLO认证

状态：Accepted；先冻结证据契约，再实现执行器与聚合器

日期：2026-09-17

实现状态：第1实现步已新增独立`replication_hdd_operational`契约模块。它有界读取非symlink的选择清单、场景报告与SLO策略，严格验证两个架构的
12份报告、每报告36个current/candidate×三熵×六arm case、每case至少30个有序样本、精确选择配置、共同逻辑package矩阵、架构内设备拓扑、
cache/前台/恢复守恒及空拒绝数组。求值按每case最坏P95/P99和逐样本配对回归执行，输出每条actual/limit/direction。最终聚合入口要求基础组件、
双向互换、选择清单、规范命名且无额外文件的12报告目录及SLO策略同时通过，才生成`production_hdd_certified=true`；SLO失败保留逐项拒绝。
第2实现步已将六条复制arm抽取为`replication-local::hdd_benchmark`的可复用执行内核，统一普通/可恢复写入、
25%/50%/75%中断、payload已同步但ledger未推进的精确故障、前缀重验、重传计量、最终强校验和阶段事件。
`HddArmHooks`在arm、恢复、最终校验和收尾边界提供失败关闭的扩展点；hook时间不计入复制耗时，成功清理私有workspace，
任一错误保留诊断现场。原性能矩阵已改用同一内核，六arm状态机及错误传播回归通过。第3/4实现步已新增显式
`hdd-benchmark`能力：warm控制器顺序强校验预读，cold控制器强制opt-in、host-exclusive声明、非symlink内核锁、root权限、
初始mount namespace、`syncfs`、boot身份不变及leaf sector非零进展。前台SPI已有idle、真实`Database::query`逐次oracle比对和真实事务+
`Database::checkpoint`循环；checkpoint停止后会关闭、重开并再次verify最终head。第5实现步的单sample组合状态机也已落地：它只接受
内部封闭的持久package文件源，先用完整payload BLAKE3做cache准备，再启动前台，调用共享六arm内核，并在最终package校验前收敛前台与cache收据。
内存页生成器无法实现该封闭源契约，内容篡改在arm计时前拒绝，任一错误保留复制workspace。模块已有小型持久路径功能测试。第6实现步完成
36-case×30-sample严格报告生成器：它只接受真实单sample收据，固定current/candidate×三熵×六arm顺序，区分逻辑与实际编码bytes，保存精确线程
schedstat、进程I/O和耐久sync区间，并以512 MiB硬上界在持久卷同目录原子create-new发布。完整合成矩阵可被独立严格读取器接受，缺case、样本过多、
压缩后bytes/cache不一致或重复输出均失败关闭。第7实现步新增完整矩阵协调器：六个package case必须与报告配置一一匹配，按sample轮换arm和熵顺序并交替
current/candidate先后，保证每轮36个case完整且相邻配对；每个sample重新打开并复核持久package源。checkpoint工作负载也改为跨sample单调session键，避免
第二次运行被幂等去重。第8实现步取消报告构造方自报平台身份：共享探测器采集原始target、kernel machine与Rust host并规范为x86-64/ARM64，三者不一致即拒绝；
运行根自动解析filesystem、mount major:minor及递归leaf topology，要求独占声明、全部leaf明确rotational且型号非虚拟。报告保存完整topology和重算BLAKE3，
严格读取器同时复核规范顺序、字段边界、摘要与物理介质条件；修改为Virtual Disk后即使重算摘要也无法通过。leaf block统计采样直接使用已解析设备名。
真实双架构物理HDD报告尚未完成，因此当前环境仍没有可供最终入口认证的真实场景证据。
第9实现步新增严格生产输入层：版本化运行清单必须精确声明current/candidate×三熵六个互异package目录并绑定选择清单摘要；每个目录只允许
`MANIFEST.json`与`PAYLOAD.bin`两个普通文件。装载器有界读取、拒绝symlink/逃逸/额外成员和打开竞态，复核package强摘要、payload摘要、逻辑总量、
页目标的原子record例外、所选codec及可压缩数据确实命中所选压缩路径，并生成规范逻辑package矩阵BLAKE3。环境证明同时要求package根与执行workspace的
mount major:minor和已证明物理拓扑一致，避免用其他高速介质喂数或落目标。六包正向、额外成员、symlink及codec漂移回归已覆盖。生产CLI与确定性六包生成器
已完成；超cache查询fixture生成和双原生物理盘运行仍未完成，因而不改变认证状态。
普通`final_sync` writer也已与可恢复writer共用observer契约：decode/CRC、payload append、精确payload file sync、manifest sync、
staging directory sync、rename和packages directory sync分别计时，observer panic仍被隔离。因此六条arm都有非空阶段收据，不再用总发布耗时伪装payload sync。

## 决策

可恢复复制的生产HDD认证由四类相互绑定的证据组成：

1. x86-64与ARM64各自生成的完整基础矩阵，证明页尺寸、codec、熵分布、六条耐久arm与恢复位置；
2. 两个方向的原生制品消费回执，证明manifest、payload、codec、CRC与真实中断ledger可跨架构消费；
3. 每个架构六份独立运行场景报告，覆盖`warm`/`cold`与`idle_qd1`/`foreground_query_read`/
   `checkpoint_write`的笛卡尔积；
4. 部署方显式提供的版本化SLO策略，由聚合器逐场景求值。

缺任一文件、文件被覆盖、源码revision不同、设备拓扑不同、场景重复、原始样本不足、正确性收据不守恒或任一SLO失败时，聚合结果固定为
`production_hdd_certified=false`。认证工具不提供可使未知部署自动通过的默认SLO。

## 为什么不扩展一个自由文本字段

基础矩阵当前保存`cache_state`字符串，但字符串只能说明操作者意图，不能证明页缓存状态。把query与checkpoint写成同一个“有干扰”标签也会掩盖HDD读写切换、
寻道和fsync尾延迟。因此场景身份进入schema枚举与摘要，六个组合分别使用create-new报告；聚合器不接受别名、未知值或混合平均。

基础矩阵仍负责广度选型，运行场景报告负责验证一个明确候选。这样避免用热缓存速度替代冷读，也避免只对空闲吞吐最优的参数作生产裁决。

## 模块边界

实现拆成四个可复用模块，任何单文件达到约3000行前必须继续按职责拆分：

- `testkit::benchmark::replication_hdd`：有界JSON读取、跨架构基础矩阵验证、场景集合验证、SLO求值和最终聚合；不执行数据库工作负载；
- `replication-local`基准支持：构建确定性package、运行六条复制arm、保存阶段观测和正确性摘要；不控制系统cache，也不伪造查询或checkpoint；
- 根包HDD场景执行器：创建真实数据库fixture，并发运行复制arm与真实query/checkpoint路径，保存前台工作负载收据；
- 独占宿主cache控制器：只执行cache准备并输出逐样本收据。它不计算性能结论，失败后不得继续测量。

执行器通过trait接入cache控制与前台负载，使Linux物理机实现、测试替身和未来平台实现共享证据状态机，但认证只允许策略中列出的生产实现标识。

### 执行器细节设计

执行器是显式`hdd-benchmark`构建能力，不进入默认生产依赖图。它分为七个小模块，禁止在集成测试文件中重新实现业务逻辑：

- `hdd_benchmark::cache`：`CacheController`SPI及warm/cold生产实现，只负责计时区间外的cache准备和收据；
- `hdd_benchmark::environment`：采集不可由报告参数替代的原生架构、filesystem和物理leaf topology证据；
- `hdd_benchmark::input`：严格装载并绑定六个不可变逻辑package，拒绝路径逃逸、额外成员、格式/选择漂移及跨介质输入；
- `hdd_benchmark::foreground`：`ForegroundWorkload`SPI、单worker生命周期与query/checkpoint真实数据库实现；
- `hdd_benchmark::scenario`：组合cache、前台负载和六arm执行内核，只它可以生成单sample场景收据；
- `hdd_benchmark::matrix`：验证六个package case并按确定性平衡顺序执行完整配对矩阵；不编码报告schema；
- `hdd_benchmark::report`：验证收据守恒、构造严格报告并在持久卷有界create-new发布；不执行工作负载。

### 生产运行入口设计

生产入口`cognivium-replication-hdd-operational`一次只生成一个cache×干扰场景报告，必须显式传入选择清单、六包运行清单、package根、执行workspace、
输出路径、cache模式、干扰模式和`--host-exclusive`。它不创建、下载或猜测1 GiB输入，也不循环六种场景；由外层编排为每个原生架构分别调用六次，能让每份报告
保持独立失败域并避免一次全局cache驱逐污染后续warm样本。输出父目录、workspace、package根及前台数据库必须与环境证明的mount major:minor一致，输出固定
create-new，已经存在即失败。

warm入口实例化`warm_verified_preread_v1`并使用已证明leaf的内核计数器；cold入口除上述参数外还强制精确opt-in token和绝对独占锁路径，实例化
`linux_drop_caches_v1`，不提供降级分支。`idle_qd1`拒绝前台配置；另外两种干扰强制提供版本化、有界、非symlink的前台清单。查询清单只接受同盘既有数据库、
非空tenant、最多1024条完整`QueryRequest`和有界操作数；入口以只读副本模式打开数据库并在计时前捕获每条完整结果oracle。checkpoint清单只接受同盘既有目录、
tenant、幂等前缀、单记录payload大小和有界操作数，工作线程继续通过正常事务与checkpoint路径执行。模式与清单variant不一致、未知字段、绝对/逃逸路径、零操作或
超界均在环境准备及报告写入前失败。

CLI只做参数解析和最终错误码；有界文件读取、工作负载构建、cache构建、同盘验证与矩阵编排分别保留在库模块，便于mutation/E2E测试复用。运行顺序固定为：
读取并验证选择与输入→采集原生物理环境→验证全部路径同盘→构建前台oracle/cache控制器→构建报告计划→执行平衡矩阵→完整构建报告→同盘原子create-new发布。
任何阶段失败都不得产生部分成功报告；复制执行器诊断workspace按既有规则保留。

`CacheController::prepare`接收排序、去重、不可变的规范文件清单和预期长度/摘要，返回controller ID、单调序号、已处理bytes、
准备前后leaf sector计数、boot ID摘要和完整性摘要。所有文件必须是同一被测根下的普通非symlink文件，打开后通过metadata再校验路径替换。
warm使用固定大小受治buffer顺序读并校验摘要。cold先对持有的目标文件执行写回和文件系统sync，关闭全部目标FD，再由独占Linux宿主控制器执行一次
全局page-cache驱逐。cold实现必须同时持有显式opt-in token、进程级独占锁和宿主独占声明；缺权限、容器、锁冲突、boot ID变化、拓扑变化、
`syncfs`或驱逐失败均在计时前终止。不允许自动提权，不允许回退到`fadvise`或大文件冲刷并仍声称cold。

`ForegroundWorkload::start`只能创建一个worker；worker必须在ready barrier确认数据库、oracle和首个操作已准备后，复制arm才开始计时。
`finish`发出stop，等待worker完整收尾并返回有界逐操作延迟、操作数、错误、deadline miss、工作量收据及顺序敏感的正确性摘要。
worker panic、超时、零进展、结果不一致或收尾失败使整个sample无效并保留workspace。`Drop`只做有界取消，不伪造成功收据。

query fixture使用受治写入路径生成明显大于应用cache预算的固定数据集，然后checkpoint并重开。一个迭代严格串行运行点查、短范围和payload回读三类
真实query，完整消费结果并将结果数、稳定行摘要、snapshot和访问计数编入oracle。checkpoint fixture在每轮先通过正常事务API写入固定批次，
再调用真实`Database::checkpoint`；收据绑定commit范围、WAL head、checkpoint generation/manifest摘要、物理字节差分和耗时。stop后drop句柄、重开数据库并
核对最终head与所有写入的确定性摘要。两种fixture与复制root必须位于同一leaf集合，但namespace不得重叠。

场景组合器的固定顺序为：校验选择清单与fixture→cache准备→启动前台并等待ready→运行单一复制arm→停止并验证前台→采集进程/线程/块设备差分
→写入sample。不论中间何处失败，都不写入`scenario_completed`报告；只允许单独的create-new拒绝诊断文件。

## 候选选择清单

运行场景开始前，从已经通过的双原生基础聚合生成create-new选择清单。清单至少绑定：

- schema、clean source revision、基础package矩阵BLAKE3与两个组件报告BLAKE3；
- 页尺寸、请求codec、三种熵类别及权重、最大原子record是否纳入；
- 每arm逻辑bytes、每case样本数、恢复位置和六条arm全集；
- 当前生产默认与candidate，防止只报告candidate而没有回归对照；
- 选择算法版本及确定性tie-break。

基础矩阵只产生候选，不自行授权默认切换。相同输入必须生成逐字节相同的选择清单。运行场景报告若与清单的任一字段不一致则失败关闭。

## cache状态证明

### Warm

每个被测不可变输入先完成一次不计时的全路径读取与强校验，随后立即执行计时读取。报告保存准备读取的内容摘要、bytes、页数、完成时刻和准备前后leaf block
统计。应用cache预算、进程RSS/cgroup与OS cache声明保持不变。warm不要求零物理读，但必须如实保存物理读；出现读错误或摘要漂移立即终止。

### Cold

物理认证的cold样本只接受独占宿主上的`linux_drop_caches_v1`控制器：先完成相关写入与`syncfs`，关闭被测文件描述符，再成功执行内核page-cache驱逐，最后立即
开始计时读取。每个样本保存controller版本、有效身份、boot id摘要、单调序号、开始/完成时间、操作结果与目标文件摘要。不得把仅清应用cache、
`posix_fadvise`提示、换文件名、读取大文件冲刷或容器重启单独作为cold证明。

cold读取还必须观察到与目标输入相符的非零leaf physical read sectors；计数不可用、设备拓扑变化或其他进程污染声明不成立时拒绝认证。驱逐是独占测试主机上的
全局破坏性操作，脚本必须显式opt-in，普通CI和共享主机不得执行。

## 干扰工作负载

所有前台工作负载与复制root解析到完全相同的leaf集合，使用同一clean revision、原生target/kernel/Rust host和显式设备I/O策略。每个复制arm开始前，前台线程先
通过ready barrier；arm结束后通过stop barrier收敛并写出收据。没有达到最小有效操作数的样本无效，不得以较短干扰窗口补零。

### `idle_qd1`

不启动前台工作线程，复制自身保持单流queue depth 1。报告仍保存leaf in-flight、block统计和宿主独占声明，用作另外两类干扰的配对基线。

### `foreground_query_read`

使用真实数据库读路径和明显大于应用cache预算的数据集；每次只允许一个未完成查询。查询集合含点查、短范围与需要payload回读的固定比例，全部消费完整结果并与预计算
oracle摘要比较。保存每次query wall、逻辑结果数、source/page/extent数、物理读bytes、deadline结果及总正确性摘要。任一结果、权限、snapshot或摘要不一致，
整个场景失败。

### `checkpoint_write`

使用真实事务与checkpoint路径循环写入确定性批次，每次最多一个未完成checkpoint。保存提交范围、WAL head、checkpoint generation、输入/输出/临时bytes、sync与
rename收据、每次wall和重开后的状态摘要。最后必须重开数据库并与预计算最终状态一致；只写临时文件或用顺序写模拟器不能充当checkpoint证据。

query和checkpoint报告分别求值，不合并成一个“mixed”平均值。后续若增加摄取、备份或compaction干扰，必须分配新的版本化枚举，而不是复用现有含义。

## 运行场景报告

每份schema v1报告只含一个`cache_mode`和一个`interference_mode`，但覆盖选择清单中的当前默认与candidate、三种熵、六条复制arm、至少30个有序原始配对样本和
每arm至少1 GiB逻辑payload。每个case另存真实`encoded_payload_bytes`，必须非零、不大于逻辑payload，且每个sample的cache
`prepared_bytes`必须与它精确相等。不得用逻辑1 GiB强制要求压缩后文件仍读取1 GiB，也不得用解压后字节冒充物理读取。报告还保存：

- 选择清单、源码、原生架构、CPU/CRC backend、filesystem和完整leaf拓扑摘要；
- cache逐样本收据与前台工作负载逐操作原始延迟；
- 复制总wall、恢复打开、重传bytes、各sync阶段P50/P95/P99/max；
- process I/O、thread schedstat、leaf block checked delta、设备busy与in-flight；
- candidate相对当前默认的配对变化及bootstrap 95%区间；
- 所有正确性、cache、平台、物理介质和污染拒绝原因。

同架构六份报告必须场景全集唯一、选择清单和设备拓扑完全相同。跨架构允许设备型号不同，但选择清单、source revision、schema和逻辑package摘要必须相同。

## 部署SLO策略

SLO策略是create-new canonical JSON，包含非空`policy_id`、schema、适用revision或发布系列以及每个架构/场景的显式上限。至少配置：

- 复制总wall P95/P99、恢复打开P99、payload sync P99和单页最大重传bytes；
- query P95/P99、最小成功QPS、最大deadline/error比率；
- checkpoint P95/P99、最小完成次数、最大写放大basis points；
- candidate相对当前默认的P95/P99和线程CPU最大回归basis points；
- 高熵Raw回退最大wall/CPU回归、低熵与混合最小写入bytes改善；
- 允许的cache控制器、前台workload版本、文件系统、设备调度器和queue-depth集合。

所有数值必须为有限非负整数并有硬上界；不接受NaN、浮点字符串、负数、缺字段或“无限”。聚合器保存策略BLAKE3、每条比较的actual/limit/direction和失败原因，
不能只输出一个布尔值。任一架构失败则全局失败；空间节省不能抵消正确性、P99或恢复边界失败。

## 最终聚合状态机

聚合顺序固定为：

1. 验证两个基础组件与双向制品回执；
2. 验证选择清单确由该基础聚合导出；
3. 分别验证x86-64、ARM64的六场景集合；
4. 逐条执行SLO策略并生成完整evaluation；
5. 仅当所有步骤通过时输出`production_hdd_certified=true`。

输出绑定全部输入文件BLAKE3、策略摘要、聚合环境和生成时间，使用create-new文件。输入必须为有界普通非symlink文件，所有路径互异，输出不得覆盖输入。基础性能数据、
场景数据或策略发生变化都必须重新聚合，禁止手工编辑剩余门禁数组。

## 实现与验证顺序

1. 实现纯数据契约、严格解析器、场景集合验证和SLO求值器；用完整合成证据及逐字段mutation测试失败关闭；
2. 抽取现有复制arm执行逻辑为可复用模块，保持基准输出逐字节兼容；
3. 实现真实query/checkpoint workload driver及正确性收据；先在持久卷做小规模功能/E2E，不形成性能结论；
4. 实现显式opt-in的独占Linux cold controller和warm准备器，验证权限、顺序、块读及失败中止；
5. 接入六场景执行脚本和最终聚合器，运行全功能、故障、E2E、长时和资源上界测试；
6. 最后在两种原生架构的目标物理HDD运行完整证据集。只有这一步和部署SLO全部通过，才允许关闭复制HDD的Partial状态或切换默认codec/I/O后端。

普通CI只验证状态机、schema、确定性、错误路径和小型持久卷E2E。`/tmp`或tmpfs仅可用于不声称介质性能的纯功能单测，永远不能生成物理HDD认证报告。

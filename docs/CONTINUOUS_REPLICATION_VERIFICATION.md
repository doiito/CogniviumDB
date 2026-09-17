# 连续复制协议与本地包存储验证记录

日期：2026-09-16
设计：[ADR-0210](adr/0210-fenced-continuous-replication-protocol.md)

## 协议安全核心

新增独立`replication-api`安全核心，不依赖Engine、WAL文件布局或传输实现：

- 有界lineage/source标识、seed绑定及跨架构canonical BLAKE3；
- Raw、adaptive LZ4 fast、adaptive Zstandard level 1的版本化codec枚举；
- package的来源、term、seed、提交区间、record count、previous digest、payload digest及逐页offset/coverage/CRC描述；
- canonical package digest覆盖全部协议字段和页目录；
- receiver状态机严格执行来源、seed、term、连续commit和摘要链，重复最后一包仅在摘要完全相同时幂等；
- 显式term transition同时fence lineage、旧/新source、旧/新term、installed head、last package digest和seed digest；
- object-safe `PackageSource`、`PackageSink`、`PackageWriter`扩展接口，后续本地spool和网络provider不重复协议状态机。

## v1包格式与本地spool

新增独立`replication-local`实现，不把存储语义耦合进协议crate：

- record固定为`CGR1 + commit_seq(u64 BE) + payload_len(u32 BE) + payload`，golden bytes测试固定x86-64/ARM64共享字节序；
- page最多4 MiB，record与page提交区间均要求严格连续；页采用统一CRC32运行时内核，包payload及canonical manifest采用BLAKE3；
- `PackageWriter`按页校验、按页顺序写入，不保留整包payload；Raw、adaptive LZ4 fast和adaptive Zstandard level 1映射到共通版本化codec runtime，unknown codec稳定拒绝；
- manifest序列化与读取均受字节硬上限约束，inventory受entry硬上限约束；payload读写、seek、metadata和sync进入共享设备I/O governor；
- 发布前按文件系统allocation unit估算并持有容量reservation，保留运维emergency reserve；
- 私有staging依次完成payload sync、manifest sync、目录sync，再用`RENAME_NOREPLACE`发布并sync父目录；相同摘要并发发布只允许一个winner，loser逐字节验证已发布包后幂等成功；
- reader拒绝符号链接文件，校验目录名与package digest绑定、manifest、长度、逐页CRC/record framing和完整payload BLAKE3；
- `next_batch`只返回精确的下一提交起点，观察到未来包而缺少期望包时稳定返回continuity错误。

## 验证

协议crate的5个单元测试覆盖确定性摘要、字段绑定、连续多包、重复包、gap/overlap、摘要链、错source/lineage/seed、
term升降、精确term transition，以及页序号/覆盖/offset/长度/record count/payload digest篡改。

本地存储crate当前17个测试覆盖canonical record bytes与解码、流式发布/重开/读取/完整校验、重复发布、两个并发publisher、
CRC与payload篡改、缺页中止清理、容量拒绝、manifest和inventory硬上限、提交缺口。测试工作区位于仓库所在持久文件系统，
不以`/tmp`或tmpfs结果充当磁盘证据。实现提交`ace9c652325b5b4bbfc928000569e49564fa744d`通过全workspace/all-features测试、
workspace/all-targets/all-features strict Clippy、全workspace/all-targets/all-features production build、格式、正式文档和架构门禁。
这些是本机x86-64结果，不能代替ARM64原生CI。

远端提交`66ac7ed1323083fe7f0cbe098821423d4dda4a9f`触发的[CI run 35056607287](https://github.com/doiito/CogniviumDB/actions/runs/35056607287)
中，audit、quality-x86-64、quality-arm64均在执行任何step前因账户付款失败或消费上限被平台拒绝，三个job的`steps=[]`；
双向portable consumer随之skipped。这是runner/billing阻塞，不是通过或代码测试失败，不能用本地结果替代原生ARM64门禁。

## 持久盘性能烟测

[原始报告](performance-reports/2026-09-16-replication-local-raw-spool.json)的SHA-256为
`90a0ece4fcb0ceea043662176cdae57252354879eb837e9bbc5565a0972cd9c6`，绑定上述实现提交。production profile在
`/dev/sdd1` ext4执行3次64 MiB、1,024×64 KiB Raw包：耐久发布为667.42/584.14/570.82 ms，中位109.56 MiB/s；
紧接着的完整校验为19.06/18.99/18.68 ms，中位3,371.05 MiB/s。发布包含Raw frame生成、共通CRC、接收端复验、受治理顺序写、
payload/manifest sync、no-replace rename和父目录sync；完整校验包含逐页CRC/record framing与整包BLAKE3。

设备报告`ROTA=1 Virtual Disk`，共享主机、未清OS缓存；完整校验数字明显是warm-cache CPU/内存路径，不是物理HDD读带宽。
样本只有3次且没有页尺寸、codec或I/O后端A/B，因此只证明当前Raw路径能在持久卷完成有界耐久工作，不据此启用压缩、
自定义SIMD、Direct I/O或`io_uring`，也不关闭ARM64与物理HDD门禁。

ADR-0214实现提交`e092467`随后运行三codec筛选矩阵，原始报告为
[2026-09-16-replication-codec-persistent-ab.json](performance-reports/2026-09-16-replication-codec-persistent-ab.json)，SHA-256为
`7b61e256af8e3a5e8ef1e1e32cae159bdd149cb2f42d2b02b16aec1b1904bee8`。每个case为3次64 MiB、1,024×64 KiB、单线程
queue-depth 1，并完整执行自适应编码、受治理顺序写、payload/Manifest与目录sync以及重开强验证。低熵Raw/LZ4/Zstandard的实际encoded
中值分别为64 MiB、299 KiB、48 KiB，publish中值为873.70/164.82/139.14 ms；混合分布分别为64/32.15/32.02 MiB和
1079.13/630.36/597.85 ms。高熵两种adaptive均100%逐页回退Raw且维持64 MiB，但publish中值为841.58/910.00/1124.38 ms，
相对Raw约回归8.1%/33.6%。这说明空间选择和失败回退正确，也说明probe/执行顺序/共享主机噪声必须纳入端到端裁决。

该设备仍是`ROTA=1 Virtual Disk`；case按固定顺序执行、仅3样本、未清OS cache，verify约18.61～27.97 ms主要是warm路径，不能解释为
HDD带宽。报告因此是候选筛选而非默认切换证据；正式裁决仍要求随机或交替arm、至少30对、cold/warm分离、进程CPU与block stat、独占物理
机械盘、前台干扰和原生x86-64/ARM64。Raw默认、`io_uring`/Direct I/O关闭状态及额外SIMD门禁均不改变。

## 可恢复HTTP镜像暂存

[ADR-0217](adr/0217-crash-resumable-replication-staging.md)的首个生产实现切片已落地。`replication-api`新增与具体存储无关的
`ResumablePackageSink`能力；HTTP编排只按sink重新证明的`verified_pages`请求剩余页面，不依赖本地目录、sync或ledger格式。
本地实现以稳定`DOWNLOAD-LOCK`串行化链式下载，并使用由package digest确定的私有目录、canonical manifest、顺序payload和带自身摘要的
有界ledger。每页在写盘前完成codec、decoded CRC及record coverage验证，随后按payload sync、ledger next write/sync、原子replace、目录sync
的顺序推进耐久边界。重开逐页顺序重验前缀BLAKE3/CRC/coverage，截断ledger之后的未记账尾部；完整无ledger目录只能经全量重验进入
finalize-ready，最终以同文件系统no-replace rename发布，不复制第二份payload。

暂存inventory同时限制entry数、预计完整字节、实际现存字节、ledger/manifest大小、最大年龄和设备capacity；只有名称、成员类型、canonical
manifest及ledger都完整可识别的过期目录才会在持有全局锁时清理。未知项、symlink、special file、时钟回拨和无ledger finalize-ready均不会被
猜测删除。11个本地针对性测试覆盖中断恢复、未记账尾部、并发锁、账本/前缀损坏、已发布幂等、finalize-ready、LZ4/Zstandard、过期清理、
总字节门禁、未知项与symlink；production HTTP E2E先耐久写入第一页并释放writer，再从后续页继续，最终逐字节核对已发布payload。

当前验证通过workspace/all-targets/all-features strict Clippy、协议与HTTP测试、本地恢复测试、持久仓库目录上的socket E2E、正式文档及架构门禁。
25个耐久边界分别覆盖初始目录/manifest/payload/ledger/rename、页payload/ledger replace以及最终删除ledger/rename/双目录sync；每点均执行
Error与panic后重开，并在独立进程执行`exit(86)`绕过Drop后重开，合计75个case均只恢复为可续传、finalize-ready或已发布状态，随后补齐并
完整验证不可变package。production socket E2E又在已耐久第一页后依次注入503、声明长度大于实际body导致的传输超时和404来源回收竞态；
每次重开均只报告第一页，来源恢复后从第二页完成发布。另一个持久盘测试以64 MiB最大WAL payload形成单一原子页，完成写入、中断重开、
全页重验与发布。尚未关闭独立的TCP连接reset、物理HDD页尺寸/中断率/前台干扰30对消融，以及原生x86-64/ARM64 producer/consumer互换。
因此本切片不授权默认压缩、额外SIMD、Direct I/O或`io_uring`，也不把当前虚拟持久盘测试表述为物理HDD认证。

[ADR-0218](adr/0218-resumable-replication-hdd-performance-gate.md)的第1实现步已增加可选低基数阶段observer，覆盖接收端decode/CRC、payload
append/sync、ledger encode/create/write/sync/replace、恢复重验、最终sync/rename及父目录sync。关闭observer时直接执行原操作，不读取时钟或分配
事件；开启后使用纳秒饱和计数记录bytes与成功状态。测试验证中断重开能观测`RecoveryVerify`且各append bytes总和等于manifest payload，另以首次
回调panic证明观测故障不会改变package发布。加入observer后25点独立exit矩阵与production网络故障E2E再次全部通过。

第2实现步新增`scripts/bench-replication-resumable-hdd.sh`及独立production-profile配对工具。工具要求root/report绝对路径且同一持久filesystem，
create-new报告、交替arm顺序，并保存总wall原始样本、线程schedstat、process I/O、leaf block-stat差值及聚合阶段P50/P95/P99；认证模式硬拒绝少于
30对、每arm少于1 GiB、缺少完整页矩阵、dirty revision、非独占/非旋转/虚拟设备或未声明cache协议，单机报告仍明确要求外部双架构互换门禁。

[Raw candidate报告](../performance-reports/2026-09-16-replication-resumable-hdd-candidate.json)的SHA-256为
`fad87469d27696c0742deef2bb5ba273fb2970c50bd47e7778ee377f546b6a21`。它在`/dev/sdd1` ext4仅运行1个4 MiB样本：64 KiB页的
final-sync/resumable/resume-half分别为168.84/7208.15/5358.10 ms，1 MiB页为145.41/750.71/811.37 ms；64 KiB resumable的
payload-sync/ledger-sync/stage-dir-sync P95分别为81.60/62.16/63.01 ms，1 MiB为64.41/62.92/81.28 ms。设备被解析为`ROTA=1 Virtual Disk`，
非独占且cache未知，报告还明确记录1样本、4 MiB、页矩阵不全和dirty revision七项认证拒绝；block delta也受到共享设备其他I/O污染。因此这些数值只证明
工具能暴露每页多次durability的成本方向，不能用于选默认页、宣称HDD吞吐或启用`io_uring`/Direct I/O/SIMD。

第3实现步把工具schema升级为v2：每个页尺寸同时覆盖Raw、adaptive LZ4 fast、adaptive Zstandard level 1以及低熵、页内50%混合、高熵；manifest
预生成后不在内存保留整个package，各arm以同一跨架构确定性recipe流式重建并逐页核对codec、长度和CRC声明。probe、raw encode、codec encode只保留
count/sum/max/P50/P95/P99，报告实际compressed/raw页和encoded/decoded basis points；认证缺任一codec或熵类别都会新增拒绝。`/dev-data` production-profile
1 MiB初始矩阵及256 KiB最终流式回归均完成9个case、每case3个arm：Raw三类均为10,000 bp；1 MiB矩阵中LZ4低熵/混合/高熵分别为
45/5,043/10,000 bp，Zstandard分别为7/5,006/10,000 bp，两种adaptive codec的高熵页均16/16回退Raw。最终流式报告的
SHA-256为`b33b2cd2a570447ffa3e1f632cd466803977d3e625e783199d18938d530b73eb`，记录CRC backend为`x86_pclmulqdq`，三个arm的页数、实际codec与
编码字节完全一致。两次运行仍是1样本、虚拟共享设备、dirty revision，只验证矩阵、硬件身份记录和回退语义，不形成codec性能结论。

第4实现步新增最大原子record case shape。它不把64 MiB payload误标为普通64 MiB页：报告固定`record_payload_bytes=67,108,864`、
`page_bytes=67,108,880`，按配置逻辑工作量向上取整且至少两页；默认启用，关闭时认证新增拒绝。`/dev-data` production-profile Raw/high-entropy smoke
以两个完整最大record分别运行final-sync、resumable、resume-half，三个arm都守恒为134,217,760 decoded/encoded bytes和2个Raw页，报告SHA-256为
`f742300b66fee6674d8968145a192f11de5fee17eb6f7e29fbeed20a556b1a00`。这仍只证明原子边界工具链，不是物理HDD吞吐证据。

第5实现步把配对轮换扩为六arm。4页production-profile smoke中，`resume_25/50/75`重开分别只承认1/2/3页且最终各生成4页；
`resume_unledgered_tail`在第3页payload sync后、ledger创建前注入错误，observer记录5次payload sync，重开仍只承认2页，报告恰好65,536 B重传并最终发布。
报告SHA-256为`b1277d106ae83102e568f305b0da4dbd9ec02e1baeef0893a08f829e9a6b00a8`。该故障是同进程error边界性能测量；独立进程
exit(86)的25点崩溃恢复正确性仍由既有进程矩阵覆盖。单样本Virtual Disk结果只验证状态与计数，不用于尾延迟结论。

第6实现步关闭“只看编译目标即可声称原生”的漏洞：性能报告新增`native_architecture`，分别保存target、kernel machine、Rust host及三者规范化值；认证只接受
`x86_64/amd64`或`aarch64/arm64`，并要求三者归一后完全相同。未知架构、交叉host、仿真内核或字段缺失进入`platform_rejections`，即使物理盘条件满足也失败。
别名与未知值单测通过；该本机检查仍不替代另一架构独立生成、互换消费和双报告聚合。

第7实现步新增`cognivium_testkit::benchmark::replication_hdd`共通验证器和`scripts/certify-replication-resumable-hdd.sh`。验证器限制单报告512 MiB、拒绝
symlink/非普通文件，严格检查schema、benchmark identity、clean revision、三组空拒绝、原生身份、页/codec/熵全集、最大record、至少1 GiB、63个唯一case、
每case至少30个有序原始sample及六个唯一arm；未记账尾页必须且只有它报告重传。双报告必须源码、形状及每个确定性package digest完全相同。
完整63×30×6合成报告正向聚合通过，dirty、错误架构、缺case和单digest漂移均失败关闭。聚合证明仍明确列出四项剩余门禁并保持生产认证为false。

第8实现步新增`portable_interchange`生产者/消费者和`scripts/run-replication-native-interchange.sh`。producer使用生产store发布一个六页package，并以
生产resumable writer持久化另一个六页package的前三页后正常drop，控制清单绑定clean revision、target/kernel/Rust host原生身份、两个manifest和fixture
树BLAKE3；页recipe轮换Raw、LZ4与Zstandard。consumer先验证完整package并逐record对比确定性oracle，再从对端真实ledger读出三页前缀，只写后三页、发布并
再次全量访问；receipt绑定输入树、双package digest、前缀、恢复页数与bytes。普通CI同架构往返已通过，复制后单字节损坏和新增symlink均在store打开前失败；
真正x86-64↔ARM64两向运行仍是开放硬门禁；回执聚合实现已经完成，但没有真实双原生证据时不会通过。

第9实现步扩展聚合器，要求同时输入两份组件和两份方向互补的消费回执。回执限制2 MiB且必须为非symlink普通文件，严格验证schema/status、同一clean revision、
producer/consumer方向、非零前缀/恢复页/bytes/records及三个BLAKE3摘要；两个方向禁止复用同一fixture树。完整合成两向证据通过后只移除artifact缺口，
方向错误仍失败，输出剩余门禁从四项降为warm/cold、干扰和SLO三项，`production_hdd_certified`继续为false。

[ADR-0219](adr/0219-replication-hdd-operational-slo-certification.md)第1实现步新增独立运行场景契约与SLO求值器。选择清单绑定基础矩阵、current/candidate配置、
三熵、六arm、样本和逻辑bytes；每架构必须提供warm/cold×idle/query/checkpoint六份不同报告。完整合成的12报告×36 case×30 sample正向求值通过；cold零物理读、
配置或逻辑package矩阵漂移、重复场景、revision漂移、缺SLO场景和symlink均失败关闭。阈值按每case最坏P95/P99、最小前台操作数、最大写放大及current/candidate
逐样本配对回归求值，并保存每条actual/limit。该纯契约通过不代表真实场景已运行，最终生产认证仍为false。

最终聚合测试与`scripts/certify-replication-production-hdd.sh`现已串联基础组件、双向互换、选择清单、12场景目录和SLO策略。场景目录只能包含
`{x86-64,arm64}-{warm,cold}-{idle_qd1,foreground_query_read,checkpoint_write}.json`十二个非symlink普通文件，输出必须create-new且位于目录外。
只有全部证据及SLO通过才清空剩余门禁；这只是认证状态机完成，不能替代尚未生成的真实物理HDD场景证据。

第2实现步将六条复制arm的生产store执行逻辑抽取为`replication-local::hdd_benchmark`。该内核统一中断前缀、
payload已sync但ledger未推进、重开前缀重验、重传字节、最终package强校验和阶段observer；原HDD矩阵已切换到这一
共享实现。hook错误原样传播并保留私有workspace，成功路径清理现场，且cache/干扰准备时间不计入复制wall。六arm和
失败传播单测、原矩阵契约测试及strict Clippy通过。该结果仍不是物理HDD性能结论。

运行场景支持现以独立`hdd-benchmark`特性提供cache与前台SPI。warm逐文件用1 MiB固定buffer顺序读并核对长度/BLAKE3；
cold在此基础上要求显式全局驱逐token、宿主独占声明、非symlink的非阻塞内核锁、root、与PID 1相同mount namespace、逐文件sync和
`syncfs`；收尾要求boot ID不变和明确leaf block sector非零。查询worker用真实查询路径并对每次完整结果校验oracle；checkpoint worker每轮提交
真实事务后调用生产checkpoint，最后关闭、重开并verify连续head。单sample场景状态机现已串联cache准备、前台ready/stop、共享六arm内核和收据收尾；
复制页只能从完整摘要绑定的普通持久文件顺序定位读取，外部无法实现该封闭源trait。正向、内容篡改、错oracle和cold未授权回归均通过。
严格报告生成器现把真实sample收据组装为固定顺序的current/candidate×三熵×六arm矩阵，每case必须恰好30样本；逻辑payload与压缩后实际
`encoded_payload_bytes`分别记录，cache预读必须精确覆盖后者。复制区间保存线程CPU/run-delay/timeslice、进程读写bytes和实际成功耐久sync阶段总和，
报告有512 MiB硬上界并在持久卷同目录原子create-new发布。报告还保留cache boot/content摘要、线程run-delay/timeslice、进程读写量，以及
query的结果/source/page/extent和checkpoint提交范围，严格读取器逐工作负载复核守恒。36×30合成矩阵已通过独立严格读取器，缺case、bytes漂移和重复输出
均失败关闭。完整矩阵协调器按轮次旋转arm/熵顺序并交替current/candidate先后，每个sample重新打开强绑定的持久package；checkpoint session键跨sample
单调，第二次运行回归已通过。生产CLI、逻辑package和超cache查询fixture生成已在后续步骤完成；尚待双原生物理盘运行。
平台证据现由共享探测器而非报告参数生成：保存原始target/kernel machine/Rust host及规范身份，并自动发现filesystem、mount major:minor和递归leaf设备。
topology使用规范JSON的BLAKE3绑定；严格读取器重新计算摘要，要求设备严格排序、字段有界、明确rotational和非虚拟型号。cross-compiled身份、摘要篡改、以及将
型号改成Virtual Disk后同步重算摘要的mutation均失败。cold/warm leaf sector采样路径也修正为`/sys/class/block/<leaf>/stat`。这只关闭证据伪造路径，
没有生成真实物理HDD或ARM64性能结论。
严格生产输入层现要求版本化运行清单精确列出current/candidate×三熵六个唯一package目录并绑定选择摘要。目录只允许manifest和payload两个普通文件；有界读取、
symlink/路径逃逸/额外成员/打开竞态、package与payload摘要、逻辑bytes、页边界、codec及可压缩数据实际命中均失败关闭。生成的规范package矩阵摘要进入报告计划，
所有输入根和执行workspace还必须与已证明物理拓扑具有相同mount major:minor，禁止跨NVMe或tmpfs喂数。小型正向、额外成员、symlink和codec漂移测试通过；功能
fixture使用临时目录但不产出性能报告。真实双架构物理HDD六场景运行仍未完成。
第10实现步新增单场景生产CLI与库级编排器。入口严格区分warm/cold和idle/query/checkpoint，cold强制精确授权、root/初始namespace及绝对独占锁；query从同盘
既有数据库以只读副本模式完成verify并预捕获逐查询oracle，checkpoint使用同盘真实事务与checkpoint工作线程。选择、六包、环境、cache、前台、矩阵及create-new
报告现由一条失败关闭路径串联；所有性能相关根和输出父目录必须匹配已证明mount。共通有界JSON/普通文件/相对路径工具消除了两个输入装载器的重复安全逻辑。
专项19测试、全workspace strict Clippy、CLI production能力构建和help合同通过；运行方式见[物理HDD运行手册](REPLICATION_HDD_OPERATIONAL_RUNBOOK.md)。当前宿主
仍是虚拟设备，未实际生成报告，因此双原生物理HDD与部署SLO门禁继续开放。
第11实现步新增`cognivium-replication-hdd-fixture packages`及库级确定性六包生成器。它只接受正式选择清单，复用生产`RawPackageExporter`和codec/probe注册表，
不复制压缩或CRC算法；正式导出目标页上限同步到格式最大合法页。生成前按六倍逻辑bytes、manifest与1 GiB emergency reserve做容量准入，workspace与输出必须是同一
持久mount，`/tmp`、tmpfs、symlink和已存在输出失败关闭。六包逐个经store强校验，以同盘hard-link组装并由严格输入装载器重开，最后整树Linux no-replace rename
和父目录sync一次公开。缩小规模两轮的六摘要逐项相同，Raw/adaptive实际命中、短尾frame重平衡、精确decoded bytes、最大页边界和重复输出拒绝测试通过；正式CLI
固定采用选择清单至少1 GiB，不提供缩小参数。第12实现步新增`query`子命令：正常事务生成不少于选择逻辑bytes且不少于显式cache两倍的数据，checkpoint并只读重开，
验证点查、短范围和payload投影oracle；v2清单绑定两类cache上限和精确数据库普通文件bytes，运行入口重新核对并拒绝不大于cache或发生漂移的输入。当前没有在虚拟宿主生成正式输入。
原普通`final_sync`基线现也以相同observer精确记录decode/CRC、append、payload sync、manifest sync、目录sync和rename；六arm均有非空阶段证据。

## 固定WAL范围基础

[ADR-0211](adr/0211-single-pass-wal-range-export.md)先识别并修正了WAL/复制格式边界不一致：WAL允许64 MiB payload，
复制page上限现为`64 MiB + 16 B Raw record header`，普通page仍可采用64 KiB目标；大record独占一页且不拆分commit。
协议测试固定最大合法descriptor与再多1 B拒绝，Raw encoder测试拒绝超过WAL记录域的payload。

WAL crate新增`WalCommitRange`及四层受治理只读range visitor。它复用完整namespace/manifest/segment digest/frame CRC/physical ordinal
扫描，只把闭区间交给callback，并在完整扫描后验证retention anchor、固定head和精确coverage回执。Engine WAL facade提供对应四层
`DurableRecord`解码range visitor，在交付前额外交叉核对物理frame序号与逻辑record序号，并原样保留业务callback错误。底层3个测试覆盖
跨segment过滤、未来范围、retention后的reseed、visitor失败透传及WAL逐字节不变；facade测试再以持久工作区覆盖跨segment精确交付和callback
错误身份。

`replication-local`随后按本ADR交付独立`RawPackageExporter`。计划在任何staging前校验范围、term、摘要、目标页、page/payload/manifest
上限并一次性取得父内存额度；运行时只保留一个Raw页和已预留的页目录，超过目标的合法大record保持单页原子。每页直接写入私有
staging，同时增量计算payload BLAKE3；只有WAL调用方提供的精确范围回执与已接收记录完全一致，才派生manifest/package digest并通过
与接收writer共享的durable no-replace发布器公开。sequence、page、payload、deadline、内存或回执失败均保持namespace不可见，RAII
清理私有staging并释放内存和容量。测试覆盖多页打包/读回、顺序与page limit poison、少1 B内存拒绝、不完整回执、过期deadline、
大于4 MiB record单页，以及原有并发幂等、损坏和容量路径。

导出器本身保持Engine-neutral；callback只能写私有staging。活动数据库连接层的实现与边界见下节。

实现提交`956b3feab1c2a3d14a3d7b4864d3a9d271c54669`通过本地全workspace测试、strict Clippy、production全目标构建及文档/架构门禁。
其[CI run 35057906287](https://github.com/doiito/CogniviumDB/actions/runs/35057906287)的audit、x86-64和ARM64 job再次均为
`steps=[]`，portable consumer skipped；与前次相同，平台在执行步骤前失败，因此本提交仍无原生ARM64认证。

## Engine来源导出与备份恢复

ADR-0212先交付provider-neutral `ReplicationSourceState`：初始化将seed head/digest固定为链根；batch推进复用完整package校验，并严格
约束lineage/source/term/seed、`head+1`和previous digest；重复最后一包不增加revision。显式term transition必须精确fence当前
source/term/head/digest/seed，新term严格增加且不改变package链。domain-separated canonical digest覆盖seed digest、当前source/term、
exported head、last package digest和revision。3个新增测试覆盖连续两包、重复幂等、内部状态篡改、五类package分叉、term transition重放拒绝及revision溢出。
纯状态机另有revision溢出失败原子性测试，确认head、digest、source和term均不发生部分修改。

`replication-local`随后交付独立`LocalSourceControl`：有界`SOURCE.json` envelope以source canonical digest自校验，初始化使用固定私有
`SOURCE.init`、file sync、no-replace安装及directory sync；更新使用固定`SOURCE.next`、原子replace和directory sync。固定临时名避免
崩溃残留无界增长，且没有最终authority时绝不把temporary提升为已配置。文件metadata、读写、sync与容量观察/准入均进入caller-owned
device governor。source state常驻内存由不可复制reservation绑定到共享handle；旧handle仍存活时旧额度不会伪装释放，更新需要同时容纳
旧/新状态。replace后的directory sync失败会fence当前runtime并要求reopen，不允许以内存旧状态回退磁盘新状态。

控制存储只通过公开`reconcile`推进package head：先验证state已引用的最后package仍存在，再从本地spool逐包执行manifest、payload、页CRC、
record framing及BLAKE3完整校验，连续性失败不跳过未来包。本地控制测试覆盖初始化/推进/term/reopen、旧handle内存生命周期、少1 B
内存与容量前置拒绝、冲突seed、状态digest篡改、无authority临时清理、已发布包补记、重复对账及未来gap拒绝。

ADR-0212故障认证现覆盖initial create/write/file sync/rename/root sync五点和replace create/write/file sync/replace前/replace后/root sync六点。
每点分别注入I/O错误与unwind，并在独立probe中执行`exit(86)`，合计33个case。初始化重开只得到未配置或完整seed状态；更新重开只得到
head 10旧状态或head 11新状态，旧状态随后从已完整验证spool确定性reconcile到head 11。replace后的错误使旧runtime返回
`REPLICATION_CONTROL_RECOVERY_REQUIRED`；所有重开均清理`SOURCE.init`/`SOURCE.next`，默认依赖图不包含fault controller。

Engine现以独立`engine/replication`模块拥有可选source runtime、控制内存池和导出内存池。显式enable先完整验证seed备份及其精确
Manifest字节摘要，再在固定head下创建source；普通open不会隐式启用。导出请求不能提供lineage/source/term/previous digest，只能限制
目标head、页数和payload；runtime从耐久state派生身份，固定并同步WAL head，以受治理range visitor解码`DurableRecord`，在复用buffer中
canonical JSON编码并单遍推入Raw exporter，只有完整coverage回执成功后才推进source state。

运行时锁序统一为source operation、配置锁、本地控制session、Engine一致读屏障和WAL资源。当前实现为保证WAL retention与current tail不漂移，
在整个扫描、package发布和state sync期间持有一致读屏障；这是明确的前台写等待成本，不以“异步”名义隐藏，后续只有在独立namespace lease
能证明固定WAL文件生命周期后才能缩短屏障。

后续物理备份在同一source operation和一致读屏障中加入经完整重验的`SOURCE.json`，并在source已前移时加入最后package的manifest与
payload恢复锚。恢复锚不是完整package历史归档，但能证明state没有领先spool并从下一commit续接摘要链。持久目录测试覆盖两次分批导出、
previous digest链、无新提交、重启续传、相同seed幂等、陈旧seed拒绝、只读拒绝，以及带source锚备份后恢复并继续导出。

ADR-0215又增加最多128个必需副本的耐久确认集合。确认不是裸head，而是同时绑定replica、lineage、source、term、seed、receiver
revision、installed head与package digest；中间head必须从完整验证的本地不可变package取得证明。只有非空集合全部确认才形成最小回收
水位。Engine在同一source operation下保留当前锚，将已确认旧包逐个rename到私有GC名称并同步目录，再删除和二次同步；重开只协调
`.gc-*`残留。双副本不同进度E2E已覆盖未完全确认拒绝、最小水位、旧包回收、重启、带`RETENTION.json`与当前锚的备份恢复，以及恢复后
继续摘要链。term/source变化保留必需集合但清空旧确认。retention create/replace的11边界已各通过error、panic与独立`exit(86)`，共33项；
package回收的rename、首次目录sync、remove与二次目录sync四边界也通过相同三类故障，共12项，重开协调后锚始终完整且无私有GC残留。

ADR-0216现完成来源服务端分发切片。新增`replication.read` capability与`replica`角色，legacy owner、reader、writer、operator均不继承；三个只读入口提供
source status（含canonical seed digest）、精确next manifest和单个encoded page。manifest采用两遍计数后固定buffer编码，page按已验证descriptor一次positioned read；独立
transfer内存和并发permit均由响应`Bytes`最后一个owner持有。测试覆盖鉴权先于非法path解析、显式allow/replica正向、精确manifest/page字节、
204、未知package 404、额度少1 B启动拒绝、body clone持有及最后owner归零。守护进程以
`COGNIVIUM_REPLICATION_TRANSFER_MEMORY_BYTES`与`COGNIVIUM_REPLICATION_TRANSFER_MAX_CONCURRENT_REQUESTS`显式配置。下载不产生ADR-0215确认。

独立`replication-http`客户端现实现固定origin、默认HTTPS、仅显式loopback明文、禁用redirect和有界response读取。它对status、next manifest、204及
单页响应强制唯一协议头、精确content type/length、no-store、强ETag、package digest、term、ordinal、codec、encoded/decoded长度与decoded CRC，
并在返回前执行manifest结构/canonical digest/commit连续性验证。socket级测试覆盖完整正向链、重复digest头、错误ETag/content type/page codec、
307不跟随和凭据Debug脱敏。该crate不把下载成功解释为确认，也不承担本地耐久staging。
生产Router与严格客户端的持久工作盘socket E2E另以adaptive LZ4导出真实package，逐页核对descriptor及encoded payload与来源spool精确相等，并验证
status、next和尾端204可互操作。

## 未完成

已完成协议API、来源状态机、本地耐久控制存储、v1三codec package、本地不可变spool、单遍自适应导出器、底层固定WAL范围访问器、
Engine canonical package来源导出、receiver停服generation安装E2E、受必需副本全员确认约束的package回收，以及受独立授权/内存/并发治理的
HTTP来源分发、严格HTTP传输客户端、ADR-0222的耐久游标镜像编排与单次/常驻生产CLI、ADR-0223的在线generation切换/query lease、ADR-0224的多代追赶与数据库锁证明旧generation回收，以及ADR-0225的Manifest链/namespace删除证明/payload scrub分层。仍未完成promotion/failover fencing执行、最大复制滞后SLO与跨主机backup/legal-hold引用协调。解码后的单条`DurableRecord`内部动态分配仍没有独立精确额度，当前64 MiB canonical
buffer额度不能冒充完整进程峰值上限。可选压缩已经实现但默认保持Raw；默认切换、自定义SIMD、Direct I/O和`io_uring`仍须由相同数据、
持久物理介质、CPU与wall组合门禁证明收益后才可启用。高可用需求继续保持Partial；receiver停服generation安装的完整设计见
[ADR-0213](adr/0213-offline-replica-generation-installer.md)；installer功能路径、source控制文件与generation原子发布矩阵已经落地，但
物理HDD规模报告及原生ARM64证据仍是硬门禁，不能把停服异步复制表述为自动高可用。

ADR-0213的receiver authority基础已经开始实现：`ReplicationReceiverState`拆为独立协议模块，新增内部一致性验证、单调revision及覆盖
seed/source/term/head/last digest/revision的domain-separated canonical digest；batch安装与term推进在revision溢出时保持失败原子性。
本地层新增不可变`RECEIVER.json` envelope，使用有界JSON、父内存、device governor、allocation-unit容量准入、create-new、file sync、
no-replace安装与directory sync；重开和备份视图重新读取精确耐久字节并交叉核对resident state。协议10项及本地层定向门禁持续通过，
这一早期缺口已由后续generation clone、package WAL apply、39项发布故障矩阵和ADR-0221离线运维CLI关闭。ADR-0222又交付了绑定来源身份、term、bootstrap摘要和单调head的
耐久镜像控制、整包资源准入、单写者锁、有限重试常驻CLI及真实服务进程E2E。ADR-0223又分离安装发布锁和在线服务锁，增加pointer-only稳态轮询、完整候选验证、父链/身份单调门禁、每请求`Arc` lease与Router热切换；ADR-0224继续实现错过多次轮询时的认证祖先链验证、当前代保护、跨进程数据库共享锁pin、有界自动回收、私有GC恢复和五边界error/panic/exit矩阵；ADR-0225再让中间祖先只读认证Manifest、回收只做metadata namespace证明，最终候选与管理scrub保留完整payload校验。当前开放项是promotion/failover fencing、跨主机保留协调、Merkle v2实测决策和部署SLO，而不是重复实现receiver installer、HTTP下载器、在线切换或本地安全回收。

generation纯模型随后在本地层独立交付：Manifest绑定父代、完整receiver及其canonical digest、严格排序的`RECEIVER.json`与
`database/`文件清单、逐文件长度/BLAKE3、文件数、总字节和generation digest；名称只由installed head及digest前缀派生。路径拒绝
绝对路径、反斜线、控制字符、空/点组件、未知顶层及文件前缀冲突，计数与总字节全部checked。固定golden digest用于x86-64/ARM64
互认。

generation store现已按模块拆成根控制、锁、目录盘点及测试：`REPLICA-LOCK`使用稳定inode的内核独占锁；初始化与重开验证固定根格式，
只允许受限根成员和内容寻址generation目录。每次安装只获得私有`staging/install-*` capability，发布前以受治理顺序读取逐文件复核长度与
BLAKE3、解析`RECEIVER.json`并与manifest receiver逐字段相等，拒绝遗漏、额外文件、符号链接、特殊文件和路径替换。全部成员与目录逐层
sync后，以no-replace安装不可变generation，再将有界固定格式的`REPLICA-CURRENT.next`同步并原子replace；replace调用前即保守
fence实例，只有根目录sync完整成功才解除。重开只删除未发布的私有staging和`.next`，不按最大head猜测活动代，也不自动激活孤儿generation。持久工作区定向测试覆盖
两代推进、幂等重发、重开、并发占用、私有残留、错误父代、额外成员、符号链接、数据篡改、clone读回及容量少1 B在staging创建前拒绝；
本地层共28项通过。

generation发布故障门禁覆盖Manifest create/write/sync、成员与目录sync、generation rename、`generations/` sync、CURRENT temporary
create/write/sync、replace前、replace后与根目录sync共13个边界。单元矩阵在每一点分别注入I/O错误与unwind；独立probe矩阵在仓库所在
持久文件系统逐点执行`exit(86)`，绕过Rust析构后由新进程重开。合计39个确定性故障case均只观察到完整旧CURRENT或完整新CURRENT，
完整Manifest/receiver/逐文件BLAKE3与database fixture交叉验证通过，私有staging收敛为空；replace之后的错误或unwind还断言旧实例返回
`REPLICA_REOPEN_REQUIRED`。故障控制器和probe只存在于显式`fault-injection`构建，默认生产依赖图不携带它们。

Engine现提供显式受管seed与服务入口。seed入口要求最终配置为`ReadOnlyReplica`，在创建受管根前先强验证输入备份及其精确Manifest摘要，
随后用同设备governor在尚不存在的私有`database/`执行单次复制、写后回读、正常生产配置恢复和完整`Database::verify`，最后把备份清单、
固定恢复控制文件与receiver共同发布为初始generation。相同seed重复初始化幂等，不同seed失败关闭。受管服务入口持有根锁到数据库句柄析构，
只打开CURRENT指向的generation；内部数据库锁使用existing-only/no-write模式，启动前后各做一次完整generation校验，并把逻辑head与receiver
交叉核对。定向持久目录测试证明只读查询、verify、锁字节不变、第二服务/installer互斥、重开强校验、输入损坏在根创建前拒绝及冲突seed拒绝。
普通直目录只读入口保持兼容，不会自动解释为受管根。

本地generation store进一步增加manifest驱动的私有数据库clone：只接受当前已完整验证的generation，先按allocation unit、全部文件和目录
一次性取得设备容量permit，再从规范清单派生父目录并按路径顺序执行source hash、单次copy、file sync和target readback hash，最后逆序sync
目录。复制源和目标都经过同一device governor，不扫描目录、不复制receiver、不并行打散HDD访问；capacity permit随staging持有到发布或清理。
定向测试证明精确字节、无receiver旁路、读回证明及drop后容量归零。本地层定向测试增至27项。

同层再增加provider-neutral package visitor：在读取source前按最大encoded page、最大decoded page和全部decoder session上界取得父内存额度，
复用单页encoded buffer，逐页复验descriptor、版本化decode、decoded CRC与Raw frame，逐record检查deadline并流式交付borrowed payload，
最后交叉证明record count、encoded bytes和完整encoded payload BLAKE3。callback错误身份不被包装，少1 B内存拒绝不泄漏额度；该visitor
不解释Engine `DurableRecord`，只把借用payload交给上层canonical适配器。

Engine WAL适配器已增加私有generation专用的canonical payload入口：先反序列化并核对record format/逻辑commit，再使用共通borrowed
buffer writer把同一record重新canonical编码到逐字节比较sink；只有输入没有空白、字段表达或字节差异时才把原payload交给WAL append。
测试证明非canonical pretty JSON和逻辑/物理序号不一致都不会推进WAL head，成功路径恢复出同一record。安装器现使用隔离namespace专用的
deferred-sync路径：普通事务仍逐frame同步，离线追加只在segment轮转和最终完成时同步；最终sync、正常数据库恢复、完整verify及provider权威
物理视图逐文件哈希全部成功后才可发布。

安装主流程现持有根独占lease，先以existing-only/no-write锁验证CURRENT逻辑head，再冻结完整package列表、最终receiver、累计工作量与
跨架构golden计划摘要。计划内存和执行内存分别受父池硬上限；最大encoded页与最大decoded页在首个磁盘写入前一次性预留。WAL和恢复增长使用
显式`generation_growth_reserve_bytes`，其最低WAL边界在staging前验证；本地clone容量permit在创建私有namespace前取得并持有到发布。
恢复后的文件集合复用正常备份的WAL/storage/index/retention/replication provider清单，不扫描目录吸收未知文件，并重新读取每个成员的长度与
BLAKE3。持久工作区E2E证明head 1经两个package推进到head 3、旧代保留、新代查询/verify、活动服务排斥installer以及重复目标幂等不复制。
安装模块10项定向测试还覆盖断链、缺包、目标落在package内部、无进展source、deadline、非canonical record、错误WAL起点及内存少1 B。
同一E2E在fault-injection构建中逐次注入header partial、frame written、final sync前和memory install错误，并注入payload partial panic；每次
unwind或错误后staging均为空、根锁可重新取得、CURRENT仍为head 1且完整只读verify成功，随后无故障重试才能发布head 3。generation store
自身create/sync/rename/CURRENT replace的完整逐点错误、panic及独立进程exit矩阵已按上节关闭。同一E2E现生成三个连续package，先以
LZ4+Zstandard两包安装head 1→3，重开只读验证后从新CURRENT续装第三个Raw包到head 4；新旧generation保持不可变，最终目标重复安装不
复制。head 4副本随后执行物理backup，以普通只读数据库入口恢复并完整verify/查询四条Claim，关闭安装后backup/restore门禁。尚未关闭
真实断电/掉电写缓存、物理HDD规模时延及当前提交原生ARM64证据。

ADR-0214进一步闭合复制压缩链路：来源请求显式选择Raw、adaptive LZ4 fast或adaptive Zstandard level 1；共通版本化probe只对候选页启动
encoder，编码结果必须至少节省5%且严格小于Raw，否则该页确定性回退Raw。package identity继续覆盖encoded字节与codec descriptor，CRC覆盖
decoded canonical record流。spool sink、重开`verify`、流式visitor和receiver WAL apply复用同一decoder；source positioned read不提前重复解压。
本地层30项测试覆盖两种压缩、低熵采用、高熵回退、同包Raw/压缩混合、encoded损坏、Raw兼容入口拒绝、decoder内存少1 B及释放。
Engine持久目录E2E在同一链中依次导出LZ4与Zstandard package，经冻结计划、私有WAL、正常恢复、generation发布和只读查询推进head 1→3。
来源端另以Zstandard最后package作为物理备份恢复锚，恢复后完整对账并从该摘要继续导出下一包，证明备份/恢复不会把压缩anchor降级或跳过。
默认仍为Raw；新增ignored production benchmark固定在非tmpfs持久路径，执行三codec×低熵/混合/高熵、64 MiB、queue-depth 1矩阵。当前尚无
可关闭门禁的物理HDD或原生ARM64报告，因此不声称端到端性能提升。

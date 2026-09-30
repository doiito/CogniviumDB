# ADR 0342：进程隔离的长稳监督器、Worker 与工作负载合同

- 状态：Accepted；通用控制面、Process executor与Core Durable真实worker已实现，完整production profile仍为Partial
- 日期：2026-09-30
- 关联：ADR-0172、ADR-0175、ADR-0253、ADR-0328、ADR-0341

后续格式状态：ADR-0346已将开发期`WindowReceipt`升级为13,312字节v1.1、event升级为13,312字节v1.2；下文768字节/event v1.1只记录本ADR当时的设计基线。

## 背景

ADR-0341与提交`9bd347a`已经交付不可变plan、耐久事件链、恢复和聚合，但控制面本身不能证明Database真的执行过负载。
若长稳循环在一个进程内反复调用Database，打开/恢复、进程RSS回落、锁释放、被杀后的业务幂等重试和二进制升级边界都不会进入
被测路径。若worker直接写事件链，又会让被测代码同时成为认证authority，监督器无法区分完整收据、部分stdout和伪造等级。

当前plan还只冻结运行身份、时长、资源和覆盖下限，没有绑定具体工作负载与Database配置。仅靠seed不能证明两个架构或两次运行执行了
相同操作。因此，在接入真实产品前必须先冻结进程协议、工作负载SPI、失败attempt和稳定业务身份。

## 决策

### 角色与依赖方向

交付一个根产品二进制`cognivium-soak`，具有显式子命令：

- `init`：验证专用控制根、数据库根、备份根、工作负载和revision，创建不可变计划；不打开Database；
- `run`：作为唯一监督器持有控制根写锁，逐窗口启动当前制品的`worker`子进程；自身永不打开Database；
- `worker`：内部子命令，只执行一个冻结窗口，打开一次Database、返回一次固定收据并退出；不能写控制事件或认证报告；
- `inspect`：只读验证plan、工作负载、全部事件与诊断，输出当前进度；不协调pending、不删除任何成员；
- `report`：后续切片的只读最终聚合入口，只向不存在的新文件发布，不能改变事件、诊断或等级。

通用`soak-certification` crate增加`runner`协议和对象安全`WindowExecutor`端口，但不依赖根产品、Engine、HTTP、索引或存储。
根二进制只负责Process executor和真实Database workload adapter，不把长稳分支写回`engine.rs`。

### 不可变工作负载

新增固定小端`WORKLOAD.bin`，由plan中的`workload_digest`绑定；plan同时增加`database_config_digest`，两者必须非零。
项目仍处于首次发布前，控制格式只保留修改后的最新版本，旧开发artifact直接拒绝，不增加双reader或迁移器。

工作负载头包含完整`profile_id@major.minor`、确定性参数、操作上限和周期，首个内建profile至少冻结：

- tenant数、每窗口ingest/current query/historical query/retrieval数量和单操作结果上限；
- verify、checkpoint、backup、restore、index maintenance、Memory、GraphRAG和受控fault的周期；
- 记录文本/embedding维度、查询预算、备份保留数、单窗口绝对deadline及允许的业务降级集合；
- profile配置、Database配置、预期format集合及二进制revision的独立摘要。

`WorkloadRegistry`使用不可替换的完整key和有界最多256项注册表。未知profile/version在目录或Database变更前失败；实现返回
声明的操作/资源上界，监督器在启动worker前做checked准入。内建profile只是一个Provider，后续可以增加领域profile而不修改
监督器状态机。

### 稳定业务身份与重试

窗口业务身份是`run_id + sequence + operation_kind + operation_ordinal`的domain-separated BLAKE3，编码为不超过512字节的
规范幂等键；不能使用随机UUID、attempt或墙钟。tenant、subject、evidence URI、content hash、查询参数及备份代际均从相同身份和
plan seed确定。

worker开始时读取Database实际head。首窗口允许任意现有head并将其绑定为运行起点；后续窗口必须等于上一成功事件的
`database_head_after`。提交后worker被杀时，下一attempt重放同一业务键，并逐项验证`idempotent_replay`或权威结果；不能把重复对象
当作成功。checkpoint、verify和查询天然重入。备份与恢复使用`sequence`固定的最终名和`attempt`私有候选；完整既有最终代经重新验证
后幂等复用，不完整候选保留为诊断且新attempt使用新私有名，不删除未知或未证明目录。

### 子进程协议

监督器构造固定宽度`WindowRequest`，绑定plan/workload/config摘要、sequence、attempt、前一事件摘要、期望head、seed和deadline。
请求通过只读普通文件传给worker，文件create-new、sync、完整回读并位于控制根`state/requests/`；命令行不携带凭证。

worker唯一成功输出是固定宽度`WindowReceipt`到stdout：magic/version/精确长度/reserved、request摘要、head前后值、十二类操作计数、
资源观察、开始/结束墙钟、单调有效时间、oracle/metrics/database identity摘要、结果分布摘要和CRC+BLAKE3。监督器使用固定数组
`read_exact`再读一个字节确认EOF，禁止`Command::output`无界收集。worker日志写stderr；监督器只保存固定长度stderr摘要与截断标志，
不保存凭证、请求body或业务文本。

监督器独立验证收据和Database head链，再构造`SoakEvent`并调用控制store发布；worker没有plan等级判定能力。超时先TERM并给有界
grace，仍存活再KILL，必须wait回收；退出码、signal、超时和协议错误全部是失败attempt，不产生成功事件。

成功事件采用当前唯一支持的event wire v1.1，并显式保存`request_digest`、`result_distribution_digest`和
`degradation_mask`。这样最终报告无需保留worker stdout也能证明成功事件对应的精确请求、结果分布和实际降级集合。
项目尚未正式发布，不读取早期开发期event v1.0，也不提供迁移器；这与分页向量format 1.3是两个独立格式域。

### Runner状态机与只读检查

通用runner每次调用只推进一个attempt，不在库内隐藏重试循环。它先从Store的连续authority状态构造下一个请求，再调用对象安全
`WindowExecutor`。executor只能返回两种有界typed结果：携带进程时间/退出/stderr事实的成功收据，或携带稳定阶段和错误码的失败事实。
runner对成功收据执行第二次语义验证并构造event；executor失败或收据语义失败只追加diagnostic。达到event、attempt或诊断预算时，
在启动worker前失败关闭。调用方提供非零`issued_unix_ms`，runner使用前一成功窗口结束时间计算gap并拒绝时钟回退和超限gap。

`inspect`不复用会协调pending的写打开路径。它获取控制锁的共享非阻塞锁，重新验证根命名空间、plan/workload/owner、所有event和
diagnostic链以及唯一尾部pending，但不发布、不删除、不重命名文件。写监督器活跃时返回冲突，避免把瞬时目录视图误报为认证状态。
返回值显式包含pending种类/身份、连续成功数、当前失败attempt数、最终摘要和聚合判定；pending永远不计入已提交聚合。

### 失败attempt与恢复

控制根增加`diagnostics/`。每个失败attempt形成固定小端不可变记录，绑定run/plan/request、sequence/attempt、失败阶段、稳定错误码、
退出事实、开始/结束时间、stderr摘要和前一诊断摘要，使用与事件相同的create-new、sync、readback、no-replace及目录sync合同。
message正文不进入authority。单sequence诊断数受`max_attempts_per_event`限制，总字节受`max_diagnostic_bytes`限制。

成功事件的attempt必须精确等于该sequence已验证诊断数加一。重开顺序验证事件链和诊断链；只允许协调一个已完整写入的尾部private
temporary。成功事件存在后同sequence的新诊断、跳号、fork、未知成员或预算超限失败关闭。双槽state以后可加速，但永远不能替代
全事件/诊断扫描。

监督循环每次只允许一个worker。若控制事件已经发布则进入下一sequence；若只有失败诊断则递增attempt；若worker可能已提交业务但
没有事件，仍重放同sequence稳定键。达到attempt或计划事件上限后停止并返回非零，不跳过窗口、不自动降级profile。

### 首个真实窗口的验收范围

第一个纵向切片必须真实执行并验证：多tenant ingest及同key重放、current与固定旧snapshot查询、严格retrieval、完整verify、checkpoint、
周期backup、verified seed到独立restore代并只读/独占重开验证。每个worker退出后下一窗口必须从同一数据库根恢复。操作计数只能在对应
oracle成功后增加；单纯调用API不算覆盖。

Memory、索引build/activate/catch-up/reclaim、GraphRAG、多种retention、容量拒绝、credential轮换及kill点按后续profile版本逐项接入，
但最终production profile必须覆盖ADR-0341完整清单，不能把首个纵向切片重新定义为最终完成。

### 路径、介质和secret

控制根、数据库根、备份根和restore根必须两两不重叠，逐段拒绝符号链接；生产等级拒绝`/tmp`、tmpfs/ramfs和同一根内嵌。
smoke可在测试临时目录验证逻辑，但报告必须标记`volatile_test_only`。真实运行要求绝对路径和调用方已创建的普通父目录。

worker通过继承的最小环境或0600凭证文件获取secret；请求、Debug、stdout、诊断和报告不包含secret值或其可逆编码。监督器清除非
allowlist环境，关闭无关stdin，并不通过shell启动子进程。

## 实施顺序

1. 扩展plan绑定workload/config摘要，冻结WORKLOAD/request/receipt/diagnostic wire和golden；
2. 实现有界diagnostic store、只读inspect和对象安全runner状态机；
3. 实现Process executor的固定stdout、deadline、TERM/KILL/wait及独立进程故障矩阵；
4. 接入真实Database最小窗口、稳定幂等键、backup/restore重入和多窗口持久盘smoke；
5. 扩展完整production profile、最终报告、资源/SLO判定和双原生/介质执行；
6. 首次正式发布后才增加真实N-1 producer/consumer，不恢复开发期分页向量旧reader。

截至当前实现，第1步中plan的`workload_digest`/`database_config_digest`绑定、固定512字节`WORKLOAD.bin`、
固定512字节`WindowRequest`、固定768字节`WindowReceipt`、固定512字节`AttemptDiagnostic`及有界不可替换
`WorkloadRegistry`已经完成。第2步的失败attempt持久摘要链、总字节/每序列attempt上限、create-new+hard-link发布、
尾部pending协调、成功event attempt与失败前缀的精确绑定、对象安全单attempt runner、成功event v1.1证据投影，
以及共享锁保护且零协调的只读inspect也已完成。ADR-0343又交付独立`cognivium-soak-process`：耐久请求发布/恢复与重启
复用、非阻塞固定stdout/stderr、环境清除、独立进程组、单调deadline、TERM/KILL/wait及独立进程故障矩阵已经实现。
ADR-0344又交付根`cognivium-soak`命令、无锁不可变worker身份读取、严格请求归属、稳定业务身份及Core Durable真实
Database窗口；非tmpfs ext4的三窗口E2E已经覆盖同key重放、current/历史/Strict retrieval、checkpoint、verify和一次
backup/restore，收据丢失后的下一attempt也已收敛。本ADR仍为`Partial`，因为完整production profile、部分提交及
backup/restore逐边界kill矩阵、最终report、真实24h/7d/30d、物理HDD和双原生仍未关闭。

## 验收

- 六种控制wire有完整字节golden、逐字段/逐bit损坏、unknown version、截断、尾随、reserved、长度和资源少一负例；
- worker输出、stderr、请求、诊断数、事件数、目录项和扫描内存均有硬上限，任何算术使用checked运算；
- 每个请求/诊断/事件持久边界的Error、panic和独立进程exit只恢复到完整旧或完整新事实；
- kill发生在业务提交前后、checkpoint、backup、restore、receipt写入和事件发布各点时，同sequence收敛且逻辑对象不重复；
- 至少三个真实worker窗口在非tmpfs持久目录完成进程重开、查询oracle、verify、checkpoint及一次backup/restore；
- smoke结果始终`certified=false`，交叉编译或短运行不能生成24h/7d/30d证书。

## 不采用

- 不让worker持有控制store写锁或直接生成认证事件/报告；
- 不用无界JSON/stdout、shell命令、随机业务ID或内存attempt计数；
- 不在失败后删除无法证明归属的备份、restore、请求或诊断目录；
- 不把进程存活时间、墙钟跨度、API返回成功或单次verify冒充完整覆盖；
- 不因开发提交已经存在而建立伪N-1兼容合同。

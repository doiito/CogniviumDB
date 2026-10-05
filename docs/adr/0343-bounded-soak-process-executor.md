# ADR 0343：有界长稳进程执行器与耐久请求恢复

- 状态：Accepted；通用Process executor与Core Durable产品接入已实现，完整长期认证仍为Partial
- 日期：2026-09-30
- 关联：ADR-0341、ADR-0342

后续格式状态：ADR-0346已把当前固定收据升级为13,312字节；执行器从共享协议常量取得容量。下文768字节仅记录本ADR当时的设计基线。

## 背景

ADR-0342已经冻结单窗口`WindowRequest`/`WindowReceipt`协议、失败attempt链和对象安全`WindowExecutor`，但尚未定义
操作系统进程边界的完整实现合同。简单调用`Command::output`会无界收集stdout/stderr；只杀直接子进程会遗留孙进程；按
监督器重启后的新墙钟重新生成请求，又会使已经执行过的业务attempt得到不同request digest，破坏幂等重放和证据链。

控制格式尚未正式发布，因此不需要维护开发期请求格式兼容；但同一次运行中的已发布请求属于耐久authority，监督器重启后必须
复用原字节。实现还必须同时支持Linux x86-64与ARM64，不引入`unsafe`，并保持每个生产Rust文件尽量不超过3000行。

## 决策

### 独立模块和依赖方向

新增独立`cognivium-soak-process` crate，实现通用Linux进程执行器，不依赖Database、Engine、HTTP或具体工作负载。模块固定为：

- `config`：程序、固定参数、环境变量名称allowlist和全部时间/输出上限；
- `request_store`：`state/requests`严格命名空间、耐久发布、恢复和容量守恒；
- `capture`：非阻塞stdout/stderr有界采集及收据长度状态；
- `process`：进程组、轮询、deadline、TERM/KILL/wait和退出事实；
- `executor`：只组合上述端口并实现`WindowExecutor`，不重复协议wire或runner状态机。

根产品后续只负责配置该crate和实现真实worker。进程crate不解释业务操作，也不能写event、diagnostic或认证报告。

### 配置和secret边界

worker程序必须是规范绝对路径并在构造时解析为真实普通文件。固定参数总数、单参数字节和总字节均有硬上限；执行器直接调用
程序，不经过shell。配置的`Debug`只显示程序路径、参数数量和环境变量名称，不显示参数正文或环境值。

子进程执行前调用`env_clear`，只继承显式allowlist中的当前进程变量；变量名使用受限ASCII并禁止重复。stdin固定为null，
stdout/stderr固定为pipe。执行器只追加两个参数`--soak-request`和已发布请求的绝对路径，凭证不得进入请求、参数、stdout、
诊断或Debug；真实worker所需secret只能来自allowlist环境或后续专用0600凭证文件。

配置必须冻结以下非零上限：轮询周期、TERM grace、退出后pipe drain grace和stderr摘要前缀字节数。所有duration转换、计数和
容量计算使用checked arithmetic。默认值由根产品显式选择，库不依据运行时延迟自动放宽。

### 耐久请求命名空间

`state/requests`由执行器首次打开时创建并同步父目录。目录只允许：

- 最终文件`{sequence:020}-{attempt:010}.request`；
- 至多一个私有文件`.{sequence:020}-{attempt:010}.pending`。

最终文件固定512字节、0600、普通文件且名称身份必须与解码字段一致。符号链接、子目录、非UTF-8名称、未知成员、重复身份、
损坏最终文件或超预算一律失败关闭并保留现场。请求总记录上限是
`max_events + floor(max_diagnostic_bytes / 512)`，总字节还必须不超过plan冻结的`max_request_bytes`；该字节以及请求集合本身
已经计入`max_control_bytes`。

发布顺序固定为create-new pending、完整写入、`sync_all`、精确回读、hard-link no-replace到最终名、目录sync、删除pending、
再次目录sync。worker只接收最终路径。已存在最终文件时，执行器解码它并要求除`issued_unix_ms/deadline_unix_ms`外的执行身份
与runner提议完全一致；原请求时间不得晚于提议时间。满足时返回原请求而不是生成新摘要。

pending从未传给worker，因此恢复规则可以区别于event authority：最终文件不存在时，完整合法pending完成发布；写入中断导致的
截断或校验失败pending可以删除、同步并按同一提议重建。最终文件已存在时，最终文件是authority，遗留pending删除并同步；任何
最终文件损坏都绝不覆盖。该规则保证监督器在请求发布任意崩溃点恢复为完整旧状态或完整新状态，而不会删除未知文件。

### stdout/stderr与常量内存

spawn后立即把两条pipe设置为非阻塞。单线程监督循环每轮交替drain两条pipe并调用`try_wait`，避免任何一条pipe填满导致死锁，
也避免无法有界join的阻塞reader线程。

stdout只保留固定768字节收据和一个“存在尾随字节”状态；少一、尾随或pipe读取错误均不能解码。stderr只对前
`max_stderr_bytes`字节计算BLAKE3并记录实际观察字节和截断位，超出部分只排空不保留；首次越界立即进入受控终止。两条流的
resident buffer均为固定小块，worker输出量不能放大监督器内存。

子进程干净退出后仍在`pipe_drain_grace`内排空继承给孙进程的pipe。到期仍未EOF时向原进程组发送KILL、关闭本地pipe并返回稳定
失败，不能永久等待逃逸或错误保留FD的后代。只有退出码0、两条pipe均完整EOF、stdout精确768字节且stderr未越界时才尝试
`WindowReceipt::decode`。

### deadline、进程组与回收

执行器用请求的绝对Unix deadline在启动时计算一次单调剩余时间，之后只使用`Instant`推进deadline，避免NTP调整延长窗口。
已过期的耐久请求不再spawn，直接返回同一请求的`WorkerTimeout`事实。请求发布或spawn前若预算耗尽，同样不启动worker。

Unix子进程通过安全的`CommandExt::process_group(0)`成为新进程组leader。deadline、stdout/stderr越界或等待错误触发时，先向
整个进程组发送TERM；`terminate_grace`后仍存活则发送KILL。所有路径最终调用`wait`或已经由`try_wait`确认回收，不能留下
僵尸。`ESRCH`只表示目标已经消失，其他signal/wait错误进入稳定失败事实。

进程时间由启动墙钟锚点加单调elapsed形成，非超时事实不得越过请求deadline。Unix退出码和signal互斥映射到
`AttemptProcessFacts`。错误按稳定阶段归类：发布、spawn、wait、timeout、非零/signal退出、收据长度/I/O和收据解码；
message、OS路径和secret不进入authority error code。

### 故障优先级

一次执行可能同时出现超时、输出越界、非零退出和协议损坏。为了跨调度稳定，裁决优先级固定为：

1. 已触发deadline则为`WorkerTimeout`；
2. wait/signal导致无法可靠取得子进程事实则为`WorkerWait`；
3. 非零退出或signal为`WorkerExit`；
4. pipe错误、未EOF、stdout长度错误或stderr越界为`ReceiptRead`；
5. 固定字节不能解码为`ReceiptDecode`；
6. 其余干净结果交给runner做第二次`ReceiptValidation`。

runner仍是event/diagnostic唯一authority。执行器必须把实际使用的耐久请求和typed outcome一起返回，runner再次验证请求身份与时间
单调性，防止执行器静默替换业务attempt。

## 验收与测试矩阵

实现完成至少需要以下本地独立进程测试：

- 精确收据成功，缺1字节、多1字节、损坏、stdout无限输出和stderr越界；
- exit 7、signal退出、spawn失败、deadline前退出、启动前已过期、TERM后退出和忽略TERM后KILL；
- 孙进程继承pipe、孙进程随组被杀、pipe drain超时以及每条路径最终回收；
- 请求首次发布、每个发布边界重开、既有请求复用、身份冲突、损坏final、截断pending、未知成员、符号链接和容量少1；
- `env_clear`与allowlist、stdin EOF、参数不经过shell、Debug不含环境值；
- Linux x86-64本机测试、aarch64-unknown-linux-gnu全目标交叉编译、strict Clippy、架构门禁和每文件行数门禁。

测试临时目录只证明逻辑与进程语义，不作为HDD性能证据。真实worker接入后的多窗口E2E仍必须在非tmpfs持久盘执行；云服务器只用于
本机无法完成的原生ARM64或物理介质项目。

## 实施结果

独立`cognivium-soak-process` crate已经按上述模块边界交付：配置Debug不暴露参数正文，worker直接执行且清空环境；
`state/requests`以0600固定请求、0700目录和create-new→sync→readback→hard-link→双目录sync发布，重启可复用原请求时间与
digest，也可恢复完整pending并仅清理由监督器拥有的不完整pending。plan现显式把最大请求记录/字节及其和诊断的共同最坏情况
计入控制容量。

stdout/stderr使用非阻塞固定buffer监督循环，不创建无法有界join的reader线程；子进程独立进程组执行，deadline或输出越界先
TERM后KILL并wait。13项独立进程/持久状态测试覆盖精确、短、尾随、损坏和无限stdout、stderr上限、exit/signal、spawn失败、
启动前过期、忽略TERM、后代继承pipe、请求复用、容量少一、损坏final、截断/完整pending、未知成员、符号链接、环境清除/
allowlist、stdin EOF及argv请求路径。x86-64测试与strict Clippy通过；无ARM C sysroot的本机使用`blake3/no_neon`只完成ARM64
Rust依赖图交叉检查，原生NEON执行仍保持开放。

ADR-0344已经在不改变本crate依赖方向的前提下接入根`cognivium-soak`和真实Database worker；非tmpfs ext4三窗口E2E及
“业务完成后丢失收据→下一attempt稳定重放”进程测试通过。该结果关闭通用Process executor及首个产品接入软件合同，但尚未完成
每个Database提交/backup/restore kill点、原生双架构执行、物理HDD长稳和完整production profile，因此整体长稳认证仍为`Partial`。

## 2026-10-05 验证细化：deadline与spawn失败的独立前提

第七槽合并workspace回归在旧组合用例中观察到`WorkerTimeout`而非预期`WorkerSpawn`。该用例仅给100 ms，
却在计时后打开并同步请求namespace、发布并同步耐久请求；它没有保证进入spawn阶段时deadline仍有效。
这与上文既定的deadline优先合同一致，不能通过修改生产裁决顺序或接受两种结果来掩盖问题。

先按以下设计拆分测试，再重跑组件及完整workspace：

- 独立spawn失败用例采用60秒活请求，在executor初始化后才签发请求；仍严格要求`WorkerSpawn/SOAK_WORKER_SPAWN`及无timeout/exit/signal；
- 独立过期用例使用checked计算的过去issue时间，使100 ms请求在execute前已经过期，不依赖sleep或磁盘速度；严格要求timeout且marker不存在；
- 增加“已过期且可执行文件缺失”的组合负例，明确证明deadline优先于spawn错误；
- 三项移入独立测试模块，保留真实文件sync与进程执行入口，复核实际返回的耐久请求、进程事实和规范error code；
- 保留首次失败日志；进行重复运行、组件全部测试、strict Clippy及完整workspace重检。本次仅改变测试前提，不修改任何生产deadline或性能门槛。

2026-10-05补充：ADR-0361已实现单轮pipe工作量上限，共用内核每条pipe至多8次8 KiB读取，EINTR也计费，
首次越界提前让出。活跃deadline的启动marker/SIGKILL证明与包含耐久发布的公共timeout合同已独立测试，
不把启动前合法超时误算为进程回收覆盖。实现与当前门禁见[管道有界工作验证](../SOAK_PIPE_DRAIN_VERIFICATION.md)。

## 不采用

- 不使用`Command::output`、无界`read_to_end`或每次输出分配增长的`Vec`；
- 不通过shell拼接命令，也不把secret或请求正文放入argv；
- 不只杀直接child，不在超时后省略`wait`；
- 不因监督器重启而改写已发布请求时间或request digest；
- 不为了开发期artifact保留第二套请求reader，也不把分页向量format版本与本协议版本混为一谈。

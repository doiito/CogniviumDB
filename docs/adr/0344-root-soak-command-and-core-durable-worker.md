# ADR 0344：根级长稳命令与 Core Durable 单窗口 Worker

- 状态：Accepted；Core Durable纵向切片已实现，完整production profile仍为Partial
- 日期：2026-09-30
- 关联：ADR-0341～0343、ADR-0328

后续格式状态：ADR-0345/0346已增加`report`并把当前固定收据升级为13,312字节v1.1；下文768字节仅记录本ADR当时的设计基线。

## 背景

通用认证控制面已经具备不可变计划、工作负载、请求、收据、失败 attempt、事件链、恢复、只读检查和有界进程执行器，
但还没有根产品命令或真实 Database worker。若直接把 CLI、路径检查、业务数据生成、查询 oracle、备份恢复、资源采样和监督循环
写入一个入口文件，会重新形成难以测试和扩展的大模块；若 worker 在 supervisor 持有独占控制锁时调用普通 `inspect`，则会与正确的
单写者合同冲突。

首个真实纵向切片还必须处理“业务提交成功、收据或事件发布前进程退出”。下一 attempt 不能要求物理数据库仍停留在上一事件 head，
也不能把已经提交的记录再次计为新对象；它必须用稳定业务身份识别并验证前一 attempt 的提交，然后继续未完成的操作。

## 决策

### 模块边界

根产品增加独立二进制 `cognivium-soak`，入口文件只解析顶层结果并映射退出码，具体实现按以下模块拆分：

- `cli`：仅定义 `init/run/worker/inspect` 的 typed 参数，不访问文件系统或 Database；
- `paths`：规范绝对路径、逐段符号链接拒绝、四根两两不重叠、持久/易失介质判定和有界目录计量；
- `runtime_config`：冻结实际 Database 根、备份根、恢复根及 profile 影响的 Database 参数，产生规范摘要和数据库身份；
- `profile`：注册并验证内建 `core-durable@1.0`，构造不可变 `WorkloadPlan` 和覆盖下限；
- `identity`：从 `run_id + sequence + operation kind + ordinal` 产生 tenant、幂等键、subject、evidence 和备份代际；
- `oracle`：对有序查询行、检索事实、维护结果和选定稳定 metrics 形成 domain-separated 摘要；
- `backup_restore`：固定代际命名、既有最终代验证、verified seed、独立恢复根重开与只读验证；
- `worker`：一次打开 Database、按冻结计划执行一个窗口、形成一次固定收据，不写控制 store；
- `supervisor`：独占打开控制 store、配置通用进程执行器、每次推进一个 attempt，直到达到显式运行边界；
- `output`：稳定 JSON 投影，不把 Debug、路径内业务数据或 secret 当成协议。

每个生产 Rust 文件继续尽量保持在 3000 行以内。Database 核心和通用认证 crate 不依赖根二进制模块。

### CLI 与所有权

`init` 要求四个绝对规范根的父目录或目录已经由调用方创建。控制根必须不存在；Database、备份容器和恢复容器必须是空的真实目录。
它只验证环境并写入控制计划，不打开 Database。非 Smoke 等级拒绝 `/tmp`、`/dev/shm`、tmpfs 和 ramfs；Smoke 可以用于逻辑测试，
但输出必须显式标记 `volatile_test_only=true`，且聚合决策仍只能是 `SmokeOnly`。

`run` 重复提供三个数据根并重新计算 `database_config_digest`；任何漂移在打开 Database 前失败。它持有控制 store 唯一写锁，
自身永不打开 Database。worker 程序默认是当前规范可执行文件，也可由测试显式提供另一规范可执行文件；固定参数包含控制根和三个数据根，
不包含凭证。环境默认完全清空，只有显式 allowlist 可以继承。

`worker` 是内部入口，要求 `--soak-request` 指向给定控制根下 `state/requests` 的最终 0600 普通文件。它只能无锁读取不可变
`PLAN.bin/WORKLOAD.bin/OWNER.bin`，再以计划和工作负载解码请求；不能打开事件、诊断或报告目录。`inspect` 保持已有共享锁和零协调语义。

### Worker 不可变身份读取

认证 crate 增加只读 `WorkerControlIdentity`：验证根命名空间，连续两次读取并解码 plan/workload/owner，要求两次字节身份一致后返回。
该 API 不获取 `LOCK`、不扫描可变事件链、不协调 pending，也不提供任何写方法。请求文件仍由进程 crate 验证规范根关系、最终文件名、
权限、精确长度和语义身份。请求中的 plan/workload/config 摘要形成第二重绑定。

这不是面向不可信本地管理员的沙箱。能绕过目录权限并修改控制根的主体属于宿主完整性边界；双读和请求绑定用于检测并发误操作与损坏。

### Core Durable 业务合同

首个内建 profile `core-durable@1.0` 只接受它真实实现的操作集合：多租户 ingest、current query、固定旧 snapshot query、Strict
retrieval、verify、checkpoint、backup 和 restore。Memory、Graph、index generation 以及 fault cadence 在该版本必须为零，未知或非零配置
在 Database I/O 前失败；它们由后续 profile minor/独立 provider 接入，不能伪计覆盖。

每个逻辑 ingest 使用稳定身份调用两次：首次结果必须是新提交或已由同窗口前一 attempt 提交，第二次必须是
`idempotent_replay=true`，且 observation、claim 和 commit sequence 与首次权威结果一致。一对调用只计一个 ingest operation。
tenant、文本、embedding、valid time 和 evidence 全部由稳定身份与冻结 seed 确定，attempt 和墙钟不参与业务内容。

current query 使用稳定排序和显式 LIMIT；historical query 使用同一窗口第一个已确认 ingest 的 commit sequence，若该窗口没有 ingest，使用
上一认证 head。Strict retrieval 必须返回预期稳定 claim，且不得出现 degradation。查询和检索只在结果 oracle 验证成功后计数。

### 提交后退出与 head 收敛

事件中的 `database_head_before` 是上一成功事件的逻辑链 head。worker 打开时的物理 head 可以位于：

```text
logical_before <= physical_open <= logical_before + 本窗口可提交的稳定写入上界
```

worker 对每个 ingest 先执行稳定幂等调用并检查 replay/权威身份，因此能够辨认已经由同一 sequence 的失败 attempt 提交的前缀。
物理 head 超出本窗口可证明上界、出现未知提交或稳定对象内容不一致时失败关闭。成功收据仍报告 logical before 和最终实际 head，
使事件链连续，同时不伪称该字段是本次子进程刚打开时的物理值。首窗口要求空的新 Database；不接管任意已有数据库。

checkpoint、verify 和查询天然重入。backup 使用 sequence 固定最终名：不存在时发布，存在时必须完整验证且 commit sequence 等于预期 head；
restore 使用同一 sequence 固定独立目标：不存在时执行 verified seed，存在时重新验证。恢复目标随后以 Database 公共入口打开，执行 verify、
head 与代表性 Strict retrieval oracle 后关闭。无法证明归属或不完整的最终目录不删除、不覆盖。

### 证据与资源

成功收据包含以下独立摘要：

- `oracle_digest`：按冻结操作顺序吸收业务身份、提交序列、有序行和有序检索事实；
- `metrics_digest`：只吸收无时间噪声的稳定 Database head、对象计数、index generation/watermark 和 ready 状态；
- `result_distribution_digest`：吸收每类操作的结果基数，不把非确定性 wall latency 当作跨架构 oracle；
- `database_identity_digest`：从规范运行时配置摘要、run ID和独立 domain 产生，跨窗口不变。

资源观察使用 checked 递归目录计量、Linux `/proc/self/status` 的进程峰值 RSS 和 `/proc/self/io` 的进程逻辑/后端计数差。
`physical_*` 在没有可靠 leaf-device/eBPF/cgroup 计数器时保持零，明确表示本切片未形成物理设备字节证据，绝不复制 backend 值冒充物理 I/O。
控制目录字节在 worker 结束前重新计量并受计划上限约束。

### Supervisor 终止条件

`run` 每次调用 runner 只推进一个 attempt，并逐条输出稳定 JSON 状态。失败 attempt 不跳过 sequence；达到单事件 attempt、诊断、事件或
调用方 `--max-attempts` 边界时非零退出。默认目标：Smoke 在 `min_windows` 后停止；非 Smoke 只有聚合为 `Eligible` 才成功停止。
`--max-attempts` 只是本次进程的运维边界，不改变冻结计划或认证结论。

## 验收

- worker 无锁身份读取与 supervisor 独占写锁并存，计划/owner/workload 任一漂移失败；
- 请求路径逃逸、符号链接、权限、名称和摘要漂移在 Database 打开前失败；
- 单窗口覆盖多 tenant、同 key replay、current/old snapshot、Strict retrieval、verify、checkpoint、backup/restore；
- worker 在部分/全部 ingest 提交后退出时，同 sequence 下一 attempt 收敛且无重复业务对象；
- 至少三个真实 worker 窗口在非 tmpfs 持久目录完成进程重开，其中至少一次 backup/restore；
- stdout 仍精确为固定 768 字节，stderr、deadline、TERM/KILL/wait 继续由通用执行器治理；
- x86-64 全测试、strict Clippy、架构/正式文档门禁通过，ARM64 至少交叉检查；原生双架构和物理 HDD 长时门禁保持开放直至有真实证据。

## 非目标与后续

该切片不生成最终发布证书，也不声称已经覆盖完整 production profile。Memory、GraphRAG、索引 generation 生命周期、retention、容量拒绝、
kill 点矩阵、credential 轮换、最终只读 report、原生 ARM64 和物理 HDD 长期 SLO 仍按 ADR-0342 的完整目标继续推进。

## 实施结果

根`cognivium-soak`已经按本文模块边界交付`init/run/inspect/worker`。`init`在Database I/O前完成四根规范、空目录、
两两不重叠和易失介质检查；`run`只持有控制写锁并调用通用Process executor；worker使用无锁双读的
`WorkerControlIdentity`和严格归属验证的`PublishedWorkerRequest`，一次打开Database并只向stdout写固定768字节收据。

`core-durable@1.0`已执行多tenant稳定ingest及同key精确重放、current/固定旧snapshot查询、Strict retrieval、checkpoint、
Full verify、固定代际backup、verified seed，以及恢复库的独占和ReadOnlyReplica重开验证。该profile明确只接受Smoke；24h/7d/30d
在完整操作集合和时长证据完成前失败关闭。资源收据记录进程HWM、目录字节和`/proc/self/io`差分，physical字段保持零而不冒充设备证据。

持久workspace ext4上的三窗口进程E2E累计6次ingest、6次current/retrieval、3次历史查询、3次checkpoint/verify和一次
backup/restore，head连续为0→2→4→6，零失败诊断。另一项E2E让包装进程在真实worker完成业务后丢弃收据并退出23，下一attempt
逐项重放同一稳定身份并以attempt 2发布唯一事件，最终head仍为2。设备型号为Virtual Disk，故该结果只关闭非tmpfs功能门禁，
不关闭物理HDD性能、部分ingest/backup/restore精确kill点或双原生门禁。证据见
[根长稳Worker验证](../SOAK_PRODUCT_WORKER_VERIFICATION.md)。

## 不采用

- 不让 worker 竞争控制 store 锁或直接写事件；
- 不以实际打开 head 严格等于上一事件 head 的规则阻断提交后退出恢复；
- 不把 `attempt`、随机 UUID 或墙钟放入业务身份；
- 不在 backup/restore 重试时删除或覆盖无法完整证明的目录；
- 不把默认值为零的物理 I/O 字段解释成已经测得零物理 I/O。

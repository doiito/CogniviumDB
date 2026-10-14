# ADR-0514：OIDC 真实墙钟 Daemon 故障长稳认证

- 日期：2026-10-14；状态：Implemented / scoped smoke passed / dual-native certification open
- 承接：ADR-0341、ADR-0506、ADR-0512、ADR-0513
- 范围：真实 production daemon、真实 TLS OIDC 上游、持续故障闭锁、恢复、重启、换钥和资源漂移
- 不改变：授权协议、OIDC 配置/缓存格式、生产刷新算法、默认参数、SDK/MCP 合同或发布格式

## 问题与结论

现有生产 E2E 已证明单次启动、条件重验证、换钥、配置损坏、陈旧闭锁、恢复和重启；确定性非功能门禁又证明
10,000 轮失败协调与一小时虚拟退避。但是，离散场景和虚拟时间不能证明 daemon 在真实计时器、真实 TLS、
进程重启与长时间失败交替下没有任务、连接、FD、线程、RSS、CPU、缓存代次或请求频率漂移。

本批新增独立、默认忽略的安全长稳 harness，不向生产 daemon 或 OIDC 核心加入测试分支。24 小时是本门禁的
最低认证时长；开发 smoke 只验证 harness 和状态机，即使运行更久也不得标记为认证通过。测试过程中只重启
真实 production daemon，TLS IdP、探针和证据控制面留在独立 harness 进程中。

本批不引入完整外部身份平台或生产认证框架依赖。实现优先复用工作区已有的通用 TLS、HTTP、签名、摘要和
Linux 进程观测能力；若后续确需增加底层库，必须单独记录最小功能、许可证、供应链、二进制体积、双架构和
无默认网络行为证明，不能为一个小工具引入整套服务。

## 模块边界

入口 `tests/oidc_failure_soak.rs` 只声明 ignored test 与模块。原 OIDC E2E 已改为复用
`tests/oidc_test_support/` 的 TLS IdP、daemon 和 probe，场景文件由 779 行降至 295 行；长稳实现拆到
`tests/oidc_failure_soak/`：

- `plan.rs`：解析、规范化并冻结 smoke/certification 计划、时长、间隔、阶段与硬上限；
- `tests/oidc_test_support/idp.rs`：仅测试使用的 TLS 1.3 IdP、条件请求计数、可用性和公钥集合；
- `tests/oidc_test_support/daemon.rs`：production daemon 启停、TERM 有界退出、日志上限及早退检测；
- `tests/oidc_test_support/probe.rs`：短期 token、授权请求、liveness/readiness、延迟与响应分类；
- `state_machine.rs`：墙钟阶段编排、严格转移和跨阶段不变量；
- `resources.rs`：只读 `/proc/<pid>` RSS/HWM、FD、线程、CPU、I/O和进程启动身份；
- `evidence.rs`：不可变计划、摘要链 segment、只读聚合和最终报告；
- `support.rs`：私有文件原子发布、持久文件系统准入及小型共通 helper。

每个文件必须远低于 3,000 行。可复用但当前只服务集成测试的能力进入 `cognivium-testkit`；认证语义不进入
Engine、Storage、授权 verifier 或 daemon 请求路径。现有通用 soak 控制面的不可变计划、摘要链、等级不升级、
只读聚合和原子发布原则继续适用，但其数据库 `WorkloadPlan`、固定事件 wire 与业务 coverage 字段不适合安全
状态机，不能通过伪造数据库窗口复用。共享的是窄的持久发布/直方图/进程观测原语，不是错误复用其业务模型。

## 准入与不可升级计划

唯一 runner 为 `scripts/test-oidc-failure-soak.sh`，必须选择实际 production profile 的 `cogniviumd` 与独立
集成测试制品，并固定 Rust 1.98.1 和本机 GCC 14.2.0。计划由 runner 写入环境且测试端再次校验：

- `COGNIVIUM_OIDC_SOAK_ROOT`：绝对、调用方专用、非符号链接、非 `/tmp`、非 tmpfs/ramfs 的空持久目录；
- `COGNIVIUM_OIDC_SOAK_REPORT`：同一持久设备、尚不存在的最终报告路径；
- `COGNIVIUM_OIDC_SOAK_DURATION_SECONDS`：smoke 的显式有限时长，认证时必须不少于 86,400 秒；
- `COGNIVIUM_OIDC_SOAK_CERTIFY=1`：启用 clean tree、精确源码 commit、原生架构和 24 小时硬门禁；
- `COGNIVIUM_OIDC_SOAK_SAMPLE_INTERVAL_MILLIS`：只允许规范范围内取值，不能降低状态探测覆盖；
- `COGNIVIUMD_BIN`：runner 从 Cargo JSON 制品流精确选择且校验普通文件，不接受 PATH 猜测。

认证计划绑定源码 revision/tree、Rust/GCC、目标架构、内核、文件系统、计划参数与证据格式。`certify=1` 拒绝
dirty tree、短时长、交叉编译制品和临时文件系统。smoke 报告固定 `certified=false`；环境变量不能放宽
资源上限、故障语义或状态期望。x86-64 报告不能关闭 ARM64，云虚拟盘也不能关闭物理 HDD 门禁。

## 真实墙钟状态机

刷新仍使用生产最小 30 秒周期、45 秒 stale 窗口和 100 ms～1 秒失败退避，不在测试中缩短产品边界。45 秒
为成功刷新保留 15 秒真实调度/网络余量；初版 32 秒仅比刷新周期多 2 秒，在共享主机首次 smoke 中令一次仍在
执行的健康重验证恰逢 stale 边界而瞬时闭锁，不能作为无故障稳定期的可靠判据。每轮按
以下阶段执行，token 在 harness 内按当前墙钟持续重新签发，私钥只驻留内存：

1. `bootstrap`：正常 IdP 完成首次 discovery/JWKS，授权与 readiness 为 200、liveness 为 200；
2. `conditional`：等待真实定时器产生 discovery/JWKS 304，授权持续成功，缓存语义代次不增加；
3. `outage_fresh`：关闭 IdP；在最后有效窗口内授权仍为 200，cache 字节和 generation 不变；
4. `outage_stale`：越过真实 stale 边界后授权与 readiness 必须为 503，liveness 必须保持 200；
5. `failed_closed_hold`：保持故障至少两个最大退避周期，持续证明无旧 key 放行、无 cache 写入和无请求风暴；
6. `restart_stale`：定期在 IdP 仍不可用且 cache 已陈旧时 TERM 并重启 daemon；新进程必须从 cache 判断陈旧、
   保持 503/200 的 readiness/liveness 分离，不能因进程重启复活旧授权；
7. `recovery`：恢复同一 IdP，完整校验成功后同一当前 key 的请求恢复 200，指标严格单调且只发布已验证快照；
8. `key_overlap` / `key_retired`：按冻结周期加入新 key、验证双 key，再移除旧 key；新 key 200、旧 key 401，
   unknown `kid` 不触发额外 fetch。换钥阶段失败不得跳到下一轮。

首轮必须覆盖全部阶段；后续轮重复故障闭锁与恢复，至少每四轮覆盖一次完整换钥，每小时至少一次 stale 状态下
daemon 重启。每轮条件重验证必须观察 discovery/JWKS 304、refresh success 和 cache publication 计数相对本轮
基线同时增加，不能复用历史非零值，也不能在 fetch 已结束但持久发布仍在执行时提前切入故障阶段。
除首轮强制重启外，进程保留至少一小时的连续观测窗口，防止高频重启掩盖单进程资源漂移。认证结束只能位于
成功恢复后的稳定边界，不能把未完成轮次截掉后判定通过。

### 陈旧 cache 启动语义

首次真实 smoke 证明现有 daemon 在“cache 完整但已陈旧、IdP 不可用”时尝试同步刷新并直接退出，无法满足上面的
`restart_stale`。产品修复必须保持窄边界：

- 只有双槽 cache 已通过 seal/链、policy epoch/digest、Discovery/JWKS、算法和 semantic digest 全量验证，且
  系统墙钟没有回拨时，才可用其中公钥构造一个**不可用** authorizer；
- controller 必须在监听器发布前标记 unavailable；陈旧 key 从未获得请求租约，启动后授权/readiness 为 503、
  liveness 为 200，并立即在既有后台循环重试远端；
- 成功完整 refresh 后才原子恢复同一 snapshot 或激活新 generation，不得因启动或读取陈旧 cache 改写
  `validated_at`、cache sequence、semantic digest 或 freshness；
- cache 缺失、损坏、未知成员、策略不匹配/回退、材料不合法或墙钟回拨仍拒绝启动，不能退到匿名/静态授权；
- OIDC cache crate 只返回显式的 stale/unavailable 类型，不能把“忽略 freshness 的普通 restore”暴露为易误用
  API；daemon 的 unavailable 标记、metrics 初值和后台重试必须有确定性单元测试与真实进程 E2E。

## 时间、请求与安全不变量

每个 sample 同时记录 `Instant` 相对纳秒、UTC 秒和 Linux uptime。相邻单调采样不得倒退；墙钟回拨、墙钟与
单调时间偏差超过 5 秒、采样空洞超过计划上限或宿主 suspend 迹象都会使认证失败。长稳必须真实等待，禁止
Tokio pause/advance、修改系统时间或按循环次数推导持续时长。

阶段断言使用允许集合而不是“最终碰到一次成功”：

- 正常阶段授权/readiness/liveness 只能为 200；未知 key 只能为 401；
- 陈旧故障阶段授权/readiness 只能为 503，而 liveness 只能为 200；连接错误、超时、意外 2xx/4xx/5xx
  均单独计数并立即失败；
- 每个请求 hard timeout 3 秒，所有成功探针延迟 P99 不超过 2 秒；
- discovery/JWKS、refresh、failure、304、publication 与 semantic-change 指标跨重启形成带进程身份的分段
  单调序列；只允许在完整成功 refresh 后 publication，304 不得增加 semantic change；
- IdP 请求数受阶段持续时间和冻结退避参数推导出的上界约束，并保留安全余量；unknown key 探针的前后请求
  计数必须相等；
- 故障开始时固定 cache 成员清单、大小和 BLAKE3，整个 fresh/stale/hold/restart 阶段必须逐字节不变。

日志、报告和诊断在写盘前扫描 token、测试私钥 marker、authorization header、issuer 全值、绝对工作目录和
环境中的凭证形态；发现任一内容即失败并且不发布成功报告。失败日志读取上限 2 MiB，最终证据只保留脱敏摘要。

## 资源门禁

每秒从 daemon 的 `/proc/<pid>` 读取一次 `status`、`stat`、`io`、`fd` 和进程启动 tick，并在重启后建立新
process segment。解析使用 checked arithmetic，PID 重用或字段缺失失败关闭。冻结硬上限如下：

- 单进程 HWM 不超过 2 GiB；同一稳定段 RSS 峰值相对暖机基线不超过 128 MiB，末值不超过基线 32 MiB；
- FD 峰值不超过基线 32，稳定末值不超过基线 4；线程峰值不超过基线 8，稳定末值不超过基线 2；
- daemon CPU 总量除有效单调时长不超过单核 10%，计数回退只允许发生于已记录的进程重启；
- `/proc/io` 计数单调，故障闭锁期间 cache 目录不得写；最终数据、cache、日志和证据字节不得超过计划上限；
- 每轮资源基线、峰值、末值与线性斜率均进入报告。连续进程段至少 30 分钟时，排除前 5 分钟暖机后执行最小
  二乘趋势判定，正向斜率不得超过 8 MiB/小时；样本不足必须显式记录 `insufficient_duration`，不能伪装为通过。

smoke 使用相同资源采集和硬上限，但样本不足时把趋势判定标记为 `insufficient_duration`，不能据此关闭长稳漂移。

## 持久证据和中断语义

认证根固定为：

```text
PLAN.json
segments/00000000000000000000.json
segments/00000000000000000001.json
logs/daemon-000000.log
report/FINAL.json
```

计划通过 create-new、file sync 和 directory sync 发布。结束聚合前必须重新有界读取 `PLAN.json`、拒绝未知字段
并复核其字节摘要和全部冻结字段；certification 测试进程还会独立复核当前 Git revision/tree/clean 状态、Rust
1.98.1、GCC 14.2.0 及编译器原生目标，不能只信任 runner 环境。sample 以最多 60 个一批写入有界 segment；每段绑定
format、run id、序号、前段 BLAKE3、计划摘要、阶段转移、请求直方图、指标、资源首末峰值、cache 摘要和 payload
摘要。staging 完整回读后以 no-replace 方式安装并同步目录。聚合器按序有界读取，拒绝 gap、fork、重复、尾随、
unknown format、摘要不符、非规范字段和目录未知成员；最终报告只能写到不存在的新路径。

私有签名种子绝不持久化。因此 harness 崩溃、宿主重启或被取消后，已同步 segment 只作为失败诊断，整次 run
固定为 `incomplete`，不得从中点续跑或与下一次拼接成 24 小时证书。受控 daemon 重启属于状态机事件，不中断
harness。这个选择避免为了可恢复测试而创建新的长期私钥秘密，同时比静默丢弃中断历史更可审计。

## 实施与回归顺序

1. 先合入本 ADR 与需求矩阵，状态保持 Designed；
2. 抽取仅测试使用的 TLS IdP、daemon 和私有文件 helper，原 OIDC E2E 定向回归必须通过；
3. 实现 plan、状态机、探针与 `/proc` 资源采集，完成短 smoke 的正反状态转移；
4. 实现不可变 segment、摘要链、只读聚合、损坏/中断/秘密扫描负例；
5. 实现 production runner、clean/持久介质/工具链/架构准入和 ARM64 交叉编译门禁；
6. 在低负载原生 x86-64 先执行 3～5 分钟 smoke；harness 稳定后才启动 24 小时认证；
7. x86-64 通过不能代替原生 ARM64 24 小时运行。完整 L3、物理 HDD 与其他长期认证仍独立开放。

小改动只运行所属模块和原 OIDC E2E；完成状态机/证据/runner 一个完整范围后再运行 strict Clippy、架构、正式
文档和固定 GCC ARM64 workspace 交叉门禁。24 小时认证不在每次代码修改后重复，必须绑定冻结 clean commit。

## 当前实现与验证状态

实现已经交付独立 production runner、冻结计划、十阶段状态机、真实 TLS IdP、真实 daemon 重启、`/proc`
资源观测及线性漂移判定、cache 树摘要、不可变摘要链 segment、失败 checkpoint、秘密扫描和只读最终聚合。
首轮强制 stale restart/换钥，后续最多每小时重启、每四轮换钥，使功能覆盖与长进程观测兼得。runner 对一次
Cargo JSON 制品流同时选择 daemon 与集成测试，避免两次 production feature 图构建引起的无效重编译。

最终 120 秒 x86-64 持久盘 clean-commit smoke 完成 1 个全周期、3 个 segment、129 个 sample，十阶段均有样本；
授权、readiness、liveness 的 P99 分别为 1.0793、0.4042、0.2919 毫秒，两个 daemon 进程段的 FD/线程均无
异常增长。报告绑定 clean `e3b0f164`，但 smoke 不可升级，因此固定为 `certified=false`；它只证明 harness、
生产行为修复和短时资源门禁，不关闭 24 小时或 ARM64 缺口。摘要和边界见
[验证记录](../OIDC_WALL_CLOCK_SOAK_VERIFICATION.md)。

开发 smoke 先后识别了四个问题：32 秒 stale 窗口缺少真实调度余量；陈旧且完整的 cache 在上游不可用时令
daemon 启动退出；0700 私有根下的数据库普通子文件被误判为必须逐文件 0600；只等待 304 fetch 指标会早于慢盘
上的 cache fsync/发布完成。前者通过冻结 45 秒窗口修正测试设计；第二项按“已验证 cache 仅构造 unavailable
authorizer”修复生产语义；第三项仍要求根目录私有且拒绝所有符号链接/特殊文件，同时按 Unix 目录遍历隔离
语义接受根内普通文件；第四项改为同时等待 refresh success/cache publication 相对基线增长。每一项均有测试或
真实失败证据覆盖。

## 完成判据

- harness 正反单元测试、原 OIDC production E2E、短时持久盘 smoke 和秘密扫描全部通过；
- smoke 确实覆盖 304、fresh outage、stale 503、failed-closed hold、stale restart、recovery 和 key retirement；
- clean commit 的原生 x86-64 真实 24 小时报告完成且所有功能、时间、资源、缓存和请求放大门禁通过；
- 原生 ARM64 另有同标准 24 小时报告后，才关闭双原生长稳缺口；
- 任一未运行、被中断、非持久介质、虚拟时间、dirty tree、cross-only 或证据链不完整结果保持开放。


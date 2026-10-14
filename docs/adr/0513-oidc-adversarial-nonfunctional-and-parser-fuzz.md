# ADR-0513：OIDC 持续失败资源门禁与真实解析器 Fuzz

- 日期：2026-10-14；状态：Partially implemented / deterministic and local clean gates passed
- 承接：ADR-0512、ADR-0338
- 范围：失败刷新资源上限、退避虚拟长稳、静态 trust 热路径对照、OIDC 解析器 ASan fuzz 与 Miri
- 不改变：OIDC 配置/缓存格式、授权语义、请求协议、生产工具链、网络信任边界或默认运行参数

## 问题与结论

ADR-0512 已关闭真实 TLS 生命周期、传输拒绝矩阵和 32 issuer 成功轮次最大配置门禁，但还不能由此
推导出持续失败时不会产生任务、CPU、RSS、FD、网络请求或 cache 代次放大。固定负例也不能替代对
配置、Discovery、JWKS 和双槽 cache 解码器的覆盖引导 fuzz。

本批不新增完整身份服务、客户端认证框架或生产依赖。继续使用现有 safe Rust 模块及默认关闭的窄
`fuzzing` feature；fuzz target 必须调用生产解析函数，禁止复制一份宽松解析器。性能测试比较的是两种
来源最终进入同一个 `TrustSnapshot::verify_at` 的热路径，不把远程刷新耗时混入请求验签，也不以
微基准冒充公网 TLS SLA。

## 模块与依赖边界

1. `cognivium-oidc-jwks::fuzzing`只在`fuzzing` feature启用时公开`#[doc(hidden)]`入口；普通制品不包含
   该 API，workspace `--all-features`必须持续编译它。
2. harness 只组合现有`OidcConfig::from_json`、`validate_discovery`、JWKS composition和`CacheRecord`
   解码。为 cache fuzz 只把解码函数放宽为 crate 内可见，不公开新的生产 API。
3. `fuzz/`继续是独立锁文件 workspace；新增 OIDC target 和人工可审计 seed corpus，不把生成 corpus、
   artifact 或二进制写回提交目录。
4. coverage campaign 的工具链身份、持久路径验证、ASan/LSan、进程树 RSS、coverage counters、语料
   摘要和零 artifact 由共通 runner 承担；MCP 与 authorization wrapper 只声明 target 集及报告名称，
   不复制进程监督和报告算法。
5. nightly 只用于 sanitizer instrumentation 与 Miri。产品、workspace、发布制品和 ARM64 交叉合同
   保持 Rust 1.98.1；原生 C/C++ 构建继续固定`/usr/local/gcc-14.2.0`。

所有新增 Rust、shell 和 Python 文件继续受 3,000 行门禁约束。任何公共脚本抽取必须先证明原 MCP
target 的命令、限制、报告字段和失败语义没有回退。

## 持续失败与退避门禁

测试使用 production profile、Linux current-thread Tokio runtime 和项目`target/`持久目录：

1. 先让 32 issuer 完成一次有效刷新并耐久发布；记录两个槽文件摘要、sequence、generation、semantic
   digest、RSS、FD 和当前线程 schedstat。
2. fetcher 随后在一次异步让出后稳定返回脱敏网络错误。执行 10,000 个失败 round；每轮都必须返回
   固定错误分类，不得返回部分 candidate、不得调用 publish，也不得改变任何槽字节、sequence、
   generation 或最后良好 snapshot。
3. 每轮发起的 fetch 数必须在`[1, issuer_count]`内，总并发不得超过配置的8；另用受控阻塞闸证明
   32 issuer 饱和时峰值能够达到且不越过8，避免“测试没有形成并发”造成假通过。
4. 保存 round P50/P95/P99、总 wall、current-thread CPU/run-delay、峰值 RSS 和前后 FD。P99硬上限2秒、
   总线程 CPU上限60秒、RSS增量上限96 MiB、FD结束值不超过基线2个；超过即失败，不能以共享主机
   忙碌解释为通过。
5. 用虚拟单调时间反复调用真实`RefreshBackoff`与`FreshnessWindow`，覆盖指数区、最大退避区、抖动
   两端和最后一次 stale 截断。默认一小时陈旧窗口不得生成超过128次调度，到达边界必须返回`None`；
   该测试不真实 sleep，也不把虚拟时间冒充24小时进程长稳。

测试目录必须是绝对非`/tmp`、非`/dev/shm`持久路径。失败 round 不产生磁盘写入；首次成功发布仍走
完整 staging、file sync、readback、rename 和 directory sync。

## 静态 trust 热路径配对对照

同一随机 Ed25519 公钥、同一 issuer policy、同一有效 capability token 构造两个快照：一个直接解析
静态 trust JSON，一个由 OIDC JWKS composition 产生。先逐字段验证两者授权结果等价，再执行30对
交替 AB/BA 样本；每臂每样本使用相同操作数，分别记录 wall 与 Linux current-thread schedstat。

报告必须包含原始样本、P50/P95/P99和 paired bootstrap 95%区间。OIDC 来源快照相对静态快照的 wall
P95比不得超过1.20，paired mean change 的95%上界不得超过15%；任一臂出现失败、零CPU分辨率或结果
差异都使门禁失败。由于两者最终共享同一 verifier，超过阈值应视为夹具偏差或意外热路径分叉，不能
通过放宽阈值解决。

## 覆盖引导 Fuzz 与 Miri

新增两个 OIDC target：

- `oidc-config-discovery`：原始字节进入生产严格配置解析；同一输入又在固定有效本地 policy 下进入
  Discovery验证，覆盖重复键、深度/节点、URL规范化、origin和精确URI绑定。
- `oidc-jwks-cache`：原始字节分别进入真实JWKS composition与cache record解码，覆盖算法/key形状、
  canonical base64url、总字节、重复issuer、单调字段和seal校验。

target 只接受最大1 MiB输入，单case deadline 5秒、RSS 2 GiB。提交 corpus 至少包含空/标量、重复键、
有效最小配置/Discovery/JWKS/cache、边界少一/正好/多一的代表样本；包含私钥的样本只使用明显测试
marker且不得出现在报告或日志。发现 crash、timeout、OOM、sanitizer报告或artifact时，先最小化并
晋升为稳定非fuzz回归，修复后才可继续认证。

本机先执行每target 1,000次 smoke，再在干净提交上执行有限 campaign；有限次数只证明 harness、
sanitizer和证据闭环。独立每周 workflow 在原生 x86-64 与 ARM64 runner 上启用 ASan+LSan并持续累积，
只有实际成功记录才能关闭对应原生/长期门禁。

Miri只运行不触发网络、文件系统或加密汇编的纯解析/退避测试。若当前 crate 因传输或密码后端不能在
Miri解释器链接，不得用跳过记通过；应先把 provider-neutral纯内核按现有模块边界抽成无网络 crate，
或将结论保持开放。Miri不替代ASan/LSan、fuzz、原生双架构或真实进程长稳。

## 实施与回归顺序

严格按以下顺序推进：

1. 本 ADR 与需求矩阵先合入；
2. 失败 round、虚拟退避和静态 trust 配对门禁，定向 production profile执行；
3. 默认关闭 fuzz入口、两个target、seed corpus和共通runner；先稳定编译/Clippy，再跑本机有限ASan；
4. Miri可执行性验证及必要的provider-neutral边界调整；
5. x86-64/ARM64定时workflow、验证报告和矩阵状态更新；
6. 每批只跑受影响crate/脚本；范围稳定后跑架构、正式文档、严格Clippy、production target和规定
   ARM64全workspace交叉。完整workspace L3、SDK/MCP E2E不在每个小改动后重复执行。

## 完成判据与开放边界

本 ADR 只有在确定性失败门禁、配对性能、本机有限ASan、可执行Miri范围和定时双原生workflow均有
真实证据后才能标记 implemented。单次有限fuzz不关闭长期campaign；ARM64交叉编译不替代ARM64原生
sanitizer；虚拟退避不替代24小时/7天daemon运行。入站TLS/mTLS、KMS/HSM、外部不可变审计、WORM、
break-glass、完整L3和全产品production certification继续保持开放。

## 当前实施结果

已完成第二阶段。测试共通support统一32 issuer配置、持久目录、响应、RSS/FD和percentile工具；三项
非功能测试标记为显式ignored，只由production-profile脚本执行，不增加普通L1/L2回归耗时。

10,000失败round实测160,000次fetch、峰值并发8、P99 67微秒、current-thread CPU 0.435秒、RSS增量
77,824字节且FD释放；cache文件摘要、sequence、generation与semantic digest全程不变。一小时虚拟
退避为65次并精确截断。该门禁初次发现错误分支返回前没有drain已abort任务，最后仍有8个active
future；`RefreshCoordinator`现显式abort并drain后才返回，同一门禁复测通过。

静态trust与OIDC composition的30对AB/BA中，wall P95比为0.9764，paired wall/CPU 95%上界分别为
+0.3343%/+0.0254%。外部fetch SPI新增固定脱敏`transport_unavailable`错误入口。

配置/Discovery/JWKS/cache的第三至第五阶段执行基础也已实现。`cognivium-oidc-jwks`新增默认关闭的
窄`fuzzing` feature，两个
target直接复用生产配置、Discovery、JWKS composition和sealed cache解码；提交语料包含有效/无效、
重复键、私钥拒绝marker及128字节`kid`边界的少一/正好/多一。共通runner现在由MCP与authorization
wrapper声明target集合，原MCP入口复测2,000次通过、零artifact，证明抽取没有改变旧入口失败语义。

本机先以ASan、每target 1,000次完成dirty smoke；随后在干净实现提交`ee9e049a`上每target执行
100,000次，总计300,000次且零artifact。三个target分别达到1,287/2,542/2,240 coverage edges、
3,668/5,543/4,839 features，进程树峰值RSS为308,272/434,460/493,052 KiB，均未触及2 GiB上限。
原始报告为[2026-10-14-authorization-parser-fuzz-x86-64.json](../performance-reports/2026-10-14-authorization-parser-fuzz-x86-64.json)，
SHA-256 `6b11572413f87ba9f5b9207766aeaf8f0f0bb7199797602b17ad8e1d8078d0d1`。该环境的ptrace策略令
LSan启动失败，因此报告明确`leak_detection=false`，不能计作LSan认证。

Miri脚本在同一干净提交、独立持久目录和严格provenance/alignment下完成1项生产解析harness与2项
freshness/backoff测试，均通过；[报告](../evidence/oidc-miri-ee9e049a.json)确认clean tree，SHA-256为
`53e9e6f88768a6bc13559ec54f2adc41f20814bc05fac0910004d1176f857ca7`。脚本把XDG、ccache、target
隔离到执行root，不再误写只读`/root/.ccache`，并只输出小型JSON证据而不上传整个Miri sysroot。

每周x86-64/ARM64原生workflow已接线：两侧均核验native host、钉住Rust
`nightly-2026-09-04`、cargo-fuzz和
GCC 14.2.0，执行Miri及每target 10,000,000次ASan+LSan并上传成功/失败证据。workflow尚无实际成功
run，因此LSan、双原生和长期门禁仍开放，本ADR保持Partial。

远程LSan预检实际发现`nightly-2026-09-03`对应commit `2e2b193f8`，并非既有证据绑定的
`a69a63265`；固定日期已纠正为`nightly-2026-09-04`且继续精确核对完整commit和LLVM，没有通过放宽
身份检查掩盖配置错误。

本机ptrace限制无法执行的LSan已转到低负载原生x86-64云主机：clean提交`4ca0c5ec`通过GCC 14.2.0
隔离容器运行相同三个target各100,000次，总计300,000次、`leak_detection=true`、零sanitizer错误和
零artifact。coverage edges为1,258/2,422/2,196，features为3,581/5,211/4,798，进程树峰值RSS为
617,756/863,032/944,920 KiB，均低于2 GiB限制。报告确认ext4、native x86-64、clean tree且无dirty
override；[原始证据](../performance-reports/2026-10-14-authorization-parser-fuzz-x86-64-lsan.json)
SHA-256为`7b199f3cfd1997ee0cfa96b86827317a6beeff3cf355c1122afca001b30a360e`。该结果关闭x86-64有限
LSan，不替代ARM64 LSan、每target 10,000,000次定时run或长期campaign。

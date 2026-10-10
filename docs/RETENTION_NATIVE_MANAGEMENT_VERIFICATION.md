# Go/Java管理写与单次传输专项验证

日期2026-10-10。ADR0443先行da1dfe83，再实施998f3ba3；实际L2发现原Java401
回归后，先按1621e1e0/ADR0444重新设计，再以ae422190实现模块化传输。
7b78ad47先补TLS取消设计，cbb5b79a取得真实反例，65e17d93最终修复并受测。
本单元L1/L2专项通过，未合主线、未发布，execution_ready=false。

## 实现与边界

Go/Java显式register/build/fail均接入原HTTP协调器，固定路由/权限/原key。
build nil/null使用有限默认，其余请求必须完整有效；Go uint64、Java
BigInteger保留完整u64，九预算字段不混用浮点。原options字符串有界语法
验证而不重新编码；成功收据闭合/2048B、网络响应4096B及更小config仍生效。
原状态/commit/trace保留，独立version1物理失败进展不替换原API错误。
用法见[管理写指南](RETENTION_MANAGEMENT_CLIENT.md)。共享fixture未改变。

Go共通sender清除GetBody，关闭有body写在不确定结果后的底层重发；exact
JSON入口先验证转义Unicode，不能把孤立surrogate替换成U+FFFD后误判合法。
Java新增HttpTransport SPI、不可变request/response、独立HTTP1 framing/
deadline/socket模块；默认标准Socket/JSSE直连，系统信任根/HTTPS主机名/
TLS1.2+、有界idle复用，单次交换，无自动认证/重定向/重发。
原401/407正文保持；绝对deadline覆盖DNS/connect/TLS/阻塞write/慢流。
超时与close先终止原raw TCP，避免TLS provider关闭锁阻断watchdog。
不改变Rust生产逻辑、WAL/存储格式、服务端预算/默认并发或生命周期状态机。

固定8KiB输入buffer允许有界read-ahead，body帽不是物理socket零消费证明。
header/trailer 32KiB、行8KiB、chunk framing 1MiB独立有界；不支持HTTP2、
自动代理/压缩解码。自定义SPI须遵守期限/帽/单次合同，Client复核原业务
协议，但不能强制中断任意不遵守合同的插件。全部源文件仍低于3000行。

## 冻结候选与原终态

证据均在本分支target/verification；每轮保留HEAD/源/runner/工具SHA、
实际Go程序/Java class归档、原命令、stdout/stderr、容量保护及终态。
运行时冻结tracked文件，没有观察超时后重启同handle或挑选绿色结果。

| 目录后缀（前缀adr-） | 候选/身份 | 实际终态与结论 |
|---|---|---|
| 0443.baseline.gwgp8AWx | da1dfe83 | handle70527 exit1；cgo缓存权限失败，未冒充surface反例 |
| 0443.baseline-resume.3CmicqOL | c4541589 | handle77697 exit1；指定原GCC/本机审批后真实旧Go surface/Unicode与Java surface失败 |
| 0443.transport-baseline.aLWcP55F | runner998f3ba3；旧生产源码c4541589 | handle75324 exit1；实际Go消费POST后writes=2且error=nil，实际旧Java也writes=2；旧程序单独编译/归档绑定 |
| 0443.l1.FnGiFf9y | 9513cd8e | handle27383 exit0；新Go/Java管理与断连L1通过，不覆盖当时原401 |
| 0443.l2.tvvZ2Brg | 7dd6613f | handle16030 exit1；Go100叶/vet/race通过，Java原401 HttpRetryException，后续阶段未执行 |
| 0444.regression.zAk0uhrA | ae422190 | handle72369 exit0；新传输关闭原401与实际断连反例 |
| 0444.contracts.sLI3NX5E | b46399ca | handle4141 exit1；测试误把原ingest路由写成/v1/ingest，生产路由未改 |
| 0444.contract-resume.gxWbz2fs | 6bb8ff74 | handle91622 exit1；测试继承field遮蔽局部counter，保留失败 |
| 0444.contract-batch.PY8Ry1ys | 277729ae | handle36487 exit0；只修夹具后SPI13/framing53/socket11/隔离TLS3通过 |
| 0444.l2.oZJ29mYD | 00b29806 | handle64537 exit0，01:30:42 UTC；原Java/实际三进程/strict/default/static/原cross通过，但未覆盖TLS阻塞写取消 |
| 0444.abort-baseline.ZB1PAv1t | cbb5b79a新增测试，复用00b实际旧classes | handle88859 exit1；raw未关闭/wrapper关闭1次；实际可信TLS阻塞write未按原deadline退出，两反例均失败 |
| 0444.abort-validation.mP85p6hz | 65e17d93 | handle58700 exit0，01:39:07 UTC；底层TCP修复及相关Java、三实际进程/静态全部通过 |

旧Java固定长度streaming虽然关闭重发却丢失401，未伪造UNAUTHORIZED正文、
放宽旧断言、提高期限或全局修改JVM配置。TLS阻塞写实际记录
sun.nio.ch.NioSocketImpl.implWrite栈；测试服务端1.2秒释放仅为失败收尾。
最终同一200ms调用期限及时返回TIMEOUT，原失败不是由服务端收尾变成成功。

## 有效计数与组合路径

| 范围 | 不同有效用例 | 身份与计数规则 |
|---|---:|---|
| Go所有合同 | 100 | 7dd源码/实际test程序；28新增、72原相关；race重复不叠加 |
| Java原Retention读取 | 89 | 最终65e classes |
| Java管理写 | 120 | 119具名行为+1实际公共surface检查，不重复算单独surface main |
| Java消费POST断连 | 1 | 实际HttpServer，不是fake IOException |
| Java SPI/framing/socket | 77 | 13/53/11；一万次固定seed突变属于1项smoke，不冒充一万条或完整fuzz认证 |
| Java raw取消所有权 | 3 | 到期/显式取消/完成后不误关复用socket |
| Java TLS | 4 | 真实可信证书、可信但错hostname、不可信证书、复用TLS阻塞write |
| 实际daemon进程 | 3 | 新Go/Java管理写、原Go/Java读取、新Java core持久读回 |

合计397不同有效用例（235新增、162相关）。原Java ClientContractTest main
也通过，未臆造其内部用例数加到397；Go旧live1跳过不计。L1/L2/补验、race、
TLS脚本重复不累计。Java完整严格--release8/-Xlint:all/-Werror编译通过，
最终84个实际class全部major52，不冒充Java8原生runtime成功。

管理进程真实Go创建gen1/commit2..4，Java创建gen2/commit5..7；metadata1
物理失败带独立进展，原read-only/tenant-manager拒绝403，真实subject/action
audit齐全。即时/TERM重开同key取回原Building/Ready/Failed收据；Failed后
重放原Ready而非当前Failed状态。最后离线verify、head7通过。
原读取进程仍验证目录分页/精确get/health和重启后旧cursor409。
新core适配器直接调用未改ClientE2eTest：Resource幂等/读回、Memory联合检索、
Outbox/ack、wrong-token401；TERM后读回原资源/Memory/Outbox并离线verify。
全部是本机实际Go/Java独立进程→原daemon，不是mock或云端替代。

## 复用、工具链与实际产物

最后一轮执行前证明Go源自7dd未变、Rust/fixture/Cargo/工具链/.cargo自00b
未变；SHA复核原实际Go/Engine/daemon后，只重建Java和重跑受影响消费者。
没有为纯Java修复重跑Go100/race/vet、Rust编译/strict/cross或全SDK。
00b的root all/default strict、原check-arm64-cross.sh结果仍绑定原Rust源码；
最后补验fmt/架构/正式文档/两个Java脚本语法通过。
完整check-client-sdk.sh已接新Java合同/TLS入口，本轮未执行全五SDK入口，
不宣称新的L3已通过。新TLS共通脚本实际运行，其独立证据为
target/client-sdk/tls.GtH8C8Xz，四JVM正负结果/证书/原类与命令SHA保留。

| 实际程序/归档 | SHA256 |
|---|---|
| Go write live | 708437d1eaeaf9c5a16b0aba840acc93707ea012a9a82ed9215ad86d76d35f63 |
| Go read live | 8452e0f7d98f28442a4150f2b6410bb450380c6961115dbd7409110e744f9c0f |
| 最终Java classes归档 | a989981eb60bf1a9211fd03b27a41fa3bdeb9c98c7c603cb223d64eb67b194f2 |
| 00b Cargo JSON唯一Engine test | de0125ac9d05fe9eb8e8fd8f63e389ea9ae450289423794f4e8923dabfac7c86 |
| 原生产源码未变daemon | f725d71bff11208934cb4be7724b5c80f950cd7beb21ca1505927da37b1f36f4 |

实际Engine以00b Cargo JSON绑定，gzip归档；daemon沿用0441 Cargo JSON及
已归档实际SHA，不以路径/mtime/旧源码碰巧成功替代。最终Java每class SHA、
java/javac实际工具SHA和完整源文件清单保留；证书仅测试、信任配置仅隔离JVM。

00b Rust编译阶段53.043秒（Cargo52.76秒）；最后Java编译2.043秒，真实
管理/读取/core guard阶段3.037/1.046/1.040秒。含容量guard观察，非数据库
latency/性能样本；审批等待不记编译或用例执行。原TLS失败及之前所有失败
保留，只补受影响范围，不从全产品链起点重复。

环境Rust1.98.1、Go1.24.2、OpenJDK17.0.16、GCC/usr/local/gcc-14.2.0及
原/base-devp/rust-builder-linux-musl-14.2.0；jobs2/incremental0/8GiB保护、
持久ext4 TMPDIR。未专门清盘/上云/变main用户.gitignore，其SHA仍
0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。

## 剩余生产门禁

本机Go不是最低Go1.22、class52不是Java8实际运行，cross不是原生ARM64；
共享Virtual Disk不是物理HDD。新传输的长期并发/资源、DNS饱和、完整fuzz/
独立安全/TLS性能矩阵与原生最低运行时仍开放，不从小型smoke宣称已认证。
Go当前反例/修复证明的是有body不确定写；标准库无body安全读取内部重试
行为尚未做独立反例审计，不能把本专项扩大为底层所有调用无重试的证明。
activate/rollback/catch-up/reclaim/scrub、长稳窗口预检/历史间歇根因、稳定
生命周期组合L3/production/全SDK及原双原生/互换/HDD/模型质量/RSS/P99/
30对/故障/24h/7d/30d长稳等仍按需求矩阵完成。无产品期限/帽/默认并发或
命名样本数放宽；三项管理写不是完整控制面或全产品生产就绪。

# Retention Rust SDK/MCP管理写专项验证

- 日期2026-10-09；先行设计18f7e859，真实旧工具反例aa3c3ac3
- 产品实施ae3f2362；进程/边界测试93a159a8；最终受测e1309cd4
- 本单元L1/L2/strict/static/原cross通过；完整产品execution_ready=false
- feat/retention-runtime-spi，未合主线/未发布；原始生产范围不缩减

## 设计、实现与影响

[ADR-0441](adr/0441-retention-client-management.md)先规定五语言共同管理合同，
本单元先落实Rust和MCP；后续其他语言不能算作已实现。共享新fixture
sdk/contract/v1-retention-write.json用于整数、收据、错误进展的共同oracle。
真实stdio调用已显式开放的新register工具，旧Server实际拒绝，原期望失败。

Rust新retention_write及endpoint/progress子模块复用纯control DTO，固定POST、
显式key/仅一次调用、传输前静态验证、RawValue options保真、4096B上游/2048B
成功收据帽及更小配置优先。原ServerError保留，进展独立有界解析。
MCP增加三项默认off工具，canonical decimal u64、closed schema、真实上游
授权、原options_json字符串、仅known progress脱敏输出。共同decimal/schema
从旧read提取复用；共通错误分支补完整结果限额，旧工具也有超帽反例验证。
不改HTTP/Engine/WAL、格式/算法、原timeout、cap/并发/EOF或命名样本数量。
新生产模块140/170/61行，实际E2E278行；api.rs仍2887行，架构门禁通过。

## 冻结证据与全部终态

根目录均为本分支target/verification；冻结HEAD/tracked源码/runner，保存
Cargo JSON绑定实际程序、SHA、实际gzip、inventory、命令/stdout/stderr和终态。
观察同handle不因等待超时重启；运行中无候选漂移、清盘、删除证据或上云。

| 候选 / 证据根 | handle / UTC终态 | 实际结果 |
|---|---|---|
| aa3c3ac3 / adr-0441.baseline.inNm1aB1 | 89684 / 13:56:54 exit101 | 构建成功，实际旧MCP新工具未开放反例失败 |
| ae3f2362 / adr-0441.iteration.uKEeicaE | 14574 / 14:07:08 exit101 | MCP新9项中8通过；超长options先触发64KiB夹具帧帽，非字段错误 |
| 93a159a8 / adr-0441.fix.YflsLczl | 32732 / 14:15:13 exit0 | 原失败/新增CLI原4MiB帧内字段上限精确通过，Client新9项通过 |
| 同93a159a8 / adr-0441.l2.LHjNVXyK | 92327 / 14:17:01 exit101 | 前组件通过；HTTP6项本地bind被沙箱EPERM拒绝 |
| 同93a159a8 / adr-0441.continue.rlWrtbEa | 28464 / 14:19:07 exit101 | 授权本机回环后复用原程序，余组件通过；Client测试初始化写法strict失败 |
| e1309cd4 / adr-0441.validation.8qo3Fr0D | 45413 / 14:25:10 exit0 | 仅测试等价初始化修正；新Client9精确补验、strict、实际读/写E2E及static/原cross通过 |

64KiB帧合同没有放宽：原非法输入用例保留在原帽内，超长options独立从CLI
解析现有4MiB默认值再验证字段上限。沙箱失败不覆盖，续跑先校验相同源码/
程序；strict修正只改一个测试的Default后赋值为等价struct初始化，不改生产。
原组件成功结果保留原93a159a8身份，新测试/真实组合绑定e1309cd4；不声称
这是同一HEAD一次完整workspace链，不重复已经不受影响的完整组件。

## 实际去重覆盖

| 范围 | 有效通过 | 说明 |
|---|---:|---|
| Rust Client组件 | 34 | lib6、golden1、实际HTTP6、旧Retention读9、新写9、Transport SPI3 |
| MCP组件 | 48 | lib19、旧Retention读7、新写10、stdio12 |
| 实际SDK/MCP进程→daemon写 | 1 | 新增；独立真实系统与tenant权限、两代交叉组合/进展/审计/重启 |
| 实际SDK/MCP进程→daemon读 | 1 | 原读取链路及重启旧cursor拒绝 |

共84不同用例：20新增、64相关；L1重复项和strict后的Client9不再次相加。
live_service_contract虽打印passed，实际因未设置服务地址直接return，明确不算
有效覆盖；production_process_rss_and_stdio_throughput_gate实际ignored，也不算。
0测试binary不计成功，root编译/strict/cross不计行为执行。

新增合同覆盖：精确u64MAX/固定路由/原状态/闭合收据、无效零/负/小数/溢出/
未知/key/limits/options发网前拒绝、原options空白/整数/重复字段保留、仅收紧
timeout、响应/请求帽、恶意收据、传输未知结果只发一次、合法/无/非法进展
保留原错误。MCP默认关闭、schema/annotation、十进制拒绝、progress脱敏、
新/旧错误完整结果帽；原取消/EOF/突发/复杂帧/非读客户端门禁保留。

实际新E2E4.13秒：Rust register1→MCP build1→Rust fail1，MCP register2→
Rust build2→MCP fail2；两端各一次真实metadata=1预算失败，观测metadata1且
仍Building，正常后续完成。read-only与非system即使allow manage也403，默认
工具关闭；同身份跨SDK/MCP重放、Failed后原Ready/trace/commit、TERM后重放
不追加提交；原审计真实subject/action共六提交，离线verify最后head7。
旧实际读取E2E2.18秒。普通功能wall不是P99/吞吐量/30对或长期认证。

## 程序、成本与环境

最终Cargo JSON绑定程序（其他组件逐项见原artifacts.sha256）：

| 程序 | SHA-256 |
|---|---|
| Client新写test | e9ae7cd292b1b52150750844e64942d2654c1d23d7b0421fadf31cca277dfc0d |
| Engine lib test | 5803c7e3935153787338a0a06c6a4c6281e5e2fbc9decbce180fb85323a83488 |
| daemon dev/all-features | f725d71bff11208934cb4be7724b5c80f950cd7beb21ca1505927da37b1f36f4 |
| MCP dev/all-features | fbc59f1214853245723ea4882251990374f612c5d01101575dfefec19c20b4c5 |

编译/guard wall分开：真实反例17.31/18.039秒；初L1 6.05/7.038秒；夹具修正
MCP3.60/4.036、Client10.43/11.037秒；L2全组件20.92/21.039秒。strict修正后
Client1.30/2.035秒、组件strict0.95/2.039秒、Engine36.26/37.041秒、两个实际
进程64/65.047秒；root all strict10.72/11.039、default11.33/12.036秒。
实际用例wall独立保存各stdout，capacity采样、审批/等待不冒充程序执行时间。
两次失败后只补原失败/未执行阶段，不重启全产品/无关语言/完整production。

Rust1.98.1/LLVM22.1.8、/usr/local/gcc-14.2.0及原
/base-devp/rust-builder-linux-musl-14.2.0；原check-arm64-cross.sh未改。
jobs2/incremental0/8GiB容量保护、持久ext4 TMPDIR；共享/dev/sdd1 Virtual Disk
不当物理HDD，cross不当原生ARM64。main用户.gitignore SHA保持
0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。

验收后只补说明/README/追踪与报告，L0 diff/正式文档及程序SHA复核；不因
非执行文档重建产品或重复84项。没有新默认性能策略，不宣称本次性能认证通过。

## 后续仍需完成

Python sync/async、TypeScript、Go、Java三项管理helper按共同合同继续实施。
本段为ADR-0441当时状态；2026-10-10 Python sync/async与TypeScript已按
ADR-0442专项交付，见[新验证](RETENTION_LANGUAGE_MANAGEMENT_VERIFICATION.md)，
不追溯计入本报告84项；Go/Java及剩余生命周期仍开放。
activate/rollback/catch-up/reclaim/scrub及原长稳窗口预检、历史间歇根因、
稳定组合L3/production、双原生/格式互换、物理HDD、30对/RSS/P99、断电/
安全/fuzz/长稳仍开放。共享fixture/部分客户端交付不替代完整原始生产目标。

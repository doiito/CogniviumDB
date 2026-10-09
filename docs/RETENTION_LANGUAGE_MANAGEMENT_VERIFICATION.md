# Retention Python/TypeScript管理写专项验证

- 日期2026-10-10；设计117b0c24，基线58d59d1b
- 初始实施87ec519a，真实generation=None边界修复7a358a5e
- TS受测f2747ba4，包README候选6923d193；Python最终受测96977cc4
- 专项L1/L2通过，未合主线/未发布；完整产品execution_ready=false

## 设计与模块

[ADR-0442](adr/0442-retention-python-typescript-management.md)先冻结Python同步/
异步与TypeScript三项管理helper、原options、精确整数、原收据和独立进展合同。
复用ADR-0441的v1-retention-write.json，无新Engine算法、持久格式或依赖。
Python纯retention_write/models/progress供两个Client共享；TS使用相同职责的
独立模块，Client只接线。普通与预编码请求共用原transport准备/限额/错误入口，
没有公开raw bypass。文件204/103行量级，新增进程harness84行，api.rs仍2887行。

三操作固定POST、显式key、仅一次调用、静态错误零网络；注册options对象字符串
保留原空白、浮点、大整数和重复字段，交服务端provider严格校验。Python用int
排除bool，TS资源限额只接受bigint；响应闭合、精确、冻结，4096B上游/2048B成功
帽和较小配置共同生效。build原一小时工作deadline不延长网络timeout。
原ServerError保留，已知version1进展独立有界解析；未知/非法不改原错误。

验收复核先以4f4c7c02补细节设计和六个超大timeout反例，实际均因OverflowError
失败；96977cc4使用共通MAX_TIMEOUT_SECONDS先范围、后finite，六项全部通过。
没有提高期限/资源帽、修改默认并发或命名门禁样本以换取通过。

## 冻结身份与全部终态

下列根均在本分支target/verification。保存HEAD/tracked源码/runner SHA、命令、
stdout/stderr、分阶段wall和terminal。Cargo JSON绑定唯一实际程序并保留gzip/
inventory；TS编译产物SHA及实际归档、解释器SHA与SDK包原件同时保存。
观察超时不重启；审批等待与编译/测试耗时分开，不改写失败或删除证据。

| 候选 / 证据根 | handle / UTC终态（2026-10-09） | 实际结果 |
|---|---|---|
| 117b0c24 / adr-0442.baseline.BJyyb3NN | 18096 / 14:35:12 exit1 | 旧Python公共helper不存在；不是网络反例 |
| 87ec519a / adr-0442.iteration.OmmOkHx8 | 92457 / 14:46:16 exit1 | Python76通过/2失败；None generation错误发网 |
| 7a358a5e / adr-0442.fix.MsMjfKMu | 17687 / 14:49:17 exit0 | 原Python2补验及tsc通过；Node仅file-level输出，不计10项覆盖 |
| 同7a358a5e / adr-0442.l2.st4Vroe0 | 23745 / 19:19:19 exit1 | Python四项lint/fixture写法失败 |
| 017a9d09 / adr-0442.continue.isT44CFV | 70156 / 19:20:51 exit1 | lint/format通过；mypy九处fixture推断失败 |
| 1a692fa7 / adr-0442.typed.FWlsnsAP | 28852 / 23:01:58 exit1 | fixture lint/format通过；mypy两处故意非法构造类型失败 |
| 885a078b / adr-0442.contract.BRKf5qz3 | 28715 / 23:02:58 exit1 | Python188/1跳过、类型/lint通过；TS两处测试lint失败 |
| f2747ba4 / adr-0442.integration.sVUO4b4c | 40776 / 23:04:01 exit1 | TS lint/tsc通过；37列项中32通过/4旧相对路径ENOENT/1跳过 |
| 6923d193 / adr-0442.resume.5cSEdXyu | 68043 / 23:11:11 exit0 | 旧失败4精确补验、全部打包/实际新旧E2E/strict/static/原cross通过 |
| 4f4c7c02 / adr-0442.timeout-baseline.UHMo158l | 同步命令 / 23:12:02 exit1 | 六项巨整数timeout真实OverflowError反例 |
| 96977cc4 / adr-0442.timeout-validation.88ku5qng | 56696 / 23:38:25 exit0 | 六项补验、Python全组件/新包/实际写E2E及static通过 |

typed首次请求中断未启动，确认没有运行handle后才正式运行；不把未启动计作
测试执行。旧TS合同/Memory测试依赖sdk/typescript cwd，补验只修runner，不改
夹具或产品。Node沙箱仅file-level诊断不采信；授权后实际具名10项曾独立通过，
最终全组件32及精确4是正式覆盖依据。未执行阶段只在续跑中补齐，不拼称一条
同HEAD完整workspace链。两个包README在构建前更新，避免更新后包内容漂移。

## 实际去重覆盖

| 范围 | 不同有效用例 | 身份与边界 |
|---|---:|---|
| Python全部组件 | 194 | 96977cc4；新管理84，相关110；另1项live无地址跳过 |
| TypeScript全部组件 | 36 | f2747ba4的32通过加6923d193精确4；新管理10、相关26；另1项live跳过 |
| 三实际客户端写→daemon | 1 | 最终96977cc4组合；sync/async/Node、TERM前后原收据 |
| 三实际客户端读→daemon | 1 | 6923d193；原读取合同/重启旧cursor拒绝；后续写helper修改不影响它 |

共232不同用例，95新增/137相关。L1/补验/第二次实际写E2E不重复相加，ignored
经显式--exact --ignored执行才计；编译/strict/cross、两项live跳过不计行为覆盖。

新边界包含九项构建字段、默认与scratch0、key/generation/类型/timeout/闭合/
provider/options/code零网络，原JSON保真、精确u64MAX、原state/trace/commit/
目标、成功/请求/错误帽、重复/未知/溢出拒绝、missing/valid/invalid/version2
进展与原错误保留、取消/close/超时不重试、TS await前wire快照。

真实写E2E最终4.01秒：Python sync第1代commit2..4、async第2代5..7、TS第3代
8..10。各客户端read-only与非system管理身份403；metadata=1各触发一次物理
失败且独立进展metadata1，正常后续build成功。Failed后及TERM后重放原
Building/Ready/Failed收据，trace/commit不变且replay=true；审计九提交真实
python-ts-manager subject/action，离线重开verify最终head10。旧读取E2E1.10秒。
这些是功能用例wall，不是吞吐量/P99/30对或长期认证。

## 程序、包与验证调度

| 实际程序/最终包 | SHA-256 |
|---|---|
| Engine lib test（6923d193编译） | 5c2f89fd2e0002f296679b3453faff33c26b0cd5832de3c9d43cc80eb5ef8a92 |
| daemon dev/all-features（复用ADR-0441） | f725d71bff11208934cb4be7724b5c80f950cd7beb21ca1505927da37b1f36f4 |
| Python wheel（96977cc4） | f3cfa0ae6095dd862742af20223c61c294b9f161a09224ffc9aa53b35d603ae0 |
| Python sdist（96977cc4） | 0169327cecbd17ea5e510cb05930c626f587444efadcdddb259ee99c38da4ee4 |
| TypeScript npm tgz（6923d193） | bbfb4dddf63f0900bf0315487c4c177979b5de37ad6b1601611f79a0a7efad3a |

Engine编译58.79秒/guard59.045秒；root all strict19.34/20.042、default10.23/
11.038；原cross16.19/17.038。最终Python194执行0.27秒。较长审批等待不当
编译或执行耗时。包各构建两次逐字节cmp、原成员allowlist及离线安装，新导出/
精确MAX进展已安装smoke均通过；npm omit-dev offline audit通过。

daemon生产Rust自e1309cd4未变，仅新增测试harness，复用原Cargo JSON/SHA/
gzip证据，不为SDK变化重编译daemon。96977cc4只改Python helper/测试和ADR，
旧TS程序/包、Rust代码和测试harness完全不变；源码差异白名单与程序/编译
产物SHA复核后复用strict/cross、TS全组件及旧read E2E，只补Python及真实
组合。非执行验收报告随后更新不触发重跑232项或完整产品链。

Rust1.98.1/LLVM22.1.8；/usr/local/gcc-14.2.0与原
/base-devp/rust-builder-linux-musl-14.2.0，原cross脚本未改。Python3.11.13/
Node22.14.0；jobs2/incremental0/8GiB保护/持久ext4 TMPDIR保持。
/dev/sdd1共享Virtual Disk不当物理HDD，cross不当原生ARM64；未上云或专门
清盘。main用户.gitignore SHA仍为
0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。

## 仍开放

Go/Java三项管理helper继续按共同合同实现；activate/rollback/catch-up/
reclaim/scrub、原长稳窗口预检、历史间歇根因、稳定组合L3/production、
原生双架构/互换、物理HDD、30对/质量/RSS/P99、故障/安全/fuzz/长稳仍需
独立完成。最低Python3.10/Node20实际运行矩阵也未由本机版本替代。
不将本专项或共享fixture等同全部原始特性、完整控制面或生产认证。

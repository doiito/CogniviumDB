# Retention控制客户端组合门禁验证

- 日期2026-10-10；先行设计ff087255，首轮实现b18ab668
- 服务特性补充设计/配置反例6deeb054，最终实现/受测2f8edda4
- 本工具单元L1/L2通过；尚未执行新production组合/完整L3或远程双原生；execution_ready=false

当前ADR-0465扩为21项，新增Python sync/async/TypeScript三入口、完整参数
持久化、跨客户端与TERM原键重放，同一普通daemon及冻结SDK/显式运行时绑定。
20工具及新旧四实际语言链专项通过，见[最新验证](RETENTION_LANGUAGE_RECLAMATION_VERIFICATION.md)。
全21仍待稳定L3，不把清单、交叉编译或原14组合成功当全21实际执行。

此前ADR-0464扩为20项，新增Rust SDK/MCP三入口及真实原键/TERM验证，19工具
及新旧五实际链专项通过，见[验证](RETENTION_RECLAMATION_CLIENT_VERIFICATION.md)。

此前ADR-0463扩为19项，新增普通daemon规划/回收/废弃及TERM重放组合，同一
普通daemon绑定；18工具及新旧四HTTP专项通过。全19项组合仍待稳定L3，见
[最新专项](RETENTION_HTTP_RECLAMATION_VERIFICATION.md)，不能以closed清单当实际执行。

此前ADR-0458扩为18项，新增Go/Java scrub与实际编译程序/普通daemon绑定，
17工具及新旧五进程专项通过；完整18项组合待L3，见
[Go/Java专项](RETENTION_GO_JAVA_SCRUB_VERIFICATION.md)。下文均为对应历史快照。

此前ADR-0457再扩为17项，新增Python sync/async与TS scrub及相同普通daemon/
冻结SDK绑定；16工具及新旧四进程专项通过，完整17项组合待L3，见
[最新语言专项](RETENTION_LANGUAGE_SCRUB_VERIFICATION.md)。下文16/15/14项为
相应历史快照，不回写为17项已执行。

此前ADR-0456进一步扩为16项，新增Rust SDK/MCP scrub及同一普通MCP程序
绑定；15工具合同与新旧五进程专项通过，完整16项组合仍待L3，见
[最新客户端专项](RETENTION_SCRUB_CLIENT_VERIFICATION.md)。下文0455/0452
是历史inventory与实际验收快照，不回写成全16项已经执行。

后续ADR-0455已将closed inventory14扩为15，新增HTTP scrub及同一普通daemon
绑定；14工具合同与新旧五HTTP专项通过，完整扩展15项组合尚待L3，见
[HTTP专项](RETENTION_HTTP_SCRUB_VERIFICATION.md)。下文保留原2f8edda4的14项
实际结果，不把本次inventory核验或局部执行回写成全15项通过。

## 交付范围

[ADR-0452](adr/0452-retention-control-client-integration-gate.md)补齐手工专项与
常规集成入口之间的漏测：test-retention-control-clients.sh接入verify.sh及
CI双原生quality各一次，不加入日常SDK组件检查。CI仍每push/PR运行原完整
quality，自动分层未实施；接入不是远程运行成功证明。

固定14个真实进程合同，复用原期限/预算/权限/审计/TERM与离线验证：HTTP四项、
Rust SDK/MCP三项、Python sync/async与TS三项、Go/Java四项。严格核实ignored
inventory，逐项exact/ignored实际执行；退出0但0项、错名、忽略、重复或失败
均拒绝。不把内部调用数或已通过组件相加冒充新增覆盖。

Shell入口126行、独立纯Python验证模块97行、测试文件146行；共通Cargo解析器
扩展lib-test，继续从完整成功Cargo流选择实际程序，normal lib/bin/integration
不能充当library harness。原二进制/FFI/test消费者与真实无依赖Cargo烟测通过。
只改工具及调度，没有Engine/HTTP/SDK/MCP生产源码、依赖、格式或产品限额变更。

## 全部终态与特性修正

| 候选/证据 | 实际终态与范围 |
|---|---|
| ff087255，tool819b50 | 旧工具两反例实际exit1：lib-test不支持、常规入口0次调度 |
| b18ab668，retention-control.nQhiPsao | handle78844，09:29:24 UTC exit0；14项组合通过，但服务误带all-features，不作为最终普通服务验收 |
| 同首轮summarize.sh | handle39857，09:30:27 UTC exit0；21工具合同/14实际、归档校验通过，不重复计最终覆盖 |
| 6deeb054，tool070e8a | 精确服务构建配置反例实际exit1，确认旧命令启用all-features |
| 2f8edda4，retention-control.YYt8pxIf | handle3876，09:36:04 UTC exit0；正常服务特性的14项真实组合通过 |
| 最终summarize.sh | handle7174，09:37:05 UTC exit0；25工具合同、14实际、程序/归档/源码复核通过 |

首轮真实测试成功不掩盖构建特性缺陷：daemon启用了fault-injection/hdd-benchmark，
MCP启用了fuzzing。补充设计和失败反例后，只让Engine harness all-features；
服务使用普通默认features，并先运行原check-publication-feature.sh，再以Cargo
detailed证据逐程序检查特性、opt_level、debug_assertions和overflow_checks。
最终daemon/MCP features均仅default，opt_level0、debug/overflow均true；明确
为dev，不把production这个profile名称等同普通产品特性或发布认证。

反例与初轮均保留。修正影响服务程序组合，故重验14项；没有重跑整个workspace、
生产优化构建、五SDK组件/包装、Engine算法/严格/交叉/N。纯工具25项在最终冻结
源上绑定一次；开发L1/初轮重复不累加。本单元不同有效合同25+14=39。

## 真实覆盖与证据

| 实际流程组 | 独立合同 |
|---|---:|
| HTTP目录读取、register/fail、build、activate/rollback | 4 |
| Rust Client/MCP读取、管理写/进展、切换/原始帧拒绝 | 3 |
| Python同步/异步与TS读取、管理写、切换 | 3 |
| Go/Java读取、管理写、切换/Go原请求持久化、Java core耐久读回 | 4 |

每项独立数据、真实服务、TERM前后原合同，不是mock或未配live跳过。共通
inventory/结果拒绝合同13项，原Cargo解析合同11项、真实Cargo消费者1项。
14项顺序执行，未放宽任何子程序30秒/MCP15秒/HTTP请求等原期限；不以串行
进程合同替代Engine默认并发模块矩阵或历史间歇根因验证。

证据根均位于分支target/verification，保留source HEAD/tracked SHA、实际
工具/命令/stdout/stderr、环境/profile/阶段wall/终态。工作区全过程冻结。
Go程序、Java类、TS新编译输出及同HEAD archive的Python源独立放入证据目录，
不运行旧共享dist/classes。195个SDK/类文件逐文件SHA及tar原件保留；Rust三
程序gzip原件保留，summarize.sh逐成员解压SHA核实并绑定脚本/用例列表摘要。

| 最终实际Rust程序 | SHA-256 |
|---|---|
| Engine test（与0451一致） | 95588d67363bf6e26ab70b40987a625f340a6b2a97907cd9889e19734593fd04 |
| 普通features daemon | 941f61627aa1eda2e20b1bd9b9c83a7927ad46185e91db8fe98f79172d3b1444 |
| 普通features MCP | 8ad1dda1c3e83a77b544163bb3609fa94eca660e1a57bf03a98a82922a163e71 |

三个Go live程序SHA与[0451](RETENTION_GO_JAVA_SWITCH_VERIFICATION.md)一致，但
本轮确实通过当前Cargo JSON绑定的正常服务程序重新执行，不以SHA相同跳过组合。
普通服务构建覆盖共享target下的旧all-features路径；旧证据的原件仍在各自gzip
归档，报告仍绑定其原SHA，不再假定可变target路径永远保持旧字节。

首轮总wall72秒/14项执行22.58秒；最终总wall152秒，其中正常服务重编43.23秒/
guard44.142秒，Engine缓存构建0.13秒，14项执行合计57.45秒。个别读取较首轮
更慢（HTTP读18.89秒）；共享虚拟盘上未作严格配对/阶段归因，不宣称性能改善
或历史慢尾根因关闭。容量/结果验证、原件归档与身份复核时间包含在总wall。
L0语法/diff/架构/正式文档通过；未变生产Rust有空差异证明，可复用0451
strict/default/原cross，交叉不作为原生ARM64证明。

Rust1.98.1、固定GCC14.2.0/原musl链、jobs2/incremental0、8GiB保护、持久ext4
TMPDIR及私有证据权限不变；拒绝tmpfs/ramfs，不把Virtual Disk当物理HDD。
未专门清盘/上云/改main用户.gitignore，其SHA仍为
0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。

## 调用与下一步

稳定批次执行`./scripts/test-retention-control-clients.sh`，默认daemon/MCP使用
production优化配置、Engine harness为dev；功能调试可显式`--profile dev`。
必须干净冻结HEAD、现成锁定TS依赖及正常编译/运行工具；不支持注入旧程序跳过
构建。失败保留证据，容量不足退出75并停止新工作；其他case失败仍完成其余
合同，整门禁失败。不要把该命令设为每次编辑后的默认反馈链。

下一稳定批次需完整workspace/production/五SDK/ABI/MCP/配置E2E的L3及历史
并发/慢尾预检；本轮没有运行production分支或远程CI。独立公开catch-up/scrub/
reclaim、原生双架构/互换、最低运行时、物理HDD、30对/模型质量/RSS/P99、
故障/安全/fuzz/长稳仍开放，未合主线/未发布，不将工具交付当完整产品完成。

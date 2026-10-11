# ADR-0472：Python/TypeScript追平会话

- 日期：2026-10-11；基线915d4c82；状态：已实施，本语言单元L1/L2通过
- 原完整技术方案及全部生产硬门禁不缩减

## 计划与模块

沿0471共享golden和HTTP七入口，实现Python Client/AsyncClient及TypeScript
Client的七typed helper。先实际旧surface反例，再模型/纯命令与解析模块、
薄客户端接线、合同测试和真实跨语言进程。没有Engine/HTTP/MCP生产变更。
不将其他Go/Java或全产品目标缩成这两语言专项。

Python新增frozen请求/观察/会话/取消模型，精确int；session在模型repr隐藏。
共通纯模块构造固定endpoint/不可变body快照、验证初始limits及strict JSON
成功解析；sync/async共用所有验证，仅transport调用区分。TypeScript新增
readonly模型、闭合数据snapshot和精确bigint parser，结果Object.freeze。
复用现有switch limits、资源validator、exact JSON、key/timeout/错误与写收据。
不通过动态getattr/运行时生成方法隐藏公开API，不扩展依赖，每文件<3000行。

## 合同及易用性

prepare请求含generation与缺省完整RetentionSwitchLimits；续请求仅session，
两个switch必需显式expected_active（activate允许None/null，rollback非零）。
两个switch必需原规范key；其他入口无key/approval，TS拒绝额外options字段/
getter/prototype/symbol，所有输入在第一次await前完成快照。原deadline/
累计额度不续租或补充，不自动重试、prepare、cancel或读取CAS。

session严格32位小写hex、非凭据/持久能力，不进URL/诊断。prepare验证目标
及四原资源帽；全部观察检验非零generation、Ready/Active/Retired、FullArtifact、
artifact计数>0/write0、base<=head、examined=head-base、applied<=examined、
checked(examined+mutations)<=candidates（不能越u64）。status/advance还核对
返回session同输入；无原上下文不能宣称复核初始目标/帽。refresh只接受
Active观察；cancel必须released:true；switch用原Active收据并拒绝generation
等于CAS。累计examined_commits不套最终maximum_tail_commits帽。

所有成功/错误transport最大min(client,4096)，写收据仍2048；解析前检查。
Python纯frozen快照，TS拒绝unsafe Number，有限deadline/tail仍number，其他
大资源bigint。原JSON输入/输出整数必须精确，重复/转义重复/未知/缺失字段
均失败关闭，错误不泄露原session/body。原key/完整初始limits/CAS/generation/
scope由调用方保存；不确定消费显式用普通activate/rollback确认，可能完成
未提交操作而非只读状态查询；取消不能撤销已派发提交。

## 验证卡与失效范围

L1旧Client/AsyncClient/TS七surface真实失败；随后共享golden七路径、MAXu64、
key、精确body、无refill/单次调用，坏参数零网络，所有成功字段/算术/原帽/
token漂移/CAS/refresh/cancel，字节边界/更小client帽、timeout与分类错误。
验证冻结/repr脱敏、TS getter/prototype/symbol拒绝、await后输入突变不影响
实际body/原验证。sync/async分别实际执行，不仅检查方法存在。

L1收敛后L2两语言全tests/type/lint，离线可复现包与安装消费者；新增一个
普通daemon+Python sync/async+Node真实链，跨进程同会话推进/激活/回滚/
refresh/cancel、权限、审计及TERM后旧session404/普通原key确认。closed
inventory24→25，仅新链和原语言switch/scrub/terminal四链实际执行；不将
inventory当全25。root只编译cfg(test)消费者及strict/default/原cross/static。
Engine/daemon生产差异为空且SHA/完整原Cargo流可核对时复用普通daemon，
不重跑未变Rust/MCP/原生Retention/WAL/workspace/production或全25。

沿Rust1.98.1、指定GCC/原ARM cross、jobs2/incremental0、持久ext4/8GiB保护，
冻结源码/runner/程序至真实终态；沙箱网络拒绝获准只续失败/未执行步骤。
其他两语言/原native两失败/历史慢尾、稳定L3/全SDK/production、全部N、
双原生/互换/HDD/真实模型/30对性能/长稳/安全仍开放，execution_ready=false。

## 执行记录

37f37428实施七helper，b2543a86仅修坏响应输入夹具；a913b8ec增加真实跨
语言进程与closed inventory25。431不同合同（51新/380相关）及四实际
进程链通过；原失败/包装输出、精确续跑、程序与成本见
[专项验证](../RETENTION_LANGUAGE_CATCH_UP_VERIFICATION.md)。原native失败/
历史慢尾及Go/Java/全部L3/N保持开放，不把本语言专项当全产品完成。

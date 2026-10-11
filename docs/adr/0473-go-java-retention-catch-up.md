# ADR-0473：Go/Java追平会话客户端

- 日期：2026-10-11；基线16f38830；状态：已实施，本客户端单元L1/L2通过
- 原始生产技术方案、既有未关闭失败及全部生产硬门禁保持不变

## 计划、影响与架构

按旧公共surface实际反例→模型/纯编解码→薄客户端→L1→相关L2/E2E推进。
接通Go和Java七入口；不修改Engine/HTTP/MCP/Rust/Python/TS生产逻辑。
Go拆分catch-up models、JSON、proof与client模块；Java使用独立final不可变
请求/响应及纯codec，CogniviumClient只委托既有transport。复用exact JSON、
switch limits/资源校验、Endpoint4096帽、write收据2048帽、规范key和错误。
共通switch limits解析/编码抽取后同时回归原switch，禁止两份预算定义漂移。
不新增依赖，所有文件保持3000行以内，沿Java8字节码/原Go及GCC链。

## 固定合同与易用性

prepare请求包含非零u64 generation和完整缺省RetentionSwitchLimits；续请求
只含32位小写hex session。prepared activate/rollback明确CAS并强制key，
activate允许显式null，rollback禁止null/零。Go构造器复制CAS、零值非法；
Java构造器显式CAS，BigInteger精确到u64。非切换提供默认options及明确
options入口；切换仅显式key/options两个入口，不提供必然无key失败的重载。
不推断CAS/生成key，不自动重试、续期/补额、prepare或关闭时cancel。
Go标量请求在网络前复制（调用方不得与复制并发写），Java全不可变。
session不在URL/普通诊断中；Go String/GoString及Java toString隐藏session。
原prepare参数支持闭合、完整、精确JSON保存/恢复，失败不覆盖Go原接收值；
不会把保存参数或session误称为服务端重启后可恢复的lease。

prepare返回验证generation及四原资源帽；所有观察要求FullArtifact、非零
artifact、零device write、Ready/Active/Retired、base<=head、examined=head-base、
applied<=examined、checked(examined+mutations)<=candidates且不越u64。
status/advance验证token不漂移，但无上下文不能复核原目标/帽；refresh只
接受Active；cancel必须released:true。两个switch使用原Active写收据并拒绝
generation等于CAS。不将累计examined_commits套最后maximum_tail_commits帽。
所有成功/错误先用min(client,4096)transport帽；拒绝重复/转义重复/未知/
缺失、非整数/溢出，错误默认不泄露session/body。取消不能撤销已派发提交。
不确定提交需调用方用普通activate/rollback+原generation/完整初始limits/
CAS/key/scope明确确认；此动作可能完成原未提交操作，并非只读查询。

## 验证与失效范围

L1：旧Go/Java七surface实际失败；共享v1-retention-catch-up golden七路径/
body/headers/MAX、CAS复制、完整参数保存、诊断脱敏、原请求快照、预算和
解析算术、所有字段闭合/实际raw数字反例、caps、timeout/取消/原分类错误、
单次调用和零网络拒绝。小夹具修正只重测失败target，不重复已过模块。
L2：一次受影响Go全tests/vet/race、Java全合同/release8/TLS/transport；因
共通limits改变覆盖原switch/scrub/terminal。新增Go/Java真实跨客户端链，
交接suffix推进/消费、Active刷新/取消、权限/审计及TERM后原key确认；同时
运行原native语言管理write/switch/scrub/core/terminal直接消费者。closed
inventory25→26，只本轮相关六项实际执行，全26留稳定L3。
root仅编译新cfg(test)消费者及strict/default/原cross/static；普通daemon
生产diff为空并复核SHA/完整Cargo流时复用，不重建未变服务。当前其他语言
未受影响，不重复其全模块、原生Retention/WAL或workspace/production。
沿Rust1.98.1、指定GCC、原ARM cross、jobs2/incremental0、持久盘/8GiB保护；
验收候选/runner冻结至实际handle终态。README后只验证受影响制品/静态。
交叉编译不是原生ARM执行。原native两期限失败/历史慢尾、稳定全SDK/26/
workspace/production L3及全部N/双原生/HDD/真实模型/质量/性能/安全/长稳
仍开放，execution_ready=false，不以本客户端单元代替完整生产级目标。

## 执行

ef921a4a实施，def99a89完整模块受测；becbaba4仅修真实观察客户端身份。
1045不同合同（203新/842相关）及六相关真实进程链通过，原失败与精确
续跑/程序身份/成本见[验证](../RETENTION_GO_JAVA_CATCH_UP_VERIFICATION.md)。
原native失败、L3和全部N仍开放，原始完整生产目标不缩减。

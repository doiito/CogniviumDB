# ADR-0471：Rust SDK/MCP追平会话接线

- 日期：2026-10-11；状态：先行设计已实施，本客户端单元L1/L2通过
- 基线16f8f773；完整原方案/五SDK/全部生产硬门禁不缩减

## 计划和模块

原生及HTTP已支持真实候选，五SDK/MCP追平helper尚缺。本单元先旧公共
SDK编译缺失/MCP注册缺失反例，再实现Rust SDK和MCP七入口；其他四语言
按同一共享golden合同继续，不将Rust专项代替Python/TS/Go/Java接线。
原两条Engine失败/历史慢尾及全L3/N独立开放，不重跑未知慢尾组合碰绿灯。

client新增retention_catch_up和response/endpoint子模块，直接复用原闭合
control-api DTO/严格16字节ID，公开默认及with_options七helper。复用
execute_bounded的单次transport、原请求帽/更小client响应帽、规范key和
原write收据验证；只扩大crate内共通方法可见性，不改旧写行为。
请求不增加本地stateful租约/隐式Drop网络调用，响应不是原生能力。
所有源文件小于3000行；没有依赖/存储/HTTP算法/格式变更。

## SDK合同

固定POST /v1/retention/catch-up及status/advance/activate/rollback/refresh/
cancel。prepare先原DTO.validate；续请求只有session，两个switch显式
expected_active（activate可null，rollback必须非零），没有generation或
limits补充。两个switch须规范原key，其余五个入口拒绝key，全部拒绝approval。
body原deadline与transport timeout分离，原限额/绝对期限由服务端延续；
客户端不续租、不重试/缓存/自动取消、重新prepare或换key。

成功严格DTO解码，wire/错误帽均min(client cap,4096)，write收据维持原
更小2048成功帽。prepare校验目标及原candidates/logical/device/metadata
预算；观察固有关系：非零generation，Ready/Active/Retired，FullArtifact、
checked_artifacts非零、write0、base<=head、examined=head-base、applied<=
examined及checked_add(examined,mutations)<=candidates。不错误地把累计
commits限制成只用于最后switch suffix的maximum_tail_commits。

status/advance返回的session必须与输入完全一致，观察固有关系仍验证；
无原请求上下文不能宣称已本地复核原资源帽/代际身份。refresh要求Active
观察，cancel必须released:true；switch原Active receipt再拒绝generation
等于CAS。客户端不证明实时健康、当前生命周期或真实释放，依赖服务端
已执行的安全协议。不确定switch显式走普通activate/rollback原key、原
generation/CAS/完整原limits确认，不自动恢复或逆向补偿。

## MCP易用性、安全和精度

七个cognivium_retention_catch_up{,_status,_advance,_activate,_rollback,
_refresh,_cancel}工具，ALL_TOOLS22→29，DEFAULT_TOOLS原五项不变。
独立dispatch/schema/adapter模块，共用严格framing、enable-before-transport、
取消/EOF、超时、脱敏错误与完整CallToolResult输出帽。
所有参数外层request必需，内层镜像HTTP闭合DTO；两个switch另必需
idempotency_key，其余不接受key或tenant/provider/path/approval。prepare
generation、CAS及四资源量为规范非零十进制字符串；deadline/tail为有界
integer。响应所有观察u64及receipt generation/commit转精确字符串；
session原32位小写hex、boolean/state保持，不放URL/日志或当凭据。

status readonly/non-destructive/idempotent；prepare/advance/refresh/cancel
保守标runtime mutation/non-destructive/non-idempotent，switch destructive/
non-idempotent（session已消费，原普通恢复才按key幂等）。open_world=false。
说明明确system+retention.manage、原30秒有限会话、保存原恢复参数、
no-WAL刷新和取消不撤销已派发提交，不将取消/timeout说成事务回滚。

## 验证卡与失效范围

L1先红：Rust公共入口编译、旧MCP七工具显式注册。随后精确golden/u64/
七路径/key、limits和CAS反例零网络；缺失/重复/未知/浮点/溢出/不一致
成功响应、token漂移/错误state/观察算术/释放false拒绝；请求/响应帽、
更小client帽、超时与409/503/永久错误单次/脱敏。MCP默认关闭、闭合
schema/annotations、精确输入输出、坏参数零网络、raw重复framing和结果帽。

稳定后L2仅两个受影响crate全tests/strict/default；新增一个source-bound
普通daemon+SDK+stdio MCP真实会话链，覆盖跨客户端suffix、prepared激活/
回滚、Active刷新/取消、默认关闭/权限/审计、TERM后旧session404及原普通
key确认。closed process inventory23→24，实际新链和旧SDK/MCP写/switch/
scrub/terminal及HTTP catch-up六相关链，不把只选执行冒充完整24。
Engine只加cfg(test)消费者，未改原生生产不重跑Retention/WAL全矩阵。
重建普通MCP和对应root测试，原daemon可用完整Cargo产品流验证不变后
复用；无故不跑workspace/production/全SDK/全24。原cross/static按单元一次。

沿Rust1.98.1/原GCC/ARM cross、jobs2/incremental0、持久ext4/8GiB保护；
冻结候选/程序/runner至真实终态，沙箱网络失败获准后只续未执行阶段。
生产MCP变更使旧MCP普通产品证据失效，SDK旧消费者包含在两crate L2内；
其他语言和未变Engine/HTTP专项可复用。全部L3/N/双原生/互换/物理HDD/
真实模型/性能/长稳/安全硬门禁不降级，execution_ready=false。

## 执行记录

旧surface两反例已实际失败，325b3df9实施；01e7a791增加真实进程消费者，
6da2e97d只修测试strict写法和inventory提示。181不同合同（18新/163相关）
及六普通进程链通过，默认五MCP工具不变、七新工具显式启用。默认模块
运行和all-feature严格编译分开；沙箱失败仅续失败六HTTP及未执行步骤。
完整原始终态、程序SHA、成本及未完成项见
[专项验证](../RETENTION_CATCH_UP_CLIENT_VERIFICATION.md)。原native两失败/
历史慢尾根因、其他四语言及全部L3/N仍开放，不扩大本专项结论。

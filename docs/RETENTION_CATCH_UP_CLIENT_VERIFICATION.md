# Rust SDK/MCP追平会话专项验证

- 日期：2026-10-11；先行设计9757fabc，旧surface反例88a4519d
- 实施325b3df9，进程消费者01e7a791，最终受测源码6da2e97d
- 状态：本客户端单元L1/L2及六相关E2E通过；全产品未验收/未发布
- [设计](adr/0471-rust-client-mcp-retention-catch-up.md)、[用法](RETENTION_CATCH_UP_CLIENT.md)

## 实际覆盖

181不同合同通过（18新增/163相关），L1/L2重复只计一次；按crate/target/
case记账。SDK harness报告69，但未设置live环境的一项soft skip扣除。

| 范围 | 不同通过 | 边界 |
| --- | ---: | --- |
| Rust Client | 68 | 七helper、surface及旧typed管理/transport/真实loopback |
| MCP | 84 | 新七工具/surface、原默认模块/framing/取消/预算/协议 |
| 门禁工具 | 23 | closed inventory24、新source-bound消费者及原工具 |
| 普通产品进程 | 6 | 新SDK/MCP catch-up、旧write/switch/scrub/terminal及HTTP catch-up |

MCP production RSS/吞吐ignored1不计；root编译872不当执行872，closed
inventory24只实际运行上述6项。两crate严格all-target/all-feature检查、
root strict/default、原GCC14.2.0 ARM64交叉、架构/正式文档/格式检查通过；
交叉编译不是原生ARM64运行，当前L2模块执行为默认特性。

新合同涵盖固定七POST、key/approval/CAS/limits坏参数零网络、精确u64/MAX、
未知/缺失/转义重复字段、浮点/溢出/非法token、原资源帽和观察算术、token
漂移、refresh非Active、cancel false、收据错误、响应4096边界/更小client
帽、单次timeout及404/409/503/408/500错误脱敏。累计commits超过tail帽
仍可合法观察，不把最终suffix帽错套到累计值。

MCP验证全部默认关闭、closed schema/保守annotations、所有u64精确十进制、
拒绝key:null与续请求refill、raw重复session/CAS在Value之前拒绝且零网络、
完整输出帽及类型化错误。未声称这些单元等于长期fuzz/Miri/ASan认证。

新实际进程链验证SDK准备/MCP观察推进/SDK同head零工作、foreign scope404
不夺取会话、两个客户端交替消费Ready/Retired、Active refresh健康状态
不变、取消后404、恰好三个切换审计及subject/commit一致；正常MCP EOF不
销毁远端候选。TERM后旧session404，普通原key/完整原limits/CAS显式确认
原commit/trace且审计不增；新会话仍能准备并取消。旧五关联链全部实际通过。

## 失败与精确续跑

旧SDK公共编译缺失、旧MCP注册0而非7的两个预期失败已保存。首次L1 SDK
8项通过，MCP测试引用比较E0277；只修测试后MCP8/tool23通过。随后strict
因测试range循环触发Clippy失败，改enumerate保持七项断言；未放宽门禁。

首次L2 strict通过，Client前7项通过，六个HTTP测试因沙箱bind EPERM失败
且未进入服务行为；保留终态101。获准同一6da2e97d精确重测六项通过，
仅续剩余Client/MCP/root及构建，不重复已通过前置项。真实进程E2E获准
使用loopback后一次六链通过；没有调大deadline、减并发、删样本或挑绿。

## 可复核证据、程序与成本

本worktree `target/verification/`保留私有原始stdout/stderr、命令、源码/
runner SHA、阶段终态和程序gzip：

- `adr-0471-red`：handle66738终态0，两个预期101；
- `adr-0471-l1`：handle91546终态101，SDK通过/MCP测试编译失败；
- `adr-0471-l1-fix`：handle96255于02:54:27 UTC终态101，MCP/tool通过、strict失败；
- `adr-0471-l2`：handle18172于02:59:00 UTC终态101，六沙箱HTTP失败；
- `adr-0471-l2-resume`：handle86618于03:05:53 UTC终态0，剩余模块/检查/产品；
- `adr-0471-e2e`：handle72456于03:13:17 UTC终态0，六精确非ignored结果逐项门禁。

所有验收在各自候选/runner/源码冻结期间完成，Rust1.98.1、指定GCC、jobs2、
incremental0、持久ext4 TMPDIR与8GiB guard；没有上云或专门清盘。
最终只补文档时源码实现不变，复用行为证据，不重启重型链。

L2续跑03:03:11～03:05:53为162秒，root编译48.01秒/含guard49.043秒；
root strict14.039秒、default18.038秒、原cross15.038秒。普通产品Cargo
构建6.63秒/含guard7.039秒，未变daemon fresh复用，新MCP重建。
六E2E含guard/结果门禁共29秒，harness各1.38～2.07秒；审批等待单列，
不能据这些局部时间声称全开发测试占比或无扰动性能改善。

Engine SHA256 `34f6231b99884e6357279afa9856c95ddcd7a9c5e6074b9834673b11a59a7399`。
普通daemon `e2f8a92679833d9deb147091710cb7d9c5f51cc278e732a608579cc5f7096502`；
普通MCP `8ed26b91c2a2eec82d014eabe607fca809c143c15567a3124d2de769b3511864`。
产品绑定完整成功Cargo JSON、dev profile/原overflow检查，无fault/hdd/fuzz
特性；不是用测试注入服务或旧MCP冒充当前产品。

## 保持开放

Python/TypeScript/Go/Java追平helper、原0468/0469期限失败及历史paged慢尾
根因分别开放；本单元未修改Engine/HTTP生产行为，不以客户端通过关闭它们。
稳定批次全24/全SDK/workspace/production L3、真实模型、双原生及格式互换、
物理HDD/干扰/30对性能、长稳、安全等原硬门禁未降级，execution_ready=false。
未合主线或发布，原始完整产品目标不缩减，下一步为剩余语言追平接线。

# Python/TypeScript追平专项验证

- 日期：2026-10-11；先行设计ae53f177，旧surface反例1a59eb75
- 实施37f37428，测试序列化夹具b2543a86，最终行为受测a913b8ec
- 状态：本语言客户端单元L1/L2及四相关E2E通过；完整产品未验收/发布
- [设计](adr/0472-python-typescript-retention-catch-up.md)、[使用](RETENTION_LANGUAGE_CATCH_UP.md)

## 实际合同与边界

431不同合同（51新增/380相关）通过，L1/L2重复不加数：Python323（含
sync/async新40）、TypeScript80（新9）、门禁工具24（新1）、普通daemon
进程4（新1，原语言switch/scrub/terminal三项）。两语言live skip各1不计，
root编译873不当执行873，closed process inventory25只实际运行上述4项。

Python完整ruff/format/mypy51文件、TypeScript完整lint/strict、两语言完整
模块、可复现包/离线安装通过。Root strict/default、原GCC14.2.0 ARM64
cross/架构/正式文档/格式通过；交叉不是原生ARM64执行。未跑无影响的
Rust/MCP/native Retention/WAL/workspace/production或完整25链。

七路径/default body/key/禁approval、原预算及续请求无refill、单次调用、
MAX u64、frozen/repr/transport脱敏；坏target/六limits/token/CAS/key/timeout
零网络；未知/缺失/转义重复字段、分数/指数/溢出、观察checked-add与水位
关系、原四资源帽、token漂移、非Active刷新/释放false/错误耐久收据拒绝。
4096接受/4097拒绝、更小client/request帽、单次timeout/分类错误已验证。
累计500commits/tail1可合法观察，TS getter/prototype/symbol拒绝且首await
后的调用方突变不影响原命令/帽。没有把stateless响应当原生能力或实时健康。

真实新链由Python sync prepare、Node status/实际注册suffix/advance/activate、
Python async跨进程status/activate、Node Retired rollback/Active refresh/cancel
交替同一服务端候选；foreign subject404不夺lease、read/tenant管理403、
精确head及三个原subject/commit切换审计均通过。正常客户端退出不销毁远端
会话；TERM后旧session404，三客户端各用普通原key/完整初始limits/CAS确认
相同commit/trace，审计逐字节不增；均能新prepare/cancel。
私有0600短期文件仅为测试IPC，不是跨服务端重启的持久会话机制。

## 原失败与修正

Python两旧surface和TS旧surface实际失败。沙箱Node worker只报告文件级
失败，另直接执行取得明确undefined而非function断言；不将包装失败冒充
行为反例。`--test-isolation=none`不受当前Node支持，未据它绕过断言。

Python首局部38通过/2失败是测试成功响应缺content-type；修夹具并精确
重测raw/byte四项通过，随后冻结L1新40通过。TS测试最初用可信encoder生成
坏分数/越界整数，encoder在进入SDK前拒绝；修为raw实际数字反例，保留
失效记录。正式首L1 Python40通过，TS7通过/1夹具失败；b2543a86只修该
测试，不重复已通过Python，续TS/剩余lint/type后全9通过。类型/lint前期
错误及一次mypy从不含src的入口执行导致import-not-found均保留；完整L2
mypy已覆盖src和tests，不关闭/隐藏错误以换绿。

## 源码、程序、原始记录与成本

本worktree `target/verification/`保存命令/stdout/stderr/源码与runner SHA：

- `adr-0472-red`：handle84862终态0，两语言预期1；另TS direct输出含真实断言；
- `adr-0472-l1`：handle53784于03:29:16 UTC终态1，Python通过/TS夹具失败；
- `adr-0472-l1-resume`：handle65398于03:30:34 UTC终态0；
- `adr-0472-l2`：handle24259于03:37:25 UTC终态0，全部受影响模块/构建；
- `adr-0472-e2e`：handle10886于03:42:23 UTC终态0，四精确非ignored结果逐项校验。

全部链候选/runner冻结至真实终态，Rust1.98.1、指定GCC、jobs2/incremental0、
持久ext4 TMPDIR与8GiB guard；本机获准loopback，无上云或专门清盘。
生产diff为空，复用0471完整普通Cargo产品流及SHA，不重建未变服务；SDK
从当前git archive/实际tsc冻结，SDK SHA及tgz、root gzip保留。

L2 03:35:08～03:37:25为137秒；Python整检查/包10.037秒（pytest1.12秒），
TS整检查/包12.038秒；root编译45.18秒/含guard46.045秒。四进程链含结果
门禁共25秒，新链harness2.47秒。审批等待不当测试/编译时间，不据此推断
全开发测试占比或性能改善；文档后的包制品另精确验证，不重复完整模块。

最终文档候选9594f994另做包制品收尾：Python wheel/sdist、TypeScript tgz
各独立构建两次并逐字节一致；离线安装wheel后新增40合同实际通过（重复，
不再加到431）。handle89770于03:46:37 UTC终态226：npm默认缓存/root/.npm
在沙箱中只读，失败发生于安装而非SDK调用。获准后沿用项目npm缓存，
handle40849离线安装通过，随后于03:50:29 UTC终态1：新写的安装检查脚本
示例token仅7字节，被原配置校验正确拒绝，未进入网络。仅修该检查脚本为
合法token，不改产品或阈值；handle11046于03:51:11 UTC终态0，安装后的
七方法导出、cancel固定POST/单次调用/frozen响应以及余下正式文档/架构/
diff检查通过。已通过的包构建、Python合同和npm安装均未重复。
三段收尾的源码/runner/命令/stdout/stderr分别保存在
`adr-0472-postflight`、`adr-0472-postflight-resume`、
`adr-0472-postflight-finish`；最后一段保存制品SHA清单，并复核原普通产品、
Engine与冻结SDK身份均未变。上述安装验证不是新一轮真实进程E2E或性能认证。

Engine SHA256 `f55ac68b4ab5f07144c278b025dbf96d694eb3c550a2f780918d3d25f2ba74bc`。
普通daemon `e2f8a92679833d9deb147091710cb7d9c5f51cc278e732a608579cc5f7096502`；
普通MCP `8ed26b91c2a2eec82d014eabe607fca809c143c15567a3124d2de769b3511864`
仅作为同一产品构建身份复核，本次无MCP新行为运行。dev普通产品无fault/
hdd/fuzz特性，不能冒充production profile。

Go/Java追平接线、原native两期限失败/历史paged慢尾、稳定全25/全SDK/
workspace/production L3、全部N/原生双架构/互换/物理HDD/真实模型/30对
性能/安全/长稳仍开放，execution_ready=false。未合主线或发布，原完整
产品目标不缩减；下一步按同合同补齐Go/Java并推进原全部生产门禁。

# ADR-0452：Retention控制客户端常规组合门禁

- 日期：2026-10-10
- 状态：Implemented，专项L1/L2及14项真实组合通过；execution_ready=false
- 前置：0441～0451五SDK/MCP管理写与切换专项闭环
- 最终2f8edda4；[全部反例、39不同合同、原件及未验production边界](../RETENTION_CONTROL_CLIENT_GATE_VERIFICATION.md)

## 缺口与范围

当前verify.sh、CI和client-sdk-e2e未执行显式ignored的Retention进程合同。
专项的成功不能替代常规集成覆盖。新增独立test-retention-control-clients.sh，
接入verify.sh及CI双原生quality各一次，不嵌入每次SDK组件检查，不改变回归频率。
本单元只改验收工具，不改Engine/HTTP/SDK/MCP生产行为、格式、限额或依赖。

固定14个真实合同：HTTP读/写/build/switch四项、Rust SDK/MCP读/写/switch三项、
Python同步/异步及TS读/写/switch三项、Go/Java读/写/switch/core四项。复用原
进程harness与产品deadline，各exact/ignored执行1项，串行隔离数据，不通过
增大deadline/减少命名场景换通过。不把嵌套调用数相加或重复组件/全workspace。
独立公开catch-up/scrub/reclaim、历史间歇根因、完整L3/N不是该门禁的完成条件。

## 模块与身份

共通cargo_artifact.py及shell helper扩展lib-test选择，必须完整成功Cargo流、
精确lib目标且profile.test=true，不通过目录/mtime猜测。保持其他消费者不变。
Shell入口负责一次all-features Engine test构建、一次联合daemon/MCP构建、
Go三个live程序、Java严格release8全部类、TS严格编译。Engine test使用dev，
daemon/MCP默认production，可显式--profile dev用于功能验证；报告必须标明，
dev不替代production L3。禁止跳过构建或注入未经source绑定的旧二进制。

### 首轮组合后、修正前：服务构建特性

b18ab668的14项dev组合通过，但联合服务构建误带all-features：实际daemon
启用了fault-injection/hdd-benchmark，MCP启用了fuzzing。该轮只作测试特性
组合证据，不能作为正常产品服务门禁的最终验收。先补配置反例再修正：只有
Engine harness显式all-features，daemon/MCP使用普通默认features；复用原
check-publication-feature.sh拒绝默认依赖图的注入，并用完整Cargo detailed
证据确认两个实际程序无fault-injection/hdd-benchmark/fuzzing。保存opt_level/
debug_assertions/overflow_checks/features与profile选择，不把profile名等同功能
特性。修正后只重验工具新边界及受影响14项真实组合，不重跑SDK组件/算法。

独立retention_control_gate.py只维护14项case清单与严格inventory/结果验证，
不启动进程/自行复制SDK解析器。先核实Engine ignored inventory，少项/新增未
登记项/重复均失败；每项退出0仍必须精确1通过/0失败/0忽略/0测量，0项不能绿。
终态需要全部14项和身份复核成功。普通case失败后保留现场并执行其余case，
容量不足则停止，不继续触发新工作。失败不通过删除测试目录或续跑挑绿覆盖。

要求干净、固定HEAD，记录全部tracked SHA与工具/命令、阶段wall/终态；
真正执行前与结束后复核源身份。Go/java/TS本次产物独立放入证据目录；Python
从同HEAD archive复制，TS package.json一同复制，避免运行旧共享dist/classes。
程序与输入逐文件SHA，Rust gzip/Java与SDK tar原件保留，不反复重建每个case。
环境路径全部绝对；数据/TMPDIR放持久target，拒绝tmpfs/ramfs，umask077；
Rust1.98.1、固定GCC/原cross、jobs2/incremental0和8GiB容量保护不变。

## 验证与调度

先提交选择lib-test及常规入口缺失反例，旧工具真实失败；L1验证lib/二进制/
integration目标区分、缺失/冲突/失败终态、结果0项/错名/忽略/重复/失败/超帽
拒绝、14项inventory闭合及verify/CI接线。共享产物工具扩展需运行原解析测试与
无依赖真实Cargo消费者，不能只运行新正例。新纯Python按原风格保持小模块。

L2冻结后运行新入口--profile dev完整14项真实组合及受影响工具合同，核实
同源程序/归档/计数/终态与原产品不变。脚本先bash -n、正式文档与架构检查。
只有工具/文档变更，不重复Rust strict/cross/算法/全部SDK包装；0451未变结果
有源差异证明可复用，但新14项组合必须实际执行。终态后更新矩阵并提交推送。

之后稳定生命周期候选仍须完成完整workspace/production/五SDK/ABI/MCP/配置
E2E的L3及所需N；CI接入只证明可调度，不代表远程双原生已通过。本地dev组合
不关闭历史并发慢尾、不替代原生ARM64/互换/物理HDD/性能/安全/长稳认证。

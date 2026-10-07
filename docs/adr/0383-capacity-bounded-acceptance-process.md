# ADR 0383：阶段内磁盘保护与验收进程所有权

- 状态：Partial / implemented; local process-tree and gate-tool tests passed; full combination awaits capacity
- 日期：2026-10-06
- 前置：ADR-0382组合编译因空间不足中止，阶段间检查不能限制阶段内部增长

## 目标与非目标

为完整workspace/production及后续验收提供共通容量保护入口，保留原命令、工具链、features和断言。
在启动之前及进程运行期间检查实际target、临时数据和日志目录所在文件系统；低于安全余量或
探测失败则拒绝启动或终止本次拥有的进程组。不得继续下一阶段，也不得自动删除共享缓存。
这不是文件系统配额、空间预留或生产数据库的DeviceIoGovernor；采样间隔内突发和其他用户写入
仍可能耗尽空间。8 GiB仅是本机验收的保护余量，不是生产HDD性能指标。
Linux不可中断内核I/O仍可能延迟SIGKILL生效；不得把采样保护器说成硬实时容量保证。

## 模块边界

增加scripts/lib/capacity_guard.py，只有Python标准库，属于验收胶水而非Rust产品实现。
增加独立脚本测试并接入gate-tools；现有验收命令通过显式argv调用，不经过shell字符串求值。
Linux是本入口的执行合同，要求waitid/WNOWAIT和POSIX进程组；不支持平台明确拒绝，不静默降级。
所有文件保持3000行以内，不复制模型/DB，不触碰缓存目录内容。

CLI接受1至8个已存在目录、正整数最小空闲bytes、有界有限采样间隔（0.1至10秒）和
TERM宽限（0.1至10秒），默认分别8 GiB、1秒、2秒。使用statvfs的f_bavail乘f_frsize，
不是root保留块、总容量或内存文件系统速度。每次重新探测全部路径并验证device身份不漂移；
同设备路径可以重复观察，不跨文件系统假定容量充足。无隐藏环境变量放宽阈值。

## 进程生命周期和失败合同

1. 参数/平台/路径准入后先采样；不足或探测错误时不得创建子进程。
2. Popen以start_new_session创建独立进程组，继承原stdout/stderr、环境、工作目录和argv。
3. 使用waitid(WNOWAIT)观察子进程终态，清理前不回收leader，避免PID复用后误发组信号。
   入口要求SIGCHLD为默认处理，拒绝忽略/自定义自动回收策略；不得与另一个child reaper共用。
   不按名称pkill、不全机kill、不向父会话或其他验收发信号。
4. 空间不足、探测/日志错误或外部INT/TERM/HUP时，先TERM本组，宽限后KILL残留本组，最后wait回收。
   正常leader终态也先清理本组残留，再回收leader；新会话主动detach的后代不在本合同内，
   所包装的构建/验收命令不得自行daemonize。该入口不是恶意进程沙箱。
5. 保护器终止不得因子进程恰好返回0而标通过。普通命令exit原样传递，信号映射128+signal；
   空间不足75、探测/保护器I/O错误74、缺少命令127、非法参数2。日志失败仍必须清理本组。
6. 输出有界JSON阶段事件（preflight/refused/started/stopped/finished），记录PID、可用容量、
   阈值、原因和真实子进程退出值；不输出argv、环境或业务内容。终态和原命令日志都保留。
7. 原信号处理器在返回时恢复；任何异常路径不能遗留本次进程组。

## 验证与采用

先验证不足/恰好边界、非法参数/路径、命令不存在、非零exit传播、argv边界和日志错误。
真实子进程测试覆盖运行中容量下降、探测失败、忽略TERM的子孙进程、leader先退出、
外部信号和无关进程存活；容量下降用独立探测器注入，不实际填满共享盘。
真实statvfs小命令只证明系统合同，不冒充完整编译/SDK/E2E通过。

完整链重跑前必须取得释放共享缓存或扩容的授权并确认无构建占用；禁用新的增量缓存写入
使用该次运行显式CARGO_INCREMENTAL=0，不修改用户全局配置。
每一阶段由保护器包装，独立记录源码/dirty、工具链、路径、原命令日志和终态；失败即停止。
既有空间中止记录和debug期限失败原样保留。仍需ADR-0382完整软件链、严格配对性能以及
物理HDD/双原生/RSS/尾延迟/长稳等生产门禁，不改变execution_ready=false。

## 进程观察竞态修复设计（2026-10-07）

ADR-0394 的 final.5nA6c8 工具自检于 13:54:38 UTC 退出 1：真实后代已经退出，
测试 running(pid) 在读取 `/proc/<pid>/stat` 时得到 ESRCH（ProcessLookupError），
而原 helper 只处理 ENOENT（FileNotFoundError）。该失败保留，不能重跑覆盖原终态。

先增加确定性 ENOENT/ESRCH、仍存活/僵尸状态和权限/EIO 错误传播测试，再将已消失
判定限于上述两个异常。不得 catch 全部 OSError、增加等待期限或取消 leader 已回收、
后代停止、无关进程仍存活的断言。修复仅在验收测试观察器，生产清理逻辑和容量策略不变。

# 阶段内磁盘保护与验收进程所有权验证

日期：2026-10-06。状态：Partial；独立分支实现，尚未合入主线。
先行设计9c39d16d，实现1760464f。数据库/模型Rust源码仍为3dcd1a97。

## 实现与范围

scripts/lib/capacity_guard.py为只依赖标准库的Linux验收入口，不属于数据库运行时。
显式argv执行原命令；启动前和运行期间检查1至8个已存在目录所在文件系统的可用容量，
默认安全余量8 GiB、采样1秒、TERM宽限2秒。device漂移、容量不足或探测错误均失败关闭。
不依赖/tmp测试性能，不自动清理任何缓存/数据库/日志，也不改变Rust工具链或产品features。

子进程有独立session/process group。waitid(WNOWAIT)保留未回收leader，最后组信号之后才wait，
避免PID重用误伤；拒绝自动回收SIGCHLD策略。低容量/错误/INT/TERM/HUP先TERM、宽限后KILL，
正常leader退出也清理本组后代，不按名称结束进程，不向父会话或无关任务发信号。
日志输出有界JSON容量/原因/退出状态，不输出argv、环境或业务内容；日志失败不能报成功。
普通命令退出码原样传递，信号为128+signal，容量拒绝75、I/O错误74、命令缺失127、参数错误2。

这是验收期采样保护，不是空间预留/配额或安全沙箱。采样间隔内突发、其他任务写入、
不可中断内核I/O和主动detach的进程仍有边界；被包装命令必须非交互且不自行daemonize。
不据此声明共享磁盘永不耗尽或生产数据库容量治理已完成。

## 已完成验证

证据目录为分支target/verification/adr-0383/。source.txt绑定1760464f，
dirty.txt只有原有:memory:.ses；source-files.sha256记录两个新增脚本的实际摘要。

- 15项专项通过；提交后独立复核15项通过，1.671秒，见capacity-tests-committed.log。
  包括启动前不足/恰好边界、保留子命令非零/信号、缺少命令、全部路径/可用块、
  device漂移/坏probe、运行中容量下降/探测失败、TERM无效的子孙进程强制清理、
  leader先退出、无关进程存活、日志失败/最终日志失败、信号处理器恢复、
  外部TERM、实际argv和隐私、非法参数/路径、自动reaper拒绝。
- 完整gate-tools通过，见gate-tools.log：既有9项Cargo解析/失败路径、
  1项真实离线Cargo含空格目录/FFI/测试程序合同、新增15项及原生架构自测全部通过。
  使用Rust 1.98.1、原GCC14.2.0和持久卷临时根；依赖为空的小Cargo夹具不是大型workspace编译。
- 格式差异检查、架构/工具链和正式文档门禁通过；新增实现202行、测试253行，均低于3000行。
- 真实statvfs检查三个目标目录得到1,984,917,504 B可用，低于8,589,934,592 B门槛，
  退出75、pid=null、child_returncode=null，未创建测试命令。见real-capacity-refusal.log。
  不实际填满磁盘；运行中容量下降通过注入探测器与真实进程树验证。

## 后续组合执行

下一次独立组合脚本run-combined-recheck.sh已准备并通过bash语法检查，尚未执行。
每一阶段使用同一保护入口，覆盖target、临时根、真实模型测试根和日志目录；
本轮显式CARGO_INCREMENTAL=0，不改变全局Cargo配置或清理既有缓存。
原ADR-0382退出130和debug关闭臂61.429秒失败继续保留。
该入口及工具自测通过不等于workspace/production/SDK/ABI/HTTP/E2E组合通过。

当前磁盘约剩1.9 GiB，完整链等待经授权释放共享增量缓存或扩容；
共享target/debug/incremental约32 GiB，尚未删除。恢复后仍先检查无其他构建占用。
真实服务、严格配对重复性能、原生ARM64/双向互换、物理HDD、RSS/P99、故障/长稳及安全门禁开放。
全产品execution_ready=false，不因验收工具完成而关闭生产要求。

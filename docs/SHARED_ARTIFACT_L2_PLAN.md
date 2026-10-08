# 共享制品保护模块闭环计划

- 日期：2026-10-08
- 状态：8f937781先行设计，66e04d78完成组合；两轮失败后按ADR-0410/0411修复，52c4b019的283项模块/消费者及strict/cross通过
- 输入：分支2b6bceb3、主线0183f5aa，共同祖先74e5d6ab
- 关联：ADR-0408/0409/0405；完整生产目标及未关闭门禁不变

## 组合前提

主线0407完整软件链已经终态101，0409排序/迁移/实际故障专项已经终态；
分支0408两组L1也已经终态，没有仍在运行的本项目验收链。先提交本计划，
再合并0183f5aa；经典merge-tree核实生产源码不冲突，追踪文档需人工合并。
保留原失败、各受测身份及分支0408未合入主线的事实，不继承旧全量成功。
主线用户.gitignore不修改、不暂存；本次仅在独立分支实施。

## 跨进程验证设计

使用现有testkit ChildGuard、暂停标记等待及signal_and_wait，避免新建进程
管理工具。新增独立generation_process测试文件，Linux本机可完成，不调用云。
子进程入口是明确ignored的精确harness；必须指定唯一持久根和模式，没有
配置时明确拒绝，不返回空成功。父用例显式--ignored --exact启动本次构建
的current_exe，子入口不计作额外产品覆盖。

父进程发布真实generation；子进程用独立Store打开真实range，克隆source，
drop snapshot和Store，仅保留source，校验内容后才写ready标记。父在ready后
证明子仍存活，另一个Store与目录别名均不能quarantine；原目录存在、隔离
目录为空，两个独立reader可以同时打开。父保留reader时，即使子已经退出
也必须继续拒绝；父释放最后reader后才允许隔离并按Manifest重新验证。

覆盖三种真实终态：正常release命令导致drop、process::exit(86)跳过析构、
SIGKILL。控制命令通过唯一根的小标记文件传递；轮询和wait有原testkit
30秒上限，子自身也有有限退出期限。SIGKILL必须以实际Unix信号9证明，
不是任意非零退出。失败/unwind由ChildGuard负责仅清理并回收自己启动的
子进程，不按模糊进程名杀进程。文件系统操作和锁均走真实生产实现。

## 一次L2闭环范围

新增用例先L1编译/精确匹配与原逃逸source回归；稳定后一次L2：完整
artifact-local、file-lock、backup-local单元；Retention runtime与实际
Engine retention/index/artifact-memory/backup/recovery直接消费者；原制品
发布故障测试、受影响包全目标全特性strict和固定ARM64交叉。测试清单先
由实际Cargo JSON程序的--list确定，ignored分开，不把零匹配/编译计通过。
先核实实际模块名称和测试成本，再绑定唯一源码/程序/日志证据。

本单元不启动完整workspace/production/多配置E2E。完整公共逻辑preWAL
claim、债务清扫有界化仍需后续设计实施，不能因物理目录锁模块通过关闭。
双原生、机械HDD、配对性能、安全、长期和最终稳定批次L3分别验收；原
资源预算、期限、默认并发与命名故障矩阵样本不变。

实际日志、首轮88/1失败、补充消费者110/1失败与新源码283通过/5忽略均保留，
见[验证记录](SHARED_ARTIFACT_PROTECTION_VERIFICATION.md)。全部软件终态已确认，
没有重启原链或重跑未受影响的两个慢checkpoint矩阵。主线集成及L3另行先计划。

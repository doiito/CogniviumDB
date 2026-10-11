# Retention默认并发同步诊断与开放失败

- 日期：2026-10-11；状态：观测及离线解析已交付，相关L2未全通过
- 先行设计8e03e824：[ADR-0474](adr/0474-retention-concurrent-sync-snapshot.md)
- 产品受测2fb65705；工具补充设计9cd47fcd、离线工具受测c5e47d58
- 承接[0469期限失败](RETENTION_PREPARED_DEADLINE_DIAGNOSTIC.md)及
  [0470隔离观测](RETENTION_PUBLISH_SYNC_DIAGNOSTIC.md)

## 实现、边界与覆盖

仅cfg(test)扩展原固定八槽BuildDiagnostics，新增独立batch_trace模块。
实际持久化构建借用root绑定实例；原父预算计费实际固定结构≤4096字节，
不开第二账户。显式开关关闭时不绑定身份/读墙钟/输出新事件。Drop在原
stderr锁内输出单条闭合JSON，包含PID/root、capture状态和owned阶段的
原失败/余额/精确计时，最坏转义整行≤32768字节。路径只进入私有证据。
不改生产逻辑、原5/10/30秒期限、帽、并发、fixture、耐久同步或产品断言。
单事件原子边界限同进程stderr锁，非跨进程原子写保证；子进程交错破坏
JSON时解析必须拒绝，不能拼补日志。本次实际完整事件已被严格解析验证。

新batch工具复用原phase校验/同步状态机/64MiB帽/区间分类；默认并发中的
其他诊断unit phase不再串入目标实例。重复snapshot、未知字段、捕获失败、
数值丢精、阶段乱序/缺失、墙钟漂移和同root异常并发均拒绝。旧隔离协议与
parse_sync严格语义不变；工具补充接口显式保留被TERM/KILL中断的调用，
不伪造返回值或耗时。问号必须有同TID终止证据，缺失/错误终态仍拒绝；
未完成调用可能覆盖目标root/阶段则拒绝归因，不静默丢失等待。

本轮去重227不同合同通过，另1失败/5ignored，不声明完整相关L2通过：

| 实际范围 | 通过 | 失败 | 忽略 |
| --- | ---: | ---: | ---: |
| 原默认并发Engine Retention | 202 | 1 | 5 |
| 新旧诊断工具 | 25 | 0 | 0 |
| 合计（不重复加局部11项） | 227 | 1 | 5 |

14新通过为Rust3和工具11，其余213相关。局部Rust11/ignored1已包含于
Retention批次，初始工具20是最终25的子集，均不重复加数。root编译877
不是执行877。root strict/default、原ARM cross、architecture/formal/fmt
通过；离线工具补充只改变Python及设计，Engine源码/程序未变，复用有效
Rust检查，不重新构建普通daemon或运行无影响SDK/全26进程矩阵。

## 原失败与本次实际结果

0468原prepared期限用例本轮通过。register/fail/build各四条真实stage，
进入时仍有原期限，释放时余额0，返回类型和code均DEADLINE_EXCEEDED。
build进入约1.627秒、余额约3.373秒；这里只证明本轮，旧失败不关闭。

0469原持久化用例本轮通过，完整八阶段且publish-open余额约9.069秒。
两owned mark的wall间隔926.780610毫秒、monotonic926.785310毫秒：

| 目标阶段实际同步 | calls | 重叠毫秒 | 最长整次毫秒 |
| --- | ---: | ---: | ---: |
| 八个data/tree | 8 | 581.017 | 125.682 |
| MANIFEST.json | 1 | 61.488 | 61.488 |
| 四次目录同步 | 4 | 237.310 | 66.686 |
| 合计 | 13 | 879.815 | — |

未归因间隙46.965610毫秒不是CPU时间。原11.823680301秒失败未复现，
不能据此关闭或用本次数值宣称产品加速。

### 新失败：catch-up进程矩阵的Ready准备

`engine::retention_control::catch_up::tests::process::public_prepared_activate_and_rollback_all_append_and_candidate_exit_term_kill`
在共享switch夹具`ready()`的build unwrap失败，原请求30秒、调用方unbounded
不变。实际错误RetentionBuildFailure/Backpressure/IO_OPERATION_DEADLINE，
收据data73、admitted/completed13421字节（read8337/write5084）、metadata65、
failed/cancelled/unclassified0。不能将收据成功或没有设备错误算成期限成功。

该测试已完成五场prepared进程切点，在第六场准备fixture时失败；因此不能
把原66场prepared进程矩阵记为本轮全通过。其余成功矩阵内部场景不另加数。
按panic的实际TID绑定原trace，再定位最后staging build的九次文件同步：

| 文件 | 观测同步墙钟秒 |
| --- | ---: |
| schedule.data / schedule.tree | 0.045045 / 0.916660 |
| chunk.data / chunk.tree | 3.537104 / 5.291155 |
| evidence.data / evidence.tree | 4.081507 / 3.894494 |
| claim.data / claim.tree | 3.932351 / 4.753037 |
| MANIFEST.json | 2.954018 |

九次均返回0，累计29.405371秒；第一同步开始到最后完成30.983404秒。
没有该夹具build入口的绝对时间，不能伪称精确端到端分解。迹线明确显示
同步等待占用，但fsync墙钟包含内核等待/调度/观测，不等于纯设备服务时间。
这是一项新的原30秒期限失败，不等同于0468/0469，也不证明其历史根因。

全trace26802次完成同步，另101次终止无返回值（TERM48/KILL53）；完成
调用累计2729.921008秒、最大12.439475秒，是跨线程/子进程累计，不是
批次wall或一个请求耗时。终止调用无精确耗时，未纳入完成统计且全部显式
保留；无一可能覆盖上述runtime目标root的publish-open窗口。

I/O PSI some/full avg10从4.41/4.32至23.34/22.51、avg60从7.80/7.59至
33.69/31.82。只记录共享环境相关性，不据此宣称唯一因果。strace有扰动；
持久ext4/Virtual Disk结果不代表物理HDD或正式性能验收。

## 终态、身份与成本

私有证据位于本worktree的target/verification：

- adr-0474-l1：handle31547，04:31:03 UTC exit0；源2fb65705，局部和检查。
- adr-0474-batch：获准handle35846，04:44:35 UTC exit101；产品101，原
  关联器1。202/1/5全部原始结果、trace、前后PSI及命令未覆盖或删除。
- adr-0474-replay：handle18550，04:48:11 UTC exit0；仅工具25/原日志
  离线重放及静态检查，产品未重跑。原关联器遇故障子进程`= ?`而拒绝，
  先补设计/反例/显式终止接口再恢复解析，不将产品101改成0。

Engine SHA256：e88ef9a9567787cda02743dfbac2ff0205e47ff82e38e13def7a6c0fdea60f98。
Cargo JSON、Engine gzip/source/runner摘要和精确208项inventory保留；后处理
验证每个唯一case与实际结果一一对应、227构成、原失败/新错误、完整阶段、
同步与终止计数及归档程序一致。首后处理将schedule文件名误写为artifact
而断言失败，仅修该oracle重验后exit0；没有产品或工具行为重跑。
postflight JSON SHA256：c15bea2e31d02a0fd10c9b00736aea02ccbacd298b7df1e3560515d96d47411c。

Engine编译52.044秒、strict13.038秒、default12.038秒、cross12.038秒；
实际并发harness304.85秒/guard305.094秒，离线重放约1秒/guard。审批等待
与编译分列，不算产品性能。源码/HEAD/docs/runner在每条运行期间冻结，
等待原handle终态后才修改；离线工具候选不冒充原产品候选。

原Rust1.98.1/GCC14.2.0/ARM交叉链、jobs2/incremental0、持久盘TMPDIR和
8GiB保护保持。磁盘充足，未专门清理或上云；未修改main用户.gitignore。

## 下一生产优化与验收要求

新增明确优化候选：评估多文件同步的有界合批/流水化，减少串行等待。
先细化算法中立的共通同步屏障/可扩展backend设计，并保持全部文件完成
耐久后才允许Manifest/install/Ready/WAL。不得删除同步、改全局并发/
期限、跳过原矩阵、借自动重试或以无返回值同步当成功。跨线程若采用，
必须携带原累计账户和父内存/FD/队列额度，完成/错误/取消均完整归还。
同步或异步backend、io_uring及回退由正确性、双架构和相关性能验证选择，
不是为了本轮绿色直接改默认。实施前先设计确定性拒绝/故障/恢复反例，
按共通耐久与资源风险升级直接消费者L2及所需N。

原两项失败及历史paged慢尾仍开放，本轮新增30秒失败也开放。五SDK/MCP
七入口已由0471～0473接齐，但全26/全SDK/workspace/production稳定L3及
全部原N、双原生/物理HDD/真实模型/质量/RSS/30对性能/长稳/安全/fuzz等
未完成；交叉检查不是原生ARM64。未合主线或发布，execution_ready=false。

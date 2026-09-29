# ADR 0337：MCP 真实进程 RSS 与 stdio 吞吐门禁

- 状态：Implemented；完整本机曲线通过
- 日期：2026-09-29
- 依赖：ADR-0281、ADR-0336

## 问题

ADR-0336证明了进程内官方SDK transport面对2,048请求突发时不会越过上游硬并发，也完成了确定性framing语料；但
这些测试与生产binary共享测试进程，不能回答TLS/HTTP client、Tokio runtime、JSON-RPC reader/writer、审计输出和
allocator共同作用时的进程RSS，也没有独立进程吞吐分布。单次`VmHWM`又会被同进程较早case污染，不能作为可比较证据。

该路径不访问CogniviumDB存储文件。把测试目录放在持久盘可以保存可审计输入/输出与报告，但不能把stdio pipe、本地TCP
或页缓存计时解释为物理HDD吞吐。

## 决策

1. 新增默认ignored的Linux集成门禁，并由独立脚本以`--profile production`运行。每个样本启动新的
   `cognivium-mcp`子进程，在发送第一帧前记录idle `VmRSS/VmHWM`，运行中轮询`/proc/<pid>/status`、`stat`和`io`；
   workload RSS增量以该子进程自己的idle high-water为基线，不复用测试进程或前一个样本。
2. `static_discover`场景批量发送带完整MCP metadata的`server/discover`，不访问HTTP oracle；所有request ID必须恰好
   返回一次且全部成功。该场景度量stdio framing、协议解析、metadata校验、序列化和stdout排空的组合成本。
3. `saturated_query`场景发送带固定padding的`cognivium_query`突发，并连接进程外本地HTTP/1.1延迟oracle。oracle
   记录calls、active和peak，返回合法CogniviumDB协议信封；响应只能是完整成功或可重试`SERVER_BUSY`，oracle调用数
   必须等于成功数，peak不得超过配置的硬准入值，且两种结果都必须出现。
4. stdin保持打开直至子进程完成初始化和idle采样；负载由独立writer线程写入，随后正常EOF触发有界响应排空。stdout与
   stderr分别写入新建文件，解析完成后删除；stderr不得包含Bearer。超时子进程必须被终止，不能让性能门禁挂死CI。
5. 报告必须写入显式、尚不存在的持久路径，拒绝`/tmp`、`/dev/shm`、tmpfs和ramfs。至少30个独立进程样本才标记为
   完整本机曲线；保存全部原始wall、input/output bytes、idle/peak RSS、fault、CPU tick、process I/O和oracle计数，
   并给出P50/P95/P99。源码提交和除用户`.gitignore`外的dirty状态必须进入报告。
6. 默认硬门禁包括：production profile、响应全集、无secret泄漏、子进程成功退出、上游peak不超过准入值、RSS增量不
   超过显式上限。共享主机不设置武断的requests/s回归阈值；吞吐只作当前提交特征曲线，长期受控主机基线建立后再冻结
   相对回归区间。
7. 该门禁不是coverage-guided fuzz、长稳、远程MCP transport、数据库端到端吞吐、物理HDD或原生ARM64认证；这些
   结论继续独立保持开放。

## 模块边界

- 生产代码不增加benchmark分支；延迟oracle、子进程采样和报告生成全部位于独立integration test；
- 测试复用`cognivium-testkit`的持久报告环境采集，不复制生产配置、framing或MCP handler；
- shell脚本只负责固定Cargo profile和显式环境入口，正确性、资源断言和JSON报告由Rust测试完成；
- 新增文件继续受单文件尽量不超过3,000行门禁。

## 验收

- ignored测试在常规`--all-targets`中可编译但不增加默认测试时延；
- production运行生成30个以上静态与饱和独立样本，并通过全部响应、并发、RSS和secret门禁；
- 报告可复现地包含环境、shape、原始样本和分位数，并明确shared-host/non-HDD限制；
- MCP全测试、strict Clippy、架构、正式文档、真实daemon E2E及主E2E继续通过。

## 实现证据

门禁实现提交`2dc853d`上的完整x86-64本机曲线使用production profile，static与saturated各运行30个全新子进程。
static每进程2,048帧，wall P50/P95为192.49/224.69 ms，RSS增量最大8.79 MiB；saturated每进程4,096帧、
每帧4 KiB padding，wall P50/P95为376.52/447.61 ms，RSS增量最大12.64 MiB、进程`VmHWM`最大19.00 MiB。

饱和30个样本共122,880个响应中1,328个成功、121,552个为可重试`SERVER_BUSY`，每个样本的oracle
peak均精确为8，oracle calls逐样本等于成功响应；没有其他错误、重复/缺失ID、secret泄漏、major fault或physical read。
原始报告及其边界记录在`docs/performance-reports/2026-09-30-mcp-process-rss-stdio.json`。该结果关闭当前x86-64
真实进程RSS/stdio本机曲线，不关闭独占主机SLA、长稳、远程transport、物理HDD或原生ARM64门禁。

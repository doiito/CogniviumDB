# MCP Server 验证记录

- 日期：2026-10-14
- 状态：Partial
- 设计：[ADR-0281](adr/0281-agent-mcp-server.md)、[ADR-0335](adr/0335-live-agent-memory-workflow-e2e.md)、[ADR-0336](adr/0336-mcp-stdio-admission-and-adversarial-framing.md)、[ADR-0337](adr/0337-mcp-real-process-rss-and-throughput-gate.md)、[ADR-0338](adr/0338-mcp-coverage-guided-fuzzing.md)、[ADR-0509](adr/0509-mcp-private-approval-broker.md)、[ADR-0510](adr/0510-signed-dual-approval-production-e2e.md)
- 协议：MCP `2026-07-28`
- 本地环境：Linux x86-64；Rust 1.98.1；仓库 `target/` 持久路径

## 已实现边界

2026-10-14新增的私有审批broker、grant快照和删除保留治理工具已完成独立专项，见
[MCP私有审批验证](MCP_PRIVATE_APPROVAL_VERIFICATION.md)。真实production daemon/MCP签名
双审批另见[ADR-0510验证](SIGNED_DUAL_APPROVAL_PRODUCTION_VERIFICATION.md)。下文保留原基础MCP、进程性能与
fuzz历史证据；新增功能不改写这些历史样本，也不以交叉编译替代原生ARM64运行。

`cognivium-mcp`是独立workspace binary，只依赖`cognivium-client`，不依赖根数据库、Engine、storage或index实现。模块拆为config、capability catalog、HTTP adapter、硬准入、连接生命周期、MCP server、audit和iterative JSON validation；架构脚本同时执行依赖方向、safe Rust和单文件3,000行门禁。

协议版本固定为`2026-07-28`，stdio使用官方Rust SDK的无状态`server/discover`与逐请求`_meta`校验。stdout只承载换行分隔JSON-RPC，日志写stderr。resource提供本地capability、精确启用tool schema和经稳定client读取的动态数据库readiness；默认工具为`cognivium_query`、`cognivium_graph_rag`、`cognivium_memory_search`、`cognivium_memory_feedback_search`和`cognivium_semantic_export`。semantic export由Rust client验证媒体类型、Content-Length和七项proof/trace元数据，再返回有界UTF-8内容；ingest、Memory upsert、普通/reviewed feedback写入与consolidation必须显式allowlist，且schema和运行时都要求调用方提供幂等键。

配置只从指定环境变量读取Bearer，不提供命令行secret；Debug、错误和审计不输出token、上游原始body或server message。HTTPS默认强制，仅显式允许loopback HTTP。请求受stdio单帧、HTTP body、JSON深度、节点数、最大并发、deadline和MCP结果字节限制；最大并发现在是tool与动态health共用的非阻塞硬准入，饱和tool立即返回可重试`SERVER_BUSY`，不保留已解析参数等待上游槽。timeout/cancel会drop上游future并以RAII归还槽位，不返回部分成功。共享连接生命周期由framing reader区分正常EOF和fatal终止：正常EOF只关闭输入并给已提交请求默认2秒、最多5秒的有界响应排空窗口；读取错误、帧超限或reader drop立即广播取消。SDK reader之前的safe Rust framing wrapper按换行重置计数，超限终止连接，避免官方通用reader的无界单行缓冲。

逐字节line-length计数已提取为异步reader直接使用的`LineLengthGuard`，不在fuzz target复制生产逻辑。
默认关闭的`fuzzing` feature只导出窄harness；独立`fuzz/` workspace把fragmentation状态机和迭代JSON shape validator
分别与独立oracle对拍，普通production binary不包含fuzz API或libFuzzer依赖。

## 已执行证据

`./scripts/check-mcp-server.sh`已通过：

- 2026-10-14当前签名治理批次在GCC 14.2.0下执行MCP常规101项、production私有grant进程2项、
  production签名双审批全链1项和strict Clippy，全部通过；双制品摘要、重启/reload/撤钥和秘密
  扫描见[签名双审批记录](SIGNED_DUAL_APPROVAL_PRODUCTION_VERIFICATION.md)；

- 14个默认library unit测试覆盖只读默认、写工具幂等schema、allowlist去重/未知拒绝、token环境变量名、iterative JSON深度/节点数、硬准入精确容量/drop复用、连接取消当前/迟到waiter、正常EOF有界排空状态、read-error/超限/drop通知、逐行framing上限、1,024组确定性随机字节/底层read分片oracle与上游错误脱敏；`--all-features`另编译并执行1个fuzz harness seed回归；
- 11个stdio集成测试覆盖discover、逐请求metadata、tools list/call、capability/health/schema resource、未知/禁用工具、缺少写入幂等键、完整MCP结果字节上限、deadline/cancel/fatal断连的上游drop与槽位复用、正常EOF窗口内响应排空、超载`SERVER_BUSY`、动态health共用准入、2,048请求突发、256组畸形/合法随机拆帧恢复和慢读客户端断连；每个读取带显式测试deadline，避免CI挂死；
- stdio集成集合又连续执行20轮，220项全部通过，无调度竞态失败；
- `cargo clippy --locked --offline -p cognivium-mcp --all-targets -- -D warnings`；
- locked/offline production build；
- 无secret可执行`--list-capabilities`，`--check-config`缺少secret失败关闭，成功输出不包含secret；EOF排空窗口的0和5,001 ms配置均失败关闭。

`./scripts/test-mcp-server-e2e.sh`已在本地回环真实production daemon通过。脚本使用`target/mcp-e2e/`下的持久目录而非`/tmp`，先验证discover、默认五工具清单、`cognivium_query` EXPLAIN、semantic context/document/N-Quads export、动态readiness及tool schema到真实HTTP API的完整链路；默认清单明确包含feedback search。

显式Memory写工具allowlist随后以独立stdio进程分阶段完成两条Episodic source upsert、普通与reviewed feedback、固定target search、`derive_lesson`及同key retry。响应按JSON-RPC id关联，逐项要求`isError=false`并检查structured content、credential派生subject、两类authority和原commit幂等重放。daemon停止后的`verify`通过；同一持久目录重启后，新MCP进程读回两条feedback及带正确consolidation derivation的Reflective Memory。全部MCP进程的stdout只含预期协议帧，stderr含工具审计且不含token。

`./scripts/test-mcp-server-performance.sh`又在干净实现提交`2dc853d`上以production profile执行60个独立
`cognivium-mcp`子进程。30个static进程各处理2,048个discover，wall P50/P95为192.49/224.69 ms，中位
10,519.4 requests/s，RSS增量最大8.79 MiB。30个saturated进程各处理4,096个带4 KiB padding的query，wall
P50/P95为376.52/447.61 ms，中位10,662.4 responses/s；122,880个响应中1,328个成功、121,552个为可重试
`SERVER_BUSY`，每个样本的进程外HTTP oracle peak均精确为8且calls等于成功数。RSS增量最大12.64 MiB，最大
`VmHWM`为19.00 MiB；全部样本无重复/缺失ID、其他错误、secret泄漏、major fault或physical read。原始报告为
[2026-09-30-mcp-process-rss-stdio.json](performance-reports/2026-09-30-mcp-process-rss-stdio.json)，SHA-256
`5240bb0ec7555faec04bca07f13725b1e73e4005d653c8af757d42741bb731bc`。

`./scripts/test-mcp-server-fuzz.sh`在干净实现提交`6081a1a`上使用`cargo-fuzz 0.13.2`、
Rust `nightly-2026-09-04`（`1.100.0-nightly`）/LLVM 23.1.1和ASan，在持久ext4路径为两个target各执行1,000,000次。
framing达到97 edges/462 features，JSON validation达到985 edges/4,198 features；总计2,000,000次、
零failure artifact。包含编译和campaign子进程的10 ms轮询进程树峰值分别为496,864/617,088 KiB，
不解释为纯runtime RSS。当前WSL2沙箱不允许LSan所需ptrace，因此报告显式记录`leak_detection=false`；
ASan与coverage instrumentation未关闭。原始报告为
[2026-09-30-mcp-coverage-guided-fuzz-x86-64.json](performance-reports/2026-09-30-mcp-coverage-guided-fuzz-x86-64.json)，
SHA-256 `c0fdd3444d64a56c856c4c8ccd0a2e95dcde6bb85fa0718705ea65cd36601034`。
双原生每周workflow默认开启LSan并每target执行10,000,000次，但在实际远程成功前不记为ARM64或长期通过。
2026-09-30手动触发的GitHub Actions run `36643374798`已正确展开为`mcp-fuzz-x86-64`与
`mcp-fuzz-arm64`，但两者都在执行任何step之前被账户billing/spending-limit拒绝；常规CI run
`36639331187`的audit与双原生quality job也以同一零step原因未启动。该外部阻塞不是测试失败，
但不能计为任何远程通过证据。

## 未关闭门禁

- 确定性随机framing、2,048请求突发、60进程RSS/stdio曲线与本地x86-64有限coverage-guided campaign已完成；默认LSan、原生ARM64和长期持续成功记录仍开放；
- Streamable HTTP在认证、Origin、代理信任与限流设计完成前保持不可用；
- 当前本地证据不是原生ARM64结果；GitHub原生ARM64、SBOM、签名和漏洞发布门禁仍需成功证据；
- 本轮是共享WSL2主机上的stdio/loopback HTTP特征曲线，不是独占主机吞吐SLA、远程transport、数据库端到端或物理HDD结论。

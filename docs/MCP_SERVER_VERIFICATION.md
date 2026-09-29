# MCP Server 验证记录

- 日期：2026-09-29
- 状态：Partial
- 设计：[ADR-0281](adr/0281-agent-mcp-server.md)、[ADR-0335](adr/0335-live-agent-memory-workflow-e2e.md)、[ADR-0336](adr/0336-mcp-stdio-admission-and-adversarial-framing.md)、[ADR-0337](adr/0337-mcp-real-process-rss-and-throughput-gate.md)
- 协议：MCP `2026-07-28`
- 本地环境：Linux x86-64；Rust 1.98.1；仓库 `target/` 持久路径

## 已实现边界

`cognivium-mcp`是独立workspace binary，只依赖`cognivium-client`，不依赖根数据库、Engine、storage或index实现。模块拆为config、capability catalog、HTTP adapter、硬准入、连接生命周期、MCP server、audit和iterative JSON validation；架构脚本同时执行依赖方向、safe Rust和单文件3,000行门禁。

协议版本固定为`2026-07-28`，stdio使用官方Rust SDK的无状态`server/discover`与逐请求`_meta`校验。stdout只承载换行分隔JSON-RPC，日志写stderr。resource提供本地capability、精确启用tool schema和经稳定client读取的动态数据库readiness；默认工具为`cognivium_query`、`cognivium_graph_rag`、`cognivium_memory_search`、`cognivium_memory_feedback_search`和`cognivium_semantic_export`。semantic export由Rust client验证媒体类型、Content-Length和七项proof/trace元数据，再返回有界UTF-8内容；ingest、Memory upsert、普通/reviewed feedback写入与consolidation必须显式allowlist，且schema和运行时都要求调用方提供幂等键。

配置只从指定环境变量读取Bearer，不提供命令行secret；Debug、错误和审计不输出token、上游原始body或server message。HTTPS默认强制，仅显式允许loopback HTTP。请求受stdio单帧、HTTP body、JSON深度、节点数、最大并发、deadline和MCP结果字节限制；最大并发现在是tool与动态health共用的非阻塞硬准入，饱和tool立即返回可重试`SERVER_BUSY`，不保留已解析参数等待上游槽。timeout/cancel会drop上游future并以RAII归还槽位，不返回部分成功。共享连接生命周期由framing reader区分正常EOF和fatal终止：正常EOF只关闭输入并给已提交请求默认2秒、最多5秒的有界响应排空窗口；读取错误、帧超限或reader drop立即广播取消。SDK reader之前的safe Rust framing wrapper按换行重置计数，超限终止连接，避免官方通用reader的无界单行缓冲。

## 已执行证据

`./scripts/check-mcp-server.sh`已通过：

- 13个library unit测试覆盖只读默认、写工具幂等schema、allowlist去重/未知拒绝、token环境变量名、iterative JSON深度/节点数、硬准入精确容量/drop复用、连接取消当前/迟到waiter、正常EOF有界排空状态、read-error/超限/drop通知、逐行framing上限、1,024组确定性随机字节/底层read分片oracle与上游错误脱敏；
- 11个stdio集成测试覆盖discover、逐请求metadata、tools list/call、capability/health/schema resource、未知/禁用工具、缺少写入幂等键、完整MCP结果字节上限、deadline/cancel/fatal断连的上游drop与槽位复用、正常EOF窗口内响应排空、超载`SERVER_BUSY`、动态health共用准入、2,048请求突发、256组畸形/合法随机拆帧恢复和慢读客户端断连；每个读取带显式测试deadline，避免CI挂死；
- stdio集成集合又连续执行20轮，220项全部通过，无调度竞态失败；
- `cargo clippy --locked --offline -p cognivium-mcp --all-targets -- -D warnings`；
- locked/offline production build；
- 无secret可执行`--list-capabilities`，`--check-config`缺少secret失败关闭，成功输出不包含secret；EOF排空窗口的0和5,001 ms配置均失败关闭。

`./scripts/test-mcp-server-e2e.sh`已在本地回环真实production daemon通过。脚本使用`target/mcp-e2e/`下的持久目录而非`/tmp`，先验证discover、默认五工具清单、`cognivium_query` EXPLAIN、semantic context/document/N-Quads export、动态readiness及tool schema到真实HTTP API的完整链路；默认清单明确包含feedback search。

显式Memory写工具allowlist随后以独立stdio进程分阶段完成两条Episodic source upsert、普通与reviewed feedback、固定target search、`derive_lesson`及同key retry。响应按JSON-RPC id关联，逐项要求`isError=false`并检查structured content、credential派生subject、两类authority和原commit幂等重放。daemon停止后的`verify`通过；同一持久目录重启后，新MCP进程读回两条feedback及带正确consolidation derivation的Reflective Memory。全部MCP进程的stdout只含预期协议帧，stderr含工具审计且不含token。

## 未关闭门禁

- 确定性随机framing与2,048请求突发矩阵已完成；长时间coverage-guided fuzz、真实进程RSS/stdio吞吐曲线和长稳仍开放；
- Streamable HTTP在认证、Origin、代理信任与限流设计完成前保持不可用；
- 当前本地证据不是原生ARM64结果；GitHub原生ARM64、SBOM、签名和漏洞发布门禁仍需成功证据；
- 本轮没有性能或HDD结论，stdio/HTTP吞吐与高并发资源曲线仍需独立非tmpfs测试。

# ADR 0335：真实 Agent 客户端 Memory 反馈与巩固工作流门禁

- 状态：Implemented
- 日期：2026-09-29
- 依赖：ADR-0077、ADR-0280、ADR-0281、ADR-0330～0334

## 问题

Memory Feedback 与显式巩固已经贯通Engine、HTTP、Rust client、Python/TypeScript SDK、MCP adapter、WAL和恢复，
但现有外部进程测试只让Python/TypeScript执行Memory写入与查询，让MCP执行query、semantic export和resource读取。
它们没有证明六个新端点能由发布形态客户端跨真实socket驱动，也没有证明MCP的默认feedback读取和显式启用的写工具
在生产daemon上形成可恢复的完整Agent工作流。mock、Router单测或adapter测试都不能替代这项证据。

## 决策

1. 扩展现有两个production-profile E2E，而不建立测试专用服务路径。数据目录继续由仓库持久盘
   `target/client-sdk/`和`target/mcp-e2e/`承载，不使用`/tmp`或其他tmpfs；daemon、SDK和MCP均使用发布二进制或
   可发布包的实际入口。
2. daemon凭据改用显式`subject`与`roles=owner`，消除legacy owner shortcut。该E2E的目标是同一完整客户端凭据下的
   功能闭环；最小权限、写/管权限分离及授权先于body解析继续由HTTP与静态凭据专用门禁证明，不能从本测试反推。
3. Python sync和TypeScript各自建立两个固定版本Episodic Memory，在不同source上写普通与reviewed正向feedback，
   逐条GET并核对credential派生的subject和`authenticated | reviewed` authority，再按固定target查询完整集合。
   随后执行`derive_lesson`，用同一个幂等键重试，核对原commit的replay、proof中的精确source/feedback集合及派生
   Reflective Memory。Python async客户端再读取同一feedback与proof，证明sync/async共享合同。
4. MCP保留一次默认只读capability检查，并修正默认工具oracle，使其包含
   `cognivium_memory_feedback_search`。写工作流使用显式工具allowlist；每个有依赖的阶段启动一个独立stdio进程：
   source upsert、普通/reviewed feedback、feedback search与consolidation、幂等重试。阶段内只放彼此独立的请求，
   因而协议允许的并发乱序不会造成测试竞态。
5. MCP必须核对tool result的`isError=false`和`structuredContent`，不能只以进程退出码作为成功。daemon优雅停止并
   对同一目录执行`verify`后重新启动；重启后的新MCP进程必须检索到两条feedback和派生Memory，证明stdio→HTTP→
   Engine→WAL→replay的端到端闭环。日志必须含工具审计且不得包含Bearer。
6. 所有ID、idempotency key、agent和target在Python、TypeScript、MCP命名空间隔离；测试不依赖全局返回顺序，
   feedback集合按ID比较，JSON-RPC响应按request ID关联。幂等重试必须返回相同ID/version/commit且
   `idempotent_replay=true`。
7. 本批只补足外部进程功能与耐久读回证据，不把回环HTTP延迟解释为吞吐、HDD、cold-cache、SIMD或双架构性能。
   物理HDD、压力、随机framing fuzz、原生ARM64和制品签名仍由独立发布门禁负责。

## 模块与维护边界

- Python与TypeScript的工作流oracle留在各自`tests/live-service`文件，复用已发布client helper，不复制HTTP transport；
- MCP shell脚本只负责生命周期和分阶段进程编排，请求生成与响应断言使用内嵌、无第三方依赖的Python，避免依赖`jq`；
- 生产MCP capability、adapter和dispatch不因测试增加旁路；若E2E暴露真实协议缺陷，应修复对应生产模块；
- shell、SDK测试和新增正式文件继续受单文件3,000行门禁约束。

## 验收

1. `./scripts/check-client-sdk.sh`及`./scripts/test-client-sdk-e2e.sh`通过；Python与TypeScript分别覆盖feedback普通写、
   reviewed写、GET、search、consolidate、GET proof和幂等重放，派生Memory可读；
2. `./scripts/check-mcp-server.sh`及`./scripts/test-mcp-server-e2e.sh`通过；默认五个只读工具精确对拍，显式写工具完成
   两source、两authority、search、consolidation和retry；
3. MCP daemon停止后的`verify`通过，同目录重启后从新stdio进程读到feedback和派生Memory，stdout仅含协议帧，
   stderr不泄露token；
4. workspace all-targets/all-features、strict Clippy、架构、正式文档和E2E回归通过；文档只陈述实际完成证据，
   不关闭物理介质、压力或当前提交原生ARM64门禁。

## 实现证据

- Python sync与TypeScript在同一真实production daemon上分别完成两条Episodic source、普通/reviewed feedback、
  单条读取、固定target查询、`derive_lesson`、proof读回、派生Reflective Memory读取和同key幂等重放；Python async
  再读取reviewed feedback、search和同一proof。两套测试均核对显式credential派生的subject与authority；
- MCP E2E先精确核对默认五个只读工具，再以显式allowlist和四个独立stdio阶段完成两条source、两类feedback、
  target search、consolidation和retry。JSON-RPC始终按ID关联，不依赖响应顺序；
- daemon优雅停止后`verify`通过，同一持久目录重启后，新MCP进程读回两条feedback及带正确derivation的派生Memory；
  stdout只含协议帧，stderr审计不含Bearer；
- `./scripts/check-client-sdk.sh`、`./scripts/check-mcp-server.sh`、`./scripts/test-client-sdk-e2e.sh`与
  `./scripts/test-mcp-server-e2e.sh`已在本地x86-64持久工作盘通过。该证据不代表物理HDD或原生ARM64认证。

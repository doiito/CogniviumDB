# ADR 0281：面向 Agent 的 MCP Server

- 状态：Accepted；实施中
- 日期：2026-09-24
- 修订：2026-09-25
- 关联：Python/TypeScript/Rust SDK、权限、审计、分页、GraphRAG

## 背景

MCP 能降低 Agent 接入成本，但它是外部协议适配层，不应绕过 CogniviumDB 的稳定 API、鉴权、tenant、幂等和资源治理。MCP 规范与 SDK 仍在演进，必须绑定明确协议版本并通过互操作测试，不能只实现几个同名 JSON-RPC 方法便声称兼容。

## 决策

新增独立 Rust workspace binary `cognivium-mcp`。它只依赖稳定 Rust client/wire contract，不依赖 Engine、storage 或具体 index crate；既支持 stdio，也为远程部署预留显式认证的 Streamable HTTP transport。首版只启用 stdio，远程 transport 未完成认证、Origin、代理信任和限流门禁前保持关闭。

协议冻结为 MCP `2026-07-28`，实现固定使用官方 Rust SDK `rmcp 3.4.1`，关闭默认 features，仅启用 server/schema 和 stdio transport 所需的最小 feature 集。禁止浮动主版本或在未运行协议互操作门禁时自动升级。该版本采用无状态核心：不依赖 `initialize`/`notifications/initialized` 会话握手；每个请求都必须通过 `_meta` 携带协议版本与 client capabilities，服务发现入口为 `server/discover`。响应由 SDK 注入 server identity，业务层不得自行拼装协议 envelope。

能力分层：

- resources 用于只读、可寻址、可分页的数据与 schema/health 描述；
- tools 用于 query、GraphRAG、ingest、memory 和 semantic export 等有副作用或参数化操作；
- prompts 仅提供可选的安全使用模板，不携带 secret、tenant 或服务器状态。

每个 tool 有冻结 JSON Schema、最小权限、最大输入/输出、deadline、分页和幂等语义。写工具必须由调用方提供 idempotency key；server 不替 Agent 猜测重试。tenant 只来自绑定 credential，不接受模型生成的越权 header。危险管理操作默认不暴露；启用时需 allowlist 和独立权限。

### 模块边界

- `config`：解析 CLI/环境、secret、唯一 origin、tool/resource allowlist、deadline 与字节上限，并在创建网络 client 前完成校验；
- `capabilities`：维护冻结的 tool/resource catalog、协议 revision 与可序列化能力快照，`--list-capabilities` 与运行时发现共用同一来源；
- `adapter`：唯一允许依赖 `cognivium-client` 的业务端口，把稳定 HTTP API 错误映射为不泄密的 MCP 结果；
- `tools`：按 query、GraphRAG、ingest、memory、semantic export 分模块实现；写操作强制幂等键；
- `resources`：提供有界的 health、schema/capability 只读资源，不提供任意 URL 或文件读取；
- `audit`：向 stderr 输出结构化、脱敏的调用事件，stdout 不允许日志；
- `server`：组合 immutable catalog、allowlist、adapter 与 SDK handler，只做协议调度；
- `main`：只负责进程生命周期、stdio 隔离、`--check-config` 与 `--list-capabilities`。

上述模块均保持可替换边界；单文件目标不超过 3000 行。MCP crate 的依赖方向由架构门禁检查，禁止引入根数据库 crate、Engine、storage 或 index 实现。

## 会话、安全与可用性

- 启动配置绑定唯一 CogniviumDB origin、secret source、允许的 tool/resource、默认/最大 deadline、单帧/body/result limits和最大并发；配置在连接数据库前校验。stdio在SDK解析前以safe Rust reader限制每行字节，避免无界framing缓冲。
- 参数和结果经 typed SDK 校验。协议错误、transport error 和 CogniviumDB stable error 映射为结构化 MCP error/content，保留 retryable/trace ID，但不泄漏 token、原始 Authorization 或超限 body。
- 大结果使用 cursor/resource link，不把整库或无限分页装入 context；文本/结构化内容均受 UTF-8 字节、JSON 深度和 item 上限。取消 token 与 deadline 传播到 adapter future；连接断开终止在途请求。
- 每次调用产生 tool、subject、trace、耗时、结果状态和资源用量审计，不记录敏感正文。日志输出与协议 stdout 分离；stdio 的 stdout 仅承载 framing。
- server 能力发现只公布实际启用且已就绪的能力；optional sparse/vector/provider 不可用时不得继续宣称 tool 可用。

## 易用性

提供单二进制、示例最小配置、`--check-config`、`--list-capabilities` 和 readiness probe。工具命名稳定、参数少而明确；常用 query/ingest/GraphRAG 提供合理但有界的默认值，错误消息包含可操作修复而不是内部堆栈。资源 URI 的 tenant/snapshot/cursor 规范编码，不让调用方拼接裸路径。

## 验证门禁

- 按 MCP `2026-07-28` 执行 `server/discover`、逐请求 `_meta` 协商、list/call/read、cancel、EOF/断连和未知 method/字段互操作测试；显式拒绝缺少或错误的协议版本/client capabilities；
- framing 拆包/粘包、无效 JSON/UTF-8、oversize、慢客户端、并发、取消、deadline、断连、stdout 污染和结构化错误测试；
- auth/tenant/tool allowlist、prompt injection 参数不提升权限、secret/log redaction、写入幂等与审计测试；
- 真实 production daemon E2E，至少使用一个独立 MCP client；stdio 和启用后的 HTTP transport 分别覆盖；
- Rust 1.98.1、locked/offline production build、x86-64/ARM64 原生 CI、制品签名/SBOM/漏洞门禁。

## 不采用的方案

- 不让 MCP server 直接调用 Engine 或打开数据库目录。
- 不把所有 REST endpoint 自动暴露为 tools。
- 不默认暴露 schema 删除、恢复、hold 等管理能力。
- 不把无限结果直接返回模型 context。
- 不手写 JSON-RPC/MCP schema，也不在未完成互操作门禁时宣称兼容。

## 实施顺序与完成判定

协议 revision 与 SDK 已冻结。实现顺序为：独立 Rust adapter 与配置门禁；stdio 和 discover；核心 resources/tools；安全、容量、取消与审计测试；真实服务 E2E；最后单独评估 Streamable HTTP。只有协议互操作、安全、真实服务与双原生制品证据齐全才标记完成。

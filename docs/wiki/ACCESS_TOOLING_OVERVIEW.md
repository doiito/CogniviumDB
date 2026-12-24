# CogniviumDB 接入与工具层技术文档

> 简体中文 · [English](ACCESS_TOOLING_OVERVIEW.en.md)
>
> 配合[架构总览](ARCHITECTURE_OVERVIEW.md)、[Engine 层](ENGINE_OVERVIEW.md)、
> [检索层](RETRIEVAL_LAYER_OVERVIEW.md)、[语义治理层](SEMANTIC_GOVERNANCE_OVERVIEW.md)、
> [存储内核层](STORAGE_KERNEL_OVERVIEW.md)与[资源治理与基础层](RESOURCE_GOVERNANCE_FOUNDATION_OVERVIEW.md)
> 阅读。本文覆盖 CogniviumDB 对外暴露的全部主要接入面：HTTP/JSON v1 API、gRPC 流式查询与受限只读 SQL、
> 嵌入式 Rust API、C ABI、`cogniviumd` 守护进程与运维命令、五语言 SDK，以及 `cognivium-mcp` 适配器，
> 并说明共享的协议版本、请求安全上下文、错误 envelope、传输安全与限额合同。项目当前处于
> **Production Preview**，已实现的能力与仍开放的门禁在第 10 节分开说明；局部验证通过不等同于完整产品生产认证。

---

## 1. 接入与工具层的定位与边界

### 1.1 架构中的位置

接入与工具层位于所有核心业务层之上，负责把 Engine、检索、语义治理、安全与保留策略以及存储内核的能力，
转换成边界清晰、可验证、可运维的调用接口。它不重新实现业务规则，而是把请求安全地送进单一业务内核，
并把业务结果、错误和生命周期约束稳定地回传给调用方。

这一层同时承担两类职责。第一类是**协议转换**：HTTP/JSON、gRPC、C ABI、MCP stdio 与 Rust 方法调用
各自有不同的帧格式、生命周期和流控方式，但最终都汇聚到相同的 Engine 操作与授权模型。第二类是**边界治理**：
每个入口都要处理协议版本、Bearer 凭据、用途与工作区上下文、deadline、请求/响应大小上限、资源预算、
传输绑定、敏感信息脱敏以及失败后的资源回收。

```mermaid
flowchart TB
  subgraph Clients["客户端与调用方"]
    C1["HTTP/JSON 客户端"]
    C2["gRPC 客户端"]
    C3["嵌入式 Rust 调用方"]
    C4["C ABI 调用方"]
    C5["五语言 SDK"]
    C6["cognivium-mcp"]
  end
  subgraph Access["接入与工具层"]
    A1["HTTP/JSON v1 路由"]
    A2["gRPC 适配器"]
    A3["Rust 库 API"]
    A4["C ABI"]
    A5["cogniviumd"]
    A6["MCP stdio 适配器"]
  end
  subgraph Controls["横切控制"]
    T1["协议版本与请求上下文"]
    T2["认证与策略 SPI"]
    T3["传输绑定、TLS/mTLS 与限额"]
    T4["错误 envelope / gRPC 状态"]
  end
  subgraph Core["核心与治理层"]
    E1["Engine / 查询与写入 API"]
    E2["Retrieval / Semantic / Schema"]
    E3["Security / Retention / Replication"]
    E4["Storage Kernel / Resource Governance"]
  end
  C1 --> A1
  C2 --> A2
  C3 --> A3
  C4 --> A4
  C5 --> A1
  C5 --> A2
  C6 --> A6
  A6 --> A1
  A5 --> A1
  A5 --> A2
  A1 --> T1
  A2 --> T1
  A1 --> T2
  A2 --> T2
  A3 --> E1
  A4 --> E1
  A1 --> T3
  A2 --> T3
  T1 --> T4
  T2 --> E3
  T3 --> E1
  A1 --> E1
  A2 --> E1
  E1 --> E2
  E1 --> E3
  E1 --> E4
```

### 1.2 主要职责

- **协议与路由**：HTTP/JSON v1 的 Axum 路由、健康检查、指标、查询分页、可选只读 SQL，以及基于 HTTP/2 的
  `QueryService.StreamPages` 与 `SqlService.Execute`。
- **身份到业务主体的转换**：将 Bearer 凭据、请求上下文头、传输会话和对象安全控制转换为带有租户、主体、
  能力集合、策略代际和上下文摘要的 `AuthorizedPrincipal`。
- **安全与资源边界**：在读取请求体之前完成认证、协议版本校验和上下文规范化；在响应与流帧交付前复核
  readiness、授权与会话见证；在失败、取消和 drop 时回滚分页会话并释放预算。
- **嵌入式与本地集成**：提供 `cogniviumdb` Rust 库、C ABI 的稳定符号与版本化操作、Arrow C Stream 导出，
  以及复用同一 Engine 的离线运维子命令。
- **客户端与智能体接入**：通过共享 HTTP/JSON 契约的 Go、Java、Python、TypeScript、Rust 客户端，以及
  受工具白名单约束的 stdio MCP 服务器，把数据库能力提供给应用与 Agent 宿主。
- **可运维性**：输出受认证保护的健康与度量接口，生成带跟踪标识的结构化错误，使用 `cogniviumd` 承载
  服务模式、TLS 热重载、授权刷新、复制维护和优雅关闭。

### 1.3 明确边界

- **不替代授权策略本身**：接入层执行认证、提取上下文、检查能力位与约束，但租户、主体、能力和策略代际由
  `AuthorizationProvider` 或相应的可重载授权实现给出。它不把单一 API Key 映射当作完整的企业 IAM。
- **不重新定义查询语言或业务规则**：gRPC、C ABI 和 SDK 都复用 v1 JSON/Engine 契约；protobuf 只提供
  有界流式封装，Arrow C Stream 只改变结果交付格式，不产生第二套查询语义。
- **不承诺无界能力**：请求体、响应、SQL、分页、流帧、FFI 输入输出、MCP 帧和 JSON 嵌套深度均有限额；
  超限时失败关闭或返回可重试的背压错误，而不是默默扩内存。
- **不自动替调用方决定一致性**：SDK 不自动追页、不自动重试写入、不自动刷新 CAS 或推进游标；
  `409` 游标错误要求调用方重新决定从头读取还是终止。MCP 的审批引用也必须由调用方提供。
- **不把工具适配器当作数据库服务**：`cognivium-mcp` 不直接打开数据库目录，只通过稳定 HTTP API 访问；
  当前仅支持 stdio，远程 transport 在认证、Origin、代理信任与限流门禁完成前保持禁用。
- **不宣称生产认证**：C ABI 尚未覆盖所有管理操作，SDK 类型化与长期兼容矩阵仍在扩展，MCP 远程传输未开放，
  gRPC 持久负载与长稳门禁、独立安全审计及原生 ARM64 证据仍需补齐。

### 1.4 设计取向

接入层的基本取向是**显式、失败关闭、可回滚、可审计**。协议版本不匹配会在业务路由前被拒绝；缺失或非法的
Bearer、重复的上下文头、无效的 TLS 配置和非私有权限文件都会在启动或请求边界失败；查询分页与会话令牌是
不透明且绑定凭据、租户、策略代际、进程状态和传输会话的，不能跨调用方转移；所有业务错误以统一 envelope 或
规范 gRPC 状态返回，凭据、私钥、查询文本和 TLS 材料不会通过错误、调试输出或 SDK 字符串表示泄漏。

同时，接入层把“能力存在”与“能力默认启用”分开：HTTP 路由中的只读 SQL 由 `sql` feature 控制；MCP 默认只
暴露五个只读工具，写操作、保留管理、审计读取和双审批治理工具都必须显式加入 allowlist；C ABI 的安全会话
只在配置了 `api_keys` 与绝对路径安全锚控制文件后启用。这样的分层让部署者能够按最小权限组合实际需要的接入面。

---

## 2. 代码结构与接入面地图

### 2.1 代码模块分布

| 位置 | 职责 |
|---|---|
| `src/lib.rs`、`src/engine.rs` | 嵌入式 Rust API 与 Engine 主体；根 lib 使用 `#![forbid(unsafe_code)]`，重新导出 Engine、预算、索引/语义、安全与保留类型 |
| `src/api.rs` 与 `src/api/*` | Axum 路由构造、协议版本中间件、健康与指标、错误 envelope、授权提取器、查询与分页、SQL、gRPC、复制与保留路由 |
| `src/bin/cogniviumd.rs` 与 `src/bin/cogniviumd/*` | 服务与运维子命令、TLS/授权来源、加密服务选项、受管副本、安全锚运行期 |
| `crates/client` | Rust HTTP 与 gRPC 客户端（`cognivium-client`）、`ClientConfig`、类型化 helper、`Transport` SPI、TLS 材料加载 |
| `crates/ffi` | C ABI v1.9 头文件、导出函数、句柄与输出缓冲区注册表、操作分派、安全会话与 Arrow C Stream |
| `crates/mcp-server` | `cognivium-mcp` stdio MCP 服务、能力目录、工具实现、严格 JSON 帧读取器与私有审批 broker |
| `crates/transport-tls` | 服务端 TLS 监听、证书/私钥与 CA 加载、连接会话身份、SPIFFE 提取与热重载控制 |
| `sdk/go`、`sdk/java`、`sdk/python`、`sdk/typescript` | 共享契约的四语言客户端实现与各自构建/测试 |
| `proto/cognivium/query/v1` | `query.proto` 与 `sql.proto`，定义 gRPC 流式查询和一元 SQL 的 protobuf 线格式 |
| `sdk/contract` | 端点、凭据、Golden JSON、SQL、schema/semantic 分页、保留与 C ABI 清单等共享契约 fixture |
| `docs/openapi.yaml` | HTTP/JSON v1 的 OpenAPI 3.1.0 文档，包含协议头、上下文头、审批头与错误 envelope |
| `docs/`、`scripts/`、`tests/` | 协议、TLS、MCP、SDK、C ABI、gRPC 的专项说明、检查脚本与集成/性能验证 |

### 2.2 接入面地图

| 接入面 | 入口 | 线格式 | 典型调用方 | 流式/分页 | 认证与边界 |
|---|---|---|---|---|---|
| HTTP/JSON v1 | `src/api.rs` 路由与 `POST /v1/query` 等 | JSON + HTTP 头 | 应用、运维脚本、SDK、MCP | `/v1/query/pages` 与 schema/semantic 分页 | Bearer + 可选用途/工作区；版本头；统一 envelope |
| gRPC 查询流 | `/cognivium.query.v1.QueryService/StreamPages` | HTTP/2 + protobuf | 低延迟服务、Rust gRPC 客户端 | 服务端流式 `QueryPage`，每页一个 JSON 页 | Bearer metadata；TLS 会话绑定；当前要求对象安全路径 |
| gRPC SQL | `/cognivium.query.v1.SqlService/Execute` | HTTP/2 + protobuf | 需要一元 SQL 的服务 | 单次有界请求/响应，无续页 | 与 HTTP SQL 相同授权与 deadline；`sql` feature |
| 嵌入式 Rust | `cogniviumdb::Database` 与 `src/api` router 构造器 | 进程内调用 | 同进程集成、定制运行时、测试 | Engine 原生查询/分页；`query_sql` 返回 Arrow 数据 | 调用方直接控制 `DatabaseConfig`、授权器、readiness 与 TLS 注入 |
| C ABI | `crates/ffi` 导出符号与 `cogniviumdb.h` | JSON 操作 envelope + Arrow C Stream | C/C++、其他语言 FFI 宿主 | `query_arrow` 单流、每次回调一批 | ABI 版本、句柄注册表、可选安全锚与 Bearer；panic 边界 |
| 守护进程 | `cogniviumd serve` 与子命令 | CLI/进程 + HTTP/gRPC 监听 | 运维、容器、systemd | 服务期路由由 router 提供 | 启动时校验授权源、私有文件、TLS 与监听地址 |
| 五语言 SDK | `crates/client`、`sdk/go`、`sdk/java`、`sdk/python`、`sdk/typescript` | 共享 HTTP/JSON v1；Rust/Python 另有 gRPC 消费 | 应用、服务、测试 | 显式分页 helper；不自动追页/重试 | 协议版本、HTTPS 默认、TLS 材料合同、错误保真 |
| MCP stdio | `cognivium-mcp` | JSON-RPC 风格 stdio MCP 帧 | Agent 宿主与编排器 | 工具调用同步返回；资源只读 | 工具 allowlist、环境变量 token、TLS/mTLS、私有审批 |

### 2.3 公共线上契约

多个接入面共享下列线上规则，避免每种语言或适配器产生分叉：

- **协议版本**：HTTP 头名为 `x-cognivium-protocol-version`，当前值为 `1`。请求省略该头被视为兼容默认；出现
  非空且不等于 `1` 的值会在认证前失败。所有 HTTP 响应都回写当前协议版本。gRPC 查询/SQL 路径遇到不支持的
  版本时以 `Unimplemented` 拒绝。
- **认证**：Bearer 凭据使用单个 `Authorization` 头；凭据必须是 8 到 16,384 字节的 token-safe ASCII，且
  恰好使用 `Bearer ` 前缀。删除治理还需要独立的 `x-cognivium-approval-authorization` 凭据。
- **请求上下文**：可选 `x-cognivium-purpose` 与 `x-cognivium-workspace` 头，每个值 1 到 128 字节并匹配
  `[A-Za-z0-9._:-]+`；重复头或非法值失败关闭。它们进入授权上下文并参与上下文摘要，不能被不同请求复用。
- **错误 envelope**：JSON 错误体包含 `code`、`retryable`、`message`、`trace_id` 和 `details`；查询失败可在
  `details.query_receipt_v1` 中附带不超过 32 KiB 的紧凑回执。`trace_id` 使用 UUID v7。
- **幂等与分页**：写操作需要调用方提供稳定 `Idempotency-Key`；读操作不接受无意义的幂等键。分页响应返回
  不透明 `continuation`，调用方必须原样回传；是否结束由 `complete` 或对应页协议的终态字段决定，而不是由空行
  决定。分页游标过期返回带明确代码的 `409`。
- **缓存与敏感信息**：`401`/`403`、授权提供方不可用、查询页、SQL 与 gRPC 响应使用 `Cache-Control: no-store`；
  `401` 附带 `WWW-Authenticate: Bearer`。SDK 的 `Debug`/字符串表示、错误和日志不输出 Bearer、请求正文、
  私钥或证书内容。

### 2.4 依赖方向与扩展 SPI

依赖方向保持单向：HTTP/gRPC/daemon 依赖 Engine、授权 SPI 和 TLS 传输；`cognivium-client` 只依赖共享契约与
自身传输实现，不依赖服务器内部模块；MCP 依赖 `cognivium-client`，不直接依赖数据库存储；C ABI 在同一进程内
调用 Engine 与 API 授权函数，不通过 HTTP 回环。

主要扩展点包括：

- **`AuthorizationProvider`**：定义请求授权、策略代际、查询身份代际、双主体授权、可用性、指标和观察数据。
  `SharedAuthorizer` 允许在运行期替换/重载实现，并把提供方不可用映射为可观测的失败。
- **`Transport`（Rust 客户端）**：允许测试夹具或受控运行时代理注入自定义传输；服务端同样把请求安全上下文与
  `TransportSession`、TLS 身份和数据查询见证绑定。自定义传输不绕过响应字节上限、协议头校验和信封解析。
- **router 构造器与 `RouterRuntimeSecurity`**：嵌入式集成可选择普通 router、带 readiness、带 TLS transport、
  或带授权器与对象安全控制的 router，便于在不改变路由实现的情况下组合运行期安全门禁。

---

## 3. HTTP/JSON v1 API：路由、请求上下文与错误 envelope

### 3.1 路由构造与中间件顺序

HTTP 服务使用 Axum 构造。公开构造器从 `router`、`router_with_authorizer` 到带 readiness、TLS transport 和
对象安全控制的版本逐级组合，最终把所有路由挂到共享 `AppState`。中间件按从外到内的顺序包括：

1. `protocol_version`：检查请求的 `x-cognivium-protocol-version`，决定是否继续；响应统一附带当前版本头。
2. `TraceLayer::new_for_http()`：生成 HTTP 层跟踪信息。
3. `CatchPanicLayer::new()`：把处理器 panic 转为服务器错误，避免连接处理线程直接崩溃。
4. `DefaultBodyLimit::max(max_body_bytes)`：对请求体施加硬上限；`cogniviumd` 默认 2 MiB，hook-trust 轮换
   路由另用自身更小的专用上限。
5. 路由处理器及其提取器：认证、上下文校验、deadline/分页/资源预算、Engine 调用和响应编码。

`/health/live` 只表示进程存活；`/health/ready` 同时检查数据库 ready、外部代数门禁、授权器可用性、对象安全
租户状态和 TLS transport 可用性，未通过时返回 `503` 与 `not_ready`。`/health/security` 需要 `metrics.read`
凭据，并按当前租户检查安全状态。`/metrics` 同样要求 `metrics.read`，返回数据库、授权和传输三个维度的快照。

### 3.2 路由族与资源域

路由按业务资源域组织，OpenAPI 3.1.0 文档给出完整的请求/响应契约、头字段和错误结构。主要路由族包括：

| 路由族 | 代表路径 | 能力域 | 说明 |
|---|---|---|---|
| 知识与观测 | `/v1/knowledge/external-observations`、promotions、contradictions | knowledge | 观测写入、推进、矛盾与解决；写入需要幂等键 |
| 模式与语义 | `/v1/schema/*`、`/v1/semantic/*`、`/v1/projections/*` | schema / semantic | Context、ShapeSet、Ontology、ProjectionSet 注册/激活/构建，语义文档处理、导出、图查询与分页读取 |
| 资源与删除 | `/v1/resources*`、`/v1/resources/deletions/*` | resource / deletion | 资源写入、检索、保留物清理、删除记录与双审批 hold |
| Agent Memory | `/v1/memories*`、`/v1/memory-feedback*`、`/v1/memory-consolidations*` | memory | Memory 读写/检索、反馈、审核、裁决、合并与清理 |
| 溯源与事件 | `/v1/provenance/*`、`/v1/execution-receipts/*`、`/v1/events/outbox*` | provenance / receipt / event | 溯源引用、执行回执、事务 outbox 读取与确认 |
| 查询与检索 | `/v1/query`、`/v1/query/pages`、`/v1/retrieval/graph-rag`、`/v1/graph/analytics` | query / retrieval / semantic | 查询语言、分页查询、GraphRAG 与图分析；分页受查询 witness 保护 |
| 索引与审计 | `/v1/indexes/*`、`/v1/audit*` | index / audit | 索引代际构建、激活、回滚、回收、健康；查询审计与查询审计分页 |
| 平台治理 | `/v1/security/hook-trust/rotate`、复制与保留路由 | security / replication / retention | hook trust 轮换、复制读取/写入、保留代际、补追、回收、scrub 与激活/回滚 |
| 可选 SQL | `/v1/query/sql` | query（+ retrieval/semantic） | 仅 `sql` feature 启用；同一查询授权边界，额外输入需对应能力 |

各路由在提取器中声明精确的 `Action`，而不是只检查“是否已登录”。这使同一个租户内的只读分析、写入、
索引管理、审计读取、删除治理和保留管理能够使用不同能力集合，且资源域检查会阻止跨域冒用。

### 3.3 请求安全上下文与授权管线

`Action` 定义了 30 个稳定能力字符串：`metrics.read`、`knowledge.read/write/manage`、`schema.read/manage`、
`semantic.read/write`、`resource.read/write/manage`、`memory.read/write/manage`、`provenance.read/write`、
`receipt.read/write`、`event.read/ack`、`query.execute`、`retrieval.execute`、`index.read/manage`、
`audit.read`、`deletion.govern`、`knowledge.manage`、`replication.read`、`retention.read/manage`、
`security.policy.manage`。保留管理动作要求租户为 `system`。

请求进入处理器时，授权提取器执行以下顺序：

1. 从明确的 `Authorization` 头解析唯一 Bearer 凭据，拒绝缺失、重复或不符合 token-safe ASCII 的值。
2. 从 `x-cognivium-purpose` / `x-cognivium-workspace` 请求头读取可选上下文，拒绝重复或非法字符。
3. 以当前 action 构造 `RequestSecurityContext`，确定资源域并把请求交给 `authorizer.authorize(...)`。
4. 生成 `AuthorizedPrincipal`，包含租户、主体、有效能力位图、策略代际、上下文摘要、可选凭据到期时间和
   绑定后的传输会话身份。上下文摘要绑定数据库身份、授权器代际、mTLS/SPIFFE 身份、TLS 叶证书指纹等要素，
   使同一 Bearer 不能跨不同数据库或传输会话复用。
5. 在读取请求体之前完成授权；处理器随后才解析 JSON 或 protobuf 请求体。这样未授权请求不会触发业务解析
   和大对象分配。

查询路径在对象安全启用时走更严格的“数据查询身份桥”：`authorize_data_query` 将原始凭据转换为带生命周期
见证的 `SecurityQueryPrincipal`，并收紧到凭据/TLS 会话/请求预算中最早的截止时间。查询页续页与 gRPC 流在
产出页面、交付 DATA 帧和取消时都会复核该见证；凭据到期、授权器代际变化、传输会话变化或查询身份摘要
不一致均失败关闭。

删除治理路由使用双主体提取器：主 Bearer 来自 `Authorization`，审批 Bearer 来自
`x-cognivium-approval-authorization`。两者必须属于同一租户、不同主体、同一策略代际，并在同一授权器快照
下通过 `authorize_pair`；任一条件不满足都返回 `403`。授权器不可用时返回 `AUTHORIZATION_PROVIDER_UNAVAILABLE`
并附带 `no-store`，而不是退化为允许。

```mermaid
sequenceDiagram
    participant Caller as 调用方
    participant Transport as TLS/mTLS 传输
    participant Version as 协议版本中间件
    participant Auth as 授权与安全上下文
    participant Handler as 路由处理器
    participant Engine as Engine/治理层
    participant Sink as 响应与审计
    Caller->>Transport: 请求 + Bearer + 可选上下文头
    Transport->>Version: 解密后的 HTTP/2 或 HTTP/1.1 请求
    Version->>Version: 校验协议版本头
    alt 版本不支持
      Version-->>Caller: 400 UNSUPPORTED_PROTOCOL_VERSION 或 gRPC Unimplemented
    else 版本有效
      Version->>Auth: 传递请求头
      Auth->>Auth: 解析 Bearer、上下文与策略快照
      alt 认证或授权失败
        Auth-->>Caller: 401/403 或 gRPC UNAUTHENTICATED/PERMISSION_DENIED
      else 授权通过
        Auth->>Handler: AuthorizedPrincipal + deadline + 摘要
        Handler->>Engine: 执行读取、写入或查询
        Engine-->>Handler: 结果或错误
        Handler->>Handler: 复核 readiness 与见证
        Handler-->>Sink: 响应、流帧、指标与 no-store/审计
        Sink-->>Caller: JSON envelope 或 gRPC trailers
      end
    end
```

### 3.4 错误 envelope、响应头与幂等

HTTP 错误响应的形状由 `ApiError` 和 `ErrorEnvelope` 固定：

```json
{
  "code": "CODED_CONFLICT_EXAMPLE",
  "retryable": false,
  "message": "human-readable bounded error",
  "trace_id": "0192f1d0-...-uuid-v7",
  "details": {
    "query_receipt_v1": "{...}"
  }
}
```

状态与代码映射遵循一致规则：

| 错误类别 | HTTP 状态 | `code` 规则 |
|---|---|---|
| 未认证 / 禁止 | `401` / `403` | `UNAUTHORIZED` / `FORBIDDEN`；`401` 附带 `WWW-Authenticate: Bearer` |
| 未找到 | `404` | `NOT_FOUND` |
| 无效输入或序列化失败 | `400` | `INVALID_REQUEST` |
| 冲突 / 已打开 / 带码冲突 | `409` | `CONFLICT` 或具体业务代码 |
| 超出 deadline | `408` | `DEADLINE_EXCEEDED` |
| 背压或资源不足 | `503` | 具体资源代码（如 `QUERY_WIRE_MEMORY`） |
| 需要恢复 / 不可用 | `503` | 具体恢复或安全代码 |
| I/O、损坏或不兼容格式 | `500` | `INTERNAL_ERROR` |

只有 `Error::Backpressure` 会把 `retryable` 设为 `true`；其余错误即使调用方可以修正请求，也不会被误标为
“稍后重试即可”。`401`、`403` 和授权提供方不可用响应被标记为 `no-store`，避免代理或共享缓存保留失败语义。
查询页和 SQL 响应同样使用 `no-store`，并在流式正文中保持内容长度/大小上限和有界背压。

写路由普遍要求 `Idempotency-Key`。服务端把幂等键与租户、操作和请求语义一起保存，重复请求返回原有结果或
产生明确冲突；调用方在超时后必须复用同一幂等键和完整请求恢复，而不是生成新键重放。分页接口则禁止发送
幂等键。查询失败携带的 `query_receipt_v1` 只作为有界诊断信息，不替代稳定的 HTTP 状态和主错误代码。

---

## 4. gRPC 流式查询、受限只读 SQL 与流控

### 4.1 Protobuf 服务与消息契约

gRPC 使用两个独立的 protobuf 服务，均位于 `cognivium.query.v1` 包：

```proto
service QueryService {
  rpc StreamPages(StreamPagesRequest) returns (stream QueryPage);
}

message StreamPagesRequest {
  bytes query_json = 1;
  uint32 page_rows = 2;
  enum Execution {
    EXECUTION_UNSPECIFIED = 0;
    MATERIALIZED = 1;
    STREAMING = 2;
    AUTO = 3;
  }
  Execution execution = 3;
}

message QueryPage {
  bytes page_json = 1;
}
```

`query_json` 是 v1 查询语言的 UTF-8 JSON 请求体，编码规则与 HTTP 查询相同；`page_rows` 为零时使用引擎默认
分页大小；`execution` 映射到与 HTTP 分页相同的 `Materialized`、`Streaming`、`Auto` 策略，`Unspecified` 被
拒绝而不是猜测。响应 `page_json` 是同一套分页页 JSON，包含 `complete`、可选 `total_rows`、行数据以及
不透明续页标识。

`SqlService.Execute` 声明一元 `SqlRequest { bytes request_json = 1; }` 到
`SqlResult { bytes result_json = 1; }`。两个字段都携带与 `POST /v1/query/sql` 相同的 JSON 请求和结果结构，
包括列顺序、行、扫描统计和截止时间语义。服务端仅在以 `sql` feature 构建时注册该服务及其 HTTP 路径。

### 4.2 HTTP/2 帧传输与状态映射

gRPC 路由只接受 HTTP/2，`content-type` 必须为 `application/grpc` 或 `application/grpc+proto`；若出现
`grpc-encoding`，只允许 `identity`。请求体采用标准 gRPC 五字节前缀（压缩标记为 0、四字节消息长度）加
protobuf payload，长度必须与声明精确匹配。响应同样以 gRPC 帧发送，并统一使用 `Cache-Control: no-store`。

`grpc-timeout` 只允许单个值，支持 `H/M/S/m/u/n` 单位；它与客户端/服务端预算取最早截止点。所有错误通过
HTTP/2 trailers 的 `grpc-status` 返回，不把内部错误文本直接放入 `grpc-message`；只有白名单中的资源代码会作为
`grpc-message` 暴露。规范映射如下：

| 内部错误 | gRPC 状态 | 说明 |
|---|---|---|
| `Unauthorized` | `UNAUTHENTICATED` | Bearer 缺失、无效或过期 |
| `Forbidden` | `PERMISSION_DENIED` | 能力不足、租户/约束不满足或对象安全拒绝 |
| `InvalidInput` / `Serialization` | `INVALID_ARGUMENT` | JSON/protobuf/帧格式或参数错误 |
| `DeadlineExceeded` | `DEADLINE_EXCEEDED` | 流总期限、页生产期限或客户端超时耗尽 |
| `NotFound` | `NOT_FOUND` | 目标不存在 |
| 授权器/对象安全/readiness 不可用 | `UNAVAILABLE` | 需要稍后重试或运维恢复 |
| 背压与资源不足 | `RESOURCE_EXHAUSTED` | 可附带白名单资源码 |
| 冲突 | `FAILED_PRECONDITION` | 状态或游标前置条件不满足 |
| 协议版本不支持或 HTTP/2/内容类型不匹配 | `UNIMPLEMENTED` | 传输层直接拒绝 |
| 内部 I/O、损坏或未预期错误 | `INTERNAL` | 不泄漏内部原因 |

`StreamPages` 当前要求请求经过对象安全启用路径（否则返回 `FAILED_PRECONDITION`），并需要 TLS 传输会话
与 `query.execute` 能力（对象安全下还要求 `resource.read`）。这反映其设计目的是把“已治理、可复核”的分页
引擎暴露为 gRPC 流，而不是绕过安全模型的快捷通道。

### 4.3 分页生产、帧所有权与背压

`StreamPages` 的实现是一个受门控的后台页生产任务加一个 HTTP body 流：

- **工作门控**：服务端使用全局分页工作信号量，容量取可用并行度的二分之一并封顶为 16，避免查询流占满所有
  执行线程。每个页在 `spawn_blocking` 中同步生产，生产前检查总期限与 readiness。
- **单页排队**：每个流只通过容量为 1 的 mpsc 通道向发送端排队一页，生产者必须等待前一帧被 HTTP/2 层取走，
  从而把客户端消费速度反向传播为背压，而不是无限缓存页面。
- **帧所有权**：每一页先构造包含编码字节、内存预留（`MemoryReservation`）、wire witness 和期限的
  `FrameOwner`。只有 readiness 与查询 witness 复核通过后，才把数据帧交给 HTTP/2；若复核失败、期限耗尽或
  body 被 drop，`PendingFrame` 会回滚页面会话并释放预留。
- **权威竞争重试**：对象策略/标签/安全健康读取遇到权威竞争类背压时，服务端最多重试 16 次，并使用 1 到
  8 毫秒的退避，且不得越过总期限；其他错误立即以规范状态终止。
- **续页会话清理**：生产者跟踪最新和前一页的 continuation token，下一帧产生后旧 token 被替换；流 drop 时
  取消当前及前一页会话，防止放弃的流继续占用查询页容量。
- **截止时间与完成**：总期限覆盖请求解析、帧生产、工作信号量等待、客户端消费和发送。成功流在发送带有
  `complete` 的最后一页后送出 `grpc-status: 0`；客户端必须同时看到该页完成标记和最终状态 `0` 才能判定成功。

这种结构把“结果正确性”与“传输背压”放在同一个所有权对象里：业务数据不能脱离资源预算被复制到无界队列，
取消或断连也不会留下可被再次利用的分页能力。

### 4.4 受限只读 SQL 的 HTTP 与 gRPC 路径

SQL 能力由构建期 `sql` feature 打开，HTTP 路由为 `POST /v1/query/sql`，gRPC 路由为
`/cognivium.query.v1.SqlService/Execute`。两者复用同一组 `QueryExecute` 提取器与 `sql_route::prepare`
逻辑，只是输入帧和响应编码不同。

主要约束包括：

- **请求上限**：`deadline_ms` 为 1 到 30,000 毫秒，`max_rows` 为 1 到 10,000，SQL 文本上限为 16 KiB；
  默认 `max_rows` 为 1,000。`max_scan_rows` 等扫描/候选预算必须为正，并受 Engine 的执行预算约束。
- **只读边界**：拒绝 `COPY`、文件 I/O、`read_csv`、DDL、切换租户以及不支持的会话参数；SQL 只能在当前
  认证租户与快照内读取治理后的表/视图，不能被用作任意文件访问或数据库管理入口。
- **额外资源域**：请求携带 `retrieval` 时需要同时具备 `retrieval.execute`，携带 `graph` 时需要同时具备
  `semantic.read`；第二次授权还会检查租户、主体和策略代际一致。启用对象策略时，SQL 不接受这两种额外输入，
  而是通过受治理的 SQL 路径执行。
- **授权与内存回收**：HTTP 与 gRPC 都在响应交付前复核 readiness 和 wire witness；编码后的响应受查询线内存
  预算管理，drop 或流结束后释放。错误和成功响应均使用 `no-store`，gRPC 响应无续页、无自动重试。
- **gRPC 一元语义**：服务端在读取完有界请求体后按最早的 `grpc-timeout`、服务期限和请求 `deadline_ms` 执行，
  一次性返回完整有界结果并以 trailers 给出终态；如果请求体或结果超出上限，返回 `RESOURCE_EXHAUSTED` 或
  `INVALID_ARGUMENT`，不会截断为看似成功的部分结果。

嵌入式调用方可通过 `Arc<Database>::query_sql(tenant, &request).await` 使用同一 SQL 能力，返回携带 Arrow
`SchemaRef` 与 `RecordBatch` 的 `SqlResponse`；HTTP/gRPC 的 JSON 线格式由同一执行结果编码而来。

---

## 5. 嵌入式 Rust API 与 C ABI

### 5.1 嵌入式 Rust API

进程内集成直接使用 `cogniviumdb::Database`。`DatabaseConfig` 描述数据目录、访问模式、存储与复制/保留相关
参数；`Database::open`、`open_with_runtime` 和 `open_encrypted` 负责创建或打开数据库并与运行时绑定。
打开后可调用 Engine 提供的观测/Claim/Resource/Memory/语义/索引等读写方法、`metrics` 快照以及
`verify`、`backup`、`checkpoint`、`checkpoint_range` 等运维操作。

根 crate 的 `src/lib.rs` 标记 `#![forbid(unsafe_code)]`，说明嵌入式上层 API 自身不包含不安全代码，并把
Engine、资源预算、索引/语义类型、安全与保留 API 统一重新导出。需要 HTTP/gRPC 服务的嵌入场景可以使用
`api::router`、`api::router_with_authorizer`、带 readiness/transport/object-security 的构造器，以及
`HotRouter`/`RouterRuntimeSecurity` 组合运行；这些构造器不复制业务逻辑，只把同一 Engine 绑定到路由器。

嵌入式使用方承担进程级生命周期责任：确保数据目录、私有文件权限、授权器可用性、readiness 门禁和 TLS
监听由部署环境正确配置；`Database` 的 `Arc` 引用和查询页会话必须在取消或关闭流程中被正确释放。对于加密
数据库，应使用对应的加密打开路径与指标类型，而不是自行绕过封装读取文件。

### 5.2 C ABI 版本、导出与句柄模型

C ABI 定义在 `crates/ffi/include/cogniviumdb.h`，当前版本编码为 v1.9（major 1、minor 9）。稳定导出入口包括：
`cognivium_abi_version`、`cognivium_v1_open`、`cognivium_v1_close`、`cognivium_v1_execute_json`、
`cognivium_v1_refresh_security`、`cognivium_v1_query_arrow` 以及 `cognivium_v1_buffer_free`。头文件同时内嵌
Arrow C Data/C Stream 接口结构定义，调用方无需依赖 Rust 类型。

核心模型如下：

- **句柄**：`CogniviumHandle` 是注册表中的非零、单调且不复用的 64 位标识。`open` 成功返回句柄和空错误；
  失败返回 `handle_out = 0` 和有限 UTF-8 JSON 错误。注册表最多保留 4,096 项句柄；`close` 移除句柄并使
  后续操作返回 `INVALID_HANDLE`，已取得数据库引用的在途操作可能完成。
- **缓冲区**：`CogniviumBuffer` 包含数据指针、长度和 `allocation_id`；调用方必须对非空输出调用
  `cognivium_v1_buffer_free` 恰好一次，释放后结构被清零。全局最多保留 65,536 个输出缓冲区，总量上限为
  512 MiB；`RESOURCE_EXHAUSTED` 提示调用方降低并发或先释放旧缓冲区。
- **输入/输出上限**：打开配置 64 KiB；单次 execute 输入 16 MiB；单次结果 64 MiB；进程级在途输入总预算
  256 MiB。输入被复制进清零的 `OwnedInput` 后才解析，避免持有调用方指针或保留未清零容量。
- **状态码**：`OK=0`、`INVALID_ARGUMENT=1`、`INVALID_HANDLE=2`、`INVALID_OPERATION=3`、
  `DATABASE_ERROR=4`、`INVALID_BUFFER=5`、`INTERNAL_ERROR=6`、`RESOURCE_EXHAUSTED=7`、`PANIC=255`。
  每个导出函数都用 `catch_unwind` 包裹；生产构建使用 `panic=abort`，因此 panic 不会跨越 C 边界展开。

`cognivium_v1_execute_json` 使用统一操作 envelope：
`{"tenant":"...","idempotency_key":"...","request":{...}}`，按 `operation` ID 返回完整 JSON 成功或错误，
绝不返回借用的数据库视图。操作 ID 1 到 28 覆盖查询、写入、GraphRAG、答案验证、Resource CRUD/搜索、
Memory CRUD/列表/搜索/清理、outbox/ack、删除记录与 hold、Memory 反馈/审核/裁决/合并等；v1.9 在尾部增加
26 到 28 的反馈裁决及查询操作，旧的 1 到 25 保持数值和语义稳定。mutation 操作必须提供幂等键。

### 5.3 操作分派与安全会话

FFI 的 `dispatch` 把操作转换为对 Engine 的调用，并与 Rust API、HTTP 和 gRPC 共享唯一的业务规则。安全相关
行为按配置分层：

- **普通打开的数据库**：Resource/Memory 等基础读写按调用方提供的 envelope 执行；在 `security_anchor_control_file`
  未配置时，不启用对象安全写入治理。
- **带安全锚的打开**：`open` 配置中的 `api_keys` 字符串与绝对路径 `security_anchor_control_file` 必须同时
  提供。此时 operation 5 和 7（Resource upsert/delete）要求 `initiator_bearer_token`，并可接受可选的
  `purpose` 与 `workspace`；其他受治理操作也通过信封中的 Bearer 字段认证。
- **反馈与删除治理**：Memory feedback/consolidation 相关写操作要求发起人 Bearer；删除 hold 建立/解除要求
  同时提供 `initiator_bearer_token` 与 `approval_bearer_token`，由 Engine 和 API 授权层执行与 HTTP 路由
  相同的双主体、同租户、异主体、同策略代际检查。主体、租户、authority 和 policy generation 均从凭据与会话
  派生，不会接受 body 中的提权字段。
- **安全刷新**：`cognivium_v1_refresh_security` 序列化同一句柄的刷新调用，不持有全局注册表锁；返回包含
  `refresh_interval_ms` 的有限 JSON。宿主必须按该间隔刷新，陈旧或失败的授权源会拒绝认证写操作。安全句柄在
  打开后返回前会先执行一次刷新，失败则打开失败。

C ABI 不通过 HTTP 回环，也不把 Rust trait 暴露给 C；因此它适合嵌入已有宿主进程或连接其他语言的 FFI 层，
但调用方必须严格遵守指针、缓冲区、并发回调与关闭顺序合同。

### 5.4 Arrow C Stream 与 C 边界约束

`cognivium_v1_query_arrow` 打开一个认证的 Arrow C Stream。输入是有界 JSON 对象，包含
`initiator_bearer_token`、`request`（`QueryRequest`）、可选 `purpose`/`workspace`、`page_rows` 和
`execution`；只有配置了安全锚控制文件的安全句柄才能使用。流有一个 1 到 30,000 毫秒的总请求期限，每次
`get_next` 都重新认证原始 Bearer，并最多返回一个受治理批次。

边界规则包括：

- `stream_out` 与 `error_out` 必须是不重叠的可写存储；成功时调用方必须且只能调用一次 `stream.release`。
- 每个返回的 `ArrowArray` 必须独立释放，即使它已经在 `stream.release` 或 `cognivium_v1_close` 之后；调用方
  不得复制或修改 Arrow 结构。
- 同一流的回调和 `release` 必须串行化；数据库关闭可以与该流并发执行。`get_last_error` 返回稳定代码，有效
  到下一次回调或释放。
- Arrow C Stream 将查询结果的类型信息与批次按 Arrow C Data Interface 交付，适合零拷贝式接入分析宿主；
  但安全与期限检查仍逐批执行，不会因宿主不消费而跳过授权或无限保留结果。

当前 ABI 边界仍有明确未完成项：并非所有管理面操作都有 C ABI 导出，包签名、跨版本消费者 fixture、Valgrind
与长期 ABI soak 仍开放。`scripts/check-client-abi.sh` 覆盖 Rust 测试、C11/C++17 头文件、共享/静态链接、
符号 allowlist 以及 ASan/UBSan；其中本地记录不把未执行的 LSan 记作泄漏扫描通过。

---

## 6. `cogniviumd` 守护进程与运维命令

### 6.1 子命令与运维职责

`cogniviumd` 是单一二进制，同时提供数据库服务和离线运维/管理入口。主要子命令按职责分组：

| 类别 | 子命令 | 职责 |
|---|---|---|
| 服务 | `serve`、`serve-encrypted`、`serve-encrypted-multi` | 普通服务、仅加密健康/受认证运维指标、隔离加密数据库的有界静态目录服务 |
| 加密运维 | `checkpoint-encrypted`、`audit-encrypted-key-dependencies` | 创建/刷新加密历史检查点，审计本地历史密钥依赖 |
| 安全与信任 | `security-anchor`、`hook-trust` | 本地宿主策略/独立锚管理，hook trust 快照迁移与轮换规划 |
| 备份恢复 | `verify-backup`、`restore`、`migrate`、`replica-seed` | 只读校验备份、恢复到新目录、迁移支持格式、复制已验证物理备份为副本代际 |
| 存储维护 | `verify`、`backup`、`checkpoint`、`checkpoint-range` | 完整性检查、物理备份、检查点和半开存储键范围搬迁 |

离线命令通常以 `--data-dir`/`--directory`/`--source`/`--output` 指定目录，并拒绝把结果覆盖到已有目标；
`restore`/`migrate`/`replica-seed` 要求显式源和新输出目录，防止误覆盖。`verify-backup` 只校验备份文件完整性，
不会打开或修复被校验的数据库。`checkpoint-range` 使用半开存储键范围和提交水位，便于在保留全局 WAL 锚点的
前提下执行分区维护。

### 6.2 `serve` 的启动配置与校验

`serve` 的默认监听本机 IPv4 回环地址的 8080 端口，默认数据目录为 `./data`，默认请求体上限为 2 MiB。启动时要求
以下四种授权来源中**恰好一个**存在：

- `--api-keys` 或环境变量 `COGNIVIUM_API_KEYS`；
- `--api-keys-file` 或 `COGNIVIUM_API_KEYS_FILE`；
- `--signed-token-trust-file` 或 `COGNIVIUM_SIGNED_TOKEN_TRUST_FILE`；
- `--oidc-authorization-file` 或 `COGNIVIUM_OIDC_AUTHORIZATION_FILE`。

多个来源或缺失来源会在参数解析阶段失败。API Key 文件要求绝对路径、非符号链接的普通私有文件，Unix 权限
必须为 `0400` 或 `0600`；静态 Key 文件上限 8 MiB，signed-token trust 文件为严格 JSON 且上限 1 MiB。授权文件
和 TLS 材料在打开数据库与监听之前完成初始校验，避免服务在错误配置下对外监听。

其他关键选项包括：

- `--security-anchor-control-file`：可选的独立对象安全锚控制文件；与授权来源/运行时安全门禁共同决定
  对象安全是否启用。
- `--api-keys-reload-interval-ms` 或 `--authorization-reload-interval-ms`：授权重载周期，范围
  250 到 300,000 毫秒，两者互斥。
- `--max-body-bytes`：HTTP 请求体硬上限；`--index-maintenance-interval-ms`：索引维护周期。
- 复制相关：`--access-mode` 为 `read-write` 或 `read-only-replica`；`--managed-replica` 只允许与
  `read-only-replica` 组合；`--replica-scrub` 要求受管副本；`--replica-refresh-interval-ms` 范围
  100 到 300,000 毫秒，回收间隔为 0（禁用）或 1,000 到 86,400,000 毫秒，单次回收代际上限 1 到 256。
- TLS/存储选项由 flatten 的 `TlsOptions` 与 `StorageTuning` 提供；TLS 重载周期同样限制在
  250 到 300,000 毫秒之间，并与授权重载选项区分。

`serve` 的 `Debug` 表示和日志对凭据与加密配置文件路径做脱敏处理，参数解析测试也验证错误/调试输出不携带
静态 Key 或敏感路径。

### 6.3 运行期任务与优雅关闭

服务启动后，除 HTTP/gRPC 监听外还会按配置启动若干维护任务：索引维护、受管副本刷新与低频率回收、对象安全
锚运行期、授权来源重载以及 TLS 材料重载。授权重载与 TLS 重载都通过受控快照替换，不在每个请求热路径读取
文件；TLS 监听使用可重载控制器维护当前证书/私钥与可选的客户端 CA，并为每次连接生成包含代际和 mTLS/SPIFFE
身份的 `TransportSession`，该会话再参与授权上下文摘要计算。

日志使用 JSON 事件格式与 `QuerySafeJson` 事件格式化器，避免把敏感请求字段直接打入日志。收到 SIGTERM 或
Ctrl-C 时，守护进程执行优雅关闭：停止接受新请求、取消/排空受控运行期任务、关闭监听并释放数据库和 TLS
资源。对客户端而言，连接关闭、在途流取消和未完成的 durable 写入应按各自协议和幂等键语义恢复，而不是假设
服务端已经提交或回滚了未知结果。

### 6.4 常用运维示例

以下命令展示普通部署的最小形状；生产环境必须使用 TLS/mTLS、私有权限文件、专用系统用户和受范围的凭据。

```bash
# 启动本地普通服务（仅用于受控的本地环境）
cogniviumd serve \
  --data-dir /srv/cognivium/data \
  --api-keys-file /run/secrets/cognivium-api-keys \
  --api-keys-reload-interval-ms 1000

# 存活与就绪检查
curl -4 http://localhost:8080/health/live
curl -4 http://localhost:8080/health/ready

# 备份、校验与恢复
cogniviumd backup --data-dir /srv/cognivium/data --output /srv/cognivium/backup
cogniviumd verify-backup --directory /srv/cognivium/backup
cogniviumd restore --source /srv/cognivium/backup --output /srv/cognivium/restored
```

`verify`、`checkpoint`、`checkpoint-range`、`replica-seed`、`serve-encrypted` 与 `serve-encrypted-multi`
各有独立的必需参数和边界限制，应以 `cogniviumd <command> --help` 及对应部署文档为准。生产服务不应通过
明文 HTTP 暴露在非 loopback 地址；`--api-keys` 命令行参数也不适合长期出现在进程列表中，应优先使用受限
权限文件或 sops/编排器注入的环境/文件。

---

## 7. 五语言 SDK 与跨语言契约

### 7.1 共享契约与语言实现

SDK 层为同一套 HTTP/JSON v1 契约提供五个实现：Rust 客户端位于 `crates/client`（crate 名
`cognivium-client`），Go 要求 1.22，Java 8 使用标准库/Java 8 编译目标，Python 要求 3.10+，TypeScript
运行于 Node.js 20+。它们共享以下行为：

- 发送并校验 `X-Cognivium-Protocol-Version: 1`；响应缺少协议版本或版本不匹配会被视为协议错误。
- 默认只允许 HTTPS，禁止重定向，不自动重试非幂等调用；请求、响应、连接与总 deadline 都有硬上限。
- 只有调用方显式允许时才可在 loopback 地址使用 HTTP；`allow_insecure_loopback` 等选项不会放行非 loopback。
- 共享 `sdk/contract` 中的路径转义、错误 envelope、未知字段保真、断言/写入终态、SQL、schema/semantic 分页、
  保留管理和 C ABI 清单；各语言用同一组 Golden fixture 做线格式和边界验证。
- Bearer token、`Authorization` 值和请求正文不会出现在 SDK 对象的字符串表示、Debug 输出或错误文本中。

Rust 客户端同时提供低层 `execute`/`execute_with_context`/`execute_binary` 与高层 helper；其他语言提供
各自习惯的客户端类/模块、同步或异步 API（Python 同时提供同步/异步），但都保持端点和错误语义一致。

### 7.2 分页与类型化读取 helper

五个 SDK 均提供 `query_page`/`QueryPage` helper，固定调用 `POST /v1/query/pages` 且不发送幂等键。首请求
包含 `query`、可选 `page_rows` 与可选 `execution`：

- `materialized` 是兼容缺省值；
- `streaming` 只适用于无关系、聚合、显式排序和 `EXPLAIN` 的单一 Claim 或 Resource 查询；
- `auto` 允许服务端在执行源读取前安全选择策略；
- 续页只发送不透明 `continuation`，不得再次指定 execution 策略；SDK 不解析、记录或跨进程保存分页能力。

响应中的 `complete` 是终止依据，而非空 `rows`；未完成的流式页可能返回 `total_rows: null`。`409` 搭配
`QUERY_PAGE_EXPIRED` 表示 TTL、回收、租户或服务进程变化导致会话失效，调用方必须从头开始完整查询，不能
把旧页与新页拼接。

除查询分页外，五个 SDK 还提供：

- **Schema catalog 单页读取**：Context、ShapeSet、Ontology、ProjectionSet 的通用单页方法与四个便利方法。
  调用方显式传递 opaque `continuation`，并保持原 `limit` 与 `maximum_output_bytes`；SDK 不自动追页或重试，
  `409` 搭配 `SCHEMA_PAGE_CURSOR` 表示 schema 版本、进程或授权范围变化。
- **语义派生与投影行分页**：首次请求可固定 `snapshot_seq` 或 `generation`，响应返回服务端冻结的精确 u64
  选择器和 opaque continuation；续页必须保持原 `limit`、`maximum_examined`、`maximum_output_bytes` 与
  `deadline_ms`。对应方法在 Rust/Python 为 `semantic_derived_page` / `projection_rows_page`，Go 为
  `SemanticDerivedPage` / `ProjectionRowsPage`，Java 为 `semanticDerivedPage` / `projectionRowsPage`，
  TypeScript 使用小驼峰同名方法；`409` 搭配 `SEMANTIC_PAGE_CURSOR` 不自动重试或切换代际。

所有分页 helper 都保留未知字段和有限浮点值，严格校验闭合 envelope、资源/代际证明与双时态可见性；单次方法
调用只发一个无 body GET（服务端不为分页 GET 接受幂等/审批头），不会替调用方做一致性选择。

### 7.3 写入、SQL、索引与保留管理 helper

五语言 SDK 对写入和治理操作采用“原样映射、显式幂等”的原则：

- **写入**：需要幂等的写操作强制调用方提供稳定的原始 `Idempotency-Key`（长度 1 到 64 项请求模型与服务端
  OpenAPI 对齐）；读操作拒绝无意义的幂等键。SDK 不会自动生成重试键或在超时后重放。
- **SQL**：`query_sql`/`QuerySQL`/`querySql` 调用 `POST /v1/query/sql`，请求/响应示例见
  `sdk/contract/v1-sql.json`。结果保留列顺序、重复行和空值；使用当前快照时省略 `snapshot_seq`，
  也可显式提供 `valid_time`、`max_rows`、`max_scan_rows`、`deadline_ms`。检索/图输入需要额外交付
  `retrieval.execute` 或 `semantic.read`；对象策略 SQL 不开放额外输入。
- **加密索引生命周期**：五个 SDK 原样映射 `serve-encrypted` 的六个有界入口：build、active read、
  exact read、activate、rollback、reclaim。读取需要 `index.read`；build/activate/rollback/reclaim 需要
  `index.manage`、`system` 租户与调用方持久化原始幂等键。index ID 在联网前校验并按单一路径段转义，
  exact read 拒绝 generation 0；不暴露 KMS key、加密 profile、物理路径或 manifest 摘要。
- **保留管理**：各语言提供保留代际/健康读取、注册/build/fail、激活/回滚、scrub、回收与 catch-up 等
  typed helper；大整数保持精确 u64（TypeScript 返回 `bigint`，Java 输入使用 `BigInteger`，Go 使用
  `uint64`，Python 使用精确 `int`）。帮助方法不会自动翻页、刷新 CAS 或补足期限，整体仍处于 Partial，
  不能据此宣称完整保留管理面已完成。

### 7.4 错误、精度与验证状态

SDK 对 HTTP 错误保留状态码、协议版本、`trace_id`、错误 envelope 和可选解析的 `details`；未知字段被保留
而不是静默丢弃。Rust gRPC 客户端通过 `ClientError::GrpcServer` 暴露规范 gRPC 状态、可重试标志和白名单
资源码，不返回 `grpc-message` 原文、metadata、查询文本或 TLS 材料。SDK 不把 `409` 或网络超时转换为自动
重试，调用方必须基于稳定幂等键和业务前置条件决定后续动作。

当前的验证状态需要按范围理解：Rust、Go、Java、Python、TypeScript 的共享契约、边界与打包门禁在各自
已声明的切片内通过；Python/TypeScript 的 GraphRAG 类型化完整响应和 learned-sparse 溯源、签名 hold E2E
等也有专项证据。但“某些 helper 已接线并通过”不等于全部成功路径与所有管理端点已完成类型化覆盖，包仓库
SBOM/签名发布、长期兼容矩阵和跨版本验证仍在开放，因此 README 将 SDKs/C ABI/MCP/gRPC 统一标为
**Partial**。

---

## 8. `cognivium-mcp` 适配器、工具白名单与批准流

### 8.1 进程模型与 MCP 协议边界

`cognivium-mcp` 是一个 stdio MCP 服务器，不直接打开数据库目录，而是复用 Rust SDK 通过稳定 HTTP API 与
`cogniviumd` 通信。它要求客户端支持 MCP 协议修订 `2026-07-28` 的 `server/discover` 和逐请求 `_meta`
协商；工具列表以 `tools/list` 返回的当前精确 schema 为准，不由宿主猜测参数。

标准输出专用于协议帧，结构化审计写入标准错误。`StrictJsonLineReader` 在通用 JSON 解码之前先验证完整帧，
拒绝重复对象字段（包括 Unicode 转义后的等价 key）、畸形 JSON/UTF-8、深度或节点超限。stdin 正常 EOF 表示
请求输入半关闭，服务端在 `COGNIVIUM_MCP_EOF_DRAIN_TIMEOUT_MS` 窗口内排空已提交响应；读取错误、帧超限或
reader 被丢弃会立即取消在途上游 future 并释放准入槽。当前仅支持 stdio；远程 transport 在认证、Origin、
代理信任与限流门禁完成前保持禁用。

### 8.2 工具白名单与只读资源

默认工具全部只读，共五个：

- `cognivium_query`：执行稳定的 `/v1/query` 查询；
- `cognivium_graph_rag`：执行 GraphRAG 检索；
- `cognivium_memory_search`：检索 Agent Memory；
- `cognivium_memory_feedback_search`：按固定 Memory/Claim/Evidence/QueryAnswer 目标有界读取不可变反馈；
- `cognivium_semantic_export`：导出 JSON-LD 或 N-Quads，并返回完整 proof 元数据。

提供三个只读 MCP 资源用于启动诊断：`cognivium://server/capabilities`、`cognivium://server/tool-schemas`
与 `cognivium://server/health`（绑定数据库的实时 readiness）。部署者可通过 `--tools` 传入逗号分隔的精确
allowlist；不在 allowlist 中的工具不会出现在能力目录中，也不会被执行。

默认关闭、必须显式启用的工具包括：

- **写入类**：`cognivium_ingest`、`cognivium_memory_upsert`、
  `cognivium_memory_feedback_record`、`cognivium_memory_feedback_record_reviewed`、
  `cognivium_memory_consolidate`。每次调用必须提供调用方生成的稳定 `idempotency_key`；普通反馈需要
  `memory.write`，reviewed feedback 和 consolidation 需要 `memory.manage`。subject 与 authority 始终取自
  绑定 token，而不是工具参数。
- **保留与审计管理**：catch-up 七个工具、保留代际读取/注册/build/fail/激活/回滚/scrub/回收，以及
  `cognivium_query_audit_history`。这些工具要求真正的 system scope 与对应 `retention.read`/
  `retention.manage`/`audit.read`，不会因为启用工具而自动授予读取权限。审计工具必须提供 `expected_tenant`
  用于核对响应租户，`after_seq`/`through_seq` 使用规范十进制字符串；不自动重试或推进游标。scrub 是 fresh
  只读物理检查，不接受 key/approval，不缓存或重放成功，断连不代表后台检查已停止。
- **删除治理**：`cognivium_deletion_hold_establish` 与 `cognivium_deletion_hold_release`，通过私有双审批
  流工作，详见 8.4。

### 8.3 限额、背压与启动检查

启动时对可调参数做失败关闭的范围验证：

| 参数/环境变量 | 默认值 | 范围与语义 |
|---|---|---|
| `COGNIVIUM_MCP_REQUEST_TIMEOUT_MS` | 30,000 ms | 单次上游请求 deadline |
| `COGNIVIUM_MCP_MAX_REQUEST_BYTES` | 4 MiB | 单个 stdio 帧和上游请求上限 |
| `COGNIVIUM_MCP_MAX_RESULT_BYTES` | 1 MiB | 完整 tool result 上限，最大 16 MiB |
| `COGNIVIUM_MCP_MAX_JSON_DEPTH` / `NODES` | 64 / 100,000 | 输入 JSON 复杂度上限；最大 128 / 1,000,000 |
| `COGNIVIUM_MCP_EOF_DRAIN_TIMEOUT_MS` | 2,000 ms | 正常 EOF 后已提交请求的排空窗口，1 到 5,000 ms |
| `COGNIVIUM_MCP_MAX_CONCURRENT_REQUESTS` | 32 | 上游绑定请求的硬准入；无等待队列 |
| `COGNIVIUM_MCP_MAX_CONCURRENT_APPROVAL_RESOLVES` | 8 | 独立审批解析准入，范围 1 到 64 |

并发请求槽满时 tool 立即返回可重试的 `SERVER_BUSY`，动态 health 返回协议错误，不建立等待队列；客户端应
使用有界退避，而不是无界并发重放。Bearer token 只能从 `--token-env` 指定的环境变量读取（默认
`COGNIVIUM_API_TOKEN`），不能作为命令行参数传入。传 `--allow-insecure-loopback` 只允许 loopback HTTP；
生产必须使用 HTTPS，并可配置与服务端相同的四个 TLS/mTLS 字段。

`--check-config` 在不连接服务器的情况下验证基础配置、凭据环境变量与 TLS 材料配对/权限，输出不含路径、
证书或 token；`--list-capabilities` 离线打印生效的非秘密能力清单。所有 URL 必须是无 user-info、path、query
或 fragment 的绝对 origin；loopback HTTP 只有在显式开关下才被接受。

### 8.4 私有双审批流

建立或解除删除保留使用独立的双主体治理通道。模型只提交删除 ID、原始请求对象和 opaque 审批引用；主
Bearer 来自 `COGNIVIUM_API_TOKEN`，独立审批 Bearer 只能由管理员权限的私有 grant 文件提供，不能出现在
tool 参数、MCP `_meta`、URL、日志或响应中。

管理员事先用同一 production binary 生成引用和请求摘要：

```bash
reference="$(cognivium-mcp --generate-approval-reference)"
request='{"source":"legal.case.v1","reason":"case-42","expected_revision":1,"expected_revision_commit_seq":8}'
digest="$(printf '%s\n' "${request}" | cognivium-mcp --digest-approval-request)"
```

随后在绝对路径写入严格 JSON（schema 为 `cognivium.mcp-approval-grants.v1`），文件权限为 `0400` 或 `0600`
且非符号链接，最大 1 MiB、最多 1,024 条 grant。每条 grant 包含 `reference`、`tool`、`deletion_id`、
`request_digest`、`not_before_unix_seconds`、`expires_at_unix_seconds` 与 `approval_bearer_token`，有效期上限
3,600 秒。授权文件在启动时读取一次，运行中不热更新；替换后需要受控重启。

启用治理工具时必须同时提供 `--approval-grants-file`：每个已启用治理工具至少有一条 grant，文件中也不得
包含未启用工具的 grant。未知引用、工具/删除 ID/请求摘要不匹配、尚未生效或已过期会在不访问数据库的情况下
返回 `APPROVAL_DENIED`；审批解析并发已满返回可重试的 `APPROVAL_BUSY`。同一引用只能在有效期内重试完全
相同的请求，最终幂等与冲突仍由数据库 revision CAS 裁决；MCP 不自动刷新审批或重放不同请求。

---

## 9. 客户端传输、TLS/mTLS 与集成示例

### 9.1 Rust HTTP 客户端与 Transport SPI

Rust SDK（`cognivium-client`）的 `ClientConfig::builder(base_url, bearer_token)` 默认连接超时 5 秒、请求
超时 30 秒、请求/响应上限各 16 MiB，超时最大 300 秒，`User-Agent` 为 `cognivium-rust/<version>`。基础 URL
必须是绝对 origin，不能包含 user-info、path、query 或 fragment；Bearer 必须是 8 到 16,384 字节 token-safe
ASCII。TLS 材料在构建配置时读取并解析，请求热路径不重复读文件。

默认传输基于 reqwest/rustls：禁用代理、重定向、压缩解码，固定 TLS 1.3，启用连接池与有界响应读取；只有
显式 `allow_insecure_loopback` 且 host 为 `localhost`、IPv4 或 IPv6 的标准回环地址 时才允许 HTTP。低层
`Client::execute`/`execute_with_context` 负责构造路径、协议版本头、认证头、可选幂等/审批头、用途/工作区头，
解析响应 envelope，并在解析前强制执行响应字节上限。`RequestOptions` 可携带 `idempotency_key` 与审批
Bearer；`RequestContext` 在进入 transport 前规范化用途/工作区。

`Transport` trait 提供 `execute(TransportRequest) -> TransportFuture<TransportResponse>` 扩展点，适合测试
夹具或受控代理。`TransportHeader` 对敏感头在 `Debug` 中显示 `[REDACTED]`；自定义 transport 返回的响应
仍受字节上限、协议版本与 `application/json` 内容类型检查约束。`execute_binary` 用于需要保留二进制的受控
导出路径，不套用 JSON envelope 解析。

### 9.2 TLS 1.3 / mTLS 共享材料合同

Rust、Go、Java、Python、TypeScript 与 MCP 共享同一 TLS/mTLS 合同，字段映射如下：

| 概念 | Rust | Go | Java | Python | TypeScript |
|---|---|---|---|---|---|
| 服务端 CA | `server_ca_file` | `ServerCAFile` | `serverCAFile` | `server_ca_file` | `serverCaFile` |
| 客户端证书 | `client_certificate_file` | `ClientCertificateFile` | `clientCertificateFile` | `client_certificate_file` | `clientCertificateFile` |
| 客户端私钥 | `client_private_key_file` | `ClientPrivateKeyFile` | `clientPrivateKeyFile` | `client_private_key_file` | `clientPrivateKeyFile` |
| 服务名 | `server_name` | `ServerName` | `serverName` | `server_name` | `serverName` |

所有路径必须是绝对路径、非符号链接的普通文件，Unix 权限精确为 `0400` 或 `0600`；CA、证书链和私钥上限
分别为 4 MiB、1 MiB 和 64 KiB，证书数量/链长度另有固定上限。服务端 CA 可以单独配置；客户端证书与私钥
必须成对出现；只要配置任一 TLS 字段，就必须给出与 base URL 规范主机名完全相同的 `server_name`。显式 CA
只信任该 bundle，替换平台信任根；默认 transport 固定 TLS 1.3，不提供跳过验证、任意 SNI 覆盖或证书身份
请求头；TLS 材料与注入式自定义 transport 互斥。

材料在构造客户端时加载为 TLS context/Agent，轮换时原子替换文件并重建客户端，或对 MCP 做受控重启；禁止在
请求热路径读取/解析证书。服务端对应地使用 `ReloadableTls` 监听，重载生成新的传输会话代际，授权上下文摘要
会绑定会话身份，使旧连接不会携带新策略身份执行。`scripts/test-client-mtls-e2e.sh` 已在本机 x86-64 production
组合中验证真实 CA/证书、mTLS 与 MCP 传输；原生 ARM64、连接规模和长稳验证仍需单独推进。

### 9.3 gRPC 消费者与流控约束

`cognivium-client` 的 `GrpcQueryClient` 是公开的生产异步消费者，不是测试用 tonic 适配器。它只连接
`ClientConfig` 的规范 HTTPS origin，强制显式 CA、客户端证书、PKCS#8 私钥、精确 `server_name`、TLS 1.3 与
ALPN `h2`；不接受 loopback HTTP、自定义 `Transport`、代理、压缩、HTTP/1 fallback、透明重试或 hedging。

每个客户端复用一个受控 HTTP/2 session，固定调用
`/cognivium.query.v1.QueryService/StreamPages`。默认并发流上限为 32，可配置为 1 到 128；每流只向调用方
排队一页，传输 receive window 固定为 64 KiB，并限制单页、累计页/行/字节与总期限。`complete` 页面与最终
`grpc-status: 0` 共同构成成功终态；调用方提前结束应显式 `close().await`，正常关闭进程应等待
`GrpcQueryClient::close().await`，Drop 只提供非阻塞取消。`GrpcQueryPage::application_wire_bytes()` 返回该页
五字节 gRPC 头、protobuf envelope 与 JSON page 的精确字节数，明确不包含 HTTP/2 framing、HPACK、TLS、TCP/IP
或链路层，不能冒充物理网络计数。

`GrpcQueryClient` 的错误通过 `ClientError::GrpcServer` 暴露规范 gRPC 状态、可重试标志和资源码，不返回
`grpc-message` 原文、metadata、查询或 TLS 材料。Python 安装 `cogniviumdb[grpc]` 后提供同步
`GrpcQueryClient` 与异步 `AsyncGrpcQueryClient`，用于一元 `query_sql`；其他语言可按
`proto/cognivium/query/v1/sql.proto` 生成标准桩，携带 Bearer metadata，使用同样的 JSON 请求/结果契约。

### 9.4 集成示例与部署模式

HTTP 调用应显式发送协议版本、Bearer 与需要的上下文头：

```bash
curl -sS https://db.example.org:8443/v1/query \
  -H 'X-Cognivium-Protocol-Version: 1' \
  -H "Authorization: Bearer ${COGNIVIUM_API_TOKEN}" \
  -H 'Content-Type: application/json' \
  -H 'x-cognivium-purpose: research' \
  -H 'x-cognivium-workspace: space-a' \
  --data '{"cypher":"MATCH (r:Resource) RETURN r.id ORDER BY r.id","max_rows":100,"deadline_ms":10000}'
```

Rust 客户端配置 TLS/mTLS：

```rust
use std::time::Duration;
use cognivium_client::ClientConfig;

let config = ClientConfig::builder("https://db.example.org:8443", "replace-with-bearer")
    .request_timeout(Duration::from_secs(10))
    .server_ca_file("/run/secrets/cognivium/ca.pem")
    .client_certificate_file("/run/secrets/cognivium/client.pem")
    .client_private_key_file("/run/secrets/cognivium/client-key.pem")
    .server_name("db.example.org")
    .build()?;
```

MCP 宿主配置保持 token 在环境变量中，不写入命令参数：

```json
{
  "command": "/opt/cognivium/bin/cognivium-mcp",
  "args": ["--base-url", "https://db.example.org:8443", "--tools", "cognivium_query"],
  "env": {
    "COGNIVIUM_API_TOKEN": "${COGNIVIUM_API_TOKEN}",
    "COGNIVIUM_MCP_SERVER_CA_FILE": "/run/secrets/cognivium/ca.pem",
    "COGNIVIUM_MCP_CLIENT_CERTIFICATE_FILE": "/run/secrets/cognivium/client.pem",
    "COGNIVIUM_MCP_CLIENT_PRIVATE_KEY_FILE": "/run/secrets/cognivium/client-key.pem",
    "COGNIVIUM_MCP_SERVER_NAME": "db.example.org"
  }
}
```

生产部署模式应以 TLS 1.3/mTLS 服务端监听、私有权限材料、受范围 Bearer/授权提供方、按需启用的 SQL/路由、
显式工具 allowlist 和独立审计为基线；禁止用 loopback HTTP、公共网络明文监听、命令行暴露 token 或放宽证书
校验来简化集成。

---

## 10. 测试支撑、当前状态与开放门禁

### 10.1 测试层次与专项脚本

接入与工具层的测试按协议和风险分层，而不是只做单一 smoke test：

- **HTTP 路由测试**：`src/api.rs` 及其子模块覆盖协议版本拒绝、readiness 门禁、错误 envelope、授权上下文、
  查询线内存回收、分页会话与取消、对象安全提取器、hook-trust 上限和写路由幂等。
- **SQL 与 gRPC 专项**：SQL 测试验证文件 I/O/DDL/跨租户拒绝、`no-store`、请求/结果预算回收和跨资源域
  二次授权；gRPC 测试验证 HTTP/2/内容类型、帧长度、状态映射、流背压、期限、帧所有权与取消清理。
- **C ABI**：`scripts/check-client-abi.sh` 运行 Rust 测试、C11/C++17 头文件、共享/静态链接、符号 allowlist
  与 ASan/UBSan；当前本地运行记录不把未开启的 LSan 记作泄漏扫描。
- **SDK 与跨语言契约**：`scripts/check-client-sdk.sh`、各语言 gRPC schema 检查和语言构建脚本核对共享
  fixture、协议头、分页/保留/索引 helper、错误保真与 TLS 参数映射。
- **MCP 与 TLS 端到端**：`scripts/check-mcp-server.sh` 覆盖 stdio 严格帧、工具白名单、审批文件与限额；
  `scripts/test-client-mtls-e2e.sh` 使用真实 CA/证书/私钥和 production `cogniviumd` 验证 TLS/mTLS 组合。
- **文档与规范检查**：`scripts/check-formal-docs.sh`、OpenAPI 与 protobuf schema 检查维护协议文档和接口清单
  的一致性；这些检查证明声明与 fixture 同步，不替代运行时验收。

### 10.2 各接入面的当前状态

README 将当前阶段明确标为 **Production Preview — not GA and not a turnkey certified production release**，
并将“SDKs / C ABI / MCP / gRPC”整体列为 **Partial**。按接入面拆分理解：

| 接入面 | 当前状态 | 已实现范围与仍需补齐的部分 |
|---|---|---|
| HTTP/JSON v1 API | 已实现并进入软件验证范围 | 路由、协议头、授权上下文、错误 envelope、分页、路径与运维接口存在；整体安全/存储/保留仍受上层 Partial 门禁约束 |
| gRPC 查询/SQL | Partial | 有界 `StreamPages` 与可选一元 SQL 已实现并有专项验证；持久 cgroup 负载、P50/P99、连接规模和 24 小时 soak 等生产门禁仍开放 |
| 嵌入式 Rust / C ABI | Partial | Rust API 完整可用；C ABI v1.9 覆盖 28 个操作、Arrow C Stream 与安全刷新，但管理面导出、跨版本消费者 fixture、Valgrind 和长 ABI soak 未完成 |
| 五语言 SDK | Partial | 共享契约、分页、SQL、索引、保留 helper 与错误保真在已声明切片内通过；完整类型化响应、所有管理端点、长期兼容矩阵、包签名/SBOM/发布仍未全部关闭 |
| MCP | Partial | stdio 服务、默认只读工具、白名单、写工具、保留/审计工具、双审批与 TLS/mTLS 已有实现和专项验证；远程 transport 仍在认证、Origin、代理信任与限流门禁完成前禁用 |
| 守护进程与运维 | Partial | `serve`/加密服务、备份恢复、检查点、复制与运维命令可用；完整加密/保留生命周期、自动故障转移和整体生产认证仍在推进 |

这些状态描述的是当前仓库的交付边界，而不是“功能列表存在即生产可用”。已通过的专项验证只对其声明的输入、
构建与运行环境负责。

### 10.3 开放门禁

接入与工具层相关的开放门禁主要包括：

- **完整 SDK 类型化与管理面覆盖**：部分成功路径、部分语言 helper 和完整管理端点尚未在所有语言完成
  完整类型化；需要继续扩大共享 fixture 与跨语言验证，而不是只依赖某个语言的通过结果。
- **长期兼容与供应链**：跨版本/跨语言兼容矩阵、crates.io 与包仓库发布、包签名、SBOM 和独立供应链验证
  仍未完全关闭。
- **C ABI 生产完备性**：所有管理操作的导出、跨版本消费者 fixture、Valgrind/泄漏扫描与长期 ABI soak 仍
  开放；ASan/UBSan 与特定生产 E2E 不能替代这些证据。
- **gRPC 生产性能与长稳**：需要 cgroup 约束下的负载、P50/P99、连接规模、资源回收与 24 小时以上 soak
  证据；当前结果不能外推为所有部署规模下的性能保证。
- **MCP 远程传输**：在认证、Origin 校验、代理信任和限流完成前，只支持 stdio；远程模式不是已交付能力。
- **双架构与独立安全审计**：原生 ARM64 运行时/性能/交叉验证、真实故障矩阵和独立安全审计仍待完成；
  现有 x86-64 production 组合与交叉编译不能互相替代。
- **上层数据路径门禁**：物理 HDD 认证、真实断电/ENOSPC、64 位性能与长期稳定性等由存储/Engine 文档跟踪；
  接入层的 no-store、错误 envelope 和资源回收测试不能替代全产品生产认证。

### 10.4 集成建议与结论

对接入与工具层，建议按以下顺序使用：

1. **先确定信任边界**：在 `cogniviumd` 侧配置 TLS 1.3/mTLS、私有权限文件、受范围授权提供方与 readiness
   门禁；生产禁用 loopback HTTP 和命令行明文 token。
2. **显式选择接入面**：服务间使用 HTTP/JSON v1 或 Rust gRPC 客户端，嵌入式宿主使用 Rust API/C ABI，Agent
   使用受 allowlist 约束的 MCP；不要为同一业务复制出绕过授权与预算的第二条路径。
3. **按契约处理分页和重试**：使用 `complete` 判断查询完成，原样传递 continuation，在 `409` 时重新开始或
   终止；写操作复用调用方生成的幂等键和完整请求，不自动重试未知结果。
4. **把运维行为纳入部署设计**：监控 `/health/ready`、`/metrics`（受认证）、日志中的 `trace_id` 与授权/资源
   背压；轮换 TLS 时原子替换材料并重建客户端/受控重启 MCP；定期运行备份校验与存储维护。

总体而言，接入与工具层已经把多协议、多语言和 Agent 入口统一到同一套协议版本、请求安全上下文、授权 SPI、
错误和资源边界之上，并通过 HTTP、gRPC、C ABI、SDK 与 MCP 的专项脚本建立了可复现的验证框架。但项目仍处于
**Production Preview**：这些接入面的完整生产认证还需要第 10.3 节列出的门禁、原生双架构证据、长稳测试和
独立安全审计。文档只描述当前代码与契约边界；在门禁关闭前，不应把局部通过外推为完整产品生产就绪。

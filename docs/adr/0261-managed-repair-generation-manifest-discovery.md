# ADR-0261：受管 repair generation Manifest 发现协议

- 状态：已实现并通过本机真实 socket Flat repair 完整发布 E2E；运营与平台认证仍开放
- 日期：2026-09-23
- 关联：ADR-0223、0237、0257～0260

## 1. 问题与目标

HTTP extent 请求必须携带来源 generation、receiver、文件序号、路径、长度和摘要，但远端
修复端此前没有受认证方式取得服务代 Manifest，只能由带外输入猜测这些身份。单独具备
extent 端点和 Engine 语义验证器仍不能组成安全远端 repair。

本阶段增加只读 `GET /v1/replication/repair/generations/current` 和同步阻塞客户端。这里的
`current`严格表示“处理请求的 Database handle 已验证并绑定的不可变 generation”，不是在
响应中重新读取可能已推进的 root `CURRENT`。在线切代时旧路由 lease 继续返回旧代，新的
路由 lease 返回新代；后续 extent 若落到不同代将因 generation/receiver 身份不一致失败关闭。

## 2. 协议和模块边界

响应体是规范序列化的 `ReplicaGenerationManifest`，并必须同时返回：

- 协议版本、专用 media type、精确 `Content-Length` 与 `Cache-Control: no-store`；
- body BLAKE3、Manifest generation digest、receiver-state digest；
- 单值响应头；禁止重定向和隐式内容编码。

客户端在分配/读取前检查头预算和 body 上限，按绝对 deadline 流式读至精确长度，再检查无
额外字节、body 摘要、严格 JSON、Manifest 自验证、三个摘要一致及重新序列化逐字节相同。
任何缺失、重复、非规范、截断、超长、错误摘要或过期均失败关闭。

`replication-local`只增加按明确 generation 名称读取已验证 Manifest 的受管 reader 能力；
Engine 负责将当前 Database handle 的 generation 路径绑定到该能力；`replication-http`只负责
HTTP 合同，不理解 repair 计划或发布状态机。Manifest 客户端作为现有
`HttpGenerationRepairExtentSource`的发现方法暴露，使同一配置、连接池和鉴权策略可复用。

## 3. 资源、安全与竞态

服务端 Manifest 响应与 package manifest、repair extent 共用非排队传输并发池和显式内存
预留；响应 owner 释放前不归还 permit。磁盘读取使用受治理设备句柄、配置的 Manifest 上限和
受管 root lease。端点只允许 `replication.read`，主库、普通只读库、任意路径和任意旧代均
拒绝；Bearer 不进入日志、错误或 Debug。

协议不提供跨请求 server-side session。负载均衡切换或旧代回收导致后续 extent 冲突时，
调用方必须丢弃本次 attempt 并重新发现/规划，不能静默混用两代。完整 repair E2E 必须先从
真实 socket 发现 Manifest，再用它规划、经 HTTP extent 执行、由真实 Engine verifier 产生
receipt，最后通过 journal/CURRENT 发布并只读重开。

## 4. 验收与未宣称范围

定向测试已覆盖鉴权先于处理、主库拒绝、规范响应、错误/重复摘要头、截断、非规范 JSON、
超限与 timeout；共享并发/内存释放归零。在线切代测试证明旧 query lease 在 root CURRENT
推进后仍返回旧 Manifest，新 lease 才返回新 Manifest。完整本机持久路径 E2E 已从独立远端
受管 root 经真实 socket 发现 head 2，并使用 HTTP extent、真实 Engine receipt、journal/CURRENT
把目标 head 1 发布到 2，来源 generation 树逐字节不变。

ADR-0262已在该发现/extent身份之上交付有界远端Merkle sidecar规划，ADR-0263交付自动发现、恢复和
发布编排，ADR-0264交付真实HTTP稀疏range发布与独立进程退出恢复矩阵。本阶段仍不把 loopback 当作
跨主机 TLS/运营证书、物理 HDD 性能、系统调用级零写或原生x86-64/ARM64认证；终态journal回收等
其余项目继续作为生产硬门禁。

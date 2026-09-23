# ADR-0259：受管当前代 repair extent 的严格 HTTP 流协议

- 状态：设计已实现；本机功能与回归门禁通过，完整生产认证仍开放
- 日期：2026-09-22
- 关联：ADR-0223、0235、0236、0237、0257、0258

## 1. 边界与路由

在现有 `/v1` 服务加入 `POST /v1/replication/repair/extents/current`。仅持有
`replication.read` 能力的请求可进入；服务必须是以受管只读副本模式打开的
Database，且只提供当前请求持有的数据库句柄对应的不可变 generation。
不能由客户端指定本地路径或任意旧 generation。在线切换后，旧请求的数据库
`Arc` 与 root 租约仍可完成旧代响应；新请求由新句柄服务新代。

控制体为严格 JSON：`GenerationRepairExtentIdentity`、本次最大响应头字节数和
剩余超时毫秒。服务端在读取数据前执行版本/授权/体积/身份/超时校验，
以请求的 source identity 构造 ADR-0257 的本地来源，Manifest 必须与当前
服务代以及请求完全匹配。请求体上限 16 KiB，超时不得为零且不超过 300 秒。
本端点不得接受客户端传入的文件系统路径，也不得通过主库包导出接口代替
generation 内容身份校验。响应头的确定性最小布局必须在transfer准入和任何
generation I/O之前完成预算预检，不能由无效头预算触发Manifest或payload读取。

## 2. 响应与失败关闭

成功响应固定 `200`、`Content-Type: application/vnd.cognivium.repair-extent`、
`Cache-Control: no-store`、协议版本、唯一 `Content-Length`、请求 digest 和
实际 body digest 头。body 原样传输，不进行透明压缩。每次服务只在
`spawn_blocking` 内执行 HDD 文件操作，通过容量为 2 的 64 KiB 分块通道
向 socket 背压流送；客户端断开则停止工作并释放 fd/租约。并发流数以
既有 replication transfer 并发账本限制，超过上限立即拒绝；每流在同一
transfer 内存池预留 256 KiB，覆盖应用层一个64 KiB读取槽、两个通道槽和
一个正在发送的分块，避免慢客户端无限占用阻塞线程或未计费应用缓冲。
读中发生 deadline、文件身份或摘要错误时终止 HTTP body，客户端将不完整
响应视为不可重试的内容证明失败；重试必须重新建请求/响应。

客户端使用现有 `ReplicationHttpConfig` 的 HTTPS 默认、loopback 明示例外、
Bearer 脱敏、无重定向和连接/请求超时。新增同步 `GenerationRepairExtentSource`
适配器，因为 workspace 的文件执行 SPI 是同步 `Read`；调用方须在阻塞线程
执行，不得在 Tokio worker 内调用。响应头预算、重复/缺失/错误头、非 200、
短读/超长读、断流、deadline、body digest 全部失败关闭。实现不能把完整
extent 收集到内存，响应 Reader 必须有常量空间工作集。

## 3. 本机验证证据

2026-09-23在项目持久路径完成：协议crate 8项单测；授权先于JSON解析和16 KiB
请求上限；共享transfer并发与每流256 KiB应用内存回收；3项真实loopback socket
E2E覆盖managed backup→seed→只读服务、Flat整成员、Merkle range/sidecar、错误
权限/代身份、主库拒绝、错误摘要、重复/超限头、截断、超时和源root字节不变。
严格Clippy、全workspace/all-targets/all-features测试及release全目标构建通过，
测试临时目录显式位于项目持久路径。

## 4. 剩余认证边界

受观测系统调用零写需独立验证。物理 HDD 30 对、跨主机TLS/运营证书和原生
x86-64/ARM64门禁仍另行认证，不能由本机socket功能测试替代。

该端点只交付extent传输层；ADR-0260已独立交付真实Engine语义适配和本地发布，ADR-0261再以
受认证Manifest发现把二者组合成真实socket Flat repair发布E2E，ADR-0262复用同一sidecar extent
完成有界远端Merkle差异规划，ADR-0263再完成可恢复的一次调用库/CLI入口，ADR-0264完成真实HTTP
稀疏range执行/发布与独立进程退出恢复矩阵。远端身份运营证书及终态journal回收仍不能冒充为完成。

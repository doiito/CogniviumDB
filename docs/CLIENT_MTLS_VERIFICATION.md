# 客户端 TLS 1.3、mTLS 与 MCP 传输验证

- 日期：2026-10-15
- 设计提交：`cd633962`
- 实现提交：`cb45c510`
- 设计：[ADR-0516](adr/0516-client-mtls-and-mcp-transport.md)
- 状态：ADR-0516 软件范围已实现并通过本机 x86-64 production E2E 与规定 ARM64 交叉；
  原生 ARM64、连接规模/性能、长稳和完整 L3 仍开放，`execution_ready=false`

## 实现边界

Rust、Go、Java 8、Python sync/async、TypeScript 和 MCP 现在共享同一安全合同：HTTPS
默认固定 TLS 1.3；显式 CA 只建立该 bundle 的信任根；客户端证书链与 PKCS#8 私钥必须成对；
显式材料必须同时给出与 URL 规范主机完全相同的 server name。默认传输禁用代理、重定向与
非幂等自动重试；内建 TLS 材料与自定义 transport 互斥。

所有材料都要求绝对 UTF-8 路径、非符号链接普通文件、Unix `0400/0600`、有界读取和读取前后
文件身份复核。CA、证书链和私钥上限分别为 4 MiB、1 MiB 和 64 KiB，证书条目和链长度另有
固定上限。配置、错误、Debug/JSON 和日志只公开是否配置，不公开绝对路径、Bearer 或密钥内容。
TLS context/client/Agent 在 client 构造时建立，请求热路径不再读取或解析材料；轮换通过原子
替换材料后重建 client 或受控重启 MCP 完成。

实现按语言拆分为独立 TLS/transport 模块。Rust MCP 只收集 CLI/环境配置并复用 Rust SDK；
Python sync/async 共享同一 `SSLContext` 工厂；TypeScript HTTPS 使用 Node.js 内置 HTTPS Agent，
显式设置有 body 请求的精确长度并保持响应、取消和 deadline 上限；Go 使用标准 TLS/HTTP 栈；
Java 只使用 Java 8 标准安全 API 和内存 trust/key store。新增文件均低于 800 行，整个跨语言
源码继续满足单文件 3,000 行硬门禁。

## 真实 production 组合

`scripts/test-client-mtls-e2e.sh`在仓库 `target/client-mtls-e2e` 的持久文件系统路径生成独立
CA、server/client 证书和 0600 配置，启动一个实际 production `cogniviumd`。客户端叶证书的
SPIFFE 身份被服务端绑定为 tenant `tenant-client-mtls` 和 subject `client-mtls-sdk`；所有通道
仍携带同一最小权限 Bearer，验证传输身份与应用授权的交集。

Rust、Go、Java、Python sync、Python async、TypeScript 和 production `cognivium-mcp`依次访问
同一进程并完成各自真实读写合同。最后执行数据库离线 verify，并扫描 daemon/MCP 日志，未发现
Bearer 或私钥标记。错误 server name 的 MCP 离线配置检查失败。最终退出 0，production 二进制
SHA-256 为：

- `cogniviumd`：`95297d4869a9865f6673790d3bcfc3c978769276a9f86d6993b95bb8d12f5ef0`；
- `cognivium-mcp`：`2b7147267a1ea5ca3f83752758b270806b12570c47872fbf9bba6a26b8fd8b52`。

组合完成时间约 8 秒，其中 TypeScript 测试包含约 5 秒的 TTL 等待；该值只证明场景有界完成，
不是握手、吞吐或延迟 SLA。

## 软件与架构门禁

| 门禁 | 结果 |
| --- | --- |
| `./scripts/check-client-sdk.sh` | 退出 0；Rust 75 项、Go test/vet/race、Java 8 strict/TLS、Python lint/mypy/tests、TypeScript strict/lint/tests 全通过 |
| SDK 可发布制品 | Python wheel/sdist 与 npm tarball 双构建逐字节一致并离线安装 smoke 通过；npm 为 67 个成员、217.7 KiB、零运行时依赖和零安装脚本 |
| `./scripts/check-mcp-server.sh` | 退出 0；常规 101 项/2 条条件忽略，另有真实 production 进程专项通过，strict Clippy 通过 |
| `./scripts/test-client-mtls-e2e.sh` | 七条执行通道共享一个 mandatory-mTLS production daemon，退出 0 |
| `./scripts/check-arm64-cross.sh` | Rust 1.98.1、aarch64-linux-musl GCC 14.2.0，全 workspace 退出 0 |
| 格式、架构与正式引用 | Rust/Go/Python/TypeScript/脚本格式，diff、architecture、formal reference 全部退出 0 |

TypeScript 发布构建会先删除旧 `dist`，且不发布无法脱离源码独立使用的 sourcemap；这同时防止
旧制品混入 tarball，将成员数从 131 收敛为 67，而不是放宽 128 成员和 2 MiB 的制品硬上限。

## 未关闭门禁

本记录关闭 ADR-0516 的客户端/MCP 软件接入和 ADR-0515 中对应客户端缺口，但不等同全部入站
TLS 或全产品生产认证。10,000 个慢握手、错误证书和静默连接下的 RSS/FD/permit/队列恢复，
握手与连接复用 A/B、配置与证书 fuzz、HTTP/2 旧连接、真实 CRL/CA/证书联合轮换仍需独立验证。

ARM64 交叉只证明可编译，不能替代原生 ARM64 运行。原生 x86-64/ARM64 功能与性能、至少 24
小时轮换、物理 HDD 干扰、完整软件 L3、外部证书生命周期、安全审计和全产品长稳继续保持开放。

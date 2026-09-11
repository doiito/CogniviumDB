# CogniviumDB 客户端 SDK

本目录提供共享 HTTP/JSON v1 契约的 Go 与 Java 8 客户端；Rust 客户端位于 `crates/client`。三个实现均发送并校验 `X-Cognivium-Protocol-Version: 1`，默认要求 HTTPS、禁止重定向和自动重试，并对请求、响应与 deadline 设置硬上限。仅可通过显式配置对 loopback HTTP 放行。

共同的路径转义、错误 envelope 和未知字段保真样例位于 `contract/v1-golden.json`。写操作 helper 强制调用方提供原始 `Idempotency-Key`；读操作拒绝无意义的幂等键。bearer token、Authorization 和请求正文不会进入 SDK 的字符串表示。

## Rust

workspace crate 名为 `cognivium-client`。`Client` 提供异步 helper 和低层 `execute`，`Transport` trait 可用于测试、代理或受控运行时集成；默认 transport 使用平台信任根、TLS 1.2+、连接池、有界流式响应读取和单次调用语义。

## Go

module 位于 `sdk/go`，最低语言版本为 Go 1.22。每次调用必须传入非空 `context.Context`；调用方取消和 deadline 会传播到网络请求。默认 `net/http` transport 启用 TLS 1.2+、连接池和无重定向策略。进程结束前可调用 `CloseIdleConnections` 回收空闲连接。

## Java 8

源码位于 `sdk/java`，只使用 Java 标准库。发布门禁以当前 JDK 的 `javac --release 8` 编译，并以 `javap` 验证 classfile major version 52。`CogniviumClient` 实现 `AutoCloseable`；调用 `close` 后的新请求会被拒绝。请求体在进入 JDK HTTP 层前已经过硬上限检查，使用有界缓冲发送以确保 401 等错误的结构化正文可读取且不会触发自动重试；响应始终按声明长度和实际读取量双重限流。

## 验证

从仓库根目录运行：

```bash
./scripts/check-client-sdk.sh
cargo build --locked --workspace --profile production --offline
./scripts/test-client-sdk-e2e.sh
```

第一条命令执行 Rust tests/Clippy、Go test/vet/race、Java 8 `-Werror` 编译和 mock HTTP 负路径；第二条 E2E 使用仓库 `target/` 下的持久文件目录启动一个 production 服务实例，让 Rust、Go、Java 顺序验证鉴权、幂等 Resource、Memory、Outbox cursor，并在停服后执行离线校验。Linux x86-64 与原生 ARM64 CI 都运行相同门禁。

当前 SDK 暴露 ingest、query、GraphRAG、answer verification、Resource、Memory 和 Outbox 的核心 helper，以及保留 JSON 的低层入口。Schema/index/semantic 管理 helper、发布制品签名和 C ABI/Arrow streaming 仍按 ADR-0077 分阶段交付，不应表述为已经完成。

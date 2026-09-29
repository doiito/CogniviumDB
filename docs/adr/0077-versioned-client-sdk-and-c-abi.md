# ADR 0077：版本化客户端 SDK、协议契约与 C ABI

- 状态：Accepted；按独立可验证切片实施
- 日期：2026-09-11
- 关联：API/ABI 边界、Rust/Go/Java 8/Python/TypeScript SDK、嵌入式调用、QueryContext、跨架构发布门禁

## 背景与问题

服务端已有 `/v1` HTTP/JSON 路由、稳定错误 envelope 和 Rust 进程内 API，但尚无可发布的客户端包或 C ABI。直接把内部 model、Rust ABI 或零散 URL 暴露给调用方，会让字段演进、错误重试、路径转义、deadline、鉴权和内存所有权在各语言中分叉。仅生成一组未经行为测试的类型也不能满足生产 SDK：网络故障与服务端业务错误必须可区分，写入幂等边界必须显式，响应与流式页必须有上限，Java 产物必须确实为 Java 8 bytecode，C 调用不得依赖 Rust 布局或让 panic 跨界。

本 ADR 先冻结协议、所有权和兼容规则，再实现 Rust、Go、Java 8、Python、TypeScript 与 C 的纵向切片。Python/TypeScript 的详细决策见 ADR-0280。任一语言只有在真实服务 E2E、负路径和制品门禁通过后才记为已实现；通用 raw JSON transport 不冒充全部 typed API 或 Arrow streaming 已完成。

## 决策

### 唯一版本化 wire contract

- HTTP 主版本继续由 `/v1` 路径固定。官方 SDK 发送 `X-Cognivium-Protocol-Version: 1`，服务端在所有成功与结构化错误响应中返回相同 header；缺失 header 为旧客户端兼容，未知非空版本在进入业务处理前以 `UNSUPPORTED_PROTOCOL_VERSION` 拒绝。
- 请求和响应保持 UTF-8 JSON；语义摄取可使用 `application/ld+json`。时间在线上使用带单位字段或 RFC 3339 字符串，不使用语言本地时区对象的隐式格式。
- 错误固定为 `code/retryable/message/trace_id/details`。SDK 保留未知 code、未知 JSON 字段与原始有限 body；HTTP/TLS/timeout/body-limit/解码错误是独立 client failure，不伪造成服务端 code。
- `Idempotency-Key` 只在协议标记为 mutation 且端点要求时发送。SDK 默认零自动重试；显式 retry policy 也只允许安全读取，或携带原始幂等键且服务端/transport 明确可重试的 mutation。冲突、授权、校验、恢复隔离和未知提交结果不得自动换 key 重放。
- SDK 不跟随重定向，避免 bearer token 和幂等键跨 origin 泄漏。base URL 禁止 user-info、query、fragment；生产默认要求 HTTPS，只有显式选项允许 loopback HTTP 测试/同机部署。
- path segment 和 query value 由公共 builder 编码，不接受调用方拼接控制字符、`..`、裸 `%` 或覆盖 host。token、Authorization 与请求正文不进入 `Debug`/`toString`。
- 每次请求必须有总 deadline、连接超时和最大响应字节；先检查声明长度，再有界读取。超限必须关闭响应且不返回截断 JSON。分页/CDC 保留稳定 cursor，不在 SDK 内无限收集。

### 模块和发布边界

```text
crates/client/              Rust async SDK、协议类型、Transport SPI、HTTPS transport
sdk/go/cogniviumdb/         Go module，context deadline 与 net/http transport
sdk/java/                   Java 8 client，显式 timeouts 与有限 response
crates/ffi/                 唯一允许受审计 unsafe 的 ABI adapter
crates/ffi/include/         手工冻结并由测试核对的 C header
scripts/check-client-abi.sh 跨语言编译、bytecode、symbol/header 与 E2E 门禁
```

SDK 不依赖 Engine/storage/index 具体 crate。Rust client 的 model 可以复用独立 wire crate，不能依赖根数据库包；Go/Java 从相同 committed schema/golden vectors 验证字段与错误。服务端内部 model 变更只有在 wire schema/compatibility fixture 同步后才能发布。

Rust SDK 提供 async `Client`、可注入 `Transport`、typed 核心请求和保留 JSON 的低层请求；网络实现使用 TLS 1.2+、平台信任根和连接池。Go 使用调用方 context 传播 cancellation；Java API 目标为 Java 8 classfile 52，并提供 `AutoCloseable` client、明确毫秒 deadline、连接复用和分页 cursor。任何 SDK 的便捷默认值不得扩大 tenant、snapshot、evidence 或 query budget。

### C ABI v1

C 导出名以 `cognivium_v1_` 开头，`cognivium_abi_version()` 返回 ABI major/minor。Rust native symbol、enum layout、`String`、`Vec`、`Arc`、trait object 和 panic payload 永不出现在 header。

- database 使用进程内 registry 分配的非零 opaque 64-bit token；每次调用在 registry 锁内取得 `Arc` 后释放锁。close 与执行并发时，已取得引用的调用可完成，后续调用返回 `INVALID_HANDLE`，避免裸对象指针 use-after-free。
- 输入均为 `(const uint8_t*, size_t)` 且在返回前复制；空 slice 允许空指针，非空空指针、非 UTF-8、超过上限或长度算术溢出在访问前拒绝。
- 输出为 Rust 分配的只读 byte buffer，调用方必须且只能调用 `cognivium_v1_buffer_free` 一次；空输出不携带悬空指针。allocator、capacity 和 Rust布局不暴露。
- `cognivium_v1_execute_json` 一次执行一个有界批量 operation envelope，返回完整 JSON success 或结构化 error；不提供逐 row/node/vector FFI。operation ID 是显式 `uint32_t` 常量，未知值拒绝且永不重用旧语义。
- ABI adapter 在最外层 `catch_unwind`；debug/unwind 构建把 panic 转为 `PANIC`，production `panic=abort` 保证 unwind 不越界。所有 `unsafe` 块必须带可机检的 `SAFETY` 说明，crate 开启 `unsafe_op_in_unsafe_fn = deny`，安全核心继续 `forbid(unsafe_code)`。
- `cognivium_v1_query_arrow` 只在 Engine 提供受预算批次 cursor 后接入 Arrow C Stream。release callback、schema/array ownership、字典生命周期、cancel/deadline 与并发 close 必须通过 C consumer 测试；在此之前 JSON 批量入口不能被表述为 Arrow 已实现。

ABI v1 首个纵向切片覆盖 open/close、query、ingest、GraphRAG、answer verification、Resource、Memory 和 Outbox。Schema/index/semantic 管理随后以新 operation ID 增补；同一 major 内只允许追加函数、operation、struct 尾字段或 JSON optional 字段，不改变既有数值、所有权或错误含义。

### 兼容性与制品

- protocol schema、C header、ABI manifest、错误码和跨语言 golden request/response 纳入版本控制。生成物必须可复现；发布包包含许可证、版本、SHA-256、支持平台和最低运行时。
- Rust crate 遵守 workspace MSRV；Go module 声明并验证最低 Go 版本；Java 用当前 JDK 的 `--release 8` 编译并检查 class major=52。C header 同时以 C11 与 C++17 `-Werror` 编译。
- Linux x86-64 与原生 ARM64 均构建 Rust cdylib/staticlib、运行 C link smoke、Rust/Go/Java HTTP E2E；同一 golden error 与 JSON corpus 必须跨架构一致。cross compile 或 QEMU 只能发现构建问题，不关闭原生门禁。
- API key 只由调用方 secret source 提供，不序列化、不写日志、不进入异常文本。TLS 证书验证默认开启；自定义 trust store 是显式配置，禁用验证不进入生产 API。

## 实施顺序

1. 提交本 ADR、protocol header/error compatibility contract 与失败门禁；不同时偷偷实现行为。
2. 实现服务端 protocol negotiation、Rust wire/client crate、mock/真实 HTTP 测试和有界 transport。
3. 用同一 golden corpus 实现 Go 与 Java 8 SDK，增加真实 `cogniviumd` 跨语言 E2E。
4. 实现 C ABI registry、批量 JSON operation、header/symbol/link/sanitizer/并发 close 测试。
5. Engine 批次 cursor 稳定后实现 Arrow C Stream，并完成跨语言批量/取消/生命周期测试。
6. 归档构建与性能证据，更新需求矩阵；只有全部语言和 ABI 项通过才能把对应需求从 `Missing/Partial` 改为 `Complete`。

## 验证门禁

- 协议：缺失/正确/未知版本，全部成功/4xx/5xx 都携带正确 response version；error envelope golden 保留未知字段和非 ASCII。
- 网络：DNS/connect/TLS/read timeout、取消、短读、错误 Content-Length、chunked、超限、无效 UTF-8/JSON、连接提前关闭、重定向和跨 origin 凭证泄漏。
- 语义：每个 helper 的 method/path/query/content-type/idempotency/deadline 与服务器路由对拍；tenant 由 token 决定，SDK 不接受旁路 tenant header。
- 重试：默认一次调用；读取和幂等 mutation 的显式策略分别验证 429/503、`retryable=false`、deadline、jitter 上限和原 key 保持。未知提交结果不自动生成新 key。
- C ABI：所有空/边界/越界/null/invalid handle/unknown operation、错误映射、重复 free 防误用文档、panic、并发 execute/close、1,000 次 open/close、ASan/UBSan/Valgrind 可用环境和导出 symbol allowlist。
- E2E：Rust/Go/Java/C 对同一服务执行鉴权失败、摄取幂等、query、GraphRAG、Resource、Memory、Outbox cursor、backpressure/错误分类和响应上限；重启后读回一致。
- 结构：每文件不超过 3,000 行；SDK/FFI 不反向依赖具体 storage/index；正式文档保持实现中立；locked/offline production build 与现有六组 E2E 不减少。

## 不采用的方案

- 不把 Rust `cdylib` 的自然 symbol 或 struct layout 当成稳定 ABI。
- 不让各语言手写不同 endpoint/error/retry 语义而没有共享 golden corpus。
- 不默认 JNI；Java 首选网络协议，嵌入式由显式 C ABI binding 承担。
- 不用无限 `read_to_end`、无限自动分页或无 deadline 的 convenience method。
- 不在 mutation transport error 后自动换幂等键重试。
- 不在 Engine 尚未提供有界 batch cursor 时伪造 Arrow C Stream 或用逐行 FFI 替代。

## 当前完成判定

本 ADR 被接受只表示设计已冻结。协议 header、Rust/Go/Java SDK、C ABI、Arrow C Stream、跨语言 E2E、双原生制品和兼容性报告必须分别提供实现与权威证据；未实现项继续保留为 `Missing` 或 `Partial`。

截至2026-09-29，HTTP protocol header、Rust/Go/Java 8核心SDK、共享golden、真实服务E2E以及C ABI v1.6的25个operation已实现；operation 14～25以同一major在尾部依次追加Memory联合search、TTL维护、Artifact Retention逻辑回收、Deletion Ledger精确读、双人hold、不可变Memory feedback与显式consolidation，旧1～19数值不变。证据分别见[客户端SDK验证](../CLIENT_SDK_VERIFICATION.md)、[C ABI验证](../CLIENT_ABI_VERIFICATION.md)、[Memory反馈与巩固验证](../MEMORY_FEEDBACK_CONSOLIDATION_VERIFICATION.md)、[TTL Reaper验证](../MEMORY_TTL_REAPER_VERIFICATION.md)、[Artifact Retention worker验证](../ARTIFACT_RETENTION_WORKER_VERIFICATION.md)和[Deletion Governance验证](../DELETION_GOVERNANCE_API_VERIFICATION.md)。Arrow C Stream、全部管理 API typed surface、可发布签名制品、长期兼容矩阵及本批远端双原生结果仍未完成，组合需求保持 `Partial`。

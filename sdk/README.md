# CogniviumDB 客户端 SDK

本目录提供共享 HTTP/JSON v1 契约的 Go、Java 8、Python 3.10+ 与Node.js 20+ TypeScript客户端；Rust 客户端位于 `crates/client`。五个实现均发送并校验 `X-Cognivium-Protocol-Version: 1`，默认要求 HTTPS、禁止重定向和自动重试，并对请求、响应与 deadline 设置硬上限。仅可通过显式配置对 loopback HTTP 放行。

共同的路径转义、错误 envelope 和未知字段保真样例位于 `contract/v1-golden.json`。Claim批量终态转换已提供三语言endpoint helper，并明确要求原始`Idempotency-Key`；其1..64项请求模型与服务端OpenAPI保持一致。其他写操作 helper 同样强制调用方提供原始幂等键，读操作拒绝无意义的幂等键。bearer token、Authorization 和请求正文不会进入 SDK 的字符串表示。

五种客户端均提供`query_page`/`QueryPage` helper，固定调用`POST /v1/query/pages`且不发送幂等键。首请求正文包含`query`、可选`page_rows`与可选`execution`；`materialized`是兼容缺省值，`streaming`只适用于无关系、聚合、显式排序及EXPLAIN的单一Claim或Resource查询，`auto`可在执行源读取前安全选择。续页只原样返回不透明`continuation`，不得再次指定执行策略；SDK不解析、记录或跨进程保存capability。`complete`而非空`rows`是终止依据；未完成的流式页可返回`total_rows: null`。409/`QUERY_PAGE_EXPIRED`表示TTL、回收、tenant或服务进程已经变化，调用方必须重新开始完整查询。

五种客户端也提供通用schema catalog单页读取和Context、ShapeSet、Ontology、
ProjectionSet四个便利方法。每次调用只读取一页；调用方把返回的opaque
`continuation`显式传入下一次请求，并保持原`limit`与`maximum_output_bytes`。
SDK不会自动追页或重试。409/`SCHEMA_PAGE_CURSOR`表示schema revision、进程或
授权范围已变化；是否从第一页重新开始属于调用方的一致性决策，SDK不会代为决定。

五种客户端现也提供durable semantic derived和ProjectionSet row单页读取。首请求可固定
`snapshot_seq`或`generation`，响应返回服务端冻结的精确u64选择器和opaque
`continuation`；续页必须保持原`limit`、`maximum_examined`、`maximum_output_bytes`及
`deadline_ms`。每次方法调用只发一个无body GET，不自动追页、切换generation或重试
409/`SEMANTIC_PAGE_CURSOR`。客户端会严格校验闭合envelope、resource/generation证明及
双时态可见性，同时保留合法未知row字段和有限浮点值。公开方法对应如下：

| 语言 | Derived page | Projection rows page |
| --- | --- | --- |
| Rust | `semantic_derived_page` | `projection_rows_page` |
| Go | `SemanticDerivedPage` | `ProjectionRowsPage` |
| Java 8 | `semanticDerivedPage` | `projectionRowsPage` |
| Python sync/async | `semantic_derived_page` | `projection_rows_page` |
| TypeScript | `semanticDerivedPage` | `projectionRowsPage` |

## 加密索引生命周期

五种客户端均原样映射 `serve-encrypted` 的六个有界索引入口，不增加租户参数、
generation 全量列表或维护触发器。读取使用 `index.read`；build、activate、rollback、
reclaim 使用 `index.manage`、`system` tenant 和调用方持久化的原始幂等键。客户端不会
自动重试写入、刷新 CAS 或选择回收目标。

| 操作 | Rust / Python | Go | Java 8 / TypeScript |
| --- | --- | --- | --- |
| build | `build_index_generation` | `BuildIndexGeneration` | `buildIndexGeneration` |
| active read | `active_index_generation` | `ActiveIndexGeneration` | `activeIndexGeneration` |
| exact read | `index_generation` | `IndexGeneration` | `indexGeneration` |
| activate | `activate_index_generation` | `ActivateIndexGeneration` | `activateIndexGeneration` |
| rollback | `rollback_index_generation` | `RollbackIndexGeneration` | `rollbackIndexGeneration` |
| reclaim | `reclaim_index_generations` | `ReclaimIndexGenerations` | `reclaimIndexGenerations` |

index ID 会在网络前校验并按单一路径段转义；exact read 拒绝 generation 0。所有语言
保持完整 u64，TypeScript 返回 `bigint`，Java 输入使用 `BigInteger`。这些方法不暴露
KMS key、加密 profile、物理路径或 manifest 摘要。生产组合与重启验证见
[AWS KMS encrypted Knowledge and index daemon](../docs/ENCRYPTED_AWS_OBSERVABILITY.md)。

## TLS 1.3与mTLS

所有默认HTTPS transport仅启用TLS 1.3。私有部署使用相同四字段；路径必须为绝对路径，Unix
文件权限必须精确为`0400`或`0600`：

| 概念 | Rust | Go | Java | Python | TypeScript |
| --- | --- | --- | --- | --- | --- |
| 服务端CA | `server_ca_file` | `ServerCAFile` | `serverCAFile` | `server_ca_file` | `serverCaFile` |
| 客户端证书 | `client_certificate_file` | `ClientCertificateFile` | `clientCertificateFile` | `client_certificate_file` | `clientCertificateFile` |
| 客户端私钥 | `client_private_key_file` | `ClientPrivateKeyFile` | `clientPrivateKeyFile` | `client_private_key_file` | `clientPrivateKeyFile` |
| 服务名 | `server_name` | `ServerName` | `serverName` | `server_name` | `serverName` |

Rust通过`ClientConfig::builder(...).server_ca_file(...).client_certificate_file(...)
.client_private_key_file(...).server_name("db.example.org").build()`配置；Go填写`Config`同名字段；
Java使用`ClientConfig.builder(...).serverCAFile(...).clientCertificateFile(...)
.clientPrivateKeyFile(...).serverName("db.example.org").build()`。Python和TypeScript也可使用
`COGNIVIUM_SERVER_CA_FILE`、`COGNIVIUM_CLIENT_CERTIFICATE_FILE`、
`COGNIVIUM_CLIENT_PRIVATE_KEY_FILE`和`COGNIVIUM_SERVER_NAME`后调用各自的环境构造器。

服务端CA可单独配置；client certificate/key必须同时出现。只要配置任一TLS字段，就必须给出
与`base_url`规范主机完全相同的server name。显式CA只信任该bundle，不与平台根合并；SDK不提供
跳过验证、任意SNI覆盖或证书身份header。TLS材料与自定义transport互斥。轮换时原子替换材料并
重建client；请求热路径不会重复读取文件。完整合同与验证见
[ADR-0516](../docs/adr/0516-client-mtls-and-mcp-transport.md)及
[验证记录](../docs/CLIENT_MTLS_VERIFICATION.md)。

## Rust

### 只读 SQL

服务端需启用 `sql`，调用方需有 `query.execute`。HTTP 为
`POST /v1/query/sql`。Rust 和 Python 调用 `query_sql`，Go 调用
`QuerySQL`，TypeScript 和 Java 调用 `querySql`。请求和响应示例见
[共享样例](contract/v1-sql.json)。样例中的水位 37 需要在数据库中存在。
使用当前快照时省略 `snapshot_seq`。显式指定 `valid_time`、`max_rows`、
`max_scan_rows` 与 `deadline_ms`，保留结果中的列顺序、重复行与空值。
使用检索或图资源还需要对应的 `retrieval.execute` 或 `semantic.read`。
启用对象策略的 SQL 不开放这两种额外输入。

Python 安装 `cogniviumdb[grpc]` 后可直接调用一元 gRPC。

```python
from cogniviumdb import ClientConfig
from cogniviumdb.grpc_query import GrpcQueryClient

request = {
    "sql": "SELECT subject FROM claims WHERE subject='知识库' LIMIT 2",
    "valid_time": 1000,
    "max_rows": 2,
    "max_scan_rows": 128,
    "deadline_ms": 1000,
}
with GrpcQueryClient(ClientConfig(base_url, token)) as client:
    result = client.query_sql(request, timeout=1.0)
```

异步方式为 `async with AsyncGrpcQueryClient(config) as client` 配合
`await client.query_sql(request, timeout=1.0)`。其他语言的 gRPC 可按
[sql.proto](../proto/cognivium/query/v1/sql.proto) 生成标准桩。调用
`/cognivium.query.v1.SqlService/Execute`，携带 Bearer 元数据。
`request_json` 与 `result_json` 包含 UTF-8 JSON。样例的两个十六进制
向量按字段原序、无多余空白序列化，不含 gRPC 五字节头。该方法一次返回
完整的有界结果，无续页和自动重试。服务端按客户端超时、请求预算及
服务限时中最早的截止点执行。

### production gRPC 查询流

`cognivium-client` 的 `GrpcQueryClient` 是公开异步 consumer，不是测试用 tonic adapter。它只连接
`ClientConfig` 的 canonical HTTPS origin，并强制显式 CA、客户端证书、PKCS#8 私钥、精确 server name、TLS 1.3
和 ALPN `h2`；不接受 loopback HTTP、自定义 `Transport`、代理、压缩、HTTP/1 fallback、透明重试或 hedging。
每个 client 复用一个有界 HTTP/2 session，固定调用
`/cognivium.query.v1.QueryService/StreamPages`。最小用法如下：

```rust,no_run
use std::time::Duration;
use cognivium_client::{
    ClientConfig, ClientError, GrpcClientOptions, GrpcQueryClient,
    GrpcQueryExecution, GrpcStreamOptions,
};
use serde_json::json;

# async fn consume() -> Result<(), ClientError> {
let config = ClientConfig::builder("https://db.example.org:8443", "private-bearer")
    .request_timeout(Duration::from_secs(10))
    .server_ca_file("/run/secrets/cognivium/ca.pem")
    .client_certificate_file("/run/secrets/cognivium/client.pem")
    .client_private_key_file("/run/secrets/cognivium/client-key.pem")
    .server_name("db.example.org")
    .build()?;
let client = GrpcQueryClient::connect(config, GrpcClientOptions::default()).await?;
let mut stream = client.stream_pages(
    &json!({"cypher": "MATCH (r:Resource) RETURN r.id ORDER BY r.id"}),
    GrpcStreamOptions::default()
        .purpose("research")
        .workspace("space-a")
        .page_rows(256)
        .execution(GrpcQueryExecution::Auto)
        .max_pages(100)
        .max_rows(100_000)
        .max_stream_bytes(64 * 1024 * 1024)
        .total_timeout(Duration::from_secs(10)),
).await?;
while let Some(page) = stream.next_page().await? {
    for row in page.rows() {
        // Consume the row before requesting the next page.
        let _ = row;
    }
}
stream.close().await?;
client.close().await?;
# Ok(())
# }
```

受对象政策约束的 HTTP 查询使用同一规范上下文：低层 `Client::execute_with_context` 的
`RequestContext::default().purpose("research").workspace("space-a")` 会分别发送
`x-cognivium-purpose` 与 `x-cognivium-workspace`；两个值都在进入 transport 前按不超过256字节、
无首尾空白和控制字符的规范 ASCII 失败关闭。`GrpcQueryPage::application_wire_bytes()` 返回该页
5字节 gRPC frame header、protobuf envelope 与 JSON page 的精确总字节；它明确不包含 HTTP/2 framing、
HPACK、TLS record、TCP/IP 或链路层，不能冒充物理网络 wire 计数。

默认并发流上限为32，可显式配置为1..=128；每流只向调用方排队一页，transport receive window固定64 KiB，
并另有限制单页、累计页/行/字节和总期限。`complete`页面及最终`grpc-status: 0`共同构成成功终态。
调用方提前结束时应显式`GrpcPageStream::close().await`，进程正常关闭时应等待`GrpcQueryClient::close().await`；
Drop只提供非阻塞取消。服务端失败通过`ClientError::GrpcServer`暴露canonical status、retryable和白名单资源码，
不会返回`grpc-message`、metadata、query或TLS材料。proto SHA/golden和完整五SDK production mutual-SPIFFE证据见
[ADR-0675](../docs/adr/0675-rust-h2-grpc-production-consumer.md)与
[专项验证](../docs/GOVERNED_GRPC_RUST_CONSUMER_VERIFICATION.md)。

追平会话提供准备/status/advance、prepared激活/回滚、Active刷新与取消七
typed helper及`*_with_options`，原有限期限/累计预算不补额、不隐式重试。
易失session不是原生能力，耐久结果不确定时显式用普通原key/完整参数确认。
用法见[指南](../docs/RETENTION_CATCH_UP_CLIENT.md)，实际SDK/stdio MCP/daemon
及TERM证据见[专项验证](../docs/RETENTION_CATCH_UP_CLIENT_VERIFICATION.md)。
Python同步/异步及TypeScript七helper也已[专项接线](../docs/RETENTION_LANGUAGE_CATCH_UP.md)，
Go/Java七helper也已[专项交付](../docs/RETENTION_GO_JAVA_CATCH_UP.md)，见
[1045不同合同/六实际链](../docs/RETENTION_GO_JAVA_CATCH_UP_VERIFICATION.md)。
本组入口已覆盖五SDK/MCP，不表示全部管理面或全产品生产认证完成。

显式完整性检查提供`Client::scrub_retention_generation`及`*_with_options`，
接收`RetentionScrubRequest`，返回精确u64的`RetentionScrubResponse`；每次为
fresh物理base检查，不接受key/approval、不缓存或自动重试。原网络期限和
4096/2048字节帽不扩大。调用示例及默认关闭的MCP工具见
[scrub指南](../docs/RETENTION_GENERATION_SCRUB.md#rust-sdk与mcp)，
[专项验证](../docs/RETENTION_SCRUB_CLIENT_VERIFICATION.md)记录实际daemon/MCP
与重启。Python sync/async和TypeScript也已接线，使用无key typed接口，见
[指南](../docs/RETENTION_GENERATION_SCRUB.md#python与typescript)及
[327合同验证](../docs/RETENTION_LANGUAGE_SCRUB_VERIFICATION.md)。Go/Java新scrub
也已[专项交付](../docs/RETENTION_GO_JAVA_SCRUB_VERIFICATION.md)，不表示全部生产认证完成。

有界reclamation plan、显式Retired回收和Failed废弃现覆盖五SDK/MCP。
Go/Java精确整数、不可变/私有快照及完整参数持久化、跨客户端原key与TERM
验证见[指南](../docs/RETENTION_GO_JAVA_RECLAMATION.md)和
[839不同合同专项](../docs/RETENTION_GO_JAVA_RECLAMATION_VERIFICATION.md)。
planning不代表租约，pending不代表删除完成；完整管理面/生产认证仍开放。

workspace crate 名为 `cognivium-client`。`Client` 提供异步 helper 和低层 `execute`，`Transport` trait 可用于测试、代理或受控运行时集成；默认 transport 使用TLS 1.3、连接池、有界流式响应读取和单次调用语义，未显式配置CA时使用平台信任根。

Retention新增`retention_generations`、`retention_generation`、`retention_health`
严格typed helper及`*_with_options`；固定续页由`encode_retention_continuation`
保持u64精度，无隐式重试/全目录收集。扩展fixture为
`contract/v1-retention-read.json`，Rust/MCP、Python sync/async、TypeScript及Go/Java
消费者已专项通过，不冒充五语言完整管理面已经全覆盖。权限、上限和调用
示例见[公共读取](../docs/RETENTION_PUBLIC_READ.md)及
[专项验证](../docs/RETENTION_CLIENT_MCP_VERIFICATION.md)。
Rust另提供`register_retention_generation/build_retention_generation/fail_retention_generation`
及`*_with_options`，使用纯typed DTO、显式原key、仅一次调用和有界原收据；
`ServerError::retention_build_progress()`独立解析物理失败进展，不覆盖原错误。
新增共同fixture为`contract/v1-retention-write.json`，用法及真实SDK/MCP到
daemon/重启证据见[管理写指南](../docs/RETENTION_MANAGEMENT_CLIENT.md)和
[专项验证](../docs/RETENTION_MANAGEMENT_CLIENT_VERIFICATION.md)。Python sync/async
和TypeScript三项typed管理helper及独立进展也已专项交付，原options/精确整数/
原收据及实际daemon重启证据见[语言管理写验证](../docs/RETENTION_LANGUAGE_MANAGEMENT_VERIFICATION.md)。
Go/Java三项管理helper也已通过专项L1/L2及实际进程/TERM重放；范围、原失败及
最低运行时等开放门禁见[最新验证](../docs/RETENTION_NATIVE_MANAGEMENT_VERIFICATION.md)。
Python返回冻结模型与精确int，TypeScript返回只读模型与精确bigint；两者均
提供可原样传回的不透明continuation字符串，不隐式翻页或重试。用法见各包
README，实际sync/async/Node到daemon和重启证据见
[跨语言读取验证](../docs/RETENTION_LANGUAGE_SDK_VERIFICATION.md)。

## Go

module 位于 `sdk/go`，最低语言版本为 Go 1.22。每次调用必须传入非空 `context.Context`；调用方取消和 deadline 会传播到网络请求。默认 `net/http` transport 仅启用 TLS 1.3、连接池、无代理和无重定向策略。进程结束前可调用 `CloseIdleConnections` 回收空闲连接。

Retention提供`RetentionGenerations/RetentionGeneration/RetentionHealth`及对应
`WithOptions`。所有u64为uint64，nullable字段为指针；请求nil使用默认值，
非nil请求须完整有效，建议从`DefaultRetentionGenerationsRequest()`或
`DefaultRetentionReadRequest()`开始修改。Continuation为字符串指针或nil，
可直接放回请求。实现没有自动翻页/重试；调用开始时复制请求，调用方仍不得
与该初始复制并发修改同一个请求。读请求拒绝幂等键/审批，timeout仅收紧。

管理写提供`RegisterRetentionGeneration/BuildRetentionGeneration/FailRetentionGeneration`
及`WithOptions`；build请求nil使用有限默认，register/fail nil非法。
`APIError.RetentionBuildProgress()`独立返回已知进展，不覆盖原错误。请求原
options保持字节/数字精度；带body发送清除GetBody，防止底层重发不确定写。
用法见[管理写指南](../docs/RETENTION_MANAGEMENT_CLIENT.md#go与java)。

## Java 8

源码位于 `sdk/java`，只使用 Java 标准库。门禁以当前 JDK 的 `javac --release 8` 严格编译并验证所有classfile major version 52，不能替代Java8原生运行时验收。`CogniviumClient` 实现 `AutoCloseable`；close拒绝新请求并取消默认传输的活动连接。

默认传输直连origin，标准Socket/JSSE仅启用TLS 1.3并执行系统信任根/HTTPS主机名校验，
HTTP/1.1单次交换、不自动认证/重定向/重发（包含缓存连接失效），保留原401/
407错误正文；最多8个idle连接、60秒idle TTL，活动调用并发没有缩减。响应
按原body帽、声明长度/实际读取双限额，另有32KiB header/trailer、8KiB行和
1MiB chunk framing帽。固定8KiB输入buffer允许有界read-ahead，body帽不是
网络socket读取总字节为零的证明。绝对deadline覆盖DNS/connect/TLS/阻塞write/
慢流，超时关闭socket而不是重发；没有HTTP2、自动代理或压缩解码。

`new CogniviumClient(config, transport)`可注入线程安全的`HttpTransport`，
专属所有权移交Client，不能多client共享同一有状态实例。扩展须遵守单次/
绝对deadline/response cap合同；Client复核有界响应和业务协议，不能强行
中断任意不遵守合同的自定义代码。request/response快照不可变且toString脱敏。

Retention提供`retentionGenerations/retentionGeneration/retentionHealth`，
可追加RequestOptions只收紧网络期限。请求/响应immutable，请求null用默认值，
`RetentionGenerationsRequest.defaults().withLimit(32)`可组合其他预算/状态/续页。
所有u64为BigInteger；generation可传BigInteger或规范十进制字符串，不能
塞入long/double。response的`rows()/revision()/continuation()`显式返回下一页
位置，rows不可修改，continuation为String或null，不自动重试。新exact模式
不改变旧raw响应解析；用法及实际服务证据见
[公共读取](../docs/RETENTION_PUBLIC_READ.md)和
[Go/Java验证](../docs/RETENTION_GO_JAVA_VERIFICATION.md)。

管理写对应`registerRetentionGeneration/buildRetentionGeneration/failRetentionGeneration`，
key字符串或RequestOptions只能选一个入口。build null使用默认，其他null非法；
不可变请求用withX组合，资源/generation/commit为BigInteger，不经long/double。
`ApiException.retentionBuildProgress()`缺失null、非法PROTOCOL，保留原错误。

## Python 3.10+

包位于 `sdk/python`，提供 `Client` 与 `AsyncClient`、独立连接池和可注入 transport。配置默认不继承环境代理，默认HTTPS context仅启用TLS 1.3，sync/async共用同一mTLS验证模块；token、材料路径及请求正文不会进入字符串表示。核心 helper 覆盖 ingest/query/受限分页、GraphRAG、Memory、Outbox 和 semantic export。Memory反馈与巩固对应`record_memory_feedback`、`record_reviewed_memory_feedback`、`search_memory_feedback`、`get_memory_feedback`、`consolidate_memory`和`get_memory_consolidation`；三个mutation helper都要求显式`idempotency_key`。同步/异步客户端均提供`get_deletion_record`，并与治理helper一起通过独立签名双主体production E2E。wheel/sdist 采用固定时间、成员 allowlist 和离线安装 smoke 做可复现制品门禁。完整领域 typed response 仍按 ADR-0280 继续实施。

## TypeScript / Node.js 20+

包位于`sdk/typescript`，发布ESM JavaScript和声明文件，运行时零第三方依赖。HTTPS默认transport使用Node内置`https` Agent，固定TLS 1.3、无代理/重定向/自动解压并支持mTLS；显式HTTP loopback与注入测试仍使用Fetch transport。两者都保留deadline、取消和受限流式读取。核心helper与Python相同，Memory反馈/巩固使用对应的camelCase helper，mutation通过`MutationOptions.idempotencyKey`强制稳定幂等键；分页暴露有页数/行数/总deadline/cursor防环的AsyncIterable。`getDeletionRecord`与双审批治理helper已通过独立签名双主体production E2E。npm tarball通过双构建逐字节对拍、成员allowlist、零生产依赖audit、禁止安装生命周期脚本及离线安装/import smoke。

## 验证

从仓库根目录运行：

```bash
./scripts/check-client-sdk.sh
cargo build --locked --workspace --profile production --offline
./scripts/test-client-sdk-e2e.sh
./scripts/test-client-mtls-e2e.sh
./scripts/check-client-abi.sh
```

第一条命令执行 Rust tests/Clippy、Go test/vet/race、Java 8 `-Werror` 编译及读取/管理/传输合同（含隔离TLS正负验证）、Python lint/严格类型/测试/可复现制品，以及TypeScript strict compile/ESLint/测试/可复现npm制品和离线安装门禁；第二条 E2E 先使用仓库 `target/` 下的持久文件目录启动一个 production 服务实例，让五种语言顺序验证各自已实现的核心合同并离线校验，再启动只接受签名trust的production实例，让六条语言通道执行双审批治理与中点重启。Linux x86-64 与原生 ARM64 CI 都运行相同门禁；本地交叉编译不能冒充原生结果。日常开发按[分层回归策略](../docs/REGRESSION_STRATEGY.md)，不每次小改动执行完整入口。

## C ABI v1

冻结 header 位于 `crates/ffi/include/cogniviumdb.h`。ABI 只暴露非零 `uint64_t` handle、稳定 operation/status 数值和带 allocation token 的只读 buffer；Rust struct/allocator/capacity、trait object 与 panic payload不会跨界。`execute_json`覆盖query、ingest、GraphRAG、answer verification、Resource、Memory（含search、TTL、不可变反馈与显式巩固）、Artifact Retention逻辑回收、Deletion Ledger精确读、双人hold治理和Outbox的25个operation ID；v1.6在原有数值尾部追加operation 20～25，v1.7只尾增`cognivium_v1_refresh_security` symbol，operation 1～25数值不变。普通写操作强制envelope携带幂等键；TTL与Retention维护由引擎按候选版本派生内部幂等身份。hold操作要求open配置提供`api_keys`及两个不同主体的bearer token；feedback/consolidation mutation只接受一个initiator token并由credential派生tenant、subject和authority，body不能自报。输入、结果、并发输入、数据库 handle 以及未释放输出的字节数和对象数均有独立硬上限。

受治理的 Resource/Entity/Artifact/Chunk 写入在 open 时同时配置 `api_keys` 与绝对路径 `security_anchor_control_file`。open 只有在安全 source 首次刷新为 current 后才返回 handle；operation 5/7 随后要求 `initiator_bearer_token`，并可携带受限的 `purpose` 与 `workspace`。host 必须按 `cognivium_v1_refresh_security` 返回的 `refresh_interval_ms` 调用刷新；失败或过期时写入失败关闭，成功刷新可恢复。每个 handle 拥有独立数据库、安全 control、刷新锁与关闭 gate；close 会撤销 identity/source 并排空已进入的刷新。没有 control 的 handle 保持原兼容合同，且 bearer/context 不会被静默接受。详见 [ADR-0540 验证](../docs/AUTHENTICATED_C_ABI_RESOURCE_WRITE_VERIFICATION.md)。

`check-client-abi.sh` 验证 Rust 负路径与并发、C11/C++17 header、ABI manifest、共享/静态链接、六个动态符号 allowlist 及 ASan/UBSan。原生 CI 额外启用 LeakSanitizer。

当前网络 SDK 暴露核心 helper 和保留 JSON 的低层入口；C ABI 完成相同核心纵向切片。Schema/index/semantic 管理 helper、发布制品签名、Arrow C Stream 和长期 ABI 兼容矩阵仍按 ADR-0077 分阶段交付，不应表述为已经完成。

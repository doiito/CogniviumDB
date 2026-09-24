# ADR 0280：Python 与 TypeScript 生产 SDK

- 状态：Accepted；按共享契约实施
- 日期：2026-09-24
- 关联：ADR-0077、HTTP/JSON v1、Python 3.10+、Node.js 20+

## 背景

Agent 开发者主要使用 Python 和 TypeScript。新增 SDK 不能成为两套手写协议分支，也不能弱化现有 Rust/Go/Java 的鉴权、幂等、deadline、重定向、响应上限和错误分类。

## 决策

- 两个 SDK 使用 `sdk/contract/v1-golden.json` 和同一 committed endpoint manifest；所有 method/path/content-type/idempotency/protocol version/error 字段由门禁对拍。
- Python 包提供同步与 async client；网络 transport 可注入，默认分别基于有连接池、TLS 校验、无重定向和有限 streaming read 的实现。TypeScript 发布 ESM 包和类型声明，以 Node.js 20 原生 `fetch`/`AbortSignal` 为默认 transport，并允许注入兼容 transport。
- base URL、path segment、query、bearer token、deadline、最大 request/response bytes 和 retry 规则完全继承 ADR-0077。默认不重试；敏感数据不得进入 `repr`、异常或日志。
- helper 返回 typed model；未知响应字段和未知服务端错误码可保真访问。高级/尚未 typed 的端点保留受限 raw JSON 方法，但仍执行安全策略。
- 分页提供显式 async iterator，同时保留逐页 API；iterator 必须受最大页数/行数和总 deadline 约束，不得无限收集。取消立即传播。
- Python wheel/sdist 与 npm tarball 可重复构建，携带许可证、版本、最低运行时和 SHA-256；发布签名与 SBOM 是发布门禁。SDK 版本与 protocol major 解耦但有兼容矩阵。

## 易用性

最小配置仅为 `base_url` 与 secret source；环境变量 helper 是显式构造器，不在 import 时读取环境。常用 ingest/query/memory/GraphRAG/semantic export 具有命名参数和类型；幂等 mutation 若未传 key 在发网前给出可操作错误。错误层级稳定区分配置、transport、timeout/cancel、response limit、protocol decode 和服务端 error。

示例同时展示 deadline、关闭 client、幂等键和分页终止，不使用不安全的 `verify=false`。文档不得承诺尚未实现的 endpoint。

## 验证门禁

- shared golden、mock server 负路径、路径/Unicode、超限/chunked、重定向、取消、timeout、unknown field/error、凭证不泄漏；
- Python sync/async 与 TypeScript ESM 的真实 production daemon E2E，覆盖鉴权、幂等写、query page、Memory、Outbox 与 semantic export；
- Python type check/lint/test 和最低版本；TypeScript strict compile/lint/test、Node 20；包内容 allowlist、离线安装 smoke；
- Linux x86-64/ARM64 原生 CI 运行同一 E2E。SDK 是架构无关源码包，但不能用这一点替代服务端双原生测试。

## 实施顺序与完成判定

先扩展共享 endpoint manifest/golden，再实现 Python，随后 TypeScript，最后接入统一脚本、E2E、制品检查和文档。只有两个 SDK 的实现、负路径、真实服务 E2E 与制品门禁均通过才标记完成。

## 可执行模块设计细化

`sdk/contract/v1-endpoints.json` 是 SDK 端点元数据的唯一提交态清单，逐项冻结稳定名称、HTTP method、路径或路径模板、body policy、幂等要求和响应类型。各语言包把该清单编译为本语言常量，不在运行时查找仓库文件；契约测试必须逐项双向比较，既不允许 SDK 缺失清单项，也不允许绕过审查私增公开端点。动态 path segment 使用 UTF-8 后逐字节 percent encoding，query 按清单固定顺序编码。

Python 包拆为 `config`、`endpoint`、`transport`、`errors`、`models`、同步 `client` 与异步 `async_client`。两个 client 共享不可变配置、端点和协议校验，但分别拥有连接池和关闭生命周期，避免把同步锁带入 event loop。默认 transport 使用开启证书校验、关闭重定向和环境代理继承的连接池；注入 transport 必须返回受限响应抽象。Content-Length 只作提前拒绝，chunked/未知长度响应仍逐块累计并在超过硬上限的第一个块立即失败。请求 JSON 在发网前以确定性紧凑 UTF-8 编码并执行大小门禁。

错误先稳定区分 configuration、invalid request、request/response limit、timeout、cancellation、transport、protocol 与 server envelope。服务端已知字段类型不符时按协议错误处理；未知错误码和未知 JSON 字段保留在原始对象中。异常、`repr`、transport debug 和测试失败文本不得包含 bearer 或审批 credential。默认不重试，不跟随重定向；幂等键只表示调用方允许服务端去重，不授权 SDK 自动重发。

JSON 端点返回受限解码后的对象，semantic export 返回带 media type、长度和证明 header 的独立二进制结果，不能经过 JSON decoder。分页 iterator 只消费服务端返回的 opaque continuation，持有绝对总 deadline，并同时限制页数与累计行数；若响应形状不能证明下一 cursor 或行数则失败关闭。首个 Python 切片必须先交付配置、端点、sync/async transport、常用写入/查询/GraphRAG/Memory/Outbox/semantic export方法、golden与负路径测试；真实服务分页和全部 typed 领域模型在相应测试落地前继续标记 `Partial`。

TypeScript 包按 `config`、`endpoints`、`transport`、`errors`、`models`、`pagination`和`client`拆分，公开入口只从`index`重导出。源代码以strict TypeScript编译为Node.js 20 ESM及声明文件，运行时零第三方依赖；默认transport使用原生`fetch`并固定`redirect: "manual"`。调用方`AbortSignal`与SDK deadline分别监听并在finally撤销监听器；调用方取消保持可识别的cancel分类，deadline转换为timeout，不能以单一共享controller串扰并发请求。响应先验证单值Content-Length，再通过`ReadableStream` reader逐块累计，超限后立即cancel reader；缺失body、畸形头、短读/长读和未知长度都失败关闭。返回给调用方前复制为独立`Uint8Array`，不暴露可继续读取的网络stream。

TypeScript JSON输入只接受可规范序列化的有限值；请求编码后执行字节上限。公开低层`execute`仍要求类型化Endpoint和RequestOptions，mutation的幂等键合同不能由raw入口绕过。分页实现为`AsyncIterable`，每次`next`只保留当前页及不透明cursor，不预取；总deadline、页数、累计行数和cursor防环与Python相同。npm制品只允许`dist`、README、LICENSE和package metadata，双`npm pack`字节对拍、内容allowlist、无生命周期脚本、离线安装/import smoke及Node 20真实服务E2E共同构成发布前门禁。

## 实现状态（2026-09-25）

Python 3.10+ 首个生产切片已实现：共享端点清单、sync/async 独立连接池、可注入 transport、严格配置与错误边界、受限流式读取、常用核心 helper、semantic export 二进制证明，以及带总 deadline/页数/行数/cursor 防环的同步和异步分页。lint、严格类型、单元/契约测试、wheel/sdist 双构建逐字节可复现、内容 allowlist、离线安装 smoke 已进入统一门禁；真实 production daemon 上的同步写入、GraphRAG、query continuation、Memory、Outbox、Context注册、Semantic Document写入、两种semantic export和异步读取已通过同实例 E2E。

Node.js 20+ TypeScript ESM首个生产切片也已实现：strict源码和声明文件、零运行时依赖、私有凭据/正文、可注入fetch transport、手动redirect、独立cancel/timeout、Content-Length与实际stream双上限、规范JSON、核心helper和受限AsyncIterable分页。ESLint/strict compile/单元与契约负路径、零生产依赖audit、npm tarball双构建逐字节对拍、成员allowlist、无安装生命周期脚本和离线安装/import已进入统一门禁；与Python相同的核心链路已通过同一production daemon E2E。

组合需求仍为 `Partial`：Python/TypeScript完整领域typed response、全部现有 SDK 对端点清单的双向覆盖、制品 SBOM/签名和当前提交原生 ARM64 结果仍是开放硬门禁。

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

# 请求授权边界验证记录

## 范围与结论

本记录验证 ADR-0085 的第一阶段静态认证/授权 provider。实现版本为 `ff50d1666f3fb7aa8a3e7d65e8a9268992a5ba74`，原始性能报告为 [`performance-reports/2026-09-12-authorization-static-provider.json`](performance-reports/2026-09-12-authorization-static-provider.json)，SHA-256 为 `2fdc315716809944447c7f52f5f37e8fbd41f2d02b4b9cfee4a0b7c2eb0a5c8c`。

结论：可替换 `AuthorizationProvider`、静态摘要凭证、细粒度 action、角色与 allow 交集、deny 优先、时间/purpose/workspace/resource-domain 约束、policy generation、canonical security-context digest、授权指标及 body-before-auth 拒绝顺序已经接入全部 HTTP 业务路由。legacy `key=tenant` 仍兼容并显式计作 owner。此范围通过本机 x86-64 正确性、完整 workspace 和 production 构建门禁；64-entry provider 的最慢 batch-mean P99 为 490 ns，低于 250 µs 门槛。

该结论不是完整安全认证。mTLS/OIDC/短期签名 token、热更新与撤销传播、对象/关系级 ABAC 与 planner rewrite、KMS/静态加密、外部不可变审计、break-glass 双人审批、渗透测试、SBOM/制品签名及原生 ARM64 证据仍保持开放。

## 已实现边界

- `api::AuthorizationProvider` 是 object-safe、`Send + Sync` 的注入 SPI；`router_with_authorizer` 不依赖具体 token 格式。静态 `ApiKeys` provider 只在解析期间接触配置 key，常驻 entry 保存 BLAKE3 摘要、tenant、subject、effective capability 与有界约束；`Debug` 不输出 key、摘要或约束值。
- 23 个 action 覆盖 metrics、knowledge、schema、semantic、resource、memory、provenance、receipt、event、query、retrieval、index 和 audit；Memory读取、写入和维护分别使用`memory.read`、`memory.write`、`memory.manage`。reader/writer/schema-admin/index-admin/auditor/operator/owner 展开后与显式 allow 取交集，再应用 deny；空权限和未知/重复配置启动失败。
- 每个 action extractor 使用 `FromRequestParts`，且在唯一 `Json` body extractor 之前。结构门禁从真实 router 枚举 handler，当前证明 48 个业务 handler恰好声明一个 action；live/ready 是唯一匿名 allowlist。
- token 时间使用半开区间；purpose/workspace 是规范化请求 header 精确匹配，resource-domain 由端点声明而非客户端提交。tenant 只来自 principal。索引 API 通过 `index.read/index.manage` 后，Engine 继续复核保留的 system 管理身份。
- security-context digest 使用显式 version、length-prefix、little-endian generation/capability/time 和稳定排序约束，不依赖 native struct、Rust `Hash` 或 map 插入顺序。任一 purpose 或安全字段变化会改变 digest。
- 401 带 `WWW-Authenticate: Bearer`，401/403 带 `Cache-Control: no-store`；错误 envelope 不暴露 provider reason。低基数 metrics 记录 attempts/authenticated/authorized/unauthorized/forbidden/expired/constraint-denied 和 generation。

## 正确性、集成与结构证据

API 单元/E2E 覆盖：legacy ingest 不变、reader 写拒绝、deny/role/allow 交集、时间上下界、purpose/workspace/resource 约束、unknown/duplicate/malformed 配置、未知和错误 scheme、401/403 header、指标、canonical digest 敏感性，以及无权限请求携带非法且超过配置上限的 body 时先返回 403 而非 JSON/size 错误。未知凭证即使同时携带非法 context header 仍返回 401，有效凭证的相同 header 返回 403，避免 context parser 旁路凭证判定。

`python3 scripts/check-api-authorization.py` 与 `scripts/check-architecture.sh` 均通过：48 个 router 业务 handler各有一个pre-body action，未残留 `state.keys.tenant` 旁路；TTL维护的writer-only非法body先返回403，`api.rs`、`authorization.rs`、`static_keys.rs`与结构门禁脚本均低于3,000行。

以下门禁在实现版本上通过：

- `cargo test --workspace --all-features --locked --offline`；首次沙箱运行仅因 loopback bind 权限失败，获准环境同一命令的客户端 HTTP 合同及其余 workspace 全部通过；只有明确要求独立介质/旧 writer 的测试保持 ignored。
- `cargo clippy --workspace --all-targets --all-features --locked --offline -- -D warnings`。
- `cargo build --workspace --all-targets --all-features --profile production --locked --offline`。
- `scripts/check-architecture.sh` 与 `scripts/check-formal-docs.sh`。

现有 SDK 仍按 opaque bearer token 工作，legacy 配置下的 Rust/Go/Java/C 合同不变。purpose/workspace 的 typed SDK convenience、完整管理面能力声明与远端双原生 E2E 尚未由本记录关闭。

## x86-64 性能证据

命令使用 production binary：

```text
target/production/cognivium-authorization-bench \
  --output docs/performance-reports/2026-09-12-authorization-static-provider.json \
  --samples 30 --iterations 500
```

环境为 WSL2 Linux 6.18.33.2、Intel Core i9-14900KF、32 logical CPUs、rustc 1.94.1/LLVM 21.1.8、x86-64。报告写在 `/dev/sdd1` 的 ext4 `/dev-data` 工作区，挂载为 `rw,nosuid,nodev,noatime,nodiratime`；块设备报告 `ROTA=1 Virtual Disk`。benchmark 本身只测 CPU/内存授权路径，不执行数据库或介质 I/O，因此不能用该路径宣称 HDD 性能。

每个 raw 值是 500 次 operation 的 batch mean，表格汇总 30 个 raw batch mean。单位为 ns/op：

| Entries | Position | Mean | P50 | P95 | P99 |
|---:|---|---:|---:|---:|---:|
| 1 | first | 412.0 | 407.2 | 439.2 | 478.6 |
| 1 | middle | 410.2 | 404.2 | 438.6 | 470.4 |
| 1 | last | 408.2 | 404.0 | 426.2 | 457.2 |
| 1 | miss | 55.5 | 55.6 | 55.6 | 55.8 |
| 64 | first | 438.8 | 431.6 | 476.8 | 490.0 |
| 64 | middle | 436.6 | 437.6 | 465.8 | 471.6 |
| 64 | last | 433.5 | 431.4 | 451.2 | 460.6 |
| 64 | miss | 86.5 | 84.2 | 87.6 | 148.0 |
| 1,024 | first | 944.8 | 940.0 | 992.0 | 1,034.8 |
| 1,024 | middle | 934.9 | 930.0 | 976.8 | 978.8 |
| 1,024 | last | 939.1 | 936.8 | 966.8 | 1,007.2 |
| 1,024 | miss | 591.8 | 585.6 | 610.6 | 681.2 |

首/中/末命中的成本接近，符合固定 entry 全扫描且不在首命中提前返回的实现。miss 仍扫描全部 entry，但不构造 principal、不 clone 字段也不计算 canonical context digest，因此更快；不能把整体 request authentication 宣称为常数时间。64-entry 最慢 P99 约 0.49 µs，仅为 250 µs 门槛的约 0.2%；1,024-entry 容量样本最慢约 1.03 µs。报告没有测 HTTP parser/TLS、并发争用、最大 4,096 entries 或远程 provider。

## 保留门禁与决策

- 原生 ARM64 必须运行相同 canonical digest vector、角色/拒绝矩阵、完整 workspace、production 构建和 benchmark；cross compile/QEMU 只用于诊断。
- 需要在并发服务负载下补充 P95/P99、allocations、RSS、日志背压和 provider panic/故障注入；1,024-entry 数据不能替代最大 4,096-entry 容量验证。
- 配置来自环境时，操作系统 process environment 仍属于部署 secret 面；“provider 不保留明文”不等于宿主机无需 `/proc`、编排 secret、dump 和日志保护。
- prepared-plan/result cache 尚未接入 authorization-context digest，行级关系策略尚未进入 QueryContext；因此禁止跨安全上下文复用受策略影响的结果，也不把本阶段称作完整 ABAC。
- 授权路径没有存储 I/O、大块压缩数据或独立 CRC 热点，不启用 `io_uring`、压缩或自定义 SIMD。BLAKE3 继续使用经过验证的 runtime dispatch；只有双架构可重复证据支持时才调整后端。

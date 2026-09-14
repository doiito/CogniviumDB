# ADR-0163：双人控制的 Deletion Governance API

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0153、0155～0157、0161～0162

## 问题

Deletion Ledger 已有精确读、自动 sweep 和 legal hold 耐久转换，但外部管理面只有复用
`resource.manage` 的只读接口。若直接把 hold 建立/解除暴露为普通资源管理操作，单个 operator 或 writer 就能
冻结删除、解除监管冻结，且 reason 可能进入客户端 Debug、请求日志或错误信息。

治理入口还必须保留现有的 fail-closed 性质：鉴权应在 JSON body 解析和分配之前完成；两个身份必须属于同一
tenant、具有同一策略代际并且主体不同；任何缺失、重复、跨租户、过期或约束不匹配的凭证都不得触发 WAL、
Storage 或 idempotency 状态变化。

## 决策

### 1. 独立权限与双凭证

新增独立 action `deletion.govern`，resource domain 为 `deletion`。writer、operator、`resource.manage` 与旧版
owner shortcut 均不隐含获得此权限；只有显式 allow 或新的 `deletion_governor` role 获得。这样升级旧配置时
不会无意扩大解除 hold 的权限。

HTTP 请求使用标准 `Authorization: Bearer ...` 作为发起人，并使用
`X-Cognivium-Approval-Authorization: Bearer ...` 作为批准人。服务端对相同 action、purpose、workspace 和
resource domain 独立验证两次，并要求：

- tenant 完全相同；
- policy generation 完全相同；
- subject 非空、受限且不相同；
- 两份 authorization context digest 均有效且不同主体不能共享同一审批身份。

第二凭证是敏感 header；服务、Rust/Go/Java SDK 的 Debug、错误、trace 和访问日志不得输出其值。API 网关和
反向代理的 header 脱敏属于部署硬门禁。

### 2. 路由与请求合同

提供两个明确的 POST 路由：

- `/v1/resources/deletions/{id}/hold/establish`
- `/v1/resources/deletions/{id}/hold/release`

建立 body 含 `source`、`reason`、`expected_revision`、`expected_revision_commit_seq`；解除 body 只含两个
expected 字段。请求结构拒绝未知字段。完全相同请求使用既有内容绑定 idempotency；客户端不提供可替换内容的
任意 idempotency key。

双人批准结果形成规范 approval digest，并把两个经过认证的 subject 作为治理审计主体传给 Engine；reason
明文不进入 audit、Outbox、idempotency、日志、receipt 或响应。Engine 的直接嵌入式管理 API 仍是受信边界，
HTTP 路径不得调用绕过双人上下文的便捷方法。

### 3. 客户端与 ABI

Rust Client 的 endpoint 元数据声明 `requires_approval`，执行器只在这两个 endpoint 接受受限长度的 secondary
bearer token，并把它标记为 sensitive。Go/Java 提供等价 typed/raw helper，复用相同路径编码、body限制、
超时和不自动重试语义。

C ABI 新增两个 append-only operation ID。open配置显式提供受限的`api_keys`，输入 JSON 显式包含两份bearer
token与hold body；dispatch在调用 Engine 前执行与 HTTP 相同的双人 authorization helper，而不是直接调用无鉴权的 hold 方法。ABI minor
只增加，旧 operation ID、状态码、符号和结构体布局不变。

### 4. 错误、审计与重放

缺失或无效任一凭证统一返回 unauthorized/forbidden，不能泄露是哪一个主体或约束失败；同一主体的两份凭证
返回 forbidden。stale revision 返回 conflict，非法 body 返回 bad request。鉴权失败必须先于 body parse，因此
即使 body 非法或超限也只返回授权错误。

成功 audit 保存稳定 action、deletion ID 和双主体身份，不保存 reason。相同请求重放返回原 commit；改变
source、reason、expected revision 或任一批准上下文不能借旧 idempotency 命中。

## 模块边界

- `api/authorization.rs`：`deletion.govern` 与可复用双主体 extractor；
- `api.rs`：只负责路由、body 和 Engine 调用；
- `engine/deletion_ledger/hold.rs`：治理上下文验证、approval digest 与带审计主体提交；
- `client`、Go、Java：endpoint/header 传输合同；
- `ffi`：append-only operation dispatch，不复制状态机。

所有文件保持 3,000 行以内；header、身份、摘要、路径编码和错误映射使用共通实现。

## 硬门禁

1. writer、operator、`resource.manage` 和旧 owner shortcut 不能建立或解除 hold；
2. 两个不同、同租户、同策略代际且均获 `deletion.govern` 的主体才可进入 body parse；
3. 缺失、重复、格式错误、过期、跨租户、同主体或约束不同的审批零提交；
4. reason 和两个 bearer token 不出现在 Debug、错误、trace、audit、Outbox、WAL 管理元数据或响应；
5. 成功、stale CAS、幂等重放、hold/provider race 与 restart/backup 语义不因 HTTP 接入改变；
6. OpenAPI、共享 golden、Rust/Go/Java、C ABI、真实 HTTP E2E 与鉴权先于 body 测试通过；
7. x86-64/ARM64 的路径、approval digest、错误分类与 JSON 完全一致；
8. 全 workspace、production、Clippy、正式文档和 3,000 行门禁通过。

## 非目标

- 本 ADR 不把应用内双凭证替代组织外部的工单、监管签章或 WORM 审计；
- 不允许客户端直接提交 proof 或 complete 状态；
- 不因治理请求修改 CRC、压缩、SIMD、Direct I/O 或异步 I/O 默认策略；
- 不把本 API 完成声称为六个物理删除 Provider 或物理 HDD 认证完成。

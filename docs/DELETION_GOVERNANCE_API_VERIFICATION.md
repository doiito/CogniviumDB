# Deletion Governance API 验证记录

## 结论

ADR-0163 的独立 `deletion.govern` 权限、双主体授权、HTTP/OpenAPI、Rust/Go/Java 8 SDK 与 C ABI v1.5
入口已经实现。组织外部工单、监管签章和 WORM 审计不在本地数据库可证明边界内，仍保持开放。

## 安全合同

- hold 建立与解除均要求 primary `Authorization` 和敏感 approval authorization header；两者独立鉴权，
  必须属于同一 tenant、同一 policy generation 且 subject 不同。
- writer、operator、`resource.manage` 以及旧式 owner shortcut 均不获得 `deletion.govern`；显式 allow、
  `deletion_governor` 或新版扩展 owner 才能授权。
- Axum extractor 位于 JSON extractor 之前。缺失、错误、同主体或跨 tenant 凭证在非法 body 未解析时返回
  unauthorized/forbidden，Storage/WAL head 不变。
- Engine 将两个已认证 subject 写入 immutable audit subject；approval digest绑定两份上下文。reason 只用于
  BLAKE3摘要，hold请求 Debug、客户端Transport Debug、audit、Outbox和响应均不含明文。
- C ABI minor为1.5，兼容追加operation 18/19；open配置必须显式提供API key策略，execute envelope必须提供
  两份token。未配置、缺失、同主体或跨tenant均在Engine调用前失败。

## 客户端合同

共享golden固定建立/解除路径和approval requirement。Rust RequestOptions、Go RequestOptions与Java
RequestOptions只允许在两个hold endpoint携带8～512字节approval token；普通endpoint携带会失败，审批header
按敏感凭证处理。三种客户端不自动重试治理变更。

## 已执行门禁

- 服务端双主体鉴权先于body、静态角色/显式权限及零提交负面矩阵；
- Engine持久hold、幂等重放、双主体audit、reason脱敏、backup/reopen与provider竞态E2E；
- Rust/Go/Java共享golden、header传输、边界、race与Java 8 bytecode；
- C ABI Rust dispatch、C11/C++17 header、shared/static consumer、ASan/UBSan和符号allowlist；
- 全workspace、production、Clippy、正式文档、架构和单文件3,000行门禁。

## 仍开放

- 外部工单/签章身份与本地subject的可验证绑定、WORM审计投递和失败恢复；
- 六个真实物理删除proof provider与restore-before-read manifest；
- 当前提交原生x86-64/ARM64功能和互换门禁；
- 独占物理HDD的cold/warm、并发、leaf I/O、P95/P99及长稳认证。

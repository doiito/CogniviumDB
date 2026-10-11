# Retention测试准入稳定批次L3验证

- 日期：2026-10-11
- 设计：[ADR-0485](adr/0485-retention-test-admission-stable-batch-l3.md)
- 产品/测试候选：`17ee06f8821e5db0c32f4d6c5088bf0f7631079c`
- 控制HEAD：`a6f2fcf795fa16ca02aef664d34c9732aa9b83e2`
- 结论：受限执行环境拒绝loopback bind，workspace实际执行退出101；L3未通过

## 冻结身份与执行

唯一证据根为`target/verification/integration-0485/software.9eKTw7s1`；runner
SHA-256为
`b9118a10609838d98ca391c339c0ad5e272c028f678652c47b6d9127b3fdd0da`。
候选tree为`13c4b32c66521c884000f1af74169c446706f6b2`，控制tree为
`b79050fd0aa7ae1a774fc74c2a99b360b1ef33a7`；两者非文档内容无差异，工作树
始终为空。工具链为Rust/Cargo 1.98.1、原生与ARM64 GCC 14.2.0；证据、
TMPDIR和Cargo target均位于`/dev/sdd1` ext4，不使用`/tmp`。

14:19:02 UTC启动。preflight记录可用212,806,201,344字节，I/O PSI full
avg10/avg60均为0；fmt、architecture、formal-docs、gate-tools、全workspace
all-target/all-feature严格Clippy及测试程序编译均退出0。workspace默认并发
实际执行于14:25:33开始，9.136秒后退出101；capacity guard最低可用
212,793,073,664字节，不是容量拒绝。

## 失败边界

`cognivium-client`的固定`http_contract-504e94ed38f19136`程序大小79,214,720
字节，SHA-256为
`3df938c07ab6a06081ca800667242983d5bc4016f838345eb8905a4591d57154`。
它的六项合同全部在`crates/client/tests/http_contract.rs:15`创建
`TcpListener`时收到`Os { code: 1, kind: PermissionDenied }`：

- `auth_version_idempotency_and_encoded_path_are_exact`；
- `readiness_preserves_not_ready_payload_as_health_state`；
- `request_timeout_is_classified_without_automatic_retry`；
- `response_limit_protocol_and_server_errors_fail_closed`；
- `semantic_export_rejects_missing_proof_headers`；
- `semantic_export_validates_media_length_proofs_and_encoded_path`。

该harness在0.02秒内0通过/6失败，均未进入HTTP交互或产品断言。此前五个已
结束harness分别为7、24、0、6、1通过，累计38通过/0失败/2忽略；这只是失败
前缀，不是workspace通过数。ARM64交叉、production、SDK/ABI/MCP、Retention
客户端、publication/legacy、八配置daemon E2E、MCP E2E及final verify均按
fail-fast设计未执行，不能继承旧提交成绩。

## 证据与裁决

原stdout、stderr和stage journal的SHA-256分别为
`3cc55aeb2cd8fa1d76db0a058ac1d56a942e2f831bcd385422e0c67c5ef08823`、
`c108ee02ccc97bbd784b744fca5e57c3b44aebb1da5e290c1a25e0282625c80a`、
`fb426fb3a3498e5ca8e459f89d7d073848ba2ca8c049228a700ddcda86c7fe8e`。
107项终态manifest校验全部通过；结构化摘要见
[integration-0485-failure.json](evidence/integration-0485-failure.json)。

本轮没有重跑、没有将环境拒绝豁免为绿色，也没有修改产品socket合同。
`software_l3_pass=false`、`execution_ready=false`。下一步先按
[ADR-0486](adr/0486-loopback-capability-qualified-software-l3.md)使用同一冻结
程序在获准本机loopback环境做一次资格验证；通过后也只能启动新的完整批次，
不得续接本轮。物理HDD、双原生架构、规模/RSS/P99、安全及长稳门禁仍开放。

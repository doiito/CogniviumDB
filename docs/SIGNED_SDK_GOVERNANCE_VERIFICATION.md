# 五语言 SDK 签名双审批 production 验证记录

- 日期：2026-10-14
- 状态：ADR-0511 范围已实现并通过本地 x86-64 production E2E 与 ARM64 交叉门禁
- 设计：[ADR-0511](adr/0511-five-language-signed-governance-e2e.md)
- 范围：Rust、Go、Java 8、Python sync、Python async、TypeScript

## 实现边界

`cognivium-testkit::signed_token`提供唯一的测试签发实现。每次测试从操作系统随机源生成
Ed25519 密钥，只发布严格的公钥 trust 快照；私钥和 token 的 `Debug` 均脱敏。MCP 与 SDK
production E2E 复用该模块，生产 crate 依赖图不包含签发器，也未引入完整身份服务或客户端
认证框架。后续若确有缺失能力，只能按安全维护、传递依赖、许可证、可替换性和实测收益逐个
准入独立小型库。

Python sync/async 与 TypeScript 新增普通认证的删除记录读取 helper；既有治理 helper 继续只在
建立/解除接口携带第二个敏感审批 Header。Go、Java、Python 与 TypeScript 各有独立 live runner，
Rust 使用公开 `cognivium-client` 直接运行。所有实现均从首次建立回执读取数据库全局
`commit_seq`，再把它作为解除操作的乐观并发条件；记录局部 `revision` 与全局提交序号不再混用。
Java 使用既有无损 JSON parser 和 `BigInteger`，TypeScript 精确验证解除后的可选 `hold` 字段被
服务端省略。

## 真实进程拓扑与结果

`scripts/test-client-sdk-e2e.sh`先让五种语言依次访问同一静态凭据 production 服务并执行离线
verify，再启动一个只接受 0600 签名 trust 的独立 production daemon：

1. 创建六个已到期 Artifact，登记、构建并激活一个真实 `retention.paged` generation；
2. 在治理写入前一次原子 reap 恰好六条记录，避免关闭后台维护时产生水位漂移；
3. 每个语言通道使用互不复用的 initiator、approver 和 reader 签名 token；治理双方仅有
   `deletion.govern/deletion`，reader 仅有 `resource.manage/resource`；
4. 每条通道执行 establish、相同请求 replay、release、相同请求 replay；局部 revision 精确推进
   两次，全局 commit 连续推进，重放不推进任何序号；
5. 第三个通道后向 daemon 发送 TERM，以相同 data/trust 重启，逐字段复核前三条记录后继续；
6. 最终 audit 必须包含六组 `initiator+approver` 身份，不得包含私密 reason。

最终 production 组合测试退出 0，六条通道全部通过，测试本体耗时 7.23 秒。该时间只证明有界
完成，不是吞吐或延迟 SLA。使用的 `cogniviumd` SHA-256 为
`f6c92269187e4bbab5507b0d16ab10594aa4f46f2ed81018f782343e5496c059`。

外部 runner 场景文件为仓库 `target/` 持久路径中的独立 0600 文件，通过专用环境变量传递，
不进入命令行。子进程各有 30 秒 deadline 和 2 MiB 输出上限；失败输出必须先扫描秘密才能进入
诊断。统一扫描 22 枚 token、六个私密 reason、trust/scenario 绝对路径、daemon/runner 输出、
audit 与最终记录，未发现泄漏。固定端口普通 E2E 的 readiness 改为 60 秒有界轮询，以容纳共享
主机负载，同时保留进程提前退出和 deadline 失败。

## 质量与架构门禁

- `cognivium-testkit`测试签发模块 2 项通过；根 production 签名 SDK E2E 1 项通过；
- `scripts/check-client-sdk.sh`退出 0：Rust tests/strict Clippy、Go test/vet/race、Java 8
  `-Xlint:all -Werror`与 TLS、Python ruff/mypy/332 通过和 3 个预期 live skip、TypeScript strict/
  ESLint/84 通过和 2 个预期 live skip、两种语言可复现包与离线 smoke 全部通过；
- `scripts/check-mcp-server.sh`退出 0：常规 101 项、私有 grant 进程 2 项、真实签名治理 1 项与
  strict Clippy 通过；production `cognivium-mcp` SHA-256 为
  `9f4c91e5b68ffc418a13805e73c1c76f72baa9704403f2698e0d7e9d7adf6934`；
- `scripts/check-arm64-cross.sh -j 2`使用固定 aarch64-linux-musl GCC 14.2.0 完成全 workspace
  交叉检查，44.52 秒退出 0；它只证明可编译，不等同原生 ARM64 运行；
- 新增测试按 HTTP、进程、状态与编排拆为独立模块，最大文件 334 行，远低于 3,000 行门禁；
  `git diff --check`与 Rust、Go、Python、TypeScript格式门禁通过。

## 未关闭范围

本记录不证明 TLS/mTLS、远程 OIDC、外部工单或签章、WORM 审计、包仓 SBOM/签名、原生
ARM64 运行、物理 HDD 性能、长期 credential 轮换/fuzz/soak、完整 workspace L3 或全产品
`execution_ready=true`。这些门禁继续在需求跟踪矩阵中保持开放，不能用 loopback 功能 E2E 或
交叉编译结果替代。

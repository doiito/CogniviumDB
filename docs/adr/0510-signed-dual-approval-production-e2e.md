# ADR-0510：签名双审批原子快照与 production 进程 E2E

- 日期：2026-10-14；状态：Implemented / Rust与MCP production范围通过
- 承接：ADR-0507 production E2E、ADR-0508 D、ADR-0509 私有 MCP 审批 broker
- 范围：同一授权快照上的双凭据验证、真实 production daemon/MCP 制品、真实删除记录、
  建立/重试/解除/重启、热更新与秘密泄露门禁

## 决策结论

本单元不增加认证框架。daemon 继续只消费 `cognivium.authorization-trust.v1` 公钥与策略
快照，复用 `cognivium-auth-token` 的 Ed25519 生产验签路径。测试签发器只存在于测试代码，
只依赖项目已经使用和锁定的 `ring`、`base64`、`serde_json`；私钥不进入 daemon、MCP、
信任文件、命令行、环境变量、日志或正式运行时依赖。

删除保留的两份 credential 必须由同一个不可变 `AuthorizationProvider` 快照验证。为此在
provider SPI 增加对象安全的双凭据方法，默认实现对同一 provider 顺序验证两次；
`ReloadableAuthorizer` 覆盖该方法，只获取一次 provider lease，再在该 lease 上完成主凭据和
审批凭据验证。HTTP extractor 一次解析公共请求上下文和两个 Header、使用同一个时间点调用
双凭据方法，之后仍检查同 tenant、不同 subject、同 policy generation。这样热更新不会让一条
请求横跨两个 generation；失败关闭不依赖竞态复现。

production E2E 使用实际优化制品，不使用内存 Router、伪 transport 或回环 HTTP oracle替代
daemon。测试在仓库 `target/` 下的持久文件系统目录运行，不以 `/tmp`/tmpfs 数据代表磁盘行为；
该测试是安全、恢复与进程集成门禁，不冒充 HDD 吞吐认证。

## 授权和签发夹具

测试夹具每次运行在进程内生成 Ed25519 key，持有者仅为 E2E runner。它输出：

1. 私有 `0600` trust 文件，仅含公钥 JWK、issuer、audience、generation 和 capability ceiling；
2. 8～16,384 字节合同内的紧凑 `at+jwt`，包含唯一 `sub`/`jti`、同一 issuer/audience、短期
   `iat`/`nbf`/`exp` 以及所需的最小 capability/resource；
3. MCP 私有 `0600` grant 文件，分别绑定建立或解除工具、真实 deletion ID、规范请求摘要、
   有效窗口和独立审批 token。

首个信任快照 generation 为 41，issuer 最大生命周期 300 秒、时钟偏差 5 秒。正向凭据角色
严格分开：tenant writer 只持有 `resource.write`，system retention manager 只持有
`retention.manage`，tenant resource manager 只持有 `resource.manage`，治理 initiator 与
approver 只持有 `deletion.govern`。治理两者 tenant 相同而 subject 不同。所有 capability 均受
本地 ceiling 限制，不用 owner shortcut 扩大权限。

测试签发 API 不导出到 production crate，不提供通用 CLI，不接受外部私钥路径；固定类型的
`Debug` 必须脱敏。所有 token 在测试结束前保持进程私有内存，输出检查只比较是否泄露，不打印
秘密本身。

## 真实进程拓扑与制品绑定

`scripts/check-mcp-server.sh` 通过既有 product artifact resolver 分别解析：

- package `cogniviumdb` 的 production `cogniviumd`；
- package `cognivium-mcp` 的 production `cognivium-mcp`。

解析器沿用绝对规范路径、非符号链接普通可执行文件和 SHA-256 绑定；允许 CI 注入已经密封且
摘要匹配的制品。显式 ignored 的进程测试只有在两个路径和摘要都由门禁提供时执行，普通
`cargo test` 不会悄悄改用 debug 制品声称 production 通过。

daemon 仅配置 `--signed-token-trust-file`，不得同时注入静态 API key。监听使用独占的本机临时
端口；数据、trust、grant 和捕获日志位于 `target/mcp-signed-governance-e2e/run.*`。daemon 与
MCP 的 stdout/stderr 分别使用私有文件或 pipe 捕获，设置固定启动、请求、TERM 和退出 deadline；
Drop 只作为异常清理，正常路径必须 TERM 并验证成功退出。

## 正向状态机

测试从空数据库执行以下不可省略的真实协议：

1. 用签名 tenant writer 通过 `POST /v1/resources` 写入已到期 Artifact，包含合法
   `retention_class`/`retention_until` 和唯一 idempotency key；
2. 用签名 system retention manager 登记 `retention.paged` generation 1，build 后以
   `expected_active:null` activate；
3. 用签名 tenant resource manager 调用 `POST /v1/resources/maintenance/reap-retained`，要求
   返回恰好一个真实 `deletion_id`；随后精确读取 deletion record 和 revision commit；
4. 生成建立请求与只绑定该请求的 grant，启动 production MCP，通过 stdio 调用
   `cognivium_deletion_hold_establish`；验证 revision 单调递增、hold 的 source 和 reason digest，
   明文 reason 不进入 record/audit/输出；
5. 对完全相同的 MCP 调用重试，验证 daemon 返回原收据且 `idempotent_replay=true`，WAL/storage
   head 不再次推进；
6. TERM daemon 并以相同数据目录和 trust 重启；验证 held record 精确恢复；
7. 根据重启后精确 revision 构造 release 请求，原子替换为只绑定 release 的私有 grant；通过新的
   production MCP 进程解除 hold，验证 revision 单调推进且 hold 为空；
8. 再次 TERM/restart daemon，重放完全相同的 release MCP 调用，验证原收据、
   `idempotent_replay=true`、最终 record 不变；最后正常停止并扫描所有公开输出。

MCP 输入只包含 deletion ID、业务 request 和 opaque reference；不包含 token、tenant、subject、
Header、URL 或文件路径。两份 Bearer 必须在真实 daemon 重新验签，MCP grant 成功不能替代数据库
的双主体规则。

## 负向矩阵与零副作用

在首次合法建立前，以真实 daemon HTTP 或 production MCP 验证下列情况；每项读取同一个 deletion
record 和存储 head，必须保持逐字段不变：

- 主/审批 token 为同 subject；
- 审批 token 属于另一个 tenant；
- 主或审批 token 缺少 `deletion.govern`、resource domain 错误、过期或签名 bit flip；
- grant reference、tool、deletion ID、请求摘要或有效窗口不匹配；
- grant 为 `0644`、符号链接、重复 reference、未知字段或超过边界；
- trust 文件损坏使 reload 失败关闭，恢复原快照后可用；更高 generation 发布后旧 key 删除且旧
  token 拒绝，新 token 通过；低/同 generation 候选不发布；
- MCP 未显式 allowlist 治理工具或未配置 approval provider。

双 generation 混用由单 lease API 从结构上消除；单元并发测试在 reload 写锁前后阻塞验证调用，
证明一条双凭据调用要么完整使用旧 provider，要么完整使用新 provider，不允许一半旧、一半新。
API 层仍保留 policy generation 相等校验，防御非 reloadable 的扩展 provider 违反合同。

过期测试签发一个在请求前已过期的独立 token，不通过等待正常正向 token 过期拖慢门禁。trust
reload 轮询使用 250 ms 最小允许间隔和有界观测 deadline，不使用无界 sleep。

## 模块拆分

```text
src/api/authorization.rs
  AuthorizationProvider::authorize_pair + 双 Header extractor
src/api/reloadable_authorizer.rs
  单 provider lease 的 authorize_pair 覆盖与并发测试

crates/mcp-server/tests/signed_governance_e2e.rs
  唯一 ignored 的 production 编排和业务断言
crates/mcp-server/tests/support/signed_e2e/
  mod.rs       有界夹具组合与秘密清单
  token.rs     Ed25519 trust/JWS 测试签发器
  process.rs   daemon/MCP 生命周期、deadline与日志捕获
  http.rs      有界HTTP调用及状态/JSON检查
  state.rs     retention/deletion 正向协议与零副作用快照
```

每个文件保持远低于 3,000 行。进程、HTTP、签名和业务状态分层，不把新逻辑继续堆入现有
`governance_process.rs` 或 daemon 主文件。共通 product artifact 解析继续留在现有 shell 库，
不在 Rust 测试复制另一套摘要信任逻辑。

## 泄密、资源和非功能门禁

公开可观察面包括 daemon/MCP stdout、stderr、MCP result/error、HTTP error、Debug、audit 与最终
record。扫描必须确认其中不存在任一完整 token、approval reference、私有 reason、trust/grant
绝对路径、JWK 私有成员或 grant 内容。失败消息只允许固定低基数分类。测试源代码不提交固定
真实凭据；测试种子不是生产秘密，但仍按秘密处理防止形成错误范式。

HTTP/MCP 响应分别设置固定最大字节数，stdio 行数和单行字节数有上限；子进程、socket、reload、
请求和关闭均有 deadline。正向流程记录总时长和每个阶段时长，只设置防卡死上限，不把共享机器
绝对延迟当性能回归。门禁额外验证重复请求不新增 commit，避免以延迟正常但重复写入的假阳性。

实现后的本范围门禁为：

1. `AuthorizationProvider`/reloadable 双 lease 定向单元测试与 root strict Clippy；
2. MCP 全 target、strict、production 双制品与本 E2E；
3. 正式文档、架构、单文件大小、秘密词与 `git diff --check`；
4. Rust 1.98.1、`/usr/local/gcc-14.2.0` 原生构建和
   `/base-devp/rust-builder-linux-musl-14.2.0` 规定 GCC 14.2.0 ARM64 workspace 交叉；
5. 本功能批次收敛后执行一次受影响 L2，不在每个小修改后重复完整回归。

本 E2E 关闭 ADR-0508 D 的 Rust/MCP production 签名双审批部分，不自动证明五语言各自启动
daemon 的重复组合、远程 OIDC、mTLS、原生 ARM64 运行、真实 HDD 性能、全 workspace L3 或全产品
`execution_ready=true`。这些证据必须按各自门禁独立登记。

## 实施结果

双凭据单快照由`5717000c`实现，模块化production进程E2E与GCC 14.2.0门禁修复由
`66557bf1`实现。并发lease 3项、MCP常规101项、production进程3项及两侧strict Clippy通过；
规定GCC 14.2.0 ARM64全workspace交叉检查也已通过。双production制品摘要、真实状态机、负例、
reload、重启和秘密扫描见
[专项验证记录](../SIGNED_DUAL_APPROVAL_PRODUCTION_VERIFICATION.md)。

本次实现没有新增生产认证框架或运行时依赖；后续ADR-0511把测试签发器提升到testkit共通模块，
并关闭五语言签名治理组合，见[专项验证](../SIGNED_SDK_GOVERNANCE_VERIFICATION.md)。原生ARM64
运行和其他开放门禁不因这两个ADR状态变化而关闭。

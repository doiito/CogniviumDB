# 签名双审批 production 进程验证记录

- 日期：2026-10-14
- 状态：ADR-0510 的 Rust/MCP production 范围已实现并通过本地 x86-64 L2
- 设计：[ADR-0510](adr/0510-signed-dual-approval-production-e2e.md)
- 实现：双凭据单快照 `5717000c`；production E2E `66557bf1`

## 已实现合同

`AuthorizationProvider`新增对象安全的`authorize_pair`默认方法；
`ReloadableAuthorizer`只获取一次不可变provider lease，再验证主凭据和审批凭据。删除治理HTTP
extractor一次解析两个Bearer、一个请求上下文和一个当前时间，调用pair后仍独立检查同tenant、
不同subject和同policy generation。并发激活测试阻塞第一份凭据验证，在其间切换generation，
证明第二份凭据仍落在旧lease；之后的新调用完整落在新lease，不存在半旧半新的审批请求。

新增测试夹具每次运行通过操作系统随机源生成Ed25519 key，只把公钥JWK和本地策略写入0600
trust文件。签发私钥只活在测试进程内，不进入daemon、MCP、信任文件、参数、环境、日志或生产
依赖。writer、system retention manager、tenant resource manager、audit reader、治理initiator与
approver使用最小且互不混用的capability/resource；治理两者同tenant、不同subject。

真实流程从空库写入已到期Artifact，登记/build/activate真实`retention.paged` generation，执行
reap并取得真实deletion ID。production MCP随后使用私有grant调用production daemon完成建立、
原请求幂等重试、TERM重启恢复、解除、第二次TERM重启和解除原请求重放。每一步读取Deletion
Ledger精确revision/commit/hold，重试不推进revision；reason只留下BLAKE3摘要，明文不进入record
或audit。

## 负例、热更新和脱敏

在合法建立前，真实MCP→daemon链逐项拒绝同subject、跨tenant、缺capability、过期token、签名
bit flip和grant请求摘要不匹配；每次拒绝后DeletionRecord逐字段等于原值。ADR-0509既有进程
矩阵继续覆盖0644/symlink grant、重复/未知字段、错误reference/tool/ID/digest/time、默认关闭与
provider缺失，这些结果未由新测试重复冒充。

第三次daemon运行中，测试依次验证：损坏trust令readiness变为503且失败关闭；恢复最后良好原字节
恢复服务；更高generation和新key生效后旧key返回401；相同generation的不同内容再次使服务失败
关闭；恢复当前原字节再次可用。轮询使用250 ms合法下限和10秒观测deadline，无无界sleep。

所有daemon/MCP stdout、stderr、MCP result/error、audit和record统一扫描：不得出现任一主/审批/
辅助token、审批引用、私有reason或trust/grant绝对路径。进程输出、HTTP响应、stdio读取、启动、
请求、reload和TERM均有固定字节或时间上限。测试目录位于仓库`target/`持久文件系统，不使用
`/tmp`/tmpfs，也不把该功能E2E冒充HDD性能测试。

## 本轮证据

`./scripts/check-mcp-server.sh`已显式调用`configure_native_gcc_14_2`，使用Rust 1.98.1和
`/usr/local/gcc-14.2.0`退出0：

- MCP常规集合101项通过；性能专项和production签名E2E共2项只在普通all-target运行中显式
  ignored；
- production子门禁重新执行私有grant进程2项及签名双审批全链1项，3项全部通过；
- root单快照并发定向测试3/3，root library与MCP all-target strict Clippy通过；
- `./scripts/check-arm64-cross.sh -j 2`在2026-10-14 05:06 UTC验证固定
  `aarch64-linux-musl` GCC 14.2.0后完成全workspace交叉检查，31.83秒退出0；
- production `cogniviumd` SHA-256为
  `f6c92269187e4bbab5507b0d16ab10594aa4f46f2ed81018f782343e5496c059`；
- production `cognivium-mcp` SHA-256为
  `9f4c91e5b68ffc418a13805e73c1c76f72baa9704403f2698e0d7e9d7adf6934`；
- 签名完整链路单次4.34秒、完整MCP门禁中的重跑2.64秒；这些时间只证明有界完成，不作为共享
  主机性能SLA。

## 未关闭范围

本记录自身只覆盖Rust/MCP；后续[ADR-0511](adr/0511-five-language-signed-governance-e2e.md)已经
让Rust、Go、Java 8、Python sync/async与TypeScript分别携带独立签名双凭据及只读凭据，在
同一真实daemon完成六通道治理、中点重启与秘密扫描，见
[五语言验证记录](SIGNED_SDK_GOVERNANCE_VERIFICATION.md)。规定GCC ARM64交叉已经通过，但它
不等于原生ARM64运行。远程OIDC、mTLS、外部工单/签章、WORM
审计、真实HDD性能、长期fuzz/soak、完整workspace L3和全产品`execution_ready=true`均不由本记录
关闭。

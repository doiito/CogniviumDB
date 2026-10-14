# ADR-0508：有界Bearer合同、完整SDK审批调用与MCP私有审批来源

- 日期：2026-10-14；状态：Accepted / A、B、C已实现，D的Rust/MCP production范围已验证。
- 承接：原方案23.2、23.4、32.3；ADR-0507第4步，五语言SDK与MCP易用性需求。
- 实施边界：A共通合同/HTTP，B五语言主/审批凭证与Python/TypeScript治理入口，C MCP私有审批
  broker与两条显式工具，D真实签名双审批与production进程/E2E及一次稳定批次L2。

## 问题与需求

当前daemon已能加载签名trust，但HTTP bearer提取器仍限制512字节。Rust/Python/Go/Java
主凭证上限16KiB、审批仍512；各语言对Unicode、空白和标点的接受范围不一致。TypeScript
没有审批选项/端点，Python有底层选项却没有两个治理helper，MCP只有固定主身份。只修改
常数不能证明完整端到端能力，也不能让模型持有独立审批者的通用token。

最终要求是所有调用端一致支持8～16,384字节主/审批Bearer，fail-closed校验和脱敏；签名
tenant、capability、purpose/workspace与双审批身份仍由数据库验证。无对应能力的普通端点
拒绝审批凭证，防止无关调用把秘密发送给不需要它的路径。静态API key登记上限仍为512。

## A：共通Rust合同与HTTP

新增独立std-only safe Rust基础crate `cognivium-credentials`，包含固定字节边界、ASCII
词法校验、固定错误分类和显式暴露/Debug脱敏的拥有型Bearer封装。root、auth-token、Rust
SDK和MCP直接复用；不让客户端为了校验header引入密码学、HTTP框架或数据库实现。

允许字符精确为ASCII字母/数字和`-._~+/`，不接受padding `=`、空白、控制字符、DEL、
Unicode或任何隐式trim/标准化。先检查长度，再扫描有界字节；错误不包含输入、摘要或
字节偏移。主/审批上下限相同，16,384包含边界。JWS仍须通过ADR-0507更严格的三段、
无padding base64url与签名校验；本合同只负责把合法长度的凭证送达provider。

HTTP两个header复用相同提取器；重复header、非法Bearer前缀、非法字符/超限继续统一401，
权限/约束拒绝403，provider unavailable503，no-store和pre-body授权合同保留。测试同时
覆盖两种header的精确边界、未读取body、真实签名主/审批token与跨代审批拒绝。网络层E2E
必须实际发送两个16KiB header，不能只用内存HeaderMap替代TCP/HTTP解析证明。

## B：SDK完整合同与易用性

`sdk/contract/v1-credentials.json`冻结跨语言边界/字符向量，使用repeat描述大样本，避免
提交长凭证。Rust/Python sync/async/TypeScript/Go/Java以同一oracle验证主、审批、错误
脱敏与真实transport header，未发请求的拒绝要检查transport调用数为零。

- Rust主/审批复用基础crate；敏感header标记与RequestOptions Debug保持脱敏。
- Python集中纯词法函数供config/_core复用，错误类型分别保持ConfigurationError与
  InvalidRequestError。新增端点与sync/async `establish_deletion_hold`、`release_deletion_hold`
  helper，沿用既有body、revision CAS和path编码，不发额外idempotency header。
- TypeScript集中词法函数、Endpoint `requiresApproval`合同和受控审批选项；新增两个端点
  与helper。审批选项需私有字段/安全toJSON/inspect呈现，不能直接返回会序列化token的
  enumerable对象。transport只导出header名称的既有Debug规则保留。
- Go/Java主/审批共用包内函数；ASCII校验使字符长度与字节长度一致，非法Unicode在配置/
  请求准备阶段拒绝。既有接受Unicode但服务端不能认证的测试改为明确拒绝。
- 普通/Retention入口仍拒绝审批选项；typed专属参数验证保持closed，不因共通选项新增
  就放行未知字段或偷偷补签身份。缺失审批、错误类型和超限均在transport前拒绝。

新增审批helper不会自行获取审批token、刷新token、重试写请求或替代数据库双人验证。
TokenProvider/OIDC刷新另按原远程OIDC单元设计，不把一次固定token支持记为在线登录完成。

## C：MCP服务端私有审批broker

本节的模块、文件格式、规范摘要、失败语义和验证门禁由
[ADR-0509](0509-mcp-private-approval-broker.md)进一步冻结；实现不得另行缩小该合同。

当前只实现stdio。依据[MCP授权边界](https://modelcontextprotocol.io/specification/2026-07-28/basic/authorization)
与[安全实践](https://modelcontextprotocol.io/specification/2026-07-28/basic/security_best_practices)，
凭证在server运行环境/私有来源中提供；不在tool arguments、`_meta`、form elicitation或
tool result传递下游Bearer。未来远程HTTP MCP须实现独立audience验证和必要的交换/外部
授权，不能把本地stdio接线宣称为HTTP OAuth资源服务器。

新增独立`ApprovalProvider` SPI及默认拒绝实现，输入只有受限tool、deletion ID、规范操作
摘要、opaque approval reference和当前时间，返回受控、脱敏的Bearer owner。具体stdio
实现装载管理员配置的私有grant文件；工具调用不能给路径、URL、header、tenant或token。
私有读取复用统一文件身份/权限组件，不复制另一份no-follow状态机。普通查询不读取grant。

grant绑定唯一opaque reference、固定tool/action、deletion ID、规范JSON请求摘要、not-before
和expiry，单条最大生命周期1小时；精确操作匹配才返回审批凭证。文件最大条数/字节、一次
解码深度/节点、并发resolve和控制面读取有固定上限；重复reference、未知字段、非法token、
错误权限/链接/读取竞态和过期一律拒绝，错误不回显私有字段。reference不可作为通用审批
凭证或任意URL调用能力；管理员生成不可预测reference，提供Rust工具/接口生成随机引用
与规范摘要。相同reference可在有效期内重试完全相同操作，数据库revision CAS和原收据
负责去重；不得将不确定的网络结果自动换成另一个审批操作。

两条工具`cognivium_deletion_hold_establish`/`cognivium_deletion_hold_release`默认关闭，必须
显式allowlist且配置ApprovalProvider；输入仅deletion ID、request和approval reference。
二者共用schema/dispatch/adapter，审核日志只记录低基数结果/耗时。无broker、错操作/摘要、
过期或超限在upstream前拒绝；数据库再次验证两个不同subject、同tenant/代次和治理能力。
独立审批者只能由外部获授权流程提交grant；模型不能通过给自己配置另一个key自审批。

## 当前实施进度

A已由`c7065d76`完成：独立safe、std-only凭据crate已被HTTP、auth-token、Rust SDK与
私有token读取复用；主/审批HTTP使用同一8～16,384字节合同，静态key保持512字节。
相关Rust测试、strict Clippy、架构门禁和规定GCC 14.2.0 ARM64全workspace交叉通过。

B已由`4a470d59`完成：Python同步/异步及TypeScript新增删除保留建立/解除helper；五语言
主/审批校验、端点审批属性、transport前拒绝和脱敏均由共享oracle验证。TypeScript以不可
枚举私有symbol携带审批凭据。Java把出站请求头64 KiB与入站响应头32 KiB分离，使两个
精确16 KiB凭据可同时发送而不放宽响应攻击面。最终`./scripts/check-client-sdk.sh`退出0，
详情见[验证记录](../AUTHORIZATION_BEARER_SDK_VERIFICATION.md)。

C已由`9acbe7f1`实现，并由`ac446f8d`把相同进程合同绑定到production MCP制品：独立
ApprovalProvider SPI、默认拒绝、不可变私有grant快照、规范摘要/CSPRNG引用、独立并发
准入和两条默认关闭的治理工具均通过反例、秘密扫描与实际stdio→loopback HTTP进程验证；
共通私有文件、strict、架构及规定GCC 14.2.0 ARM64 workspace交叉也通过。精确边界见
[ADR-0509](0509-mcp-private-approval-broker.md)和[验证记录](../MCP_PRIVATE_APPROVAL_VERIFICATION.md)。

D的Rust/MCP production范围已由[ADR-0510](0510-signed-dual-approval-production-e2e.md)实现：
双凭据绑定同一不可变provider lease，真实production daemon/MCP使用随机Ed25519签名凭据完成
真实Deletion Ledger、负例、建立/解除、幂等重试、TERM重启、trust失败关闭/升代撤钥及秘密扫描。
五语言分别执行签名双审批的组合E2E仍未实现；因此ADR整体仍是Partial，不能宣称全部调用端
签名治理或全产品生产就绪。

## 推进与验证

先冻结本设计和共享oracle，再按A→B→C→D实现；每单元登记直接消费者与证据，保留原范围。
A/B局部L1只跑共通crate、相关request准备/contract target与语言定向测试，收敛后一次受影响
SDK完整模块/strict/打包检查；C追加MCP模块及stdio真实进程合同；D使用源码/摘要绑定的
production daemon跑五语言/MCP真实签名与治理E2E。检查16KiB双header、长JWT、不同subject、
same subject/tenant/generation拒绝、过期缓存、坏trust/reload、JSON脱敏和跨重启行为。

新增Rust文件全部<3,000行，验证内核/credentials不依赖root/client/MCP或网络框架；x86-64
及规定GCC ARM64交叉、原生双架构门禁保留。既有5个Retention组合期限失败和根lock维护
公告独立跟踪；本单元局部通过不能关闭它们或宣称完整L2、性能、fuzz、L3及产品生产就绪。

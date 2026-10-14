# ADR-0511：五语言SDK签名双审批 production E2E

- 日期：2026-10-14；状态：Implemented / scoped production gates passed
- 承接：ADR-0507、ADR-0508 D、ADR-0510
- 范围：Rust、Go、Java 8、Python同步/异步及TypeScript SDK对真实签名daemon的删除保留治理组合
- 不改变：数据库格式、HTTP协议、SDK公开API、生产授权依赖或MCP审批broker

## 问题与目标

五种语言已经共享8～16,384字节Bearer合同并提供建立/解除删除保留helper，ADR-0510也已证明
真实production daemon和MCP能执行短期Ed25519双主体审批。但当前证据仍可能遗漏某一SDK在
真实socket上丢失审批Header、错误选择普通请求选项、错误编码deletion ID或无法解析治理响应。

本单元必须用同一个production daemon候选逐项证明：

1. Rust、Go、Java 8、Python同步、Python异步和TypeScript的公开helper都发送签名主Bearer与
   独立签名审批Bearer；
2. daemon而非测试替身验证同tenant、不同subject、同policy generation及最小
   `deletion.govern` capability/resource；
3. 每个通道在自己的真实Deletion Ledger记录上完成建立、精确重放、解除和精确重放；
4. 中途TERM/restart后已有记录与后续SDK调用保持耐久一致；
5. token、私有reason和场景文件路径不进入runner/daemon公开输出、audit或DeletionRecord。

该组合验证SDK传输和易用性边界，不重复ADR-0510的签名bit flip、过期、同subject、跨tenant、
缺capability、trust损坏/恢复与换钥矩阵。完整安全回归只在功能批次收敛后执行一次。

## 共通测试签发组件

现有MCP E2E的Ed25519签发器提升到`cognivium-testkit`的显式测试模块，作为唯一测试签发实现：

- 每次运行从操作系统CSPRNG生成32字节seed，构造Ed25519 key后清零seed；
- 输出严格`cognivium.authorization-trust.v1`公钥快照和8～16,384字节`at+jwt`；
- claims固定包含唯一`jti`、短期`iat/nbf/exp`、tenant、capabilities和resources；
- `Debug`只显示generation，私钥和token均脱敏；
- 模块不导出通用签发CLI、不接收外部私钥、不进入production crate依赖图。

`cognivium-testkit`只新增项目已经锁定的独立基础库和`cognivium-credentials`，MCP原测试改为
复用该模块。生产实现继续保持provider-neutral，不引入完整第三方身份服务栈或客户端认证框架。

## 拓扑与角色

门禁通过product artifact resolver取得绝对、非符号链接、摘要绑定的production
`cogniviumd`。测试在仓库`target/signed-sdk-governance-e2e/`持久目录运行，不使用`/tmp`；
随机端口只监听loopback。daemon只接受一个0600签名trust文件，不配置静态API key。

控制器使用最小bootstrap身份创建真实记录：

- tenant writer：`resource.write/resource`；
- system retention manager：`retention.manage/retention`；
- tenant resource manager：`resource.manage/resource`；
- audit reader：`audit.read/audit`。

控制器先写入六个唯一到期Artifact，再登记、build并activate一次`retention.paged` generation。
在任何hold提交推进数据库head之前，以`max_artifacts=6`执行一次受限原子reap，要求返回恰好
六个互异deletion ID；按ID稳定排序后分配给六个执行通道。不得在关闭后台维护时于多次reap
之间插入治理提交，否则active retention generation会按权威水位正确拒绝过期读取。每个通道
仍使用独立DeletionRecord，避免并发或顺序错误被共享记录掩盖。

每个通道拥有唯一initiator/approver subject和两枚最小
`deletion.govern/deletion` token。最终读取不能给治理initiator附带无关权限，因此每通道另有一枚
独立`resource.manage/resource`读取验证token；它不参与建立/解除。不同通道不复用审批或读取
token。Java仍以`--release 8`编译；Python同步和异步必须分别执行，不能用一个实现的成功替代
另一个。

## 私有场景输入

外部语言runner只通过控制器创建的独立0600 JSON场景文件接收本通道信息。文件包含固定格式、
base URL、deletion ID、初始revision/commit、source、私有reason、双审批Bearer及独立读取
Bearer。路径只通过专用环境变量传递，不进入命令行；每个runner只获得自己的文件，不能看到
其他通道凭据。

场景有固定最大字节数、未知字段拒绝和类型/范围检查。runner不得打印场景、token、reason或
路径；成功仅以进程退出0表达。控制器捕获并限制stdout/stderr，失败时也先做秘密扫描，再输出
不含秘密的诊断摘要。测试结束由临时目录owner清理场景文件。

Rust通道直接使用同一内存场景和公开`cognivium-client` API，不为测试引入额外子进程；其他
通道使用各自正式SDK源构建结果：

- Go：精确选择一个live test，设置context deadline；
- Java：调用独立Java 8 test main和现有socket transport；
- Python：同一测试文件的sync/async通道分别精确选择；
- TypeScript：调用已strict编译的Node.js test文件。

所有子进程清除旧的通用SDK E2E凭据环境变量，只保留场景路径；控制器对每个命令设置30秒硬
deadline、2 MiB stdout/stderr上限和显式工作目录。缺工具、缺已构建Java/TypeScript产物或测试
被skip均失败，不能降级为通过。

## 每通道状态机与断言

每个runner从场景中的初始revision/commit执行：

1. 用公开治理helper建立hold，source带语言标识，reason为该通道随机私有值；
2. 验证返回`version=initial revision+1`，且全局`commit_seq`严格大于该记录原提交序号、非重放；不得把记录局部版本与数据库全局提交序号混为一谈；
3. 完全相同调用重试，验证version/commit不变且`idempotent_replay=true`；
4. 以建立返回的version/commit调用公开解除helper；
5. 验证返回version/commit各再加一且非重放；
6. 完全相同解除调用重试，验证原收据和`idempotent_replay=true`；
7. 新建只持有本通道读取token的SDK client，用公开读取helper确认最终record的revision/commit
   一致且可选`hold`字段不存在；禁止让治理initiator越权读取。

控制器在runner前后以resource manager重新读取记录，逐字段验证只有预期的两次提交；并验证
audit包含该通道`initiator+approver`而不含私有reason。第三个通道后TERM daemon，以相同data和
trust重启，再继续后三个通道；重启前已完成的记录必须逐字段保持。

至少一个通道还要把包含`:`和其他需百分号编码的真实deletion ID原样交给SDK，禁止控制器预先
编码路径。各runner只使用公开SDK API，不允许raw HTTP替代治理helper。

## 秘密与资源门禁

测试结束前统一扫描：

- 六组主/审批/读取token和四枚bootstrap token；
- 六个私有reason及场景文件绝对路径；
- daemon stdout/stderr、全部runner stdout/stderr、audit和最终record。

任何命中均失败。控制器和runner的`Debug`/异常文本不得包含Bearer。HTTP响应、场景文件、进程
输出、启动、请求、runner、TERM和总测试均有固定字节/时间上限；Drop只用于异常清理，正常路径
必须TERM并确认daemon成功退出。

## 门禁编排

`scripts/test-client-sdk-e2e.sh`继续先运行现有五SDK普通业务E2E；停止并verify静态凭据daemon后，
显式运行本ignored测试并注入同一个production daemon路径和SHA-256。它依赖
`scripts/check-client-sdk.sh`已经完成Go test/race/vet、Java 8 strict、Python lint/type/package及
TypeScript strict/lint/package，不在本测试内重复完整SDK回归。

实现后本批次执行：

1. 共通签发组件单元测试和MCP签名E2E定向回归；
2. 五语言SDK各自新增runner的精确合同测试；
3. production五语言签名组合E2E；
4. Rust/MCP strict Clippy、Go format/vet、Java 8 `-Xlint:all -Werror`、Python
   ruff/mypy、TypeScript strict/lint；
5. 正式文档、架构、文件大小、`git diff --check`及固定GCC 14.2.0 ARM64 workspace交叉。

## 非目标与开放项

- 不实现token签发服务、登录UI、在线refresh或远程IdP；
- 不把测试私钥、签发器或场景协议发布为SDK API；
- 不把loopback HTTP冒充TLS/mTLS或远程OIDC验证；
- 不把交叉编译冒充原生ARM64运行，也不把持久虚拟盘功能E2E冒充物理HDD性能；
- 不据此关闭完整workspace L3、长期credential轮换soak、外部审批/签章、WORM审计或全产品
  `execution_ready=true`。

## 实施结果

共通签发器、六条SDK执行通道、独立reader最小权限、一次原子六记录reap、动态全局提交序号、
中点TERM/restart、统一秘密扫描和有界runner均已实现。完整客户端门禁、真实production组合、MCP
回归、strict语言门禁及固定GCC 14.2.0 ARM64 workspace交叉全部退出0。实现过程中确认
`revision`是记录局部版本而`commit_seq`是数据库全局序号；runner现在以建立回执的真实提交
序号执行release CAS，根编排器再验证六通道全局head每次只推进两次。

证据、制品摘要、测试计数与仍开放边界见
[五语言签名治理验证记录](../SIGNED_SDK_GOVERNANCE_VERIFICATION.md)。

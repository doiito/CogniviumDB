# ADR-0509：MCP私有审批Broker、Grant快照与共通私有文件边界

- 日期：2026-10-14；状态：Implemented；production MCP进程及ADR-0510真实签名组合验证通过。
- 承接：ADR-0508 C、删除保留双主体审批、MCP stdio易用性与安全边界。
- 影响：新增共通私有文件基础crate；扩展`cognivium-mcp`配置、审批SPI、两个治理工具和
  管理员引用/摘要接口；不修改数据库格式、HTTP双审批语义或普通查询工具合同。
- 验证层级：先做私有文件与审批模块L1；功能收敛后做MCP进程L2、strict、架构和ARM64
  交叉。production签名双审批由ADR-0510关闭Rust/MCP范围；完整workspace、五语言组合和L3
  仍归ADR-0508 D后续门禁。

## 决策摘要

MCP模型只能提交不含凭证的操作请求和不可预测审批引用。审批Bearer只存在于管理员创建、
进程启动时读取的私有grant文件和受控内存owner中。MCP以独立`ApprovalProvider` SPI把
`工具 + deletion ID + 规范请求摘要 + opaque reference + 当前时间`解析为审批Bearer；默认
provider永久拒绝。工具参数、MCP `_meta`、资源、响应、日志、错误和Debug均不得出现审批
Bearer、主Bearer、grant路径或grant内容。

grant文件在启动/`--check-config`时读取一次并转换成不可变快照。普通查询和每次审批resolve
都不访问磁盘，也没有模型可触发的reload、URL或文件路径。配置非法时进程不启动；运行期
unknown reference、操作不匹配、摘要不匹配、未生效或过期统一失败关闭且不调用上游。

现有私有文件no-follow、权限、大小和读前/读中身份检查从root二进制源码模块提取为
`cognivium-private-file`安全基础crate。原daemon和复制工具改为复用该crate，禁止MCP复制
另一套文件安全状态机。

## 模块与依赖方向

```text
cognivium-credentials
          ^
          |
cognivium-private-file ----> rustix(fs/process)
          ^
          |
cognivium-mcp
  approval/reference.rs     opaque引用与CSPRNG生成
  approval/digest.rs        规范JSON与域分离BLAKE3摘要
  approval/provider.rs      ApprovalProvider、默认拒绝、并发broker
  approval/grant_file.rs    严格schema、不可变grant快照
  governance.rs             两个工具的schema/解析/dispatch
```

`cognivium-private-file`不得依赖root、client、MCP、Tokio或网络框架；全crate禁止unsafe。
`ApprovalProvider`不依赖HTTP transport或数据库实现，保持可替换。grant文件provider属于MCP
适配层，不进入数据库内核。所有新增源文件保持3,000行以下，目标是单文件低于800行。

## 共通私有文件合同

基础crate公开以下窄接口并保留脱敏Debug：

- `read_private_token(path, label)`：8～16,384字节统一Bearer合同，只允许单个尾随LF/CRLF；
- `inspect_private_configuration(path, label, maximum_bytes)`：只返回稳定文件身份；
- `read_private_configuration(...)`：单记录文本，不允许控制字符；
- `read_private_json_configuration(...)`：允许JSON空白控制字符，语法/schema由调用者验证；
- `PrivateFileIdentity`和`PrivateTextSnapshot`：内容Debug始终为`redacted`。

路径必须为绝对UTF-8路径；目标必须是既有普通文件，Unix最终分量以`O_NOFOLLOW`打开，
配置模式只能是0400或0600，并拒绝group/other权限。命名元数据、已打开描述符、读后描述符
和读后名称必须保持同一长度/device/inode/mtime/ctime；读取为`maximum_bytes + 1`有界探测，
防止元数据与实际读取竞态绕过上限。错误只含固定label和低基数原因，不含路径或内容。

本次提取保持已有平台行为和调用合同，不借审批功能放宽daemon私有授权源。文件身份竞态、
symlink、目录、错误mode、超限、非法UTF-8和控制字符均须有基础crate测试。

## MCP配置与启动状态机

新增CLI/环境配置：

- `--approval-grants-file` / `COGNIVIUM_MCP_APPROVAL_GRANTS_FILE`：管理员私有文件绝对路径；
- `--max-concurrent-approval-resolves`，默认8，范围1～64；
- `--generate-approval-reference`：不读取token或数据库配置，输出一个新opaque引用后退出；
- `--digest-approval-request`：从stdin读取一个受限JSON object，输出规范请求摘要后退出。

引用/摘要管理模式与server、`--check-config`、`--list-capabilities`互斥，不读取主token。
server模式仍要求base URL和主token。治理工具默认不在`DEFAULT_TOOLS`；只有显式allowlist
时才能出现。配置组合按以下顺序失败关闭：

1. 校验所有数值边界和精确工具allowlist；
2. 若启用任一治理工具，则必须提供grant文件；
3. 若没有启用治理工具，则提供grant文件视为无效配置，避免无用秘密进入进程；
4. 以共通私有文件组件读取一次，再做严格JSON和schema校验；
5. grant中每种操作必须已启用，且每个已启用治理工具至少有一条结构有效记录；
6. 构造不可变provider与独立并发broker；之后不再读取文件。

`--list-capabilities`只计算非秘密allowlist，不以读取grant证明运行配置有效；
`--check-config`执行完整文件和grant验证，但只输出固定成功文本或脱敏错误。

## Grant文件格式与固定上限

唯一接受的v1 envelope为：

```json
{
  "schema": "cognivium.mcp-approval-grants.v1",
  "grants": [
    {
      "reference": "cogap_<64 lowercase hex characters>",
      "tool": "cognivium_deletion_hold_establish",
      "deletion_id": "deletion:example",
      "request_digest": "blake3:<64 lowercase hex characters>",
      "not_before_unix_seconds": 1790000000,
      "expires_at_unix_seconds": 1790000300,
      "approval_bearer_token": "opaque-token"
    }
  ]
}
```

固定边界如下：

- 文件最多1 MiB、JSON深度8、节点16,384、grant最多1,024且至少一条；
- 所有object拒绝未知字段、缺失字段和解码后重复字段；拒绝BOM与尾随JSON；
- reference固定为`cogap_`加256-bit随机值的小写hex表示，文件内必须唯一；
- tool只能是两个固定治理工具之一；
- deletion ID为1～4,096 UTF-8字节且不含控制字符；
- 请求摘要固定为`blake3:`加64位小写hex，不接受大小写或别名规范化；
- `not_before < expires_at`，差值最多3,600秒；时间有效区间为半开区间
  `[not_before, expires_at)`；
- 审批Bearer必须通过统一8～16,384字节词法合同；
- 加载错误不包含reference、ID、摘要、token、路径或原始JSON。

过期grant可留在不可变快照中，但resolve必定拒绝；这样单条审批到期不会导致整个长期运行的
MCP进程在启动/重启时因历史记录而不可用。管理员通过重启替换快照；热更新和撤销传播必须
另行设计，不能在本单元加入无界轮询。

## Opaque引用与规范请求摘要

`ApprovalReference::generate()`直接从操作系统CSPRNG取得32字节，编码为固定`cogap_`加64位
小写hex。解析只接受这一种表示，Debug/Display均不显示实际引用。随机源失败即返回固定
错误，不降级为时间、PID、计数器或伪随机种子。

`ApprovalRequestDigest::for_value()`使用一个版本化域分离BLAKE3 context，对规范JSON字节
求摘要。规范编码规则固定为：null/bool/JSON number使用`serde_json::Number`的稳定文本，
string使用JSON转义，array保持次序，object按UTF-8 key字节升序递归编码且不保留空白。
输入先经过与MCP请求一致的字节、深度、节点、重复成员和object根类型限制。

摘要只覆盖`request` object；tool和deletion ID作为独立强类型字段逐项精确匹配。任何一项
不同均拒绝，因此摘要不能跨工具或跨deletion ID复用。摘要不作为授权凭证，也不进入日志。
管理员接口和运行时调用同一实现，禁止脚本另写一套“近似规范化”。

## ApprovalProvider与Broker合同

SPI输入为不可变`ApprovalRequest`：

- `ApprovalOperation`：仅establish/release两个枚举值；
- 已校验deletion ID；
- `ApprovalRequestDigest`；
- 已校验`ApprovalReference`；
- 当前Unix秒，由server在调用内取得并显式传入。

SPI输出只能是`BearerCredential`拥有型脱敏对象。`DenyApprovalProvider`为默认实现；
`GrantFileApprovalProvider`用`BTreeMap<ApprovalReference, Grant>`持有不可变快照并做精确匹配。
它不接受任意action字符串、网络地址、header map或文件路径。

`ApprovalBroker`在provider外施加独立1～64并发permit。并发超限立即返回可重试
`APPROVAL_BUSY`，不排队、不读取文件、不调用上游。未知引用、字段不匹配和时间无效统一
`APPROVAL_DENIED`且不可重试；系统时钟早于Unix epoch返回可重试`APPROVAL_UNAVAILABLE`。
错误Debug/Display只有固定类别。

相同reference可在有效期内重试完全相同操作。broker不消费或轮换引用，因为网络超时可能
发生在上游提交后；数据库revision CAS和原收据仍是最终幂等/冲突权威。broker不能自动把
失败请求换成另一reference、另一操作或更新后的request。

## 治理工具合同

新增且默认关闭：

- `cognivium_deletion_hold_establish`；
- `cognivium_deletion_hold_release`。

输入schema只有：

```json
{
  "deletion_id": "1..4096 UTF-8 bytes without controls",
  "request": {},
  "approval_reference": "cogap_<64 lowercase hex>"
}
```

`additionalProperties=false`，没有token、authorization、header、path、URL、tenant、subject、
issuer或provider字段。release工具标为destructive，establish标为非destructive；两者均为
非只读、可按数据库CAS语义重试、closed-world。

dispatch顺序固定为：MCP消息/JSON总边界 → 精确参数与ID/reference校验 → 规范请求摘要 →
当前时间 → 独立broker resolve → Rust client专属审批端点 → 数据库再次执行双主体/租户/
generation/capability/revision验证。前五步任一失败时记录零次upstream transport调用。

主Bearer来自MCP进程既有私有环境；审批Bearer只在adapter调用专属client方法时转交到
`X-Cognivium-Approval-Authorization`。普通端点不得获得审批RequestOptions。结果只返回
数据库业务JSON；所有错误继续使用固定消息和低基数code，AuditSpan只记录工具名、固定状态、
耗时和响应字节数。

## 测试与验收门禁

### L1：模块与反例

1. 私有文件：绝对路径、0400/0600、symlink/目录、大小边界、非法UTF-8/控制字符、尾随换行、
   open/read期间替换和Debug脱敏；原daemon/复制消费者测试保持通过。
2. 严格grant：精确上限、BOM/尾随值、解码后重复key、未知字段、重复reference、非法tool/
   ID/digest/token、空集合、1,025条、深度/节点和时间差边界。
3. 引用/摘要：CSPRNG格式，object键序无关、array次序和值变化敏感、域分离固定向量、
   reference/digest Debug不泄漏。
4. resolve：有效区间首秒成功、expiry精确秒拒绝；错reference/tool/ID/digest/时间全部同类
   拒绝；并发超限分类稳定。
5. 工具：schema不存在任何凭证/路径字段；默认目录不可见；合法调用精确转发body、路径和
   两个Bearer header；缺broker、错摘要、过期、非法输入时Recording transport为零。
6. 普通查询使用带计数provider时resolve计数保持零；所有配置/错误/Debug序列化做秘密扫描。

### L2：真实进程

使用持久盘测试目录启动实际daemon与product MCP二进制：主/审批为同tenant不同subject，
grant文件0600。验证establish/release成功、相同操作重试、错request、错ID、过期、symlink/
mode错误的启动拒绝、普通query不消费审批，以及MCP/daemon日志、stdout、stderr不含两个token、
reference、grant路径和私有请求内容。非法broker路径必须在daemon访问日志中保持零调用。

功能单元收敛后执行`cargo test/clippy -p cognivium-private-file -p cognivium-mcp`、架构/正式文档
门禁和规定GCC 14.2.0 ARM64 workspace交叉。L2本身不替代ADR-0508 D；随后ADR-0510已独立
关闭真实签名token、换钥和同一不可变provider快照上的双审批Rust/MCP组合。五语言组合与完整
L3仍开放，也不关闭既有Retention期限失败。

## 明确不做

- 不让模型获取、刷新、显示、生成或提交审批Bearer；
- 不在MCP `_meta`、elicitation、URL、form、resource或tool result传递凭证；
- 不把grant reference当作数据库可直接使用的capability；
- 不加入远程审批服务、OAuth登录、HTTP MCP授权、grant热更新或自动网络重试；
- 不放宽数据库对不同subject、同tenant/代次和双审批capability的权威校验；
- 不以本地stdio broker完成冒充完整生产安全或全产品生产就绪。

## 实施结果

`9acbe7f1`按本设计交付审批SPI、grant快照、规范摘要、CSPRNG引用、两个治理工具和配置状态机；
`ac446f8d`把实际进程合同绑定到production MCP制品。共通私有文件提取由`f34dd66a`交付。
模块、反例、production进程、strict、架构、正式文档及规定GCC 14.2.0 ARM64交叉均通过，
精确结果见[验证记录](../MCP_PRIVATE_APPROVAL_VERIFICATION.md)。`5717000c`/`66557bf1`又按
[ADR-0510](0510-signed-dual-approval-production-e2e.md)完成真实daemon签名双审批、重启重放与
换钥撤销组合。五语言签名治理组合和完整L3仍开放，本ADR的通过不改变全产品
`execution_ready=false`。

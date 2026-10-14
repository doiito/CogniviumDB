# MCP Server 使用指南

`cognivium-mcp`把 CogniviumDB 的稳定 HTTP API 暴露为受限的 stdio MCP
工具与资源。进程不直接打开数据库目录；默认工具全部只读，写工具及全局管理读取必须由部署者显式启用。

## 启动

先启动 `cogniviumd`，再构建 MCP 进程：

```bash
cargo build --release --locked --bin cognivium-mcp
export COGNIVIUM_API_TOKEN='replace-with-a-scoped-token'
./target/release/cognivium-mcp \
  --base-url http://127.0.0.1:8080 \
  --allow-insecure-loopback
```

生产环境使用 HTTPS origin，不传 `--allow-insecure-loopback`。Bearer token 只从
`--token-env` 指定的环境变量读取，不能作为命令行参数传入。可在接入客户端前离线检查：

```bash
./target/release/cognivium-mcp \
  --base-url https://database.example.com \
  --check-config

./target/release/cognivium-mcp \
  --base-url https://database.example.com \
  --list-capabilities
```

通用 MCP 客户端的进程配置形状如下；不同客户端的外层字段名可能不同：

```json
{
  "command": "/opt/cognivium/bin/cognivium-mcp",
  "args": ["--base-url", "https://database.example.com"],
  "env": {
    "COGNIVIUM_API_TOKEN": "${COGNIVIUM_API_TOKEN}"
  }
}
```

不要把真实 token 写入版本控制。客户端必须支持 MCP `2026-07-28` 的
`server/discover` 和逐请求 `_meta` 协商。

## TLS 1.3与mTLS

私有CA和客户端工作负载证书可直接配置在默认上游transport，不需要包装脚本或自定义代理：

```bash
export COGNIVIUM_API_TOKEN='replace-with-a-scoped-token'
cognivium-mcp \
  --base-url https://db.example.org:8443 \
  --server-ca-file /run/secrets/cognivium-server-ca.pem \
  --client-certificate-file /run/secrets/agent.pem \
  --client-private-key-file /run/secrets/agent.key \
  --server-name db.example.org \
  --check-config
```

去掉`--check-config`即启动stdio服务。对应环境变量为
`COGNIVIUM_MCP_SERVER_CA_FILE`、`COGNIVIUM_MCP_CLIENT_CERTIFICATE_FILE`、
`COGNIVIUM_MCP_CLIENT_PRIVATE_KEY_FILE`和`COGNIVIUM_MCP_SERVER_NAME`。路径必须绝对且为
`0400/0600`非符号链接普通文件。CA可单独配置；证书/私钥必须成对；只要出现任一字段，
server name就必须与base URL规范主机完全相同。显式CA替换平台根，默认transport固定TLS 1.3，
不开代理、重定向或自动重试。`--check-config`会在联网前读取、解析并验证材料配对，输出不会包含
路径或内容。证书轮换后应受控重启MCP进程。完整合同和真实production组合见
[ADR-0516](adr/0516-client-mtls-and-mcp-transport.md)及
[验证记录](CLIENT_MTLS_VERIFICATION.md)。

## 工具与资源

追平会话有七个默认关闭的`cognivium_retention_catch_up`系列工具，要求
system/`retention.manage`，仅显式allowlist启用；默认五工具不变。
参数统一放`request`，大整数使用精确十进制字符串，只有激活/回滚要求
原`idempotency_key`。易失会话不续租、不补额、不自动重试；取消不能撤销
已派发提交。工具名/用法/原key确认见[指南](RETENTION_CATCH_UP_CLIENT.md)，
实际普通daemon/SDK/stdio MCP及TERM证据见
[专项验证](RETENTION_CATCH_UP_CLIENT_VERIFICATION.md)。

保留代际规划/回收/Failed废弃有三个默认关闭的管理工具，要求真正system
`retention.manage`；闭合schema、精确十进制u64、opaque continuation及原键
恢复示例见[生命周期客户端指南](RETENTION_RECLAMATION_CLIENT.md)。规划是
只读建议而非租约；终态工具destructive，不隐式purge或自动重试。

默认工具：

- `cognivium_query`：执行稳定 `/v1/query` 请求；
- `cognivium_graph_rag`：执行 GraphRAG 检索；
- `cognivium_memory_search`：检索 Agent memory；
- `cognivium_memory_feedback_search`：按固定Memory/Claim/Evidence/QueryAnswer目标有界读取不可变反馈；
- `cognivium_semantic_export`：导出 JSON-LD 或 N-Quads，并返回完整 proof 元数据。

部署者可用 `--tools` 传入逗号分隔的精确 allowlist。写工具
`cognivium_ingest`、`cognivium_memory_upsert`、`cognivium_memory_feedback_record`、
`cognivium_memory_feedback_record_reviewed`与`cognivium_memory_consolidate`不在默认列表中，启用后每次调用仍必须提供
调用方生成的稳定`idempotency_key`。普通feedback需要绑定token具有`memory.write`；reviewed feedback和consolidation
需要`memory.manage`，subject与authority始终来自该token而不是tool参数：

```bash
./target/release/cognivium-mcp \
  --base-url https://database.example.com \
  --tools cognivium_query,cognivium_memory_feedback_search,cognivium_memory_feedback_record
```

客户端应从 `tools/list` 获取当前精确 schema，不应猜测参数。以下只读资源可用于启动诊断：

- `cognivium://server/capabilities`：实际启用的工具和协议版本；
- `cognivium://server/tool-schemas`：实际启用工具的完整 JSON Schema；
- `cognivium://server/health`：绑定数据库的实时 readiness。

Retention另有默认关闭的`cognivium_retention_generations`、
`cognivium_retention_generation`与`cognivium_retention_health`，只在精确
allowlist中显式启用；daemon仍要求绑定token具有system scope及retention.read。
get generation及所有输出u64用十进制字符串，continuation返回不透明字符串
并原样回传，避免Agent宿主浮点数舍入。该health不替代readiness或scrub；
限额/授权/分页示例见[公共读取](RETENTION_PUBLIC_READ.md)，实际Rust客户端/
MCP进程/daemon及重启E2E证据见[专项验证](RETENTION_CLIENT_MCP_VERIFICATION.md)。

`cognivium_retention_register/build/fail`也仅显式allowlist启用，要求真正system
scope及retention.manage，不自动授read。generation和资源u64使用规范十进制
字符串，register保留原`options_json`对象字符串；调用方必须显式提供原key。
没有自动retry/fail/激活/删除，网络超时结果未知，使用同key/完整原请求恢复
原收据。失败只暴露已知typed进展，正常错误与成功都检查完整结果限额，超帽
用固定紧急诊断；具体调用、精度/期限/限额边界见
[管理写指南](RETENTION_MANAGEMENT_CLIENT.md)及
[实际进程验收](RETENTION_MANAGEMENT_CLIENT_VERIFICATION.md)。

`cognivium_retention_activate`、`cognivium_retention_rollback`为默认关闭的显式
切换工具，两者均标记destructive；必填稳定key、目标generation和包含显式
expected_active的request。仅首次activate允许null；其他CAS及大资源u64
用十进制字符串，不自动读CAS/换key/重试，原Active收据不是当前health。
合同及示例见[管理写指南](RETENTION_MANAGEMENT_CLIENT.md#rust与mcp显式激活与回滚)。
实际双客户端/原始重复输入/TERM重放证据见[切换客户端专项](RETENTION_SWITCH_CLIENT_VERIFICATION.md)。

`cognivium_retention_scrub`同样默认关闭，要求真正system scope及retention.manage，
但它是fresh只读物理检查：不接受幂等key/tenant/token/path，不重放或缓存成功。
最简arguments为`{"generation":"1"}`；可选request.limits中的四项大资源值
使用规范非零十进制字符串，deadline_ms为有界整数。输出12个u64全部精确
字符串、scope固定base_artifact；不证明当前overlay/全库健康，不写WAL/audit、
安装/修复/回收或清fence。断连不代表后台检查已停止。调用与预算边界见
[scrub指南](RETENTION_GENERATION_SCRUB.md#rust-sdk与mcp)，实际新旧五进程
与137不同合同证据见[专项验证](RETENTION_SCRUB_CLIENT_VERIFICATION.md)。

## 私有双审批治理

删除保留的建立与解除分别使用默认关闭的`cognivium_deletion_hold_establish`和
`cognivium_deletion_hold_release`。模型只提交删除ID、原请求object和opaque审批引用；
主Bearer继续来自`COGNIVIUM_API_TOKEN`，独立审批Bearer只能由管理员0600/0400私有grant
文件提供，不能出现在tool参数、MCP `_meta`、URL、日志或响应中。

管理员先用同一个production binary生成引用和请求摘要：

```bash
reference="$(cognivium-mcp --generate-approval-reference)"
request='{"source":"legal.case.v1","reason":"case-42","expected_revision":1,"expected_revision_commit_seq":8}'
digest="$(printf '%s\n' "${request}" | cognivium-mcp --digest-approval-request)"
```

然后在绝对路径写入以下严格JSON并设为0600。示例中的时间必须替换为Unix秒，且有效期
最多3,600秒；`approval_bearer_token`必须是与主身份不同、但满足数据库同tenant与同policy
generation约束的审批者凭证：

```json
{
  "schema": "cognivium.mcp-approval-grants.v1",
  "grants": [
    {
      "reference": "cogap_<64 lowercase hex>",
      "tool": "cognivium_deletion_hold_establish",
      "deletion_id": "deletion:<20 digits>:<64 lowercase hex>",
      "request_digest": "blake3:<64 lowercase hex>",
      "not_before_unix_seconds": 1790000000,
      "expires_at_unix_seconds": 1790000300,
      "approval_bearer_token": "replace-with-separately-authorized-token"
    }
  ]
}
```

启动时显式绑定工具与文件：

```bash
cognivium-mcp \
  --base-url https://database.example.com \
  --tools cognivium_deletion_hold_establish \
  --approval-grants-file /etc/cognivium/mcp-approval-grants.json
```

每个启用的治理工具必须至少有一条grant，文件也不能包含未启用工具的grant。文件最大
1 MiB/1,024项，启动时读取一次，运行中不热更新；替换后需受控重启。unknown引用、操作/
删除ID/请求摘要不匹配、未生效或过期返回`APPROVAL_DENIED`且不访问数据库；审批并发已满
返回可重试`APPROVAL_BUSY`。相同引用只允许在有效期内重试完全相同的请求，最终幂等与冲突
仍由数据库revision CAS裁决。设计和基础broker验证见
[ADR-0509](adr/0509-mcp-private-approval-broker.md)与
[专项记录](MCP_PRIVATE_APPROVAL_VERIFICATION.md)；真实production daemon/MCP的签名双主体、
幂等重放、TERM重启、trust失败关闭/升代撤钥证据见
[ADR-0510验证](SIGNED_DUAL_APPROVAL_PRODUCTION_VERIFICATION.md)。

## 资源限制与运维

下列环境变量或同名命令行参数可调，启动时会失败关闭地验证范围：

- `COGNIVIUM_MCP_REQUEST_TIMEOUT_MS`：单次上游请求 deadline，默认 30 秒；
- `COGNIVIUM_MCP_MAX_REQUEST_BYTES`：单个 stdio 帧和上游请求上限，默认 4 MiB；
- `COGNIVIUM_MCP_MAX_RESULT_BYTES`：完整 MCP tool result 上限，默认 1 MiB；
- `COGNIVIUM_MCP_MAX_JSON_DEPTH`、`COGNIVIUM_MCP_MAX_JSON_NODES`：输入复杂度上限；
- `COGNIVIUM_MCP_EOF_DRAIN_TIMEOUT_MS`：正常stdin EOF后已提交请求的响应排空窗口，默认2,000 ms，合法范围
  1～5,000 ms；到期后取消仍未完成的上游调用；
- `COGNIVIUM_MCP_MAX_CONCURRENT_REQUESTS`：上游绑定请求的硬准入上限，默认32；运行槽已满时不建立等待队列，tool
  立即返回可重试`SERVER_BUSY`，动态health返回协议错误。客户端只应按有界退避重试，不应无界并发重放。
- `COGNIVIUM_MCP_APPROVAL_GRANTS_FILE`：私有审批grant绝对路径；仅治理工具启用时允许；
- `COGNIVIUM_MCP_MAX_CONCURRENT_APPROVAL_RESOLVES`：独立审批解析硬准入，默认8、范围1～64。

stdout 专用于协议帧，结构化审计写入 stderr。正常EOF仅表示请求输入半关闭，服务端会在上述窗口内排空已提交响应；
读取错误、帧超限或reader被丢弃会立即取消在途上游future并释放准入槽。编排器应设置
重启策略、内存/CPU 限额，并只给 token 授予实际工具需要的 tenant 与 capability。当前只支持
stdio；远程 transport 在认证、Origin、代理信任与限流门禁完成前保持禁用。

生产stdio使用`StrictJsonLineReader`在通用JSON解码前验证完整frame：拒绝
重复对象字段（含Unicode转义等价key）、畸形JSON/UTF-8及深度/节点超限。
原深度/节点配置现同时约束整个JSON-RPC envelope，dispatch仍检查arguments；
原数值上限不变。任一非法frame会关闭/取消连接，不再跳过畸形frame继续处理；
该frame零上游调用，之前已经提交的合法操作不能因此撤销。错误为固定脱敏
文本，不回显原key/value。options_json是字符串，不在预解码时解析其内部JSON。

每帧按需保留至多原字节上限加newline，另有固定8KiB读取buffer及受帧/节点帽
约束的对象key集合；不是整个进程RSS或硬内存配额承诺。额外形状扫描有成本，
吞吐/RSS认证仍待完整N验证。库嵌入者同样应使用`StrictJsonLineReader`，不要
仅用`BoundedLineReader`来宣称重复字段保护；后者仅提供历史字节帽，Value
调用也不能发现已被调用方解析器丢弃的重复字段。

验证命令：

```bash
./scripts/check-mcp-server.sh
./scripts/test-mcp-server-e2e.sh
COGNIVIUM_MCP_PROCESS_ROOT=/persistent/new-work-dir \
COGNIVIUM_MCP_PROCESS_REPORT=/persistent/new-report.json \
  ./scripts/test-mcp-server-performance.sh
```

第二个脚本在仓库 `target/mcp-e2e/` 的持久文件系统路径运行真实 daemon，不使用
`/tmp` 或 tmpfs 生成性能结论。第三个脚本拒绝已有work/report路径，并以60个独立production进程生成本机RSS/stdio
曲线；它需要绑定loopback延迟oracle，不测试数据库存储或远程transport。完整证据和未关闭门禁见
[MCP Server 验证记录](MCP_SERVER_VERIFICATION.md)。

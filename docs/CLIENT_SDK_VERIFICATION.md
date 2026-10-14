# 客户端 SDK 验证记录

- 日期：2026-09-29
- 设计：[ADR-0077](adr/0077-versioned-client-sdk-and-c-abi.md)、[ADR-0280](adr/0280-python-typescript-sdk.md)、[ADR-0287](adr/0287-sdk-typed-retrieval-response.md)、[ADR-0335](adr/0335-live-agent-memory-workflow-e2e.md)
- 范围：HTTP protocol v1、Rust/Go/Java 8/Python 3.10+/Node.js 20+ TypeScript核心客户端、共享 golden contract、真实服务 E2E
- 本地环境：Linux x86-64；仓库 `target/` 持久路径

## 2026-10-14 签名治理增量

[ADR-0511](adr/0511-five-language-signed-governance-e2e.md)已为Python sync/async与TypeScript补齐
删除记录读取helper，并让Rust、Go、Java 8、Python sync、Python async、TypeScript六条执行通道
使用独立签名initiator、approver和reader访问同一真实production daemon。每条通道完成hold建立、
精确重放、解除和精确重放；第三条后TERM/restart，既有记录不变。runner使用0600私有场景、
固定deadline/输出上限，并统一扫描token、私密reason和路径。完整SDK门禁与production E2E退出0，
详见[五语言签名治理验证](SIGNED_SDK_GOVERNANCE_VERIFICATION.md)。

## 已执行证据

以下为原日期的软件基线。2026-10-07新增ADR-0385在独立分支补齐Python/TypeScript十一项Memory
响应模型；44fae97d的类型/单元/制品及dev-profile持久ext4服务功能验证通过，详见
[Memory响应验证](SDK_TYPED_MEMORY_VERIFICATION.md)。尚未合入；不能把下方历史production
五语言整链成绩移记给这个新组合。除GraphRAG/Memory之外的typed接口和发布门禁仍开放。

`./scripts/check-client-sdk.sh` 已通过：

- Rust：6 个 crate unit、共享 golden、6 个 HTTP 合同/负路径、3 个Transport SPI/脱敏测试和live-service可选入口；semantic export验证媒体类型、长度、proof头及动态路径，readiness保留503健康状态而不误解析为业务错误；strict Clippy无warning；
- Go：共享 golden、路径/鉴权/协议/超时/重定向/请求响应上限测试，`go test`、`go vet` 与 `go test -race` 均通过；
- Java：`javac --release 8 -Xlint:all -Werror` 通过，`javap` 为 major version 52；golden/path、HTTPS 默认、token 脱敏、请求响应上限、协议缺失、timeout 零重试、401 结构化错误且单次调用均通过。
- Python：ruff、严格mypy与本地契约/负路径测试通过；sync/async transport分离连接池并执行TLS、无重定向、零自动重试和响应双限流；分页具备绝对总deadline、页数/行数上限和cursor防环。GraphRAG现在返回完整typed EvidenceBundle/Claim/Evidence/contradiction/trace，运行时拒绝缺失/错型/非有限数/bool冒充整数，并直接公开learned-sparse候选、generation、watermark和降级来源；完整raw对象保留未知字段。wheel与sdist在同一固定epoch双构建逐字节相同，制品成员allowlist、LICENSE、`py.typed`和离线无依赖安装smoke均通过。
- TypeScript：Node.js 20+ ESM strict compile、ESLint和契约/transport负路径通过；原生fetch transport固定manual redirect，分别分类caller cancel与deadline timeout，并对声明/未知长度stream双限流。GraphRAG采用与Python同构的完整typed模型和运行时解析，额外拒绝超出JavaScript safe-integer范围的序号/计数，防止来源水位静默失真；完整raw对象保留未知字段。运行时零第三方依赖且生产依赖audit为0；npm tarball双构建逐字节相同，成员allowlist、LICENSE、声明文件、无安装生命周期脚本和离线安装/import smoke均通过。

`./scripts/test-client-sdk-e2e.sh` 使用当前 production binary 和同一个新建数据目录顺序运行 Rust、Go、Java、Python、TypeScript客户端。原三种客户端继续完成 Resource 幂等/读回、Memory联合search、Outbox/ack和鉴权负路径；Python和TypeScript完成各自ingest、GraphRAG、真实query continuation、Memory、Outbox、Context注册、Semantic Document写入及compacted JSON-LD/N-Quads导出证明解析。

Python sync和TypeScript还分别通过公开helper建立两个固定版本Episodic source，写入普通与reviewed正向feedback，逐条读回并核对显式credential派生的subject和authority，再执行固定target search、`derive_lesson`、proof读回、Reflective Memory查询及同key幂等重放。Python async客户端再次读取reviewed feedback、search结果与相同proof。服务优雅停止后`cogniviumd verify`通过。测试目录由`mktemp`创建在仓库`target/client-sdk/`下，不使用`/tmp`或tmpfs。

ADR-0103已把TTL维护路径加入共享golden，并为Rust/Go/Java追加保留JSON的raw helper；各语言contract门禁均通过。当前三语言live E2E仍以Memory联合search为主，TTL的真实进程创建/到期/回收/重启语义由`./scripts/test-e2e.sh`覆盖，不把contract helper误称为三语言live维护测试。

ADR-0152进一步把Artifact Retention逻辑回收路径加入同一golden和Rust/Go/Java raw helper。持久generation上的真实成功语义由Engine E2E覆盖；三语言当前验证的是路径、body/idempotency合同和无active generation时的失败关闭，不冒充跨语言成功回收E2E。

ADR-0153又加入`GET /v1/resources/deletions/{id}`的三语言raw helper和共享golden路径。该接口由Engine固定durable head上的Storage exact read实现并要求`resource.manage`；contract测试不冒充六个物理域proof已完成。

ADR-0163继续为Rust/Go/Java 8加入hold建立/解除typed helper、共享golden和第二敏感Bearer header。三种SDK都只允许在这两个endpoint携带approval token，并验证缺失、越界及普通endpoint误带均在发送前失败。Python/TypeScript后来补齐同一治理helper；ADR-0511现以真实签名双主体和独立只读主体完成六通道production binary socket级正向治理E2E。该结果不替代各语言contract负例或完整管理面覆盖。

架构门禁扫描 Rust、Go、Java、Python、TypeScript、C/header 和 shell 文件的 3,000 行上限。CI 的 x86-64 与原生 ARM64 quality job 安装固定 Go 1.22、JDK 21、Python 3.10、Node.js 20及两套锁定门禁工具，并在各自原生架构上运行相同 SDK contract、race、Java 8 bytecode、Python/npm制品和真实服务 E2E。

## 已知边界

本地结果只证明当前 x86-64 环境。原生 ARM64 结论必须以远端 native job 实际成功为准；cross compile 或模拟器不关闭门禁。SDK E2E 不是吞吐或介质性能实验，因此没有用它推断 HDD latency、压缩、CRC 或 SIMD 收益。

本记录只证明 ADR-0077、ADR-0280、ADR-0287与ADR-0511已列出的 HTTP SDK 纵向切片；C ABI 的独立证据见 [C ABI v1 验证记录](CLIENT_ABI_VERIFICATION.md)。Python/TypeScript已关闭GraphRAG完整typed response、learned-sparse provenance与签名hold正向E2E，但其他成功响应及全部管理endpoint尚未完全typed；Arrow C Stream、包仓SBOM/签名与长期兼容矩阵仍未完成，组合需求状态保持 `Partial`。

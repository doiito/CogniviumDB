# ADR-0489双Retention准入软件L3验证

- 本地日期：2026-10-12
- 产品/测试候选：`4c5849af1bdc7de68b5839be0001acf1609c00ed`
- 控制HEAD：`06aaa707c2982cd0128d7c6cc399fc812105c708`
- 结论：稳定准入及前14阶段通过；Retention客户端组合24/26通过，L3未通过

## 稳定准入与冻结身份

launcher证据根为
`target/verification/adr-0489-admission/admission.dual-retention-01`，脚本
SHA-256为`99770df6aea58a009c6df04d9ea4aee1f96f7b90271d4d7239139c7e59bf2092`。
它从23:32:31 UTC等待391秒，完整保留40次I/O PSI和容量采样；23:38:42起
连续三个样本full avg10/avg60为0.00/4.62、0.00/3.91、0.00/3.31%，于
23:39:02 UTC在可用194,194,456,576字节时直接`exec` runner。

runner证据根为
`target/verification/integration-0489/software.dual-retention-01`，脚本
SHA-256为`1108c89f772bb02984b1f7058f8fc3020396431cd8344ba5e5361a91c8b28fa4`。
独立preflight复核Rust/Cargo 1.98.1、原生及ARM64 GCC 14.2.0、持久ext4、
8 GiB容量、控制HEAD/tree、候选tree、docs-only差异和legacy writer身份；
full avg10/avg60仍为0.00/3.31%。双向IPv4 loopback随后通过。

## 已通过阶段

fmt、架构、正式文档、gate-tools、全workspace/all-target/all-feature严格
Clippy和测试编译均退出0。workspace默认并发测试从23:42:46运行至00:37:21，
186个已结束harness汇总3,526通过/0失败/135忽略；未传`--test-threads`。
固定ARM64 GCC的locked/offline全工作区交叉门禁随后通过。

production全workspace/all-target/all-feature构建在共享机器负载下耗时约71分
42秒并退出0，daemon/MCP制品SHA绑定通过。五语言SDK合同、C ABI sanitizer、
MCP合同和五SDK真实daemon E2E也依次退出0。以上只是本次同一runner的真实
前缀，不单独构成完整L3通过。

## Retention组合失败

Retention控制器构建并验证产品及全部客户端制品后，顺序执行全部26个独立
case；24项通过，case 13和22退出101：

| case | 场景 | 精确失败 |
|---:|---|---|
| 13 | Go/Java activate/rollback、CAS、持久化、审计及TERM重放 | Go before通过；Java第48行第二个拒绝写`rollbackRetentionGeneration`写socket时报`Broken pipe` |
| 22 | Go/Java plan/reclaim/discard、审计及TERM重放 | Go before通过；Java第53行第二个拒绝写`reclaimRetentionGenerations`写socket时报`Broken pipe` |

两项daemon均正常ready，记录预期的`capability_denied`/`constraint_denied`，
无产品panic。共同序列是：Java同一短生命周期client发出带body的管理请求；
首个请求在body解析前被鉴权提取器拒绝并正常收到403；Java编解码器仅依据
HTTP版本和`Connection: close`决定复用，因响应未携带该头而把socket放回池；
服务端为未消费请求体关闭连接，第二个请求写入该过期连接时失败。

鉴权必须先于路径、查询、header业务校验和body读取，现有`UnreadBody`合同明确
证明这一安全边界；不能通过排空未授权body修复。管理写也禁止不透明自动重试，
否则可能在响应丢失时重复副作用。合理修复是Java传输对401/403采取保守的
不可复用处置，并以codec及真实socket合同证明下次调用建立新连接且只写一次。

控制阶段最低可用空间166,279,995,392字节，不是容量失败。publication fault、
legacy writer、八配置daemon、MCP E2E和final verify因fail-fast未执行。

## 证据与裁决

launcher stage/manifest SHA-256分别为
`64369280216cc9a5bdfd8dddba7746befd7a140eab9625b059577e5d14f324d6`、
`0826de7f875ae6986dd0dcf079f3a673caea2c2946026dd3db630ce65fd2bc2d`。
runner stage、source manifest、证据manifest SHA-256分别为
`2801a637284e41f88d5b2ba1a4582617599efb039b8f517d51fca2c21205b41a`、
`668d369934461fe7ac3d41eb598ba5ca6e6c62d4a5eb98793595baeef4225663`、
`62a431ab7bf4bd1a8593b75962b901f6a38448405bcb531f7c37a5150dbeab33`。
Retention内部stage SHA-256为
`712df99b85fcca734019328c83995d9647f5135bfa176cb779b49cd26f406642`。

原始失败不得覆盖或续接。下一步依据[ADR-0490](adr/0490-java-auth-rejection-connection-disposition.md)
实现精确修复；只在主机负载准入后运行Java轻量合同和两个失败case，相关L2
稳定后才设计新的完整L3。物理HDD、原生双架构、性能、安全、断电和长稳N门禁
全部仍开放，`software_l3_pass=false`且`execution_ready=false`。

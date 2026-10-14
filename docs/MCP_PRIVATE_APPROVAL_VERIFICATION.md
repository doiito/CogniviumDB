# MCP私有审批Broker验证记录

- 日期：2026-10-14
- 状态：ADR-0508 C已实现；D的Rust/MCP production签名组合已通过，后续ADR-0511五语言组合也已通过
- 设计：[ADR-0509](adr/0509-mcp-private-approval-broker.md)
- 实现：`9acbe7f1`；production进程绑定门禁：`ac446f8d`

## 已实现合同

`cognivium-mcp`新增object-safe `ApprovalProvider` SPI、默认拒绝provider、独立非排队并发
broker和不可变grant文件provider。grant启动时通过共通`cognivium-private-file`读取一次；
运行期resolve只查最多1,024项的内存`BTreeMap`，普通查询不解析grant、不取得审批permit且不
访问文件。provider输入只包含强类型操作、删除ID、规范请求摘要、opaque引用和当前时间；
输出是统一脱敏`BearerCredential`。

两个治理工具默认关闭，只有精确allowlist与操作覆盖完全一致的私有grant文件同时存在才
启动。工具schema只有`deletion_id`、`request`和`approval_reference`，不能提交token、header、
URL、路径、tenant或subject。合法调用由稳定Rust client分别设置主Bearer与审批Bearer；数据库
仍负责不同subject、同tenant/policy generation、`deletion.govern`与revision CAS的最终验证。

管理员接口`--generate-approval-reference`直接使用操作系统CSPRNG生成256-bit引用；
`--digest-approval-request`对严格、无重复字段的object JSON执行版本化域分离BLAKE3规范摘要。
二者不读取主token或数据库origin。grant固定1 MiB、深度8、节点16,384、1～1,024项、单条
最长1小时；引用、操作、删除ID、摘要和半开时间窗必须全部精确匹配。未知/错配/过期统一在
上游传输前拒绝。

## 实际验证

`./scripts/check-mcp-server.sh`在Rust 1.98.1及`/usr/local/gcc-14.2.0`下退出0：

- MCP library 35项、integration 59项通过；仅需显式报告路径的性能测试1项按设计ignored；
- grant的重复字段、未知字段、BOM/尾随值、1,024/1,025数量边界、字节/深度/节点、非法
  token/工具/ID/摘要/时间、重复引用及所有Debug秘密扫描通过；
- 有效区间首秒成功、expiry精确秒拒绝，错reference/tool/ID/digest同类拒绝；独立审批并发
  超限立即返回且drop恢复容量；普通query的计数provider保持0次resolve；
- tool schema、默认关闭、双敏感header、body/path原样转发、相同grant重试及所有拒绝路径
  零Recording transport通过；
- 实际MCP子进程在仓库`target/mcp-approval-process/`持久目录读取0600 grant，经本机loopback
  oracle发送两个不同Bearer；0644和symlink均在启动时失败。stdout/stderr不含两个token、
  reference、grant路径或私有reason；
- 同一进程合同用production binary再次执行通过。该制品SHA-256为
  `5a45cbcdc00c07aef1043f59f67f3e4941ef7c92470e9e70775bbe715f03e557`；
- production制品的引用格式、重排JSON摘要相等、治理工具无provider失败及普通配置脱敏检查通过；
- `cargo clippy --locked --offline -p cognivium-mcp --all-targets -- -D warnings`通过。

共通私有文件3项及strict Clippy通过；架构门禁确认91个受保护handler、79个Rust manifest、
依赖方向、安全内核和单文件3,000行限制。正式引用门禁通过。`./scripts/check-arm64-cross.sh -j 2`
使用`/base-devp/rust-builder-linux-musl-14.2.0`的`aarch64-linux-musl GCC 14.2.0`，完成
workspace/all-target/all-feature交叉检查。

## 后续production组合

本记录原有上游是有界loopback HTTP oracle，不把它追溯冒充真实daemon业务成功。后续
[ADR-0510验证](SIGNED_DUAL_APPROVAL_PRODUCTION_VERIFICATION.md)已经用真实production daemon
和production MCP关闭Rust/MCP范围的签名主/审批token、不同/相同subject、tenant、单快照
generation、换钥/撤销、建立/解除、重试、重启和秘密扫描。后续
[ADR-0511验证](SIGNED_SDK_GOVERNANCE_VERIFICATION.md)已用六条独立SDK通道关闭五语言组合；
该证据单独成立，不能从MCP单链反向推断。当前也不是原生ARM64运行、完整workspace L3、远程
HTTP MCP/OAuth、外部工单/签章、不可变审计、性能SLA、长期fuzz或长稳认证；全产品
`execution_ready`仍为false。

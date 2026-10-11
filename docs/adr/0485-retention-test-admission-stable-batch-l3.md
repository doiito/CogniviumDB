# ADR-0485：Retention测试准入稳定批次完整软件L3

- 日期：2026-10-11；状态：已执行，受限执行环境拒绝loopback，L3失败
- 冻结候选：`17ee06f8821e5db0c32f4d6c5088bf0f7631079c`
- 源码tree：`13c4b32c66521c884000f1af74169c446706f6b2`
- 承接：ADR-0482失败、0483分层修复、0484有界并发准入

## 目的与边界

0483已修复长worktree下的test-only设备身份夹具；0484以冻结旧程序完成二路
资格，再实现共通FIFO容量2并接通全部11个Retention耗盘矩阵。默认并发
Retention L2实际138/0/7、tickets 0～10、peak active2/waiting9通过。因此本
候选是一个稳定的test-only批次，可以执行一次新完整软件L3。

本轮验证组合集成，不改写0482原失败，也不把0483隔离或0484 L2拼成L3通过。
生产源码/API、格式1.3、deadline、耐久同步、资源帽、libtest默认线程和矩阵
不变；runner不得传`--test-threads`。0484 gate属于测试资源类准入，不声明
生产性能提升、host governor或物理HDD资格。

## 冻结与前置条件

唯一runner和证据目录位于当前worktree的持久ext4；TMPDIR、Cargo target及
全部E2E目录不得使用`/tmp`。启动时必须同时满足：非文档源码/tree相对冻结
候选无差异、当前控制HEAD被记录且工作树为空、Rust/Cargo 1.98.1、
`/usr/local/gcc-14.2.0`原生GCC 14.2.0、规定musl
ARM64 GCC 14.2.0、I/O PSI full avg10/avg60均不高于5%、至少8 GiB可用空间。
runner、工具、环境、源码manifest和各阶段stdout/stderr均记录SHA-256。

执行期间HEAD、源码、正式文档、runner和参数冻结。capacity guard同时覆盖证据
目录与Cargo target；低空间、身份漂移或工具链漂移必须在执行前或阶段间失败
关闭。磁盘当前充足，不做专项清理；本机可执行的范围不上云。

## 唯一顺序链

阶段按fail-fast顺序执行：

1. preflight、fmt、architecture、formal-docs、gate-tools；
2. workspace/all-target/all-feature严格Clippy；
3. workspace/all-target/all-feature测试编译及默认并发实际执行；
4. 固定GCC 14.2.0 ARM64交叉静态门禁；
5. production全workspace/all-target/all-feature构建并绑定daemon/MCP程序SHA；
6. 五语言SDK、C ABI和MCP合同；
7. 五SDK真实daemon E2E、Retention 26项客户端、publication fault及legacy writer；
8. normal/zstd/lz4/portable/portable-zstd/portable-lz4/filtered/filtered-portable
   八配置daemon E2E与MCP E2E；其中压缩配置以1-byte row-group cache强制覆盖
   受限缓存路径，filtered两配置同时覆盖4 KiB WAL segment、blocked-bloom-12
   point filter及1-byte row-group cache；本轮不虚构独立strict-deletion配置；
9. `verify.sh`覆盖面已由上述更严格的显式阶段逐项展开；最终只执行源码、
   runner、工具、production程序与容量身份复核，避免重复整链制造额外I/O压力。

同一阶段失败即保存真实终态并停止，后续标未执行；不得自动重跑、续接旧0482
阶段、选择通过样本或把编译/ignored/filtered记为执行通过。若workspace再次
失败，必须核对11条资源类的实际覆盖或从保存输出区分新的产品/夹具问题；不能
放宽gate、期限或线程数。

## 裁决

全部阶段一次退出0才可记`software_l3_pass=true`，但仍只关闭当前源码的软件
组合门禁。原生x86-64/ARM64、物理HDD、规模/RSS/P99、故障注入、断电、安全及
24h/7d/30d长稳是独立N门禁；交叉编译不代替原生ARM64。L3前后默认仍为
Durable，0481被拒绝的数值候选不得自动启用，`execution_ready=false`。

## 执行终态

唯一证据根`target/verification/integration-0485/software.9eKTw7s1`于
14:19:02 UTC启动、14:25:43 UTC以101终止。preflight、L0、严格Clippy和
完整测试编译通过；默认并发workspace在`cognivium-client`的六项HTTP合同
同时尝试`TcpListener::bind(127.0.0.1:0)`时均收到`EPERM`，该harness为
0通过/6失败，尚未进入HTTP协议或产品断言。此前完成的五个harness合计
38通过/0失败/2忽略，只是失败前缀。

runner没有跳过或软化socket合同，并按fail-fast停止；ARM64、production、
SDK/ABI/MCP、Retention客户端、publication/legacy、八配置daemon E2E及最终
复核均未执行。该环境失败不能改记产品通过或失败，也不能续接后续阶段；
`software_l3_pass=false`、`execution_ready=false`。终态见
[验证记录](../INTEGRATION_0485_VERIFICATION.md)和
[结构化证据](../evidence/integration-0485-failure.json)。后续能力资格及新批次
须遵循[ADR-0486](0486-loopback-capability-qualified-software-l3.md)。

# ADR-0489：双Retention测试准入候选完整软件L3

- 日期：2026-10-12；状态：已执行，在Retention客户端组合阶段失败
- 产品/测试候选：`4c5849af1bdc7de68b5839be0001acf1609c00ed`
- 源码tree：`44064926216d864af7bfd13638e918694e0fd74d`
- 承接：ADR-0487失败及ADR-0488隔离诊断、实现与相关L2

## 目的与边界

0484已给root Retention的11个耗盘故障矩阵配置容量2的test-only FIFO准入；
0488又给Paged Retention真实factory/external/resident/publication构建配置容量1
的独立test-only FIFO准入。后者在共享盘高压力下默认并发取得129单元测试和
2个契约测试通过，129个tickets的peak active为1。两个域按crate物理资源类
隔离，不修改生产deadline、资源帽、数据、格式1.3、耐久同步或libtest线程。

因此冻结`4c5849af`为新的产品/测试候选，执行一次从零开始的完整软件组合L3。
本轮不改写0487原失败，不继承0487的preflight、编译或测试前缀，也不把0488
相关L2拼成L3成绩。设计之后形成的控制提交只允许修改正式文档；runner启动时
记录控制HEAD/tree并证明相对候选没有非文档差异。

## 稳定压力准入与冻结条件

沿用0487已经验证过的两层模型，但创建全新的launcher、runner和两个证据根。
launcher最长等待7,200秒、每10秒采样；每次先验证控制HEAD/tree、候选tree、
工作树为空、runner/launcher SHA和至少8 GiB空间，再读I/O PSI。只有连续三个
样本同时满足full avg10<=5%且avg60<=5%，才在同一进程立即`exec` runner。
等待超时退出75；身份、容量或脚本漂移立即失败关闭。launcher等待不是L3阶段。

runner有独立preflight，再次要求相同PSI和容量阈值，并验证：Rust/Cargo
1.98.1；原生`/usr/local/gcc-14.2.0`和规定目录内ARM64 GCC均为14.2.0；
证据、TMPDIR和Cargo target位于持久ext4；legacy writer固定revision；工作树
与docs-only差异成立。之后必须先通过双向IPv4 loopback探针。执行期间每阶段
前后重验源码、runner、工具和容量；不上云、不使用`/tmp`、不终止无关进程，
磁盘够用时不做专项清理。

## 唯一顺序链

用固定`CARGO_BUILD_JOBS=2`控制编译资源，但不设置`--test-threads`。阶段按
fail-fast顺序执行：

1. preflight、双向loopback、fmt、architecture、formal-docs和gate-tools；
2. workspace/all-target/all-feature严格Clippy；
3. workspace/all-target/all-feature测试编译，然后以默认libtest并发完整执行；
4. 固定GCC 14.2.0 ARM64 locked/offline全工作区交叉静态门禁；
5. production全workspace/all-target/all-feature构建并绑定daemon/MCP程序SHA；
6. 五语言SDK、C ABI、MCP合同及五SDK真实daemon E2E；
7. Retention 26项客户端、publication fault和legacy writer；
8. normal、zstd、lz4、portable、portable-zstd、portable-lz4、filtered、
   filtered-portable八配置daemon E2E，以及MCP E2E；
9. 最终复核源码、runner、工具、production程序、容量与证据manifest。

压缩配置继续用1-byte row-group cache覆盖受限缓存路径；filtered配置覆盖4 KiB
WAL segment和blocked-bloom-12 point filter。所有命令、stdout/stderr、UTC、
耗时、环境、源码/工具/程序和终态文件都写入新证据根并哈希。

任一阶段非零即保存真实终态并停止，后续明确为未执行；不得在原证据根重跑、
续接旧阶段、选择绿色样本、改变期限/样本/线程或把ignored/filtered/编译成功
记为执行通过。若共享盘在执行期再次升压，测试准入域仍必须保持原固定容量；
出现新失败后按保存的具体harness分层诊断，不放宽门禁。

## 裁决

只有29个阶段在同一runner中全部退出0，才可记`software_l3_pass=true`。即使
通过，也只关闭该冻结候选的软件组合门禁；本地ARM64交叉编译不能替代原生
ARM64，当前持久Virtual Disk不能替代物理HDD。双原生、目标介质、规模/RSS/
P99、故障注入、断电、安全审计及24h/7d/30d长稳仍作为独立N门禁，默认策略
不因本轮自动改变，`execution_ready=false`。

## 执行终态

launcher从23:32:31 UTC等待391秒，经历多轮共享盘压力反弹后，以full
avg10/avg60连续三个样本`0.00/4.62`、`0.00/3.91`、`0.00/3.31`完成准入。
runner独立preflight和双向loopback通过，随后fmt、架构/正式文档/工具、严格
Clippy、完整workspace测试编译与默认并发测试、ARM64交叉、production完整构建
及程序绑定、五语言SDK、C ABI、MCP合同和五SDK真实daemon E2E全部通过。
workspace实际执行汇总3,526通过/0失败/135忽略，关闭了0487的原失败。

`retention-control`完整运行全部26个独立case，其中24项通过；case 13和22分别
在Java切换、Java回收客户端的同一连接第二个被拒绝写上收到`Broken pipe`。
两项的Go前序均通过，daemon已正常返回首个403并记录鉴权拒绝，未发生产品
panic。Java HTTP/1.1传输把没有`Connection: close`的首个401/403视为可复用，
但服务端鉴权提取器按安全要求在请求体前拒绝，底层连接随后关闭；第二个有
副作用请求写入过期连接而失败。该失败不授权自动重放，也不授权服务端先读取
未授权请求体。

publication fault、legacy writer、八配置daemon E2E、MCP E2E和最终复核未
执行；不得续接本证据根或把前缀通过拼成L3。完整终态见
[验证记录](../INTEGRATION_0489_VERIFICATION.md)和
[结构化证据](../evidence/integration-0489-failure.json)。后续按ADR-0490先设计
Java鉴权拒绝连接处置，再做精确合同和两项失败回归；`software_l3_pass=false`、
`execution_ready=false`。

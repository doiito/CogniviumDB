# ADR-0486：回环能力资格与新软件L3批次

- 日期：2026-10-11；状态：A资格通过；B首次新批次被PSI preflight拒绝
- 输入：ADR-0485唯一L3在workspace HTTP合同的loopback bind处终止101
- 产品/测试候选：`17ee06f8821e5db0c32f4d6c5088bf0f7631079c`

## 问题与边界

0485的六个失败共享唯一前置点：受限执行环境对
`TcpListener::bind(127.0.0.1:0)`返回`EPERM`。它们未进入请求、响应、认证、
期限或语义导出断言，不能据此修改产品、夹具或测试预期；但0485仍是真实失败，
不能豁免、续跑或覆盖。仓库已有socket合同和真实daemon E2E，因此完整软件L3
必须在允许本机loopback的执行边界运行，不允许删除、ignore或软skip这些合同。

## A：冻结程序能力资格

等待I/O PSI full avg10/avg60均不高于5%，复用0485实际程序
`http_contract-504e94ed38f19136`，要求SHA-256严格等于
`3df938c07ab6a06081ca800667242983d5bc4016f838345eb8905a4591d57154`。
在获准的本机非受限loopback执行边界，以全新持久ext4 TMPDIR和8 GiB capacity
guard将其完整六项一次执行；不得重编译、过滤、逐项挑绿或改变测试线程参数。
runner、环境、stdout/stderr、wall、最低容量和源码身份必须留存哈希。

若六项不是6通过/0失败/0忽略，则保存第一终态并停止，不启动新L3。若通过，
结论只限于0485的失败由执行能力边界造成，不能把资格结果拼入0485或新L3。

## B：新批次runner设计

A通过后创建全新证据根与runner。仍以`17ee06f8`为产品/测试候选；控制HEAD可
包含0485终态和本ADR，但必须记录完整HEAD/tree，且相对候选的非文档内容零
差异。除0485原身份、工具链、ext4、PSI和容量前置条件外，preflight新增一个
无固定端口的双向回环探针：绑定`127.0.0.1:0`、listen、client connect、
server accept并核对单字节往返。探针失败必须在任何Cargo阶段前关闭。

新runner完整重做0485全部显式阶段，不能继承其L0或编译成绩；workspace实际
执行保持libtest默认并发，不传`--test-threads`。后续仍包括固定GCC 14.2.0
ARM64交叉、production产物绑定、五语言SDK、C ABI、MCP、Retention客户端、
publication/legacy、八配置daemon及MCP E2E和最终身份复核。执行必须通过批准
的本机loopback边界，不上云、不使用`/tmp`、不专门清盘。

## 失败与验收

新链任一阶段失败即保存终态并停止，不自动重跑。全部阶段同一次退出0才可记
新批次`software_l3_pass=true`；A的6项资格通过不计入新链通过数。即使软件
L3通过，物理HDD、原生x86-64/ARM64双向互产互读、规模/RSS/P99、故障注入、
断电、安全及24h/7d/30d长稳仍为独立N门禁，`execution_ready=false`。

## A实施终态

资格证据根`target/verification/adr-0486-qualification/loopback.800rSjvx`于
14:30:57 UTC启动、14:31:01 UTC退出0。预检可用212,793,016,320字节，I/O
PSI full avg10/avg60为0/0.17%；双向临时端口探针通过；冻结程序SHA与0485
一致并一次取得6通过/0失败/0忽略，harness为0.15秒。没有重编译、过滤、
`--test-threads`、重跑或源码修改。

因此只确认0485六项失败由受限执行环境的loopback能力造成；0485 L3终态不变，
资格结果不拼入B。详细记录见
[验证记录](../LOOPBACK_CAPABILITY_0486_VERIFICATION.md)及
[结构化证据](../evidence/loopback-capability-0486.json)。B现在可以按上文设计
创建全新控制HEAD、证据根和runner，但仍须重新满足PSI等全部前置条件。

## B首次启动终态

新证据根`target/verification/integration-0486/software.3cMwCm2F`冻结控制HEAD
`e428cc5d`及runner SHA-256
`48ea487277289cfdbcde73ed565e44077811c0d08c6ebf77f7926c8b0377389a`。
外部观察达标后提交获准执行，但实际进程到2026-10-11 22:24:54 UTC才启动；
其启动环境记录I/O PSI full avg10/avg60为13.84/3.44%，因此preflight按
“二者均不高于5%”正确退出1。最低可用211,108,904,960字节，源码、工具链、
ext4、legacy及容量没有漂移。

本次未执行双向探针、Cargo或任何后续阶段，不是产品测试失败，也不得重用该
证据根。`software_l3_pass=false`、`execution_ready=false`。终态见
[记录](../INTEGRATION_0486_PREFLIGHT_VERIFICATION.md)和
[结构化证据](../evidence/integration-0486-preflight-refusal.json)。审批/调度间隙
使外部观察与实际启动存在竞态；新批次改由
[ADR-0487](0487-stable-pressure-admission-for-software-l3.md)设计的独立有界
稳定窗口launcher准入，不能放宽本ADR阈值。

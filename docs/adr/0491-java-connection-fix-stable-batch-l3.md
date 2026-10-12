# ADR-0491：Java连接修复稳定批次软件L3

- 日期：2026-10-12；状态：已执行，workspace测试失败
- 产品候选：`375284bc71d93ff4a2f7f4dc61f7ed14d288fe7e`
- 产品tree：`4ee7182660df7436b361377b5d52879e933e56df`
- 承接：ADR-0489失败终态及ADR-0490实现/相关L2

## 目的与冻结边界

0489在完整workspace、ARM64交叉、production、SDK/ABI/MCP合同和五SDK daemon
E2E通过后，于Retention 26项的Java case 13/22失败。0490只收紧Java HTTP/1.1
错误响应连接复用策略；完整Java合同及两个原失败真实daemon链已通过。因此冻结
`375284bc`为新产品候选，从零执行一次完整软件组合L3；其中产品代码仍由
`b29e35fb`实现，后继提交只加入验证记录及Java SDK使用说明。不续接0489阶段，
不把0490专项拼成完整成绩。

设计后形成的控制提交只允许正式文档变化。launcher和runner均绑定控制HEAD/
tree、候选revision/tree及相对候选的docs-only差异；实现、脚本、工具、制品或
工作树漂移立即失败关闭。执行使用本机持久ext4，不使用`/tmp`，本机能够验证的
项目不上云，不停止或调整模型训练等无关任务。

## 主机联合稳定准入

近期共享机器负载表现为短暂低点后再次出现I/O PSI 60%～70%脉冲，原连续三个
样本不足以区分空隙与稳定窗口。新launcher最长等待7,200秒、每10秒采样，只有
连续12个样本同时满足以下条件才在同一获准进程立即`exec` runner：

- I/O `full avg10<=5%`且`avg60<=5%`；
- CPU `some avg10<=10%`且`avg60<=10%`；
- memory `full avg10<=1%`且`avg60<=1%`；
- 两个持久路径均至少8 GiB可用，源码、runner/launcher SHA和工具身份不漂移。

任一维度反弹即把连续计数归零。等待超时退出75且不算L3启动。runner在exec后
独立复核同一组阈值，记录32核身份、load average和三类PSI；两层之间没有新的
权限请求。该准入只避免明显资源争用，不宣称独占主机或性能资格。

## 工具链、并发与唯一顺序链

固定Rust/Cargo 1.98.1、原生`/usr/local/gcc-14.2.0` GCC 14.2.0及
`/base-devp/rust-builder-linux-musl-14.2.0`内ARM64 GCC 14.2.0。编译固定
`CARGO_BUILD_JOBS=2`；workspace实际测试保持默认libtest并发，不传
`--test-threads`，依赖Retention两个test-only准入域隔离耗盘fixture。

runner按fail-fast执行：

1. preflight、双向IPv4 loopback、fmt、architecture、formal-docs、gate-tools；
2. workspace/all-target/all-feature严格Clippy及完整测试编译；
3. workspace默认并发实际测试；
4. locked/offline ARM64全workspace/all-target/all-feature交叉门禁；
5. production全workspace/all-target/all-feature构建及daemon/MCP SHA绑定；
6. 五语言SDK合同、C ABI sanitizer、MCP合同、五SDK真实daemon E2E；
7. Retention 26项、publication fault、legacy writer；
8. normal、zstd、lz4、portable、portable-zstd、portable-lz4、filtered、
   filtered-portable八配置daemon E2E及MCP E2E；
9. 最终复核源码、脚本、工具、制品、容量和证据manifest。

所有命令、stdout/stderr、UTC、耗时、环境、源/工具/制品SHA及终态写入全新
证据根。任一阶段非零即保存终态并停止；不得在同一根续跑、放宽deadline/
PSI/容量、减少样本、改变线程或挑选绿色结果。执行中外部负载反弹不自动抹除
已经启动的L3，但固定双Retention测试准入仍生效；新失败按具体harness分层诊断。

## 裁决

只有同一runner的完整顺序链全部退出0，才可记`software_l3_pass=true`。通过
也只关闭该产品候选的软件组合门禁，不把本地ARM64交叉编译当原生ARM64，不把
WSL2 Virtual Disk当物理HDD。双原生、目标HDD、规模/RSS/P99、故障/断电、
独立安全审计和24h/7d/30d长稳仍为独立N门禁，`execution_ready=false`。

## 执行终态

launcher从04:02:36 UTC开始取得连续12个合格样本，I/O full、CPU some和
memory full的avg10/avg60最终均为0，于04:04:27 UTC放行。runner随后通过
preflight、loopback、格式、架构、正式文档、gate-tools、严格Clippy和完整
测试编译；workspace默认并发测试运行814.268秒后退出101。

已结束的106个harness前缀合计1,997通过、10失败、47忽略。全部10项失败集中
于`cognivium-soak-process`的28项单元测试：18通过、10失败，耗时16.28秒；
应读取/解码收据或完成显式退出的用例被5秒绝对期限统一分类为
`WorkerTimeout`，四个有界监督用例还越过了1秒测试断言。完全相同名称且SHA-256
为`3d185ac7...f3c9`的冻结测试二进制，在0489同样的默认libtest并发中曾以
28/28通过、耗时1.62秒。这能证明0491失败不是Java连接修复的确定性反例，但
不能在缺少运行期PSI时间序列时证明外部负载是唯一根因。

本次L3保持失败，ARM64及其后所有production、SDK/ABI/MCP、Retention和E2E
阶段均未执行；不得续跑、拼接或直接重跑碰绿。原始证据见
[验证记录](../INTEGRATION_0491_VERIFICATION.md)和
[结构化摘要](../evidence/integration-0491-failure.json)。后续只按
[ADR-0492](0492-soak-process-deadline-diagnosis.md)先诊断冻结二进制，不放宽
产品deadline、不减少测试矩阵，`software_l3_pass=false`、
`execution_ready=false`。

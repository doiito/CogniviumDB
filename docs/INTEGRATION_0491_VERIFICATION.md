# ADR-0491 Java连接修复稳定批次L3验证

- 本地日期：2026-10-12
- 产品候选：`375284bc71d93ff4a2f7f4dc61f7ed14d288fe7e`
- 产品tree：`4ee7182660df7436b361377b5d52879e933e56df`
- 控制HEAD：`257f88be05675bd7c9d1b9e91b5e32542689e310`
- 结论：稳定准入和前八阶段通过；workspace测试前缀1,997/10/47，L3失败

## 稳定准入与冻结身份

launcher证据根为
`target/verification/adr-0491-admission/admission.java-connection-01`，脚本
SHA-256为`0647f1639198260f4586258ee0da26a15e835e66bdaac664e7fe25d6a3d18c31`。
模型训练PID 4086160退出后，launcher于04:02:36 UTC开始采样；连续12个10秒
样本全部满足I/O full avg10/avg60不高于5%、CPU some不高于10%、memory full
不高于1%，于04:04:27 UTC以150,981,906,432字节可用空间放行。

runner证据根为
`target/verification/integration-0491/software.java-connection-01`，脚本
SHA-256为`e800c7c070586d3bd81919c7d80d6e0925cca98931eb6f7c791a3e5c9a46677b`。
它复核Rust/Cargo 1.98.1、原生及ARM64 GCC 14.2.0、持久ext4、8 GiB容量、
控制/产品提交与tree、docs-only差异、legacy writer、源码/工具和工作树身份。

## 已通过阶段

preflight、双向IPv4 loopback、fmt、architecture、formal-docs、gate-tools、
全workspace/all-target/all-feature严格Clippy及完整测试编译依次退出0。
workspace实际测试使用`cargo test --locked --offline --workspace --all-targets
--all-features -j 2`，没有传递`--test-threads`。

## workspace失败

workspace测试从04:05:02运行至04:18:36 UTC，wall 814.268秒后退出101。
已结束106个harness的可计数前缀合计1,997通过、10失败、47忽略；这不是完整
workspace成绩。唯一失败harness为`cognivium-soak-process`：18通过、10失败，
0忽略，16.28秒。失败分为三类：

- `exact_receipt`、环境allowlist、损坏/短收据等本应得到完成或精确错误的用例，
  均被5秒绝对期限先分类为`WorkerTimeout`；
- inherited descendant、无限stdout和三个pipe liveness用例的执行时间超过测试
  要求的1秒；
- 显式500毫秒deadline用例仍得到正确`WorkerTimeout`，但整个调用超过2秒断言。

本轮冻结二进制
`cognivium_soak_process-7bf4794b4fbd5706`的SHA-256为
`3d185ac78d2af5e00d5b8198dae94611d1f2d315c0afb9b26a8d792441faf3c9`。
0489使用同名同构建目录二进制和默认libtest并发时28/28通过、耗时1.62秒；
0491候选相对0489只改变Java SDK及文档。因此失败不构成Java修复的直接反例，
也不支持修改Rust产品deadline。

启动前111秒联合采样为零，失败后观测到主机I/O PSI full avg10/avg60一度为
72.63/53.88；但0491没有保存workspace执行期的连续PSI，后验样本不能证明
外部负载是唯一根因。后续观察到其他仓库Cargo任务属于更晚时间，也不得倒推
为本轮原因。正确结论是“deadline型失败，环境/并发归因未闭合”。

## 未执行与裁决

fail-fast后未执行ARM64交叉、production构建/制品、五SDK、C ABI、MCP合同、
五SDK daemon E2E、Retention 26项、publication fault、legacy writer、八配置
daemon、MCP E2E和final verify。0490的Java L2及case13/22专项通过仍有效，但
不能与本次前缀拼成完整L3。

本轮`software_l3_pass=false`、`execution_ready=false`；不得放宽期限、改小
矩阵、覆盖失败证据或在同一证据根续跑。下一步按
[ADR-0492](adr/0492-soak-process-deadline-diagnosis.md)在稳定窗口复用冻结二进制
做默认/串行/默认诊断，并逐秒记录联合PSI；只有归因闭合后才设计新候选或新L3。

原始runner stage、source manifest、证据manifest、workspace stdout/stderr的
SHA-256依次为`b086ff6e...9560c`、`b7b97593...1151`、
`eb15c06d...b33f`、`a14ba224...e31`、`2835244e...bf`；launcher stage和
manifest分别为`75a6f9ac...412`、`e8176d1c...b3`。完整值位于结构化摘要。

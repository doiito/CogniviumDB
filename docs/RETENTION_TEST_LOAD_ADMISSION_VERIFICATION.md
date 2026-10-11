# Retention耗盘故障矩阵并发准入验证

- 日期：2026-10-11
- 设计：[ADR-0484](adr/0484-retention-intensive-test-admission.md)
- 基线：`16b4c649e260c9cd4350c75b0e7236220a68f11a`
- 结论：共通FIFO容量2准入及11个Retention矩阵接线通过L1/L2；新完整L3待执行

## 资格与实现

源码修改前复用0482冻结主库程序，SHA-256为
`f3a5c4422aaa2f4be2d3cca8193688af9de4e421a06c129fb32b1ca158cd332e`。唯一runner
SHA-256为`880ca21837acac6958256f0dc21393290dd202ab2c7f306b94110e12ced18f7b`，
13:47:32～13:50:07 UTC在持久ext4完成两组二路并发，预检I/O PSI full avg60
为0.01%。batched Ready/public prepared及native switch/warm WAL四项均退出0，
wall依次40.040、73.046、82.048、59.044秒；第二组开始时full avg60已达19.09%。
这只证明该固定输入的容量2资格，不定义压力阈值或性能SLO。

实现新增`cognivium-testkit::concurrency_gate`：固定容量和等待队列上限、FIFO
ticket、单调期限、RAII归还、快照及闭合错误。0容量/0队列、queue full、timeout、
ticket/counter溢出和mutex poison均失败关闭；panic展开仍通过permit Drop归还。
模块397行，无unsafe。Retention测试父模块固定容量2、最多32等待者和10分钟
等待上限，无环境降级；完整清单的11个外层WAL/process矩阵在第一个fixture前
取得permit，child entry不重复取得。

生产源码/API、默认`DatabaseRuntime`隔离、格式1.3、产品deadline、耐久同步、
矩阵内容、资源帽、libtest默认线程和ignored状态均未改。该组件是测试资源类
调度，不冒充跨进程生产host governor。

## 实际验证

共通gate精确合同6/6及testkit全模块41/41通过。代表性batched Ready process
精确项通过全部33个原子场景，并输出非竞争ticket 0。root/testkit all-target、
all-feature严格Clippy退出0；规定`/base-devp/rust-builder-linux-musl-14.2.0`
ARM64 GCC 14.2.0交叉静态门禁退出0。所有TMPDIR/target和证据均在持久盘。

默认并发Retention L2没有传`--test-threads`，14:04:02～14:09:13 UTC一次运行：

| 清单 | 通过 | 失败 | ignored | filtered | harness/wall |
|---|---:|---:|---:|---:|---:|
| `engine::retention_control::` | 138 | 0 | 7 | 752 | 310.32/311.091 s |

capacity guard最低可用212,824,268,800字节。full avg10/avg60从0.30%/4.06%
升到24.05%/28.74%，但没有期限失败。11条准入记录tickets严格为0～10：前两项
立即进入，其余9项`contended=true`；观测`peak_active=2`、`peak_waiting=9`，
证明真实默认harness发生竞争并按有界资源类完成，不是全局串行或soft skip。

L2 runner、stage journal、stdout、stderr SHA-256分别为
`9f729723f58e38420cd68f9ae56a79ea7d8bf0c7b752eec03300b9600fd4e77d`、
`2dad921221a3e7097e5c7e9268c12eb096d7cf3e1080fddc4e32e7e18a31eabc`、
`2959e12f3f7652a1490c884c66452f74665650d17e1c7d5f12eab78ff797823f`、
`85d8df8caf593222e8162ee2d1206ff48dd2415c52ecdd91eb468fea625a6d51`；
受测11文件manifest SHA-256为
`6a98960e2ca0d37837f1ab8086363dc4e52725e2259d80d88731a41364ca26ee`。

一次非证据清点命令曾漏带固定`CC/CXX`，系统ccache因只读目录在编译阶段失败；
其管道末端的0已判无效，未执行测试、未计结果。随后使用GCC 14.2.0与pipefail
重新清点得到145项，正式runner也固定相同工具链。该失误不被绿色结果覆盖。

## 裁决

`qualification_pass=true`、`gate_contract_pass=true`、`retention_l2_pass=true`。
这使0482的四个Retention期限失败在新test-only调度候选上取得一次默认并发L2
覆盖，但不改变0482原L3失败终态。设备身份夹具修复与本实现已形成新稳定批次，
下一步才允许启动一次新完整软件L3；production、SDK、ABI、MCP、E2E、原生双
架构、物理HDD、性能、安全和长稳仍未由本记录验收，`execution_ready=false`。

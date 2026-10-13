# 可移植固定native GCC根验证

- 日期：2026-10-12
- 实现提交：`dee136ce118bdd8a8154a520ce8e4ae29ee1145d`
- 实现tree：`49354bfbb90681ca322c0366292b509829184e86`
- 状态：工具链根L2及远程真实构建阶段通过；完整软件L3仍未通过

## 实现与边界

`scripts/lib/gates.sh`提供唯一`configure_native_gcc_14_2`入口。它读取可选
`COGNIVIUM_NATIVE_GCC_ROOT`，未设置时保持`/usr/local/gcc-14.2.0`；在任何
Cargo/SDK动作前拒绝非绝对/多行根、缺失或不可执行的gcc/g++、非14.2.0版本、
非x86-64或不一致target，成功后只导出`CC/CXX`。

`check-client-sdk.sh`和`test-retention-control-clients.sh`改为调用共通入口。
ARM64脚本原有`COGNIVIUM_NATIVE_GCC_ROOT`/`COGNIVIUM_RUST_BUILDER_ROOT`合同及
14.2.0/target校验不变。产品Rust、格式、API、deadline、默认线程和资源cap均
未改变；实现差异为140增/3删，所有文件远低于3,000行。

## L1/L2结果

| 门禁 | 结果 | 范围 |
| --- | --- | --- |
| native GCC root专项 | 通过 | 真实默认根、带空格显式根、相对/缺失/版本/target负例 |
| gate-tools | 通过 | 64个Python用例、GCC根shell合同、原生架构与scanner自测 |
| 错误根消费者前置拒绝 | 通过 | SDK脚本以退出2在任何Cargo动作前拒绝相对根 |
| 五语言SDK | 通过 | Rust 69项、Go普通/race、Java合同/TLS、Python 323/1 skip、TS 80/1 skip、可复现离线包 |
| ARM64交叉 | 通过 | 固定`aarch64-linux-musl` GCC 14.2.0，全workspace/all-target/all-feature，4分58秒 |
| fmt/architecture/formal-docs | 通过 | 格式、依赖方向、Rust 1.98.1与正式文档引用 |

五语言SDK首次在受限执行沙箱运行：Rust非网络用例7项通过，6项HTTP合同均在
创建loopback listener时得到`Operation not permitted`，随后退出101，其他语言
未执行。该终态不是产品或工具链反例，也没有被删除；同一提交、同一命令和
jobs=2只增加真实socket权限后完整退出0。

## 远程执行状态

普通账户分层工具包、离线依赖、确定性源码/legacy snapshot和稳定压力runner均已
制作并在五个全新远程ext4根实际执行。根1在bundle checkout、根2在旧自测、根3在
宿主ABI分别fail-fast；对应问题由ADR-0495/0496修复。第四根从源码通过preflight、
219秒严格Clippy和607秒workspace全量构建，随后在ADR-0497文件身份测试合同退出。
第五根再次从源码通过preflight、217秒严格Clippy和622秒workspace全量构建，随后
在ADR-0498 Soak authority尾部测试退出。所有失败根均封存且不续跑或拼接。

第六根因SSH/HUP基础设施中断；第七根通过production后在Java SDK失败；第八根通过
production、全部SDK/ABI/MCP、Retention和publication fault后，在legacy源码身份
门禁失败。各根均保持原终态。第九根完整L3待执行。远程虚拟磁盘不替代原生ARM64、双向互换、物理HDD、
性能/RSS/P99、安全、断电和长稳，`execution_ready=false`。

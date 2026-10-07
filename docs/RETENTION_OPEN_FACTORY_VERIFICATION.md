# Retention 打开工厂与动态装配验证

后续集成：本报告保留原分支受测源码和当时边界；相关实现已随`39ab5add`合入主线，
新组合按[集成记录](INTEGRATION_0390_VERIFICATION.md)独立验收，下面旧成绩不移记。

- 日期：2026-10-07
- 先行设计：ADR-0390 `4611b5ef`，消费准入修订`4fa9b56a`，返回合同补充`baba8e0e`
- 实现：`08d23376`，独立分支`feat/retention-runtime-spi`，尚未合入主线
- 状态：本步软件专项通过；不是完整构建/代际控制生命周期或生产认证

## 1. 实际交付与边界

新增算法中立retention-runtime，独立factory/registry/open模块。最多64个工厂、重复拒绝、
构造后冻结、父池身份绑定和准备内存收费；准备计划拥有私有算法、规范配置摘要、身份、
期限与内存上界，不能Clone。prepare及实际open前均复核可用峰值；实际内存所有权仍由
同一父池reservation承担，不把瞬时probe冒充整个执行期预留。

分页adapter封装真实配置/codec准入、base打开、delta与一次FullArtifact校验；通用层
验证Manifest、返回descriptor/水位/父池/批上限/初始lineage、两类内存估计和完整收据。
Engine的state/open/config不再依赖分页实现，安装句柄为dyn mutable provider，只有
composition选择物理算法。catch-up、提交同步及原失败隔离语义保持不变。

新增逻辑DeltaLimits并在adapter转换为物理限制。没有改变持久格式或golden，没有复制
第二套External Sort、codec或资源池；Cargo.lock只新增本地crate/引用，未升级第三方版本。
架构门禁检查依赖方向及每文件3000行；engine.rs为1457行，新runtime最大文件485行。

## 2. 失败证据与先反例后修复

统一证据根`target/verification/adr-0390.faRAEE/`：

1. `negative.log`：prepare后其他操作占满预算，旧路径仍调用ArtifactStore一次；预期零次，
   实际退出101。消费时新增I/O前峰值复核。旧源码、patch和失败可执行产物摘要保留。
2. `checked.ByaXF2/`：108项组件与严格Clippy通过；Engine18通过/1失败，新增测试codec ID 0
   被合法格式校验拒绝，未到目标断言。夹具改用CODEC_RAW及BUILTIN_CODEC_VERSION，不放宽格式。
3. `returned-negative.LxkVHR/`：返回provider操作峰值129超过冻结128，旧代码错误返回Ok；
   独立反例退出101。修复为一次读取memory_estimate并同时检查retained与operation上界。

返回合同测试逐项注入身份、两层水位、父池、批上限、lineage、常驻/操作内存、full标志和
四类计数漂移。每次失败销毁全部候选收费；合法结果释放准备收费，保留实例收费直到最后
一个Arc销毁。通用层不得再次verify。注入对象不是可查询/持久化的第二个生产算法。

## 3. 最终验证与实际产物

`final.2FSTSA/`，08:36:33～08:38:33 UTC，COMPLETE/TERMINAL exit=0。
受测为`baba8e0e`加待提交实现；链末及提交前复核tracked/untracked源码和实际可执行
产物SHA256不变，随后提交为`08d23376`。日志含Cargo JSON、命令、工具链和持久挂载证明。

| 检查 | 结果 |
|---|---|
| retention-api | 20通过 |
| retention-paged | 80通过 |
| 跨crate逻辑合同 | 2通过 |
| retention-runtime | 9通过，含各返回漂移分支及两个原失败反例 |
| Engine retention | 19通过，4.20秒；真实分页scrub/catch-up/install/reuse、未知provider/codec和预算I/O前拒绝 |
| 严格Clippy | 全workspace/all-target/all-feature通过 |
| 固定GCC ARM64交叉 | 全目标/全特性通过，不是原生ARM64 |
| fmt/架构/正式文档/gate-tools | 通过 |

实际测试可执行产物SHA256：

- API：`6a23ce85c4dafd4e266b6ad2ca877a385b4c72d1e149618cecfc71ab0728b0fb`
- 分页：`8f7dad254c1c27518ff9a7edf1a165233c06887c2623ea6e4d3a4d5bc0aa926c`
- 跨crate：`e44b2f8b1521555ca40b23d7cf9aad19c65fb619f508397f34c517435d847a97`
- runtime：`be4fd7f50ef55d29a119e2276c695cc52887e00ee4c5542e1e0ffc14048e59d4`
- Engine：`47eb1e0a8de61f5034eccd1509ead98efa27e1f253a6db14058326a246fb10cc`

使用Rust1.98.1、GCC14.2.0、既定ARM64 musl链；本工作树独占
`target/build-retention-0389.6njPHW`，TMPDIR/测试均为持久ext4，8 GiB容量线保持。
没有性能采样，不将工厂二分查找或少一次内存估计调用宣传为已实测的端到端优化。

## 4. 仍需完成

build工厂/固定源计划、Ready/Retired候选、verified-prefix token、跨索引/备份共享lease、
公开代际控制、历史预算及HTTP/SDK/MCP仍按ADR-0387推进。未开放不安全的回收入口，
备份commit guard未移除；现有文件句柄不冒充原子回收lease。

本分支完整workspace/production/SDK/ABI/E2E尚未执行；主线`59457c3b`另一源码的软件
整链于08:29:31 UTC通过，不能移记本分支。新真实模型/配对性能、原生双架构、物理HDD、
RSS/P99、安全与长稳仍开放，production-complete.execution_ready保持false。

# ADR-0483：L3失败分层修复与Retention期限诊断

- 日期：2026-10-11；状态：先行设计，尚未实施
- 输入：ADR-0482受测`98faa366`的一次L3终态101
- 原则：确定性夹具修复与I/O期限诊断分开，不重跑同候选碰绿

## 问题分层

0482的五个失败不是一个可整体归因的问题。设备registry用例违反公开身份
上限，是确定性test-only夹具缺陷；修复不能改变生产`DeviceIdentity`的128字节
边界、registry容量或错误类型。四个Retention失败发生在同一默认并发主库
harness，分别为pause marker超时及三个原期限I/O失败；失败后系统压力高只
提供相关性，不能据此修改deadline、串行化正式L3或豁免失败。

## A：有界设备身份夹具修复

只修改`src/device_io.rs`的测试专用`PathResolver`：执行原metadata admission
后，从tempdir的单个UTF-8 basename构造短、非空、不同的`DeviceIdentity`，
拒绝缺basename/非UTF-8，而不是对完整路径截断或放宽生产校验。用例继续证明
容量为1的实例registry接受第一个设备、拒绝第二个设备且暴露`max_devices=1`；
另断言两个解析身份不同，避免短化后把容量拒绝伪造成同设备复用。

L1先在当前长worktree运行原失败精确用例；再运行device_io测试模块和root
严格Clippy。该改动只影响测试夹具，不使0482中其余生产/客户端旧证据失效，
也不触发workspace/production重型链。

## B：冻结程序隔离诊断

在任何源码修改前，等待`/proc/pressure/io full avg60 <= 5%`，复用0482实际
all-feature主库程序（SHA-256
`f3a5c4422aaa2f4be2d3cca8193688af9de4e421a06c129fb32b1ca158cd332e`）将四个
Retention失败各以`--exact --nocapture`隔离执行一次。每项使用全新持久目录、
绝对`TMPDIR`和capacity guard，记录前后PSI、wall、退出码及输出SHA；不得
重新编译、改变默认测试线程参数、产品deadline、pause期限、矩阵长度、策略
或资源帽。

隔离通过只说明未在低压单项复现，不能关闭0482默认并发失败或历史慢尾；隔离
失败则保留第一个真实终态并进入相应阶段归因。四项无论结果如何都只运行一次，
不挑绿。诊断完成前不修改Retention生产实现。

## 后续决策

若失败稳定复现，下一ADR必须以确定性反例和阶段收据设计生产修复；不得直接
增加超时。若只在组合高压失败，先分析各测试的设备工作、跨实例协调与完整
默认并发契约，判断应优化生产I/O、增加host级治理，还是让测试以显式可审计
资源前置条件失败关闭；不能用`#[ignore]`、全局串行锁或软skip冒充解决。

夹具修复和诊断收敛后，先执行受影响L2。只有新的稳定候选且四项默认并发
合同得到真实覆盖，才设计并启动新的完整L3；0482后续未执行阶段不能直接续接。
物理HDD、原生双架构、性能/RSS/P99、安全和长稳仍为独立N门禁，
`execution_ready=false`。

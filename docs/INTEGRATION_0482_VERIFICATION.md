# Retention耐久优化稳定批次L3验证

- 日期：2026-10-11
- 设计：[ADR-0482](adr/0482-retention-durability-stable-batch-l3.md)
- 受测提交：`98faa366a2a6b6a14641139d9d39b4620096166e`
- 结论：一次L3在workspace实际执行阶段失败；软件集成未通过，后续阶段未执行

## 冻结身份与执行

唯一证据根为`target/verification/integration-0482/software.sS9MF8lC`；runner
SHA-256为
`07a98293095b5c6b93456cf9f3b68ada656df876e7d4390b07eb46943e68f406`。
源码tree为`74aabd177c90fa608e7c18f12b9a67e012410d9c`，阶段前后工作树守卫均通过。
工具链是Rust/Cargo 1.98.1、`/usr/local/gcc-14.2.0`和规定ARM64 GCC 14.2.0；
证据/TMPDIR位于`/dev/sdd1` ext4，不使用`/tmp`。

12:49:57 UTC启动。preflight、fmt、architecture、formal-docs、gate-tools、全
workspace/all-target/all-feature严格Clippy及测试程序编译均退出0。workspace
实际执行从13:00:27到13:25:23 UTC，以101结束；capacity guard记录阶段wall
1496.423秒、最低可用219,957,960,704字节，不是容量拒绝。

130个已结束harness结果累计3,314通过、5失败、121忽略；这只是失败前缀，
不是完整workspace通过数。主库lib结果为850通过、5失败、42忽略，用时
546.41秒。ARM64交叉、production、五语言SDK、C ABI、MCP、26项Retention
控制客户端、publication/legacy、SDK/八配置daemon/MCP E2E和final verify均
按fail-fast设计未执行，不能继承旧提交成绩。

## 五个失败

`device_io::tests::registry_capacity_is_exposed_without_an_implicit_global`在
`src/device_io.rs:422`失败。测试专用`PathResolver`把完整临时目录显示路径
直接传给最大128字节的`DeviceIdentity`；当前长worktree路径正确触发
`INVALID_DEVICE_IDENTITY`。这是确定性夹具缺陷，不是生产校验错误；不能通过
放宽身份上限修复。

其余四项是Retention并发故障矩阵：

- batched Ready进程矩阵完成31个观察后，下一pause marker等待返回`TimedOut`；
- public prepared切换完成28个观察后，fixture build返回
  `IO_OPERATION_DEADLINE`；
- native切换完成25个观察后，fixture build返回同一期限错误；
- warm WAL矩阵完成29个观察后，fixture activation返回同一期限错误。

它们使用原30秒操作期限或既有pause等待，没有被runner缩短。运行前
`I/O PSI full avg60=2.55%`，失败后短时观察曾升至33.27%；这说明共享Virtual
Disk存在强干扰，但不是充分根因证明，不能把四项标为环境豁免或以隔离通过
冲销本次失败。

固定all-feature主库测试程序为`cogniviumdb-ba23da3bdb8ac24c`，大小
573,556,976字节，SHA-256为
`f3a5c4422aaa2f4be2d3cca8193688af9de4e421a06c129fb32b1ca158cd332e`。
下一诊断只允许在压力前置条件恢复后以这个程序各运行失败项一次，不重编译、
不重跑整链、不改期限/并发/样本/帽。

## 证据与裁决

原stdout、stderr、stage journal的SHA-256分别为
`cc2d434f9aa721a859c8f924af54d59dcffbdb533c344697929b4277d4f080a2`、
`eb261b6e64cbe06c7fa91de19c8ea49b0b55a0db2e973fb620651280460378e1`、
`23e7040cf7ea803fcfed4c5fdbef0d98781e25fd184e4ea74dbd3a831d227994`。
提交内的结构化摘要见
[integration-0482-failure.json](evidence/integration-0482-failure.json)。

本轮没有自动重跑、没有删除现场，也没有把3,314项前缀通过拼成L3通过。
`software_l3_pass=false`、`execution_ready=false`；默认仍为Durable。修复与
诊断先按[ADR-0483](adr/0483-l3-failure-separation-and-diagnosis.md)推进，形成
新稳定候选前不得续跑本L3的后续阶段。

后续0483诊断已完成：四项Retention失败使用本记录冻结程序各隔离一次均通过，
设备身份test-only夹具也已完成精确与模块回归；详见
[验证记录](L3_FAILURE_DIAGNOSIS_0483_VERIFICATION.md)。这些结果不改变本页L3
失败终态，也不授权续接未执行阶段。

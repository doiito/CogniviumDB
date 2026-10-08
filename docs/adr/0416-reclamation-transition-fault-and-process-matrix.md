# ADR-0416：绑定回收的真实目录转换故障与进程矩阵

- 日期：2026-10-08
- 状态：Accepted / 本有限矩阵及模块验证通过；全局债务和完整生产认证仍开放
- 基线：retention-runtime-spi 1acf1d71；继承ADR-0412/0414/0415
- 功能边界：真实整批回收的异常释放、逻辑耐久及物理收据；不替代全局债务恢复

## 计划与模块

先提交本设计，再新增LocalArtifactStore独立reclamation_faults模块，并在实际
claim和目录转换边界接线；复用testkit的FaultController与有界ChildGuard。
Root既有artifact_reclamation/tests下分离夹具、故障及进程测试，不扩大Engine
单文件；保持全部源文件3000行以内，不新增默认运行时依赖或控制面。

Local新增可选fault-injection feature及optional testkit依赖，Root同名feature
转发；字段、类型、访问器及调用均用cfg(test或feature)编译门控。普通库构建
没有故障控制器字段、锁、分支或环境变量开关。实际生产SPI保持不变。

## 边界及事实

| 点 | 已发生的真实操作 | 注入的含义 |
|---|---|---|
| ClaimBound | 已持真实exclusive、完整读取并核对规范Manifest身份 | WAL前返回错误、unwind、退出或停顿 |
| BeforeRename | exclusive复核、原预算inventory及rename metadata准入 | 在no-replace rename syscall之前返回错误 |
| Renamed | 实际no-replace rename已经成功 | 已移动但父目录尚未完成同步 |
| BeforeGenerationsSync | generations父目录同步metadata已准入 | 在该次目录open/sync syscall之前返回错误 |
| GenerationsSynced | generations父目录真实sync成功 | quarantine父目录尚未完成同步 |
| BeforeQuarantineSync | quarantine父目录同步metadata已准入 | 在该次目录open/sync syscall之前返回错误 |
| QuarantineSynced | 两个父目录都真实sync成功 | 成功收据返回之前退出或错误 |

before点置于实际governed metadata闭包中，故障计量经过原scheduler和账户，
不凭空代替准入。after点只有真实操作成功才触发；不把hook自身模拟错误称为
真实磁盘断电、硬件EIO或ENOSPC。共通隔离路径覆盖普通/prepaid/bound调用。
同步小助手只接收调用前回调，保持无feature的原同步与绝对deadline行为。

## 必须保持的合同

ClaimBound第1/2项失败：WAL/Storage/head、Catalog、audit/outbox、幂等及
真实文件字节均不变；所有先前claim及原父内存释放；同key释放后可重试。
Error不得poison锁；unwind可能poison原commit gate，须Drop/reopen再继续。

所有quarantine点均在真实WAL/apply之后：逻辑head及Catalog Reclaimed必须
保留，不伪报回滚或free space。Error返回逻辑成功，仅已取得成功收据的成员
累计隔离数量/bytes；故障成员记一次pending，即使已移动甚至双sync完成。
本轮fresh集合不能立即二次协调来掩盖pending。原地和quarantine并集的每项
Manifest/payload字节与原始制品完全一致，无丢失、重复或错误generation。
unwind/exit/TERM/KILL后所有独占FD均释放；原数据库恢复和真实绑定仍可验证。
Index公共API另验证精确响应/指标、幂等及Active保护；保留原grace。

## 有限验证矩阵与证据

- generic Failed：7边界×2成员×Error/Panic，共28场；直接验证内部物理report、
  原状态/磁盘、内存释放、耐久重开。真实Manifest夹具不冒充健康分页运行时。
- 真实持久Index公共API：7边界×2成员×Error，共14场，验证多代收据/指标与
  Active不动；后续真实reopen/replay沿用原协调路径，不声称有界债务已完成。
- 独立子进程执行generic Failed：7边界×2成员×Exit/TERM/KILL，共42场。
  pause marker须原子发布且位于DB之外；由父验证仍存活后只signal owned PID，
  检查退出码86或真实signal15/9。pre-WAL原提交不变，post-WAL真实提交恢复。
- 独立读者source pin第二项：正常释放/exit/TERM/KILL共4场；读者不打开DB
  writer，保留逃逸source，父完整generic批次必须拒绝；最后释放后同key成功。

共88场，测试函数数与场景数分别记录。唯一ignored child harness仅由父显式
--ignored --exact调用，不把ignored计作通过。子进程与marker等待复用30秒
测试夹具期限，不改变任何产品deadline、配额或默认并发。

## 分层回归与未关闭范围

L0文档/格式；L1先执行新场景、既有真实失败反例。形成稳定单元后一次L2：
LocalArtifactStore完整模块（保留现有process tests）、Engine generic batch、
Retention terminal/runtime及Index reclamation直接消费者；Root和Local严格
检查default/all-feature，固定原ARM64 cross验证新增feature。本轮不为中间
修正启动workspace/production/全SDK/E2E。稳定主线集成批次仍需一次L3。

保留每个失败、确切源码/程序/输入/环境及终态；不拼接不同候选为完整验收。
持久ext4 Virtual Disk仅为逻辑/进程功能证据，不是物理HDD或断电认证。
全局隔离债务有界遍历、已移动未同步债务的耐久恢复/指标、Retention全局协调、
历史选择预算、Ready收养/恢复、公开Retention API/SDK/MCP及完整L3/N仍开放。
若本矩阵暴露违约，先保存真实反例，再以独立细化设计修复，不降低断言。

## 默认特性严格检查的补充设计

7fdb574a已完成84场新矩阵的5项、既有终态/真实Retired20项和Local模块107项/
4忽略、all-feature strict；随后default all-target strict真实失败：既有soak
test consumers对无feature的unit WorkerFaultRuntime调用Default，触发两处
default_constructed_unit_structs。cross尚未执行，不能把该链记作全部通过。

只把该无feature类型改成空字段struct，并将原from_args构造写成Self {}；
保持零大小、没有控制器/故障branch/环境开关、不引入新抽象或屏蔽lint。
补充默认分支零大小及空hook行为单元测试，再运行受影响soak target strict/
默认构建和两个直接test consumers。此改动不修改Root library、回收生产输入
或矩阵夹具，先前实际库测试继续绑定7fdb574a，不重复全部矩阵/Local模块。
之后补齐default strict和原cross，再登记各阶段证据，不拼成新HEAD完整L3。

实际9b937963首轮保留1通过/5失败/1忽略，读者4场通过；7fdb574a只修正
Failed3与另一Index成员oracle，失败5项的84场、20项消费者及Local107项/
4忽略、all-feature strict通过，但default strict失败保留。9783c573补缺后
default strict、默认soak3项及原cross于14:11:47 UTC通过；详见
[实际矩阵验证](../RECLAMATION_TRANSITION_MATRIX_VERIFICATION.md)。

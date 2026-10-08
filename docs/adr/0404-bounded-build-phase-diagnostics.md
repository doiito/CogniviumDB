# ADR-0404：有界构建阶段诊断，不改变实际资源合同

- 日期：2026-10-08
- 状态：Implemented / 共通与实际账本8项通过，首轮严格Clippy失败，尚未验收或合入
- 基线：90a00e33；ADR-0403两轮默认Retention期限失败尚未关闭

## 1. 证据与目标

两轮相同实际程序的默认Retention回归均32通过/1失败，原Active夹具在最终
publish_and_open触发期限拒绝；同程序定向通过不证明默认并发或性能通过。
主线ff9cc1b8完整链在独立target运行，不包含ADR-0403，不能更改其冻结源码。
本轮首先提供可复用阶段诊断及实际账本观察，再决定优化；不能预先归因于负载。

## 2. 模块设计

testkit新增无业务依赖的PhaseTimeline<S: Copy, const N: usize>，固定栈数组保存
静态阶段名、单调累计耗时、快照采集耗时及调用方提供的Copy快照。不读文件、
不启动线程、不分配增长容器、不输出、不依赖Engine或具体资源实现。容量耗尽
必须在调用快照闭包之前返回明确错误，已有条目不变；观察本身不得调用被测操作。

Engine测试新增独立build_diagnostics模块，最多8条，按实际size_of从原512 MiB
build_memory预约固定空间，含预约token的总对象不超过4 KiB。没有新内存池或
独立工作/I/O额度；诊断失败不替换原被测返回值。快照借用实际DeviceIoScopedOperation、
原source_work及已创建的verification账本；各不可用观察保留None，不伪造零。
保存原Deadline.remaining、原父MemoryUsage及原资源余量；不调用Database.metrics、
不读/proc、不另做metadata，不seal或修改任何被观察账户。

阶段为初始、capture、profile、耗尽源capture/profile、耗尽publish、正常publish、
最终FullArtifact verify。每个操作原结果返回后才记录观察，错误也记录后原样返回，
再由原unwrap/assert失败。正常结束或展开时才输出已经完成的固定记录；Drop输出
忽略写失败，不能在展开时二次panic。没有阶段内输出，最后释放真实预约。
未创建的verification只显示None，不改变其原创建顺序以获得早期观察。

## 3. 不可改变的边界

原10秒绝对期限、512 MiB父内存、实际I/O限额、构建/排序四表、原预算耗尽反例、
FullArtifact校验及默认测试并发均不变；不重置deadline、不跳过负路径、不使用
假制品/假Active。观察开销包含在原10秒内，不从成绩扣除。快照只表明真实账本
边界，不能由墙钟和字节数推断物理HDD或fsync原因。计时原点在诊断创建时，实际
期限剩余是权威剩余时间，不能把完整用例耗时或记录原点冒充原期限开始。

## 4. 验证顺序

1. 共通记录器容量0/边界、满容量不调用闭包、快照正确且固定布局；可注入单调
   时刻检查累计/采集计时，不依赖sleep或时间阈值碰运气。
2. Engine真实账本：预约拒绝/释放、观察不消费或seal、实际余量变化/失败None；
   被测成功/错误原样传递，输出阶段不读账本。新增模块均小于3000行。
3. production profile显式30对CPU消融记录无观察/有观察差值、P50/P95与实际每次
   工作，不设置未测先定的加速目标，不称端到端性能认证。
4. 原失败用例与默认Retention原并发分别重验，保留所有终态；再资源/内存/组件、
   全workspace严格Clippy、原ARM64交叉与静态/工具门禁。主线完整链独立记录。

Rust1.98.1、GCC14.2.0及原musl链、jobs2、独占target、持久ext4 TMPDIR和8 GiB
保护不变。默认失败或诊断通过不能关闭公开生命周期、shared lease、Ready恢复/
历史预算/verified-prefix、有界隔离树及原生双架构、物理HDD、真实模型/质量/RSS/
P99、故障、安全与24h/7d/30d长稳；全产品execution_ready=false。

## 5. 首轮实际结果（不改写失败）

checked.6ylJIG2X冻结设计9dfd5d33加实际实现patch/新文件归档；静态及实际Engine/
testkit编译通过。共通4项、实际账本4项通过；CPU专项明确ignored，未记性能通过。
全workspace严格Clippy于07:25:19 UTC阶段及runner退出101：新CPU夹具使用
assert!(!cfg!(debug_assertions))触发assertions_on_constants。原期限定向/默认
Retention、交叉和工具门禁尚未执行。实际源码/程序SHA均在终态复核通过；下一轮
只把production-only检查恢复为既有if cfg!(debug_assertions) panic写法，不删除
该检查或放宽任何产品期限/预算，再独立冻结重验，原失败目录完整保留。

修正d579c912已提交并推送。rechecked.BhY2Ig2W在提交尚未完成时捕获b00ef04b，
fmt后发现HEAD已经变化，07:28:25 UTC主动退出1；未执行编译/测试/严格或后续
门禁，不是产品回归失败，也不能作有效冻结验证。记录完整保留；下一轮必须先
确认提交命令终态且worktree干净，再启动独立runner，不在冻结期提交文档或源码。

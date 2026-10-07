# 逐成员治理与owner-last清理恢复验证

- 日期：2026-10-08（Asia/Shanghai；日志UTC）
- 先行设计：ADR-0398 40ecf359；摘要与有效额度36e225f7，切点/计数边界e3746f13
- 实现：ee4ed7a1，feat/retention-runtime-spi；本次专项时尚未合入主线
- 状态：428项专项、全workspace严格Clippy、固定ARM64交叉及静态/工具门禁通过

## 交付与所有权

resource-governor新增独立directory_cleanup，复用64项GovernedDirectory；完整普通文件/
成员上限验证在删除前，逐个unlink申请metadata额度，禁止递归fallback。普通成员删除
先sync子目录，再删除排序owner并再次sync，最后rmdir和sync父目录；不存在的精确候选
仍同步父目录以修复上次rmdir之后的失败。空/根/无父路径、非法marker、NUL、链接和
嵌套类型拒绝；domain名称、UUID/CRC和namespace独占仍由两个消费者负责。

external-sort启动、创建失败和Drop均接通共通逻辑，owner.cgm最后删除；全部workspace
验证后才开始mutation。root即使已无候选也sync。遥测在实际DirectoryRemoved事件计数，
后续父sync拒绝不漏记已完成删除。artifact startup及OwnedStaging Drop同样逐成员治理；
正式generation、quarantine和layout marker不成为候选。

common::MemoryReservation新增split_off，实际祖先token同时拆分，used/peak不变，
无退费重申请窗口。SortPlan计入清理峰值，完整main一次准入后拆为workspace预付池；
pipeline转换清理赞助者，保证失败释放、源/目标重叠及最后共享输出释放。artifact创建
前预留清理池；无父余量Drop仍能使用已付额度，耗尽原I/O预算时保留债务供新账本重试。
没有提高生产默认内存、请求期限或I/O上限；收费为所有权估算，不等于RSS。

## 专项覆盖和真实进程

共通覆盖0/1/64/65/130成员、owner最后删除/同步事件序列、每成员metadata耗尽、
新账本重试/旧收据不变、成员/marker/rmdir回调错误和panic、类型/超限零删除、低内存
与非法policy零I/O。三个split测试证明祖先守恒、零/全额/过量不变及预付赞助者最后释放。
实际Sort输出/共享iterator/pipeline保持原父cap与释放断言；增加父sync拒绝下已rmdir
仍记一次移除，staging无父余量Drop及真实Retention预算/期限恢复组合回归。

排序Error/panic矩阵覆盖13个既有SORT和10个RECONCILE边界共46个场景，独立exit23个；
130个有效scratch成员在清理首个/第65个/末个以及owner、rmdir和sync边界执行28个
SIGTERM/SIGKILL场景。fixture复制实际run字节来构造大量可丢弃成员；清理只验证其
namespace，不将复制的内容说成额外业务排序结果。恢复后重新执行真实排序。

artifact六类成员/目录边界按同样首/中/末occurrence覆盖20个Error/panic场景和30个
exit/SIGTERM/SIGKILL场景；重开实际store并验证已发布哨兵manifest与payload。三个
矩阵合计81个独立进程场景（含既有SORT发布边界），其中68个发生在实际清理边界。
暂停标记放在受测namespace外，用已有FaultController及共通ChildGuard/有界等待/信号
发送后wait回收；不把信号模拟成返回错误。无损坏夹具、删除未知文件或重置旧账本。

## 原失败与受测绑定

target/verification下原始目录均保留命令、stage终态、源码摘要、tracked patch、实际
Cargo JSON和二进制摘要；final另保存untracked源码归档以复现提交前新模块。

| 证据 | 结果 |
|---|---|
| adr-0398-initial.vWzv4rxi/bootstrap-failure.txt | 首次编译E0583：集成测试子模块路径错误，工具session80883退出101；该尝试无完整源码快照，不算验收。显式path修复 |
| adr-0398-initial.vWzv4rxi | 编译通过；common72项通过，external-sort31通过/两个旧文件golden失败，23:11:13 UTC退出101，后续未运行 |
| adr-0398-checked.1PyxJ1IC | 两个新摘要和独立旧摘要证明、排序故障矩阵均通过；artifact70通过/旧M-2预算夹具一项失败（目录已全部删完），23:16:20 UTC退出101；保持剩余一项目录断言并按先行设计调整切点 |
| adr-0398-final.FeJ8x1Xc | 所有阶段通过，23:36:57 UTC COMPLETE / TERMINAL exit=0；提交前完整源码与全部实际组件/Engine产物摘要复核通过 |

最终受测e3746f13加工作区实现，提交为ee4ed7a1。379项组件：common72，external-sort
34+3故障+2 codec+1进程，artifact71，resource-governor67，retention-paged105+2跨crate，
testkit22。另有Engine retention27项（5.76秒）和资源治理22项（2.51秒），合计428项
专项，不是完整workspace测试。显式忽略的性能测试不计通过。

清理峰值改变SortPlan身份，两个新文件golden分别为
cea211a826128907877960882537e7704e8f1e663011e4aa7bc82d9d198681ea和
3889125223a5a06b7569f2e990106f48441fb82482753f842a68a673000ab558。
独立测试只把header plan摘要及其CRC还原到旧峰值，即重现原完整文件golden；因此
body/footer/framing保持原字节。旧golden没有删除，未新增生产兼容读取。
发布readback压力计算包括清理预付款，读回有效剩余仍为原VERIFY阈值减一。

Rust1.98.1、GCC14.2.0、原ARM64 musl链、独占target、持久ext4/TMPDIR、jobs2及8 GiB
容量保护不变。六个新模块最长322行；其他源码继续3000行硬门禁。

## 下一步和未关闭门禁

按主线先行INTEGRATION_0399_VERIFICATION合入ADR-0396～0398，再做完整workspace、
production、五SDK/C ABI/MCP及全部E2E；本专项不移记为新主线组合通过。
公开控制强制预算、Ready/Retired opener、Ready前孤儿、Catalog历史父预算、共享lease、
投影/排序CPU仍须实施。双原生/互换、物理HDD/断电、真实模型质量/RSS/P99、配对性能、
安全与24h/7d/30d长稳独立未关闭，完整生产目标不变，execution_ready=false。

# ADR-0419：Engine全局制品债务协调与原预算窗口

- 日期：2026-10-09
- 状态：Engine接线及专项/直接消费者/原cross已验证；bounded purge与L3/N继续开放
- 基线：2fc3871a；承接0417/0418，完整生产目标不变

实际失败、修复、两个配置及终态见[全局债务验证](../ENGINE_GLOBAL_ARTIFACT_DEBT_VERIFICATION.md)。

## 范围、计划与模块

1. artifact_debt模块独立于Index算法与Retention运行时，拆为page、coordinator、
   Engine wiring及测试。复用实际Catalog visitor和ArtifactStore recovery SPI。
2. CatalogState的两个Catalog改为Arc owner，不改变持久wire/格式。锁内捕获
   固定durable head和owner，锁外选小页，再锁外物理I/O；不再复制历史Record。
3. 可写启动执行一个全局窗口并保留两个续页；现有maintenance入口即使没有
   rebuild任务也执行下一窗口。无需新线程；重启重新扫描现有耐久Catalog。
4. 历史Index请求使用至多一个有费用的scoped游标槽，不建无限per-index map。
   切换id/排除commit重置该槽，固定head直到扫完；全局游标独立确保公平。
5. 真正消费者、故障、双配置、原cross验收后继续bounded quarantine purge，
   公开控制面/历史常驻预算等原未关闭项目；本功能不替代全产品验收。

## 原预算、费用与公平性

全局每轮Index/Retention各128 examined，合计256；一次选完两个页，才开启
一个namespace双sync会话。原ResourceBudget同时支付examined和physical
attempt（上限512），I/O最多256*(MAX_MANIFEST_BYTES+1)，同一绝对期限，
不在visitor、每个成员或每个域补充预算。scoped最多256 examined/256 attempt。
物理域处理顺序逐轮交替，防止第一个域耗尽期限后另一个域持续饥饿。

页集合懒分配：首个实际匹配前预付固定Vec容量；每个key/digest字符串在
clone前按实际有界长度支付同一个Store原load memory父池。持有字段先Drop、
费用最后Drop；没有匹配不分配Vec。游标沿用0418自己的父费用；协调器控制
字段内联在Database，无新增heap，不伪造额外费用。scoped槽的id及其控制
费用随实际owner保留，扫完即释放。无heap的固定Catalog Arc owner借用共享。

所有扫描以耐久Reclaimed+原digest为准，不把Failed/Retired直接当债务。
新产生较早键及upper后的键在下一轮覆盖；0 matched页仍前进。选页错误不
发布进度；begin屏障失败保留原游标、整个选页报告pending、零新receipt。
会话成功后逐项失败也推进页，下个完整扫描周期重试；不建立无界重试队列。
物理panic不提交新进度，重试仍需真实双sync；Absent不报告新bytes。

## 只读、期限、指标及门禁

只读启动不得只检查第一页就Ready。按Catalog固定O(1)计数计算一次累计
候选预算，有限页扫描直到两个固定upper完成；仍用原启动绝对期限，不按页
续期。增加budgeted presence SPI，默认unsupported；Local用原父费与原
deadline治理metadata，不走写会话、不sync、不读payload。存在Reclaimed
原位制品严格拒绝，未完成检查不能进入Ready；不会新建磁盘债务sidecar。

过期/候选/费用不足的选择窗口返回明确错误、无物理I/O，不再用全历史clone
事先计算pending。这是更严格的拒绝：未知未选债务不能虚报精确数量。
既有physical_pending_total只记实际尝试失败，不是当前唯一债务gauge；
未选续页不能假称pending=0代表全局清零。新增控制状态显式区分扫描完成。

maintenance先用原commit admission检查健康/只读，随后释放commit/State/
Catalog锁执行债务FS；不更改index rebuild attempted字段原语义。协调器
try-lock忙返回retryable，不与commit锁反向等待。公共历史回收仍使用原
fresh excluded_commit，防止同次fresh重试/重复统计，不改变WAL提交合同。

L1：实际页与原父费、共享candidate/I/O守恒、跨页/持续追加/早键新债务、
两个域公平、无匹配无屏障、busy/错误/panic重试、只读完整检查与零写、
锁外FS下writer进展。真实公共WAL/Storage提交构造Failed/Retired/Index债务。
L2：原恢复屏障、startup/请求/维护/Retention直接消费者，默认与all-feature
两个真实程序，以及strict与原ARM64 cross。不重复无关88场、全workspace/
production/全SDK/E2E；稳定集成批次再L3。结构有界不冒充HDD/性能认证。

## 首轮反例与夹具修正设计

9b8aac3f编译因新增夹具缺IndexWatermark导入失败；ab28e8d1修正后真实
Failed背景重试/只读拒绝/启动补偿/双sync失败与真实暂停子进程writer提交
4项通过，原子进程harness忽略。五项逻辑页夹具均在Store启动准入处失败，
尚未进入窗口：64/256KiB不足以支付已有启动清理，不能据此评价窗口费用。
修正沿用真实16MiB启动账户，完成启动后在同池保留压力，窗口仍只有原
64/256KiB可用；峰值扣除同一长期压力基数，所有游标/页费用仍扣原父池。
这不改变任何产品cap或跳过启动清理。原失败保留，只重测五项修正夹具并
补后续未执行的消费者/strict；不重复已通过四项真实场景。

## 后台线程unwind后的协调器所有权

8d6cbf5f的五页/原屏障5、启动请求维护22、Retention12、制品内存和strict/
静态门禁通过。原Retired并发超时根因未关闭，不移记为已修复。
代码审查发现try_lock把Poisoned与WouldBlock合并为busy，worker在实际rename
之后panic会永久失去同实例续跑能力。先提交真实Renamed panic反例：保持
WAL/Storage head=8，原位与quarantine联合集合完整；要求下一轮双sync后
Absent，不计重复bytes、不改逻辑，不通过清除测试锁来掩盖问题。

修复只作用于私有债务协调锁：WouldBlock仍立即retryable；Poisoned取回已
独占guard，再清除poison。协调器没有生命周期/提交权限，head/filter和
轮次只是扫描策略，两个新cursor在整次consume返回后才提升，panic保留旧
cursor。临时页/FD/费用由真实unwind释放，重试仍通过原namespace双sync。
因此不丢掉游标、不重建预算、不清除WAL/Storage/commit锁的任何健康fence。
L1真实反例；L2只补受影响runtime与两个实际维护/回收消费者及补缺default/
strict/cross。不因该锁修正重复未受影响12项Retired构建、全88场或全产品。

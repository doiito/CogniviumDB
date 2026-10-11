# ADR-0470：持久化构建publish-open同步等待归因

- 日期：2026-10-11；状态：测试侧归因已实施执行，隔离未复现，原并发失败仍开放
- 基线ff4a0d0e；承接0469新失败，不关闭0468或历史paged失败

## 目标与范围

0469一次原默认并发组合中，原runtime持久化构建在publish-open阶段超过
原10秒并返回PAGED_RETENTION_BUILD_CLEANUP。已有phase精确给出11.823680301秒
及实际工作，但没有绝对时间，无法与同步等待关联。先补必要观测，再执行
该精确失败一次的有界同步诊断；不重复全196组合碰绿灯。

本单元仅cfg(test)观测和独立诊断工具，不修改生产代码、原deadline/并发/
资源帽、fixture输入、同步/恢复/封印或所有断言。隔离通过不等于原并发
根因关闭；没有等待证据前不改错误映射、删除同步、补额度或自动重试。

## 模块与细节设计

扩展已有BuildDiagnostics的固定八槽快照，仅显式环境开关为1时记录
SystemTime绝对纳秒。原PhaseTimeline的Instant elapsed/capture和所有
账户快照保持；墙钟仅关联strace，不参与期限/资源决策。不可用时间显式
None，不伪造原点。开关关闭时保持原文本输出，不进行SystemTime读取。
固定尺寸仍小于4096且由原父预算实际计费，不新增产品observer或clock。

开启时Drop在原owned snapshot输出旁增加闭合JSON phase事件：phase、
unix_ns、elapsed_ns、capture_ns（大整数以十进制字符串精确保留）。不输出
错误message/凭据/环境值/任意payload。唯一精确测试在原deadline建立前
输出一条受开关控制的attempt identity（PID和原私有root，路径最多4096
UTF-8字节、JSON转义）；只是关联身份，不提前执行build或改变fixture。
原root仅进入私有证据，不进入正式报告/公共日志。缺失身份或不可用时间
导致诊断拒绝，不能改算产品成功。开关不在production编译。

scripts/lib新增小型build sync关联器，复用retention_deadline_trace.py的
严格parse_sync、bounded_text及文件分类，不复制unfinished/resumed状态机。
要求恰好一个attempt、完整唯一phase、精确十进制计时、原始root边界和
单线程同步区间；拒绝缺失/重复/非单调/墙钟漂移、未知字段、跨root混入。
按exhausted-publish→publish-open两真实owned mark截取同步重叠，报告
分项calls/累计/最大/错误及未被sync覆盖的间隙，后者不称CPU时间。边界
capture开销和时钟差异明确保留，不假装无扰动性能。工具输入沿64MiB帽。

## 验证计划与证据失效

先提交设计。L1：时间字段/None/开关/固定父费/原错误和账户不变合同，
关联器正常/unfinished复用/边界/兄弟root/重复/时钟漂移/缺失/跨线程反例；
只编译受影响Engine harness和跑diagnostics局部，不启动全部Retention。
收敛后root strict/default、原cross/static一次；工具Python unittest。

冻结HEAD/source/runner，复用成功Cargo JSON选择真实Engine程序并归档。
精确新失败仅执行一次，strace仅子树fsync/fdatasync、绝对时间/fd路径/耗时，
不跟踪内容/环境/其他进程；原10秒和所有原assert保持，不改变默认线程数。
工具权限错误单列，审批后只续未执行产品步骤；观察超时只等同一实际handle。
前后PSI、工具/源/runner/程序摘要和原终态保存，不因隔离成功再跑全组合。

生产diff必须为空，0468普通daemon/MCP、HTTP/四E2E和其他SDK结果可复用；
不构建无关产品或workspace/production/全SDK/23进程矩阵。性能/长期/双
原生/真实HDD等全部N仍待专门认证，strace或Virtual Disk不代替这些门禁。
原Rust1.98.1/GCC14.2.0/ARM cross、jobs2/incremental0、ext4/8GiB保护不变，
不专门清盘或上云。若复现并定位真实优化点，另行先设计生产修复及确定性
反例，并按耐久/共享账本影响升级恢复和直接消费者L2。execution_ready=false。

## 实际结果

先行设计ce3f3975，受测a9049f05。23不同合同通过（10新/13相关）：
diagnostics8、工具14、原精确用例1；ignored1/编译871不计，未重复全
Retention组合。strict/default/原ARM cross/静态门禁通过；生产差异为空。

首同步runner因沙箱禁止ptrace于02:29:04 UTC终态1，产品未执行。获准后
使用独立目录，只续精确用例及关联，handle53537于02:34:44 UTC终态0。
本次harness3.21秒通过，原10秒、所有账户/安装/复用/恢复断言未变。
8个真实阶段与197次同步完整解析；publish-open两标记之间约169.56毫秒，
13次同步重叠140.553毫秒，未归因间隙29.002699毫秒。实际为8个data/tree、
Manifest和4次目录同步；全trace最大56.892毫秒，不是原失败时的最大等待。

原0469并发11.82秒失败未复现，不能关闭根因或据此修改同步/错误映射。
本次PSI avg10从0/0至4.21/4.21，与先前并发条件不同；共享环境差异不是
因果证明。没有重复同候选组合挑绿、专门清盘/上云或宣称性能改善。
完整身份/失败保留/成本与下一动作见[验证记录](../RETENTION_PUBLISH_SYNC_DIAGNOSTIC.md)。

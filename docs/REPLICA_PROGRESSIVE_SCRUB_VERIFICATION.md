# 副本Generation渐进Scrub验证记录

## 已实现边界

- `integrity-tree`提供精确连续叶区间证明，并绑定算法、配置摘要、root、sidecar、payload shape与本批coverage event；该类型不冒充一次性完整文件证明。
- `replication-local`在`maintenance/scrub`保存有界、严格字段、带规范摘要的cursor，以create-new、文件sync、原子replace和目录sync发布。
- session持有数据库共享lease，并在同一文件的多个批次间复用已完整验证的sidecar索引和payload句柄；每批前后复核文件身份，sidecar及payload的每个受治理分块读取或seek前检查同一单调deadline。
- Engine使用独立control/tree内存child，持有活动generation读栅栏执行一个有界批次；refresh完成后，下一批才释放旧session并绑定新活动代。
- `cogniviumd`只有显式`--replica-scrub`才调度，成功从完成时刻计算下次间隔，失败使用独立退避。内容或sidecar损坏关闭查询readiness，普通资源失败只报告scrub unhealthy。

## 自动化证据

- 完整性树测试覆盖连续叶、边界叶、空payload规范叶、错误区间和proof字段绑定。
- 本地generation测试覆盖多批推进、cursor重开续扫、驻留sidecar复用、未来叶同长度损坏不推进、Flat及sidecar上限在payload I/O前拒绝、过期deadline零I/O且不推进、cursor篡改失败关闭。
- Engine复制E2E覆盖V2 seed、在线serve、advance、refresh、渐进批次、状态快照，以及旧scrub session独立阻止回收；新活动代首批重绑定后旧代才能回收。
- CLI测试覆盖默认关闭与所有内存、payload、leaf、file、sidecar、deadline、interval及failure-backoff参数传递。
- cursor发布故障矩阵覆盖`next`创建、写入、文件sync、replace前、replace后和目录sync后六个边界；每个边界分别执行返回Error、panic/unwind和独立测试进程Exit=86。重开只接受旧revision或完整新revision，清除私有`.next`后还能成功提交下一批。
- 真实`cogniviumd`进程E2E在仓库持久测试目录构建V2 Merkle副本：观察cursor推进后强杀并重启，revision继续；预发布完整验证的新CURRENT后破坏旧活动代未覆盖叶，HTTP readiness先返回503，正常refresh随后切换新代并恢复200，cursor再绑定新generation digest。

## 未关闭门禁

- 原生x86-64与ARM64分别生产、互换并消费generation/cursor固定fixture；
- 独占物理HDD上至少30对交替样本，对比一次性full scrub、保持session的渐进scrub和故意每批重开sidecar，同时报告前台查询P50/P95/P99、物理读取、seek、CPU、内存与cursor写放大。

以上门禁完成前，generation格式和渐进scrub均保持显式选择，不依据运行平台自动开启。

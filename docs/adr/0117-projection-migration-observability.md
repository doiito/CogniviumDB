# ADR-0117：权威投影迁移可观测性与性能证据合同

- 状态：Implemented core；外排 scoped logical-I/O 已实现，完整迁移/physical-I/O 与介质认证开放
- 日期：2026-09-13
- 关联：ADR-0114、ADR-0115、ADR-0116；HDD 最终设计第 13～18 节

## 决策目的

epoch-2 迁移已经具有受限内存、同设备临时空间和原子发布语义，但目前公开指标只能看到
迁移内存池与启动 orphan 回收结果，无法回答本次启动是否迁移、A/B 两阶段的输入规模、冻结
计划、归并深度和耗时。没有这些字段就不能解释 HDD 上的读写放大、维护债务或容量拒绝，也
不能为 SIMD、压缩、异步 I/O 等候选优化建立同条件对照。

本 ADR 只定义低频启动操作的固定统计合同，不在逐记录热循环增加锁或原子操作，也不把计划
上界冒充实际物理 I/O。实现完成仍不等于物理 HDD 性能认证。

## 快照模型

`ProjectionMigrationRuntime` 拥有一个进程内 `ProjectionMigrationStats`。数据库启动持有唯一
writer lock，迁移只有一个写者；迁移完成后该值只读，因此使用一次性锁保护的结构快照，不为
每条 event 更新共享计数。

快照包含：

- `attempted`、`completed`、`source_head` 与 source rescan 次数；
- 阶段 A event 和阶段 B physical 的完整 `SourceShape`；
- 两个可重复 `SortPlan` 的 digest、initial runs、merge passes、最大 live files；
- 两个计划的 main-memory、codec-session、scratch、final byte 上界；转换期间分别公开主内存池、
  共享 codec-session 池和两者 checked 总和，禁止跨资源域漏计或重复计费；
- 从第二遍固定源读取开始，到 `augment_history` 返回成功为止的单调 wall time；
- ADR-0119 定义的 operation-scoped external-sort logical-I/O 与实际 live-run 峰值；
- coverage-only 的零业务 event 也必须产生明确的 B shape 和计划，不能记为未执行。

digest 使用既有 architecture-stable `SortPlan::digest`，公开为可选字段：未迁移时没有计划，
发生迁移时 A/B 必须同时存在。所有计数使用 checked arithmetic；统计构造失败会使启动失败，
不能截断或饱和后继续发布。

## 生命周期与失败语义

只有 `augment_history` 成功后一次安装 `completed=true` 的统计快照。迁移失败时数据库不会
ready，也不存在可提供 `/metrics` 的半初始化实例；失败阶段由进程日志/错误分类和后续故障
矩阵记录。健康重开遇到有效 epoch-2 coverage 时 `attempted=false`，不会继承上一次进程的
瞬时统计。

统计不写入 WAL、Manifest 或 coverage，不参与恢复正确性，不改变格式兼容合同。测试必须证明
获取快照不改变 migration memory/capacity 所有权，重复 `/metrics` 结果稳定。

ADR-0119 的收据由 sorter capability 独立持有，不对共享 governor 做差分。它覆盖 owner/run 的
逻辑 read/write、seek、flush、metadata、file/directory sync、生命周期和实际 scratch 峰值；
不包含 source rescan、`augment_history` 或物理块设备 I/O，因此不能单独计算完整迁移 WA。

## HDD 证据边界

计划字段说明算法上界，不说明块设备实际读写。性能报告必须另采集：

- application logical read/write、governor queue/service 和 scratch 文件峰值；
- `/proc/self/io` 或等价进程 I/O，以及块设备层 physical I/O；
- cold/warm 缓存状态、文件系统、盘型/转速/CMR-SMR、RAID/LVM、调度器和队列深度；
- wall P50/P95/P99、thread/process CPU、RSS、cgroup 与 page cache；
- 相同 durable source、结果摘要、durability、内存和并发下至少 30 对交替样本。

`/tmp`、tmpfs、容器 overlay、无法证明 rotational 的虚拟盘只允许正确性或开发基线。它们
不能关闭 HDD 门禁。默认保持 Raw scratch、portable positioned I/O 和 HDD 每设备一个重维护
流；压缩、SIMD 或 `io_uring` 必须以相同统计合同证明端到端净收益且不恶化前台 P99，才可
通过独立版本化配置启用。

## 硬门禁

1. 无迁移、coverage-only、单 run 和强制 multi-run/multi-pass 的所有字段与独立重算一致；
2. event/physical shape 少一条、少一字节、digest 或计划不一致均在 Manifest 发布前失败；
3. 两阶段同时内存与 scratch 合计 checked，无溢出、无重复计费，drop 后账本归零；
4. `/metrics` JSON 包含稳定快照，不能泄露路径、tenant、对象 ID 或 payload；
5. 逐 I/O Error/unwind/exit 矩阵通过后，才能称迁移耐久故障认证完成；
6. 同一提交原生 x86-64/ARM64 correctness/E2E/golden 通过后，才能关闭双架构门禁；
7. 指定物理 HDD 完成上述 30 对和混合干扰/恢复 RTO 后，才能发布 HDD 性能结论。

# ADR-0119：外排操作级逻辑 I/O 收据与实际峰值

- 状态：Implemented；完整迁移/块设备 physical-I/O 与介质认证开放
- 日期：2026-09-13
- 关联：ADR-0059、ADR-0115～0118；HDD 最终设计第 4、9、13～18 节

## 决策目的

外排计划已经报告最坏内存、scratch 和文件数上界，但它不能回答一次真实 epoch-2 迁移产生了
多少应用层读写、seek 和同步，也不能证明实际 scratch 峰值没有突破计划。共享 device governor
只保存按设备和 I/O class 聚合的计数；在同一设备运行多个数据库或维护任务时，用前后快照相减
会混入无关工作，因此不能冒充 operation-scoped 证据。

本 ADR 为每个 `ExternalSorter` 建立一个独立收据 capability。它只计量该 workspace 发起并由
底层调用实际接受的逻辑 I/O，不读取全局计数，不包含 tenant、对象 ID、路径或 payload，也不
把应用字节称为文件系统、块设备或盘面物理字节。

## 稳定收据

公开 `ExternalSortIoStats`，字段固定为：

- workspace data 的 read/write 调用与成功传输字节、seek 与 flush 调用（写入含 owner marker）；
- namespace/stat/open/create/rename/remove 等 metadata 调用；
- 文件同步与目录同步调用，二者必须分开；
- workspace create/remove、owner install、run create/verify/remove 完成数；
- 已验证并纳入生命周期账本的实际 live-run 文件数与逻辑字节峰值。

调用计数是本层发起的逻辑调用，不等于 syscall 数；buffer adapter 可以合并多个 record write。
read/write bytes 是底层 `Read`/`Write` 成功返回的字节，包含 run 完整性预读、merge、shape pass、
transform 和最终消费造成的重复读取。它不包含 DurableRecord source rescan、Storage
`augment_history`、文件系统 journal、writeback、RAID/LVM 放大或设备重试。

`ExternalSortIoTelemetry` 是只读、可克隆 capability。排序器创建后、接触 source 前即可取得；
只有操作停止或最终 iterator 被消费并 drop 后的 snapshot 才可作为完成收据。两阶段 transform
必须沿用同一个 capability，禁止把 A/B 两个 workspace 假相加；当前实现本来只有一个
crash-owned workspace，收据也必须证明 `workspaces_created == workspaces_removed == 1`。

## 热路径成本

不能在每条 record 的 CRC、encode 或 decode 循环中加入共享 atomic/lock。每个 run reader/writer
持有线程局部普通整数，只在该 reader/writer 生命周期结束时一次合并到共享收据；metadata 和
sync 本来就是低频边界，每个边界最多获取一次短锁。actual live peak 只在完整 run 验证成功、
加入账本时更新。

所有局部加法、合并和峰值计算使用 checked arithmetic。理论上这些值已被 frozen plan 的
records/files/bytes 上限覆盖；若实现或未来并行扩展违反该证明，则标记收据溢出，snapshot
失败关闭，不能 wrap、saturate 后作为性能证据。锁 poison 同样返回稳定错误。故障路径没有 ready
数据库，因此不发布半成品迁移统计，但 RAII 仍合并已发生 I/O 供专项测试检查。

## 接入 epoch-2 指标

`ProjectionMigrationStats` 增加可选 `external_sort_io`。未迁移时为 `None`；完成迁移时必须存在，
并在 `augment_history` 消费最终 iterator、workspace cleanup 完成后 snapshot。它与 A/B plan
一起验证：actual peak 不得超过 pipeline 同时上界，run created 不得小于 verified 或 removed，
成功完成后 create/remove 必须守恒。

该字段只关闭 external-sort application logical-I/O 缺口。完整迁移的 source rescan、Storage
发布逻辑 I/O，governor queue/service，`/proc/self/io` 和块设备 physical I/O 仍分层采集；任何
报告必须并列展示，不能相互替代。

## HDD 与优化决策

物理 HDD A/B 必须在相同 durable source、plan digest、结果 digest、缓存状态和前台干扰下至少
30 对交替采样，并同时记录本收据、process I/O、块设备 I/O、wall/CPU/RSS/cgroup 和 queue
wait/service。只有逻辑工作量一致时，时延差才可归因于 buffer、fan-in、CRC kernel、压缩或
I/O backend；逻辑工作量变化则必须先解释算法变化。

Raw scratch 保持默认。SIMD CRC 继续由 architecture-stable adapter 选择并与 portable oracle
逐字节一致；scratch 压缩、`io_uring`、Direct I/O 和更大队列深度仍需独立版本配置、故障等价、
x86-64/ARM64 和物理 HDD 端到端收益证明。`/tmp`、tmpfs、overlay 或 warm virtual disk 结果不能
更改默认值。

## 硬门禁

1. 空、单 run、multi-run/multi-pass、两阶段 transform 的收据与独立字节/调用 oracle 一致；
2. 完整性预读、shape pass 和最终消费的重复逻辑读取不得漏计；
3. 成功、Error、unwind 和 exit/reconcile 后 workspace/run 守恒，资源账本归零；
4. actual peak 必须小于等于 frozen plan/pipeline 上界，少一文件或一字节的伪造上界失败；
5. `/metrics` JSON 不泄漏业务标识或路径，未迁移与已迁移语义明确；
6. strict Clippy、默认 feature 隔离、3,000 行、x86-64/ARM64 golden/correctness 门禁保持通过；
7. 在指定物理 HDD 的 30 对与完整分层 I/O 证据完成前，不声称 HDD 性能认证。

# ADR-0116：epoch-2 权威投影迁移执行细节

- 状态：Implemented core；认证门禁开放
- 日期：2026-09-13
- 关联：ADR-0114、ADR-0115；HDD 最终设计第 7、9、13、15、16、18 节

## 决策目的

ADR-0114 已确定 Knowledge 权威投影语义，但旧实现仍从恢复后的全量 `State` 构造
`BTreeMap`，只发布 Resource/Claim 和 epoch-1 marker。本 ADR 冻结 epoch-2 的实际执行
边界：迁移只消费已经通过恢复 proof 的 DurableRecord 顺序流；内存、临时空间和 I/O
全部在创建或读取前准入；最终只有一次 LocalStorage Manifest 发布。

这里不改变 WAL、公开对象 ID 或 AuthorityReadSnapshot 端口。外排格式只是可丢弃的启动期
工作格式，不成为数据库兼容格式，也不被查询层感知。

## 启动所有权与顺序

数据库启动严格执行以下顺序：

1. 建立目标目录并取得该文件系统的共享 `DeviceIoGovernor`；
2. 取得稳定 inode 的数据库进程写锁；
3. 校验根格式，打开并验证 WAL/recovery pack；
4. 在 `<database>/projection-scratch` 建立唯一 `ScratchRoot`，先以 maintenance I/O
   context 两遍校验并回收所有受管 orphan workspace；
5. 打开 LocalStorage，比较 epoch-2 coverage；
6. 仅在缺失 coverage 时执行下述迁移；
7. Manifest 安装、深度 reopen 校验和 coverage 校验全部成功后，数据库才 ready。

进程写锁覆盖第 4～7 步，因此 `ScratchRoot` 的进程内 exclusive gate 不承担跨进程互斥。
迁移、checkpoint、compaction 不并发；`augment_history` 内部 maintenance lock 是唯一存储
发布锁。迁移不得持有 Engine `state`/commit 锁进入 LocalStorage，也不得在持有
LocalStorage state 写锁时读 WAL。

scratch 目录必须是数据库目录下的真实目录，不能是符号链接，因而容量许可与数据库文件
来自同一设备账本。用户可配置的仅是硬上限和紧急预留，不能把 scratch 指向 `/tmp` 或
另一设备来取得虚假性能或绕过容量隔离。

## coverage v2 的固定字节合同

coverage key 为：

```text
system:object-projection:2:coverage:{head:020}
```

row 的 type 为 `cognivium.object.coverage.v2`、schema 为 1、commit 为 head。canonical
payload 使用定长二进制而非 JSON：

```text
magic[8] = "CGOPCV02"
format_version:u16-le = 2
projection_epoch:u16-le = 2
head:u64-le
domains_digest:[32]
source_digest:[32]
crc32_ieee:u32-le
```

`domains_digest` 是以下按字节序固定列表的 BLAKE3，字段使用 `u32-le length || bytes`：

```text
resource / cognivium.object.resource.v1 / schema 1 / interval
claim / cognivium.object.claim.v1 / schema 1 / interval
observation / cognivium.object.observation.v1 / schema 1 / interval
evidence / cognivium.object.evidence.v1 / schema 1 / immutable
closure / cognivium.object.closure.v1 / schema 1 / immutable
```

`source_digest` 是可增量验证的 hash chain。初值为
`BLAKE3("cognivium.projection.source.v2\\0")`；每条按顺序计算
`BLAKE3("cognivium.projection.source.v2\\0" || previous:[32] || seq:u64-le ||
record_digest:[32])`。这样在线提交能从 head 的已验证 coverage 精确派生 head+1，而迁移仍能从
零独立重算完整链。
CRC-32/ISO-HDLC 使用版本化 checksum adapter；portable 与硬件路径必须逐字节等价。未知长度、magic、
epoch、head、摘要、CRC 或物理 row 元数据全部按 corruption 失败，不允许回退 epoch-1。

head 为零时没有 coverage row，且迁移为空操作。

## 两级外排而非全量状态表

单次按物理 row key 外排不足以重建 Claim transition 和 Observation predecessor：前者的
新对象是上一版本加 delta，后者的 closure 需要上一版本 commit；二者在 DurableRecord
中都没有冗余保存完整 predecessor。因此采用两个有界外排阶段：

```text
验证记录流
  -> A: identity event sort (domain, tenant/id digest, commit)
  -> 同 identity 常量状态机，验证 predecessor，生成 object/closure physical event
  -> B: physical sort (ResourceId bytes, commit)
  -> 严格有序 HistoryMutation iterator
  -> LocalStorage::augment_history
```

阶段 A 的 event 使用固定字节序的版本化二进制 envelope，body 是由受控结构体生成且读取时
拒绝未知字段的 canonical JSON；枚举包含 Resource full version、Observation full version、
Evidence full version、Claim create、Claim transition。排序 key 使用域标签、稳定 identity
digest 和 big-endian commit，保证同 identity 时间相邻；value 保存事件及源 commit、明确长度
和独立 IEEE CRC。该 event 只是可丢弃的内部 scratch 格式，不构成长期数据库兼容接口。
阶段 A 只在当前 group 保留一个已规范化对象：

- Resource replacement 关闭完全匹配的前一版本；version、tenant、ID、commit 必须连续满足
  业务记录合同；
- Observation 首次版本可为 Rejected、ReviewRequired 或 Committed；同 ID 第二个版本只能是
  ReviewRequired→Committed，关闭 predecessor；之后不得再出现；
- Evidence 每个 ID 只能创建一次；重复只在 key/value 完全相等时由外排去重；
- Claim create 产生完整首版本；transition 的 expected_system_from 必须等于当前版本，随后
  关闭前一版本并从 delta 构造下一完整版本；
- identity 相同而 tenant/ID envelope 不同、倒退 commit、跨租户引用或非法状态均为 corruption。

阶段 A 的第一次输出遍历仅验证状态机，并精确统计阶段 B 的 `SourceShape` 与输出摘要；第二次
输出遍历必须重现相同条数、字节最大值和摘要，再把 physical event 送入阶段 B。coverage v2
作为阶段 B 的普通 physical event 一起排序，因此 LocalStorage 接收的是全局严格
`(ResourceId, CommitSeq)` 顺序。阶段 B duplicate policy 固定为 Identical；相同物理 key/commit
而 value 不同必须在 Manifest 发布前失败。

通用 external-sort 增加“同一受管 workspace 内的有界二级转换”能力。容量计划是 A 最终 run
存活期间 B 的 initial/merge 峰值之和；转换期间同时持有 A 与 B 各自冻结计划的完整内存
reservation，不做未经证明的缓冲复用。B 成功且重开验证后才删除 A；任何失败由 workspace
drop 回收全部。
空事件源跳过 A，但仍通过 B 发布唯一 coverage。

## 精确准入与可重复来源

第一次已验证 replay 同时计算：A 的记录数、key/value 总字节、最大值和 source digest，不保存
event。所有计数使用 checked arithmetic。只有 `SortPlan::build`、同设备容量 reservation、
父进程 migration memory child reservation 和 namespace object reservation 全部成功，才创建
workspace 或开始第二次读源。

第二次读取仍从 recovery pack + retained WAL 的固定 snapshot 产生 A event。每条 record 重新
canonical hash；结束时 source digest、head、pack descriptor、WAL Manifest/current length 必须
和第一次完全一致。数据库进程锁不能替代此项内容证明。

阶段 A 和阶段 B 都要求 event 的 `Vec` capacity 等于预扫最大值合同；超过 shape、少于 shape、
大于单记录上限或 allocation 多申请 1 byte 都失败。借用输出批次不超过 256 rows；deadline
在每批、每次 run open、merge 和 LocalStorage 拉取处检查。drop 后 migration child 及父进程
used 必须回到进入前数值。

## HDD I/O 与 CPU 实现边界

- run、owner、目录同步、删除和 seek 全部经过同一个 `DeviceIoGovernor` maintenance context；
- 外排保持大块顺序写、固定 fan-in 顺序读和浅层队列；不为“并行”制造 HDD 随机寻道；
- run footer 的全文件摘要和逐记录 CRC 保持独立。CRC-32/ISO-HDLC adapter 可在 x86-64
  PCLMULQDQ 与 ARM64 CRC 扩展可用时选择经自检的后端，但 portable oracle、格式和错误结果
  完全相同；
- event payload 初版为 Raw。只有指定物理 HDD 上 30 对 cold/warm 测试证明 LZ4/Zstandard 的
  physical bytes、迁移时间、P99、CPU 和 RSS 综合获益，才可增加版本化 codec；
- `io_uring` 只允许实现为 governor 之后的 I/O adapter，并通过短 I/O、取消、ENOSPC、fsync、
  队列深度 1～4 和前台干扰矩阵后启用。未通过前保留 portable positioned I/O；
- `/tmp`、tmpfs、容器 overlay 和无法证明 rotational 的设备只可做正确性测试，不能出具 HDD
  性能认证。

## 发布、失败与恢复矩阵

`augment_history` 对旧 history 与 B 输出做流式归并；相同 key/commit 必须是完整物理 row
相等。它先写并校验新 base，最后一次原子发布 Manifest。coverage 已包含在同一 base 中，
不存在“对象已发布但 marker 未发布”的授权窗口。

重启只允许观察两类稳定状态：旧 Manifest 不含有效 epoch-2 coverage，重新迁移；或新
Manifest 含完整 epoch-2 coverage，直接读取。A/B run、owner temp、final run、base temp、
Manifest temp、目录 sync 前后、pointer switch 前后和完成 sync 前后的进程退出都必须纳入
子进程矩阵。reserved namespace 损坏失败关闭；合法 orphan 在读取迁移源之前两遍回收；
非受管文件不删除。

发布后使用新 LocalStorage snapshot 逐项校验 coverage 物理元数据、payload CRC、domain/source
摘要，并对每个域至少执行存在/不存在点读。测试模式还执行全域历史 oracle 对照。任一校验
失败保持 not-ready；由于 Manifest 已经耐久，不能静默退回旧 authority。

## 配置与观测

`ProjectionMigrationConfig` 独立于 WAL/storage/index 配置，包含：run memory、max records/run、
fan-in、max initial runs、max merge passes、I/O buffer、output batch、memory hard limit、scratch
emergency reserve、namespace limits 和 absolute startup deadline。默认值只是保守起点，所有
字段有独立硬边界并绑定配置摘要。

指标至少输出两阶段 source shape/plan digest、scan/merge passes、logical/physical bytes、
run 数、peak live files/bytes、capacity/memory admission/rejection、governor queue/service、CRC
adapter、reconciled orphan、elapsed 与失败阶段。它们只用于诊断，不参与正确性判定。

## 硬门禁

1. golden/property：coverage、event、physical event、CRC、domain/source digest 在 x86-64 与
   ARM64 固定向量完全一致；
2. migration：Base/Run/WAL tail/pack+tail、epoch-1、两级多 run、多 pass、零业务 event、相等
   duplicate、冲突、截断和 source 第二遍改变；
3. allocation/capacity：每一项精确成功与少 1 byte 前置失败，失败前不创建 workspace，drop
   后父子 used 为零；
4. crash：上述每个 A/B、base 与 Manifest 发布边界均用真实子进程退出验证；
5. authority：清空 Engine 历史集合后 Observation/Evidence/Claim/Resource 的 point、batch、
   历史和 closure 与 replay oracle 相等；
6. 架构：同一提交必须有原生 x86-64、原生 ARM64 correctness/fault/E2E/backup 双向恢复结果；
7. 介质：功能回归在 `${PERSISTENT_DIR}`；性能认证仅在记录完整硬件/文件系统/缓存设置的物理 HDD，
   30 对消融并报告 P50/P95/P99、CPU、RSS/cgroup、physical I/O、前台干扰与恢复 RTO。

缺少第 4～7 任一项时，只能报告该组件的实现进度，不能声称 epoch-2 迁移或生产级 HDD 已完成。

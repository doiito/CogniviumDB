# ADR 0030：流式 multi-Base checkpoint 与范围路由

- 状态：Implemented
- 日期：2026-09-08
- 上位决策：[ADR-0027](0027-columnar-base-and-delta-store.md)、[ADR-0028](0028-persistent-delta-runs-and-tiered-compaction.md)、[ADR-0029](0029-storage-file-leases-quarantine-and-space-admission.md)

## 背景

当前 checkpoint 把目标水位前的全部物理版本归并到一个 `Vec<PhysicalRow>`，再编码为一个 Columnar Base 文件。该实现已经具备稳定 MVCC 顺序、深度重开校验、Manifest 原子切换和 reader lease，但存在两个生产硬上限：峰值内存随全库历史行数增长；单文件大小最终受地址空间、配置和维护窗口限制。1m 持久工作盘基线中 checkpoint 用时约 3.21 秒，编码期间同时持有输入 reader、全量行和完整输出字节。

本决策只改变 WAL 派生的 Base 物理布局，不改变 durable commit 真相、逻辑 snapshot、run coverage 或 Engine 语义。typed property column 在独立后续设计中复用本决策建立的 segment/codec 和范围目录。

## 决策

### 1. Manifest v4 与 Base 范围目录

Manifest v4 用有序 `bases` 替代单个 `base`：

```text
BaseBinding {
  file: FileBinding,
  min_resource_id: ResourceId,
  max_resource_id: ResourceId,
}

ManifestV4 {
  generation,
  base_watermark,
  durable_delta_watermark,
  bases: [BaseBinding],
  runs: [RunBinding],
}
```

结构验证必须在打开任何业务行前证明：

1. 每个 Base 非空，角色为 `base`、格式为 `columnar_v2`，binding 的行数、commit 范围、首尾 ResourceID、长度、CRC 和摘要与文件一致；
2. `bases` 按 `(min_resource_id, max_resource_id, file_id)` canonical 排序，且相邻段满足 `left.max_resource_id < right.min_resource_id`；
3. 同一 ResourceID 的所有保留版本只能出现在一个 Base，不能跨段；因此 point get 最多访问一个 Base；
4. 每个 Base 的最大 commit 不超过 `base_watermark`，所有 Base 共享同一逻辑水位；空库使用空 `bases`，不发布无范围的空文件；
5. Base 数、单文件行/字节、活动 Base 总行/字节均受 checked 配置上限约束；任意重复文件 ID、文件名或与 run 的 binding 冲突均 fail-closed；
6. run 仍从 `base_watermark + 1` 连续覆盖到 `durable_delta_watermark`，Base 分段不能制造或掩盖 commit coverage 缺口。

文件名使用 `BASE-<generation>-<ordinal>.cvseg`；ordinal 从零连续递增并按范围顺序分配。文件 ID 在整个 Manifest 内唯一。生命周期模块同时识别旧单 Base 名称和新分段名称，但只以活动 Manifest 集合作为真相。

### 2. 旧格式兼容

内部状态统一表示为 `Vec<BaseView>`，不让 v3 分支泄漏到 snapshot、checkpoint 或 lifecycle：

- v1 JSON、扁平 v2 和 Manifest v3 在打开时深度验证并归一化成零或一个内存 Base view；
- v3 Base 的精确首尾 ResourceID 从已验证 reader 取得，不信任缺失的旧元数据；
- 旧 Manifest 保持只读，不原地覆盖；下一次成功 freeze/checkpoint 才发布 v4；
- v4 未知字段、版本、文件角色、范围重叠或不一致一律拒绝，不能降级猜测。

golden fixture 必须覆盖 v1/v2/v3 打开、v4 round-trip、旧格式 checkpoint 迁移和未来未知版本拒绝。

### 3. 可复用流式 merge cursor

`storage-delta` 暴露只产生 canonical `(resource_id, commit_seq)` 严格升序物理行的 `PhysicalMergeCursor`。它复用现有每 source 一个惰性 cursor 和最小堆算法，并支持可选 commit 上界；构造和逐行读取均返回 `Result`。重复 key、source 逆序、上界溢出或 reader 损坏在输出部分 checkpoint 之前即返回稳定错误。

收集型 `merge_physical_rows*` 保留为兼容 helper，内部消费同一个 cursor。snapshot scan、checkpoint 和未来 compaction writer 共用 cursor 语义，不复制另一套排序/去重实现。

cursor 拥有 source cursor 和有界 memtable tail；它不物化 Base/run 全量行。memtable 仍受既有 hard row/byte limit，因此不会引入新的无界输入。

### 4. ResourceID 原子分段

checkpoint writer 维护一个 `SegmentAccumulator`，只缓冲当前输出段和当前 ResourceID 的连续版本。切段条件同时考虑：

- `base_segment_target_rows`；
- `base_segment_target_bytes`，按 checked logical encoded upper bound 估算；
- Columnar reader 的单文件 hard limit。

达到软目标后，只能在 ResourceID 发生变化时关闭段。一个 ID 的历史大于软目标时允许该段超过软目标，但仍不得超过 `max_base_segment_rows`、`max_base_segment_bytes` 或 columnar hard limit；超过则返回 `STORAGE_LIMIT`，旧 Manifest 不变。不能通过拆开同一 ID 来规避限制。

每个完成段使用现有 deterministic Columnar v2 encoder；因此内存上界从“全部 checkpoint 行 + 单个全量输出”降为“一个受限段行 + 一个受限段编码 + reader cache + 有界 memtable”。segment ordinal、边界和字节内容只由 canonical row 流与配置决定，不受 visitor batch 大小或线程调度影响。

### 5. 发布、验证与失败原子性

checkpoint 流程为：

```text
CAPTURE IMMUTABLE VIEW
 -> STREAM MERGE <= target
 -> BUILD/SYNC/REOPEN/VERIFY EACH BASE SEGMENT
 -> OPTIONAL RESIDUAL RUN BUILD/SYNC/REOPEN/VERIFY
 -> VALIDATE COMPLETE V4 RANGE/COVERAGE DIRECTORY
 -> ATOMIC MANIFEST + DIRECTORY SYNC
 -> INSTALL VIEW
 -> REGISTER ALL RETIRED WEAK LEASES
 -> BOUNDED RECLAIM
```

任一段 create/write/sync/reopen/hash/range 校验失败时不发布 Manifest。已经发布的完整但未引用段是 orphan，下次启动由 ADR-0029 的严格协调回收；临时文件按 publisher 规则处理。不能在失败路径删除未知文件，也不能用部分 `bases` 提高 watermark。

安装前继续校验 capture 的 head、generation、base watermark 和 durable delta watermark。当前 writer 由 maintenance mutex 串行化；若未来缩短锁持有期，该校验升级为显式 generation CAS，不改变发布协议。

### 6. Point、scan 与 snapshot lease

`LocalSnapshot` 固定 `Arc<[BaseView]>`、run readers、delta snapshot 和 sequence：

- point get 对 `bases.max_resource_id` 二分查找，再验证 `min <= id <= max`，最多查询一个 Base；随后和所有可能的 run/memtable candidate 取最高可见 commit；
- type scan 把全部 Base、run 和 delta 放入同一稳定 k-way cursor。Base 范围不重叠，但仍走统一重复 key 检测；
- scan 的 batch/early-stop、tombstone、type 和 snapshot 语义保持不变；分段边界不能出现在 API 结果或 digest 中；
- lifecycle 为每个被淘汰 Base 保存独立 `Weak<SegmentReader>`。任一旧 snapshot 仍引用某段时只跳过该文件，不阻止其他无 lease 文件回收；
- backup maintenance lease 冻结完整 Manifest v4 文件集合，不能只复制命中查询的 Base。

### 7. 配置与空间 admission

新增配置：

- `base_segment_target_rows`、`base_segment_target_bytes`：确定性软分段目标；
- `max_base_segments`：单一活动 generation 的 Base 文件上限；
- `max_base_segment_rows`、`max_base_segment_bytes`：单段硬上限；
- `max_active_base_rows`、`max_active_base_bytes`：打开和发布时的活动总量上限。

默认值必须与 columnar row-group、目录 entry 上限和最大 checkpoint 规模一致，配置验证拒绝零值、软目标大于硬上限、Base 文件预算无法容纳最小合法 generation 等组合。

构建前以输入 binding/memtable 上界做保守 preflight；每关闭一个段后再以实际字节和累计文件数执行 ADR-0029 admission。若后续段才越界，保留旧活动 view，已完成输出成为受管 orphan。Manifest 临时 entry、可选 residual run 和所有已完成新段都计入峰值；不得按最终回收后大小批准一个无法完成原子切换的 checkpoint。

### 8. 指标

维护快照与 HTTP metrics 增加：

- active Base segment count、rows、bytes；
- min/max/average segment rows 和 bytes；
- 最近 checkpoint input rows、output segments、maximum buffered rows/estimated bytes；
- point Base candidates/readers touched；
- checkpoint elapsed、encoded bytes 和失败错误码。

指标不得包含 ResourceID、type URL、tenant 或 payload。旧格式归一化后的单 Base 也计入相同指标。

## 验收门禁

### 正确性与恢复

- deterministic oracle：随机多版本、更新、删除、多个 type、任意 target 和不同 segment 目标，对拍 checkpoint 前后所有 snapshot point/scan/digest；
- boundary：恰好阈值、阈值 ±1、一个 ID 跨多个 row group、单 ID 超软限、超硬限拒绝、空库、Unicode/长 ID；
- routing：段首尾、段间空隙、低于首段和高于末段；成功查询最多触达一个 Base；
- compatibility/corruption：v1/v2/v3→v4、范围篡改、乱序、重叠、首尾不符、缺段、重复 ID/name、文件替换和 unknown version；
- crash matrix：每个段 write/sync/rename、reopen、residual run、Manifest write/sync/rename/directory sync 边界；恢复结果只能是完整旧 view 或完整新 view；
- lease/backup：多段中只 pin 部分或完整旧 snapshot、并发 backup、释放后逐文件回收、重启 orphan 协调。

### 非功能

- 单元和集成测试记录最大实际 row-group buffer，不得随全库行数增长；1m 默认配置必须生成多个 Base；
- 在 `${PERSISTENT_DIR}` 的持久工作盘运行 production 100k/1m oracle，报告 checkpoint、reopen、point、scan、peak RSS、段数、活动/受管 bytes 和回收；`/tmp`/tmpfs 只可作算法对照；
- point benchmark 同时验证每次 Base reader touch 数不超过 1；scan 与单 Base 历史结果逐轮 digest 相同；
- 增加多 reader、checkpoint/backup 并发 P50/P95/P99；冷缓存只有在具备可审计 cache drop 权限和独占测试机时才可宣称，普通 reopen 不能冒充冷缓存；
- 所有 Rust 文件继续受 3,000 行 CI 硬门禁，checkpoint writer、Manifest compatibility、routing 和测试按职责拆分。

## 后果

该设计移除 checkpoint 全库行物化和单 Base 文件扩展上限，同时保留 deterministic 编码、Manifest 原子性与 reader lease。代价是 Manifest、备份和回收从单 Base 变为文件集合，scan heap source 数随 Base 段数增长。`max_base_segments` 对该成本设硬界；point 范围路由避免随段数线性退化。未来 typed property column、并行 segment encode 或远端 object provider 可复用同一 range directory 和发布状态机，不得绕过本 ADR 的范围、空间与恢复证明。

## 实现记录

Manifest v4、v1/v2/v3 归一化、范围/文件交叉校验、二分 point routing、k-way scan、ResourceID 原子切段、逐段 sync/deep reopen/admission、全 Base lease/reclaim、空逻辑 Base 和固定 golden digest 已实现。随后 checkpoint writer 复用 ADR-0034 incremental encoder，1m/4×250k 输出的最大实际 row buffer 为 4,096 行/1,110,272 estimated bytes。

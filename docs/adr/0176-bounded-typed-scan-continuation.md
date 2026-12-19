# ADR 0176：有界 Typed Scan Continuation 与 HDD 前向读取

- 状态：Accepted；存储层实现完成，物理介质与 Engine/wire continuation 仍开放
- 日期：2026-09-15
- 前置：[ADR-0158](0158-storage-lower-bound-range-cursor.md)、[ADR-0160](0160-request-local-storage-read-receipt.md)、[ADR-0170](0170-mvcc-safe-typed-candidate-query.md)、[ADR-0174](0174-verified-resident-source-schema-summary.md)

## 问题

当前 `LocalTypedSnapshot::scan` 会在一次调用中收集固定快照的全部物理候选，再排序去重并解析 MVCC
winner。它有严格候选和内存上限，但超过上限只能整体拒绝；调用方不能以稳定游标继续。简单给结果
增加 `after` 仍会让每一页从第一个 row group 重新读取 typed statistics、value 与 authority header，
在 HDD 上把页数直接放大为重复寻道和解码，也不能成为后续 Engine/SDK/FFI 流式查询的基础。

本决策增加存储层候选窗口 continuation。它不改变 Cypher wire API，也不把候选窗口误称为最终业务
分页；Engine 在支持任意排序、SKIP 和结果游标前仍使用既有原子 scan。

## 语义合同

### 固定视图与令牌绑定

新增不透明 `TypedScanContinuation`，由成功页创建，调用方不能构造或修改内部字段。令牌绑定：

- contract version；
- snapshot commit sequence；
- canonical Manifest 内容指纹与 generation；
- typed projection registry digest；
- 完整 `TypedColumnSelection` 与 `TypedPredicate`；
- 已处理的 exclusive last candidate `ResourceId`。

下一页必须在同一逻辑文件视图、registry、selection、predicate 和 snapshot 上执行。checkpoint、freeze、
compaction、schema generation 或谓词变化即使理论结果等价也返回稳定 `INVALID_TYPED_CONTINUATION`，
不能猜测重定位。当前令牌是进程内 Rust capability，不序列化到网络；未来 wire token 必须另行增加
数据库身份、canonical encoding、完整性认证和长度上限，不能直接公开调试结构。

### 候选窗口而非结果伪分页

`scan_page` 每次处理至多 `max_unique_candidates` 个、严格大于 continuation ID 的全局最小候选 ID，
按 ID 升序选择 MVCC winner 并执行当前 projector/predicate 权威复算。结果仍按 ID 有序，且每个 ID
最多一行。

使用 K+1 个不同 ID 的有界 lookahead 证明是否存在后续候选。若还有候选，`next` 的 exclusive ID 是
本页最后一个**已处理候选**，不是最后一个匹配结果。因此一个合法页可以 `rows=[]` 且 `next!=None`；
调用方必须继续，不能把空结果解释为流结束。只有所有 source 都已穷尽才返回 `next=None`。

这样即使本页 K 个候选都被较新 Delete、类型切换或权威 predicate 排除，也不会重读或跳过它们。
deadline、格式、CRC、codec、identity、候选/字节或内存错误仍整体失败，不返回部分页或新令牌。

## HDD 前向算法

### Columnar source visitor

新增独立 range visitor，不修改现有全量 visitor 的原子合同：

1. 以已验证 `group.max_id <= after` 做 `partition_point`，游标前的组不读 statistics、typed value 或
   authority metadata；
2. 从首个可能组开始，每次只评估一个 group，立即映射 matched ordinal 或 fallback authority ID；
3. 组内仍按 `(ResourceId, CommitSeq)` 单调，等于 `after` 的全部版本均跳过；
4. visitor 返回 `Continue/Stop`。一旦当前 source 的新 ID 大于全局 Top-K 最大值即可停止，后续 ID
   因 source 单调性不可能进入窗口；
5. 停止只发生在完整 ID 边界；相同 ID 的后续版本先合并 fallback 标志，再观察下一个 ID。

每组 typed decode 的峰值受既有 row-group、codec 和 read-memory 限额约束；不保留所有 group 的
ordinal vectors。旧格式或 Manifest proof unavailable 的 source 使用相同 lower-bound authority visitor，
但不读取 typed extent。

### 跨 source 有界合并

`storage-local/typed_scan/page_candidates.rs` 持有一个容量 K+1 的排序 `Vec<CandidateEntry>`。每个 Base、
Run 和 delta 都单调访问大于 `after` 的候选：

- 重复 ID 原位合并，任一来源为 fallback 即保持 fallback；
- 未满时插入；已满时只保留全局最小 K+1，较大候选或被逐出的候选建立 `has_more` 证明；
- source 当前 ID 已大于窗口最大值时停止该 source；
- delta 使用持久树 lower-bound cursor，不从根部复制或全扫。

同时存活内存只包含 K+1 slots、实际 ID 内容、point-batch引用 scratch、authority materialization、
projector scratch 和本页结果。所有算术 checked，分配前从现有 metadata 父池预留；成功 permit 随结果
生命周期持有，错误、drop 和 unwind 精确归零。

## 收据

分页收据在 ADR-0174 既有字段之外增加：

- cursor-skipped groups/rows；
- candidate window capacity、lookahead 与已处理 unique IDs；
- source early-stop 数；
- `has_more`；
- continuation last candidate ID bytes；
- 本页 candidate/authority/result 的 admitted 与 retained bytes。

跳过组是由已验证 key fence 产生的逻辑 I/O 避免，不冒充 leaf-device 读取。source/backend/device、CRC、
codec 和压缩账本继续沿用既有 observer；resident 命中与文件 I/O 分开。

## 模块边界

- `storage-columnar/src/typed/candidate_range.rs`：单 source group-at-a-time range visitor与物理收据；
- `storage-local/src/typed_scan/continuation.rs`：不透明令牌、Manifest/registry/request绑定；
- `storage-local/src/typed_scan/page_candidates.rs`：跨 source Top-K、delta lower-bound与内存准入；
- `storage-local/src/typed_scan/resolve.rs`：复用 winner/projector/predicate，不解析令牌；
- `storage-local/src/typed_scan/mod.rs`：验证、编排和结果令牌发布。

现有 `candidates.rs` 的全量原子 scan 保持兼容。任何文件继续不超过 3,000 行；Engine、查询语言和
HTTP wire 不依赖 Columnar 私有 group 类型。

## 验证门禁

1. 单 source：首/中/末/不存在 after、同 ID 跨 group、多版本、typed match/fallback/statistics prune、
   schema summary prune、旧格式，结果与全量 visitor 过滤 oracle 相同；游标前 typed/header I/O 为零。
2. Top-K：Base/Run/delta 交错、重复、Delete、类型切换、K=1/N/N+1、空匹配页、最终页，串联所有页
   严格等于一次性 scan 且无重复遗漏。
3. 令牌：snapshot、Manifest generation/content、registry、selection、predicate、版本和非法 ID 任一
   变化均在 source I/O 前拒绝。
4. 资源：physical/ID/unique/result/projector/authority精确边界、overflow、deadline、source error和
   drop/unwind；父池、cache lease与device permit归零。
5. 持久化：checkpoint、range checkpoint、freeze、compaction、重启、backup restore与旧 snapshot
   pin；旧令牌拒绝，新令牌完整遍历与 authority oracle 一致。
6. 非功能：全 workspace all-targets/all-features test、strict Clippy、production build、formal与
   architecture gate；x86-64/ARM64 原生；持久介质报告至少验证后页不重读 cursor 前组。

物理 HDD cold/warm、QD 1/2/4 与维护干扰仍须独立认证；虚拟持久盘只能证明算法、逻辑 I/O 与回归。
本实现不据分页结果启用新 SIMD、`io_uring`、Direct I/O 或改变 codec 默认。

## 实施顺序

1. 提交本设计；
2. 实现 Columnar range visitor及其 oracle/I/O 测试；
3. 实现不透明 continuation、Top-K candidate window和LocalStorage串页测试；
4. 复用 resolve 并补齐资源、故障、持久化和性能收据；
5. 后续单独设计 Engine 可支持排序集合、wire token与跨语言 cursor，不把存储候选令牌直接暴露。

## 实施记录

- 2026-09-15：Columnar 新增独立的逐 group exclusive range visitor，以已校验 `max_id`
  `partition_point` 跳过完整前缀，并支持在 ID 边界 K+1 lookahead 后停止；原有原子 visitor 未改变。
- LocalStorage 新增进程内不透明令牌、Manifest/双 registry/query 摘要绑定、Base/Run/delta 全局
  K+1 有界归并及 `scan_page`。令牌先按 ResourceID 最大合同准入再缩减为实际 allocation，候选窗口、
  point scratch、authority、projector、结果与令牌均由同一 metadata 父池约束。
- 定向测试覆盖后到 source 的更小 ID、重复来源 fallback 合并、Delete 导致的空结果续页、跨维护旧
  snapshot pin、新 inventory/查询/snapshot 的 I/O 前拒绝、游标组跳过、lookahead 停止及成功/drop
  归零。全工作区 all-targets/all-features、strict Clippy、production build、正式文档与架构门禁通过。
- 增加 opt-in 持久文件系统 Raw、adaptive LZ4-fast、adaptive Zstandard level 1 的 30 对交替 A/B；
  `${TEST_BLOCK_DEVICE}` ext4 warm 虚拟盘上每种codec均把source calls由448次/操作降至19次，第二页跳过2组/
  128行；Raw/LZ4/Zstandard source bytes分别由1,409,024/397,874/381,670 B降至
  47,360/15,761/15,134 B，paired wall区间均显著为负。CRC auto选择`x86_pclmulqdq`；process
  physical bytes为0，因此该报告仍不能替代物理 HDD cold/warm 与原生双架构认证。

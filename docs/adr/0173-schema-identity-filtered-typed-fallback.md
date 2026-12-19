# ADR-0173：Schema Identity 绑定的 Typed Fallback 物理剪枝

- 状态：Implemented；物理 HDD 与双原生架构性能认证保持开放
- 日期：2026-09-15
- 关联：ADR-0165～0172

## 问题与目标

ADR-0172 的 Engine 级实测发现，一个 mixed-current Resource 查询的 671 个物理
候选中有 655 个是 fallback。其主因不是用户选择性低，而是同一存储文件还包含
审计、幂等和其他逻辑 schema 的物理行：typed pack 不含目标列时，当前扫描器会将
整个 row group 都交给权威 point resolve。这保守但在 HDD 上会放大 ResourceID 头读取、
随机 point batch、解压、CRC 和 projector 工作。

本决策仅剪掉可由已注册 projection schema 证明与该 typed predicate 无关的源行。
它不改变 MVCC winner、tenant、双时态、权威 projector/predicate 复核，也不授权启用新
codec、SIMD、`io_uring` 或 Direct I/O。

## 绑定合同

`TypedColumnSelection` 新增受注册表绑定的源适用身份：`type_url` 和闭区间
`source_schema_min..=source_schema_max`。身份只能由 `from_schema` 从
`TypedProjectionSchema` 派生；eligible reader 和 Local snapshot 在任何列、statistics
或 authority header I/O 前，必须将 schema ID/version/generation/digest、field/kind 和全部
源身份与当前 pinned 注册表精确比较。
伪造、空值、越界或与 digest 不一致的 selection 失败关闭，不得降级为更宽的读。

selection 提供一个只读 `accepts_source(type_url, schema_version)` 判定。该判定与 writer
选择 projector 时的 `TypedProjectionSchema::accepts` 共用相同语义，不复制 Engine 实体名单。
源身份是 schema digest 已覆盖的注册表权威数据；物理行身份来自已通过格式、长度
和 CRC 校验的 authority header。

## 候选算法与模块边界

### Columnar segment

`storage-columnar::typed::candidate` 负责单 segment 的物理映射：

1. `MatchedOrdinals` 保持现有算法；ordinal 仍必须严格递增并在 group 内。
2. `FallbackRequired` 仍读取受预算约束的 authority headers，但只向 visitor 发送
   `selection.accepts_source(...)` 的行；其他行计入 `schema_pruned_rows`。
3. projection 不可用的旧文件使用新的 schema-filtered authority-ID visitor。Local
   snapshot 先从 pinned 注册 schema 生成字段私有的 `TypedSourceFilter`，旧 reader 再流式
   读头并只返回适用源行；旧 reader 不注入新 registry，目标行仍全部为 fallback。
4. 既有 all-ID visitor 保留为通用原语，不在无 selection 的调用者中隐式改变语义。

预读阶段不通过未读 header 猜测精确候选数。`physical_candidate_count` 继续作为保守
上界用于原子 limit 和 memory admission；visitor 返回的 `physical_candidates` 是实际值，只要
不超过上界即可。收集型 API 按实际保留容量 shrink，不将保守预留冒充驻留内存。

### Local snapshot

`storage-local::typed_scan::candidates` 统一合并 Base、Run 和 delta：

- eligible 文件记录 typed match、目标源 fallback 和 schema-pruned 数；
- unavailable 文件仅将目标源行加入 fallback，但仍保留完整 header I/O 证据；
- delta cursor 仍遍历 snapshot 前的物理版本，但仅接纳目标源身份；被剪行分项
  计数，目标源的 `Put` 和 `Delete` 都必须作为 fallback。

候选仍按 ResourceID 稳定排序去重，任一版本来自 fallback 则该 ID 保留 fallback 标志。
后续 point resolve 在固定 snapshot 选择 winner，对 `Delete` 排除、重跑当前 projector、校验
schema digest 并再次执行 predicate。因此剪枝结果仍只是候选，不是权威命中。

## 收据、兼容与可观测性

`TypedPhysicalCandidateReceipt`、`PhysicalIdVisitReceipt`、`TypedSnapshotScanReceipt` 和 Engine
`StorageTypedScanTrace` 新增饱和计数：

- `schema_pruned_file_rows`：eligible/unavailable Base/Run 中经校验 header 排除的行；
- `schema_pruned_delta_rows`：delta 中 snapshot 前但与源身份无关的行。

`physical_candidates = matched_candidates + fallback_candidates` 对每个 segment 和聚合收据仍成立；
`schema_pruned_*` 不计入 physical/unique/fallback。它们是逻辑工作量，不是节省的物理
I/O；source/backend/device bytes 继续单独报告。新 trace 字段是只增兼容的 JSON 扩展。

磁盘格式、Manifest 版本、projection pack 和 WAL 都不变。旧文件不需改写；其已校验
authority header 就是筛选输入。本更改不改变存储格式的 x86-64/ARM64 字节稳定性。

## 不变式与测试门禁

实现前冻结以下门禁：

1. 源 filter 字段私有且只能从 registry-owned schema 派生；伪造 selection digest/
   generation/field 在 I/O 前被拒绝，selection 和注册 schema 的接受边界一致。
2. 同 group 包含目标/无关 schema 时，typed match、目标 fallback/tombstone 保留，
   无关行被剪；无目标 group 实际候选为零。
3. projection-unavailable 旧文件只剪无关 schema，目标 schema 的所有版本仍 fallback。
4. delta 的目标 put/delete、update、新增、历史 snapshot 和跨文件同 ID 与独立
   authority oracle 结果完全一致；无关 delta 不进入 point resolve。
5. 候选行/ID byte/deadline/memory 超限仍失败关闭，错误不返回 partial receipt；成功收据
   满足守恒式并区分剪枝与 I/O。
6. workspace tests、strict Clippy、formal docs、architecture 和 3,000 行单文件门禁全部通过。
7. 在持久工作盘重跑 ADR-0172 的三 codec/七 case/30 对工具，逐样本 oracle 一致，
   并对比 fallback、authority bytes/calls 和 P50/P95/P99。只有专用双原生物理 HDD
   runner 可关闭最终性能门禁。

## 取舍与后续

该算法会减少 point resolve 和 payload 读，但 fallback group 仍需读 authority header；如需
在读 header 前跳过整 group，必须在新的可校验 group schema-summary 格式中另行设计，不能把
typed pack 缺失当成无目标行的证明。本次保留保守预 admission，避免为节省内存而先
增加一遍 HDD 头扫描。完成后再根据分层收据判断是否值得增加持久 schema summary。

## 实施证据

实现将 selection 的源身份绑定到 pinned registry，并用字段私有的
`TypedSourceFilter` 为 projection-unavailable 文件提供可复用的流式头筛选。单 segment、
Local Base/Run/delta、Engine trace 和 JSON 向后解析均已覆盖；磁盘格式未变。

同规模 `${PERSISTENT_DIR}` production smoke 的 1,260 次测量全部通过 oracle。mixed-current
compressible 的 physical/fallback/unique 候选由 671/655/667 降至 55/39/51，
point-batch ID 由 524 降至 12，Raw authority source bytes 降低 72.1%；三 codec 的 typed
P95 相对修改前降低 44.3%～64.7%。报告同时证明 warm 小数据 typed P95 仍为内存
baseline 的约 14～21 倍，且设备是共享 Virtual Disk，因此状态仍是
`persistent_regression_only`。详细证据见 [Engine Typed HDD 验证记录](../ENGINE_TYPED_HDD_VERIFICATION.md)。

后续 [ADR-0174](0174-verified-resident-source-schema-summary.md) 根据现有打开路径的实际校验边界，
选择从已验证 header 派生有界驻留摘要，而不是立即增加重复的磁盘列。它已在查询重读 authority
前跳过确定无关的整组；首次 segment open I/O 不变，未来只有在打开路径成为实测瓶颈时才设计
联合 ResourceID/order/commit/schema 的新版持久目录。

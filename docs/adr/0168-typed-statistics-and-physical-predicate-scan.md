# ADR-0168：类型化统计制品与物理谓词扫描

- 状态：Implemented（独立统计制品、可扩展 may-match 与有界物理扫描已实现；MVCC 最终查询仍未完成）
- 日期：2026-09-14
- 前置：ADR-0044、0075、0165、0166、0167

## 问题

typed inner column 已保存 present count 和精确 min/max，但这些统计位于 value extent 内。先读完整 extent 再判断 group 不匹配只能节省逐值比较，不能减少 HDD 传输；只读取 inner header/min/max 又没有被 pack v2 独立目录完整绑定，若据此产生否定结论，运行中介质变化或局部篡改可能造成 false negative。

同时，现有 `read_typed_physical_column` 返回整列值，没有有界的物理谓词结果。查询层若各自循环比较，会重复实现算法分派、候选预算、收据和 NULL 语义。需要一个仍明确低于 MVCC/authority 层的批量物理扫描原语。

## 决策

### 独立 optional statistics column

保持 typed value pack v2 不变，在同一 Columnar 3.2 row group 增加 optional typed-statistics column：

- 全局 column ID 12、builtin extension codec ID 10；旧 reader 不认识时按 optional column 规则校验外层 envelope 后跳过；
- stats pack v1 具有独立 magic/version、row count、field count、schema-set digest、固定目录、目录 CRC、连续 bounds data、footer CRC 和 BLAKE3 强摘要；
- 每个目录 entry 绑定 schema ID/version/generation/digest、field ID/kind、present count、min/max offset/length、bounds CRC；key 严格递增且 extent 连续覆盖；
- stats 与 value pack 同一次 projection 构建产生，writer 不重复运行 projector；仅在 value pack 存在时写 stats，任一编码失败整组失败；
- 完整 open 同时解码 value 与 stats，逐字段重新计算 present/min/max 并核对 identity、schema-set digest 和 row count。stats 缺字段、多字段或与 value 不一致均 fail closed。

固定宽度、boolean 和短 UTF-8/reference 保存精确 bounds。单个 bound 超过 256 bytes 时该侧明确标记 unavailable，不做截断后猜测；present count 仍可用于 NULL 剪枝。没有精确 lower/upper 的算法必须保守保留 group。统计不是 authority truth，也不单独进入旧文件 required capability。

### 可扩展 may-match

新增公开 `TypedColumnStatistics`：kind、rows、present、精确 optional minimum/maximum。`TypedPredicateAlgorithm` 增加默认 `may_match`，默认返回 true，保证旧/自定义算法不因缺少统计实现而漏行。scalar v1 实现：

- `is_null` 在 `present == rows` 时剪枝，`is_not_null` 在 `present == 0` 时剪枝；
- exact/range 在精确 min/max 与谓词区间无交集时剪枝；
- prefix 把 UTF-8 prefix 视为 byte lexical 区间；无法构造有限上界或任一统计缺失时保守保留；
- 统计 kind/rows/present 非法返回 corruption/invalid，不返回 false。

`may_match=false` 是安全否定证明；`true` 只表示必须继续读取/比较，不表示存在匹配。

### 物理谓词扫描 API

`SegmentReader::scan_typed_physical_predicate` 接受稳定 schema/field selection、`TypedPredicate` 和 request limits。每个 row group：

1. 无 typed pack、旧格式或目标 field 缺失：`FallbackRequired`；
2. 有匹配 stats：只读并完整验证小型 stats pack，调用 registry `may_match`；false 时返回 `PrunedByStatistics`，不读取 typed value extent；
3. stats 缺失：保守读取 value；stats 声明目标 field 但 identity 不符或损坏：fail closed；
4. 对 decoded physical ordinal 批量 evaluate，输出有序 `u32` ordinal；达到 `max_candidate_rows` 之前先检查并返回稳定 limit，不能返回截断成功；
5. Delete、不适用 type/schema 的位置在 typed value 中为 absent；物理 API只报告值谓词结果，不声称 snapshot winner 或最终业务可见性。

收据独立报告 groups considered/pruned/evaluated/fallback、rows tested/matched、stats/value read calls/bytes、候选 bytes、最大 decode 准入和完整 source/backend work。返回 ordinal 与 retained decode/candidate reservation 同生命周期；错误、取消和 drop 后全部归零。

### HDD 与 SIMD 边界

stats pack 很小但额外产生一次 positioned read。扫描多个相邻 group 时后续可在 `max_read_extent_bytes` 内合并 stats extents；本阶段先提供精确单组收据和正确性基线。不得为了减少 syscall 把所有 value extent预读。

scalar evaluate 首版以 portable iterator 为 authority。只有在固定宽度批量接口、命中 bitmap和基准完成后，才为 x86-64/ARM64 添加运行时 SIMD dispatch；CRC继续复用共通 hardware-dispatch kernel。`io_uring`、read-ahead和Direct I/O仍分别 A/B，不进入本格式决策。

## 模块边界

- `typed/statistics.rs`：stats contract、pack codec和value一致性校验；
- `typed/predicate.rs`：算法 `may_match`，不拥有 I/O；
- `typed/scan.rs`：统计裁剪、列读取、批量 evaluate、预算和收据；
- `typed/format.rs`：value pack，不承载 stats/predicate scanner；
- `format_v3.rs`：只组合 optional column并在 full open调用跨制品校验。

所有新文件低于 3,000 行，`format_v3.rs` 继续低于硬门禁，不把算法实现堆回组合层。

## 验证门禁

1. stats deterministic/golden：empty/all-null/mixed、所有 kind、短/超长 UTF-8、Delete、多 schema；x86-64/ARM64 bytes一致。
2. corruption：header/directory/bounds/footer、重复 key、offset gap/overlap、present 超 rows、wrong identity/kind/digest，以及重封外层后的 value/stats不一致全部 fail closed。
3. may-match property：随机列与所有 operator；任何实际匹配存在时统计不得返回 false。
4. scan oracle：physical result逐 ordinal等于完整 typed decode后 scalar evaluate；pruned group 的 value read bytes必须为零。
5. 兼容：旧 Columnar/无 typed/无 stats显式 fallback或保守 evaluate；未知 optional stats不破坏 authority读取。
6. 资源：stats/value/candidate分别先准入后 I/O/写入，exact boundary、`+1`、source error、algorithm error和drop后归零。
7. 持久 ext4 30 对 A/B记录统计命中率、value bytes avoided、source/backend calls/bytes和P50/P95/P99；共享虚拟盘不替代独占物理 HDD cold/warm与双原生门禁。

## 实现与性能证据（2026-09-14）

实现按模块落在 `typed/statistics.rs`、`typed/predicate.rs` 和 `typed/scan.rs`，组合层只注册 optional column 并做跨制品核对。统计编解码覆盖全部 scalar kind、空字符串、超长 bound 省略、schema generation 冲突和 golden；`may_match` 的确定性伪随机 oracle 验证任一实际匹配存在时不得剪枝；三组集成用例验证被剪枝组的 value read 为零、候选上限失败原子且 reservation 归零。

[持久 typed statistics pruning A/B](../performance-reports/2026-09-14-typed-statistics-pruning-persistent-x86_64.json) 在 `/dev/sdd1` ext4 上以 release profile 完成 30 对、每臂 128 次交替 warm 样本。64 个 row group 中 62 个被统计剪枝，单次扫描只测试并返回 128 行；相对读取全部组选定列，source bytes 减少 69.51%，source calls 减少 63.54%，wall mean relative change 为 -82.92%（95% bootstrap CI -83.27%～-82.39%）。CRC 运行时选择 x86 PCLMULQDQ。

该环境是 WSL2 virtual disk，warm page cache 下 leaf physical read bytes 为零且 host 非独占，因此证据只关闭持久虚拟盘软件消融门禁，不关闭独占物理 HDD cold/warm、QD 矩阵或原生 ARM64 门禁。

## 非完成声明

本物理 API 是 MVCC merge 的输入，不是最终查询。Manifest v6 projection binding 已由 ADR-0169 实现，物理 ordinal 到 ResourceID 和 fallback group 全补集已由 ADR-0170 第一阶段实现；跨 Base/Run/memtable 的完整候选补集与 winner-first、LocalStorage 分页/deadline 和 Engine authority fallback/ACL/双时态复核仍需后续实现。在这些完成前需求追踪保持 Partial。

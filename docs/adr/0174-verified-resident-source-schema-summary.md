# ADR-0174：校验派生的有界 Row-group Source Schema 摘要

- 状态：Implemented；物理 HDD 与双原生架构性能认证保持开放
- 日期：2026-09-15
- 关联：ADR-0031、ADR-0043、ADR-0084、ADR-0169～0173

## 问题与目标

ADR-0173 已能在 fallback group 的 authority header 中排除无关 source schema，但仍会为
每个 fallback group 再发起 authority 读取。旋转介质的低队列深度延迟主要由不可合并的
读取次数决定；只减少返回的 ResourceID 而不减少读取，不能完成 HDD 路径优化。

本决策为每个已打开 row group 保存一个受限、校验派生的 source schema 摘要。typed fallback
和旧 projection 文件的 schema-filtered visitor 可以在读取 group authority 前，用摘要证明整个
group 与目标 source schema 不相交。它不改变 MVCC、tombstone、point resolve、当前 projector
复核或任何公开查询语义。

## 为何暂不新增磁盘格式

Manifest 绑定的 v3 deferred open 当前已经必须读取每组 authority 元数据并验证独立列 CRC，
由其建立 ResourceID 顺序、commit 范围、payload ordinal、membership 和 group 边界证明。full
reader 与 v2 compatibility reader 同样会先得到已校验的完整 header/row。此时另加一份持久
schema 列或 segment-directory 变体会产生重复字节、额外格式迁移和新的损坏组合，却不能减少
现有首次打开的 authority I/O。

因此第一阶段从打开流程已经校验的 header/row 生成摘要，并将其作为 immutable
`GroupMetadata` 的私有成员驻留。它能消除查询阶段对明确无关 group 的第二次 authority
读取，但不计作 segment-open I/O 节省。只有分层收据证明首次打开或 metadata footprint 已成为
主要瓶颈，才另行设计包含 ResourceID/order/commit/source schema 联合证明的新版分级目录；不能
只增加一个孤立 schema 列后声称优化了打开路径。

磁盘字节、Manifest、v2/v3 version、CRC 多项式和 projection pack 均保持不变。因此同一输入
在 x86-64 与 ARM64 上的 canonical bytes/digest 不受本决策影响。

## 摘要模型与内存边界

新增 storage-columnar 内部类型 `SourceSchemaSummary`：

- `Ranges`：按 `type_url` 字节序规范排序、去重的有限项；每项记录该类型在 group 全部物理
  行中的最小与最大 `schema_version`；
- `Unavailable`：distinct type 数或 retained type-url bytes 超过固定硬上限，或未来 reader
  无法提供可信输入。该状态只能走原有 authority fallback，绝不能解释为“不包含目标”。

构造器消费所有物理行，包括 `Put` 和 `Delete`。同类型的 min/max 是保守闭区间：中间版本
即使不存在也只会产生 false positive，不会 false negative。摘要只有在目标 `type_url` 不存在，
或其闭区间与 selection 的 source schema 闭区间不相交时，才返回 `DefinitelyAbsent`；其余情况
返回 `MayContain` 并执行现有 header 筛选。

硬上限初始设为 32 个 distinct type、8 KiB type-url 内容。构造过程不得先建立无界 map 再截断；
达到上限即释放临时项并转为 `Unavailable`。摘要值、容器和字符串的 retained estimate 纳入
segment metadata 收据；构造临时内存继续由打开流程既有的 row/header admission 覆盖。所有
计数使用 checked/saturating 转换，不依赖 `usize` 的持久布局。

## 查询算法与模块边界

`storage-columnar::model` 只负责摘要构造、保守相交判定和 retained-byte 估算；它不依赖 typed
registry。`typed::candidate` 将已由 registry/digest 绑定的 `TypedSourceFilter` 映射为查询范围：

1. `MatchedOrdinals` 保持原算法，仍需 authority 将 ordinal 映射成 ResourceID；
2. `PrunedByStatistics` 保持零候选；
3. `FallbackRequired` 且摘要证明不相交时，整组零 authority I/O，全部行同时计入 source-schema
   剪枝与 summary 剪枝；
4. 摘要为 `MayContain/Unavailable` 时，读取已校验 authority header，再逐行应用 ADR-0173 filter；
5. projection-unavailable segment 的 schema-filtered all-ID visitor使用同一 group 判定；无 selection
   的通用 all-ID visitor 不得改变语义。

保守 candidate admission 同样使用可信摘要：可证明无关的 fallback group 上界为零，其他
fallback group 仍按完整 row count 计。这样大量无关 group 不会在任何读取前造成虚假的
candidate-limit/memory 拒绝；visitor 的实际计数仍不得超过准入上界。

Local/Engine 不复制摘要算法，只聚合 storage-columnar 收据。delta 未经过 row-group 打开流程，
继续逐 header 使用 ADR-0173 filter，不伪造 summary 节省。

## 完整性、CRC、压缩与 SIMD 决策

摘要只从已经通过格式、长度和 authority CRC 检验的输入派生，不接受调用方或 Manifest 注入。
它是负向加速提示，不是新的权威数据；`Unavailable` 必须安全回退。CRC 仍为格式稳定的
CRC-32/ISO-HDLC，共用已具备 portable slicing-by-8、x86 PCLMULQDQ/ARM CRC runtime dispatch、
启动自检和强制策略的 checksum adapter；本切片不重复实现 intrinsic，也不把 CRC 换成 CRC32C。

Raw、LZ4-fast、Zstandard level 1 继续通过版本化 page-codec registry、编码/解码长度上限和
encoded/decoded CRC。该摘要不压缩：其数据来自已解码 authority 且总量有 8 KiB 硬上限，加入
压缩会增加常驻状态和查询分支而不减少磁盘字节。

本算法的热循环至多检查 32 个短摘要项，且 HDD 收益来自消除读取。没有 profile 证据时不新增
SIMD kernel。若之后 profile 显示摘要相交成为 CPU 瓶颈，应先比较排序二分与哈希摘要，并遵守
portable authority、runtime dispatch、x86-64/ARM64 差分和至少 10% E2E 收益门禁。`io_uring`
与 Direct I/O 同样不由本决策启用；低队列深度旋转盘上减少请求优先于扩大并发。

## 收据与兼容

只增兼容字段：

- segment open：summary available/unavailable group 数和 retained bytes；
- candidate/ID visitor：`summary_pruned_groups`、`summary_pruned_rows`；
- Local/Engine：`schema_summary_pruned_file_groups/rows`。

`summary_pruned_rows` 是 `schema_pruned_file_rows` 的子集，不能重复加入总剪枝数。authority
source/backend bytes/calls 必须真实减少才算 I/O 收益。新 JSON 字段提供 serde default，旧 trace
仍可解析。旧磁盘文件无需改写，v2、v3 minor 0/1/2 都从各自已校验 authority 输入生成相同摘要。

## 实现前硬门禁

1. 摘要覆盖 target/unrelated 的 Put、Delete、schema 边界、同类型版本空洞、32/33 type 和
   8 KiB 边界；任一 target tombstone 都使 group 保守进入 authority 路径。
2. v2、v3 full、v3 deferred 和旧 minor fixture 生成等价摘要；损坏 authority/CRC 仍在摘要可用前
   失败关闭。
3. 可证明无关 group 的 candidate authority read 为零；mixed/overflow group 回退且与独立
   authority oracle 完全一致。
4. 摘要剪枝纳入 candidate 上界；limit、deadline、memory rejection 不返回 partial result，重试不
   泄漏预算。
5. Base、Run、delta、当前/历史 snapshot、type change、delete/recreate 和跨 group 同 ID 的 Engine
   E2E 与 authority baseline 一致。
6. workspace test、strict Clippy、format、formal-doc、architecture、3,000 行单文件门禁通过；
   x86-64 与 ARM64 交叉构建/golden bytes 门禁保持阻断。
7. 在非 `/tmp` 的持久工作盘重跑三 codec、七场景、30 对交替工具，报告候选、summary/header
   剪枝、authority calls/bytes、P50/P95/P99 和 oracle。共享虚拟盘只能给 regression evidence；
   物理 HDD 与原生 ARM64 runner 才能关闭发布性能门禁。

## 预期与停止条件

预期 pure-unrelated fallback group 从每次查询一次 authority metadata read 降为零；mixed group
调用数不变。若 production harness 未显示 authority calls/bytes 的确定下降，或 P95/P99、驻留
metadata、打开延迟违反 ADR-0031 回归阈值，则不将该路径作为默认优化，并根据收据决定回退或
设计联合持久目录。任何性能结论都必须区分首次打开、warm query、OS cache 和真实物理 HDD。

## 实施证据

实现位于独立的 `storage-columnar::source_schema_summary` 模块；v2、v3 full 与 v3 deferred
reader 均从各自已验证的 authority 输入构造同一摘要。typed fallback 与 projection-unavailable
visitor 共用负向判定，candidate admission 同步扣除可证明无关 group。Local/Engine 只聚合
summary group/row、header I/O 与驻留字节收据。32/33 distinct type、8 KiB、schema 空洞、目标
tombstone、旧 minor、CRC 损坏、limit/deadline/memory 和固定快照 E2E 均有自动测试。

同规模 `${PERSISTENT_DIR}` production harness 连续两轮共完成 2,520 个正式测量执行，逐样本 authority
oracle 与收据硬断言全部通过。mixed-current 每次查询跳过 4 个 group/512 行；candidate source
从 14 次/65,811 B 降至 10 次/34,901 B，authority header 从 6 次/59,351 B 降至
2 次/28,441 B。候选、fallback 和 point-batch ID 保持 55、39、12，证明只消除了重复 I/O，
未删掉 MVCC 补集。

两轮共享 WSL2 Virtual Disk 的 wall P95 在 codec 间和轮次间不稳定，未形成可用于默认切换的
一致结论；报告没有 cache eviction 或 leaf-device 物理读取证据。因此结果只证明逻辑 I/O
确定下降，仍标记 `persistent_regression_only`，不关闭物理 HDD、cold cache 或原生 ARM64 门禁。
原始报告保存在执行机持久工作盘的仓库外路径，摘要见
[Engine Typed HDD 验证记录](../ENGINE_TYPED_HDD_VERIFICATION.md)。

提交 `0670efb` 的 clean-head报告还证明每个codec的6个group摘要全部available、合计驻留448 B；
0个 unavailable 不代表回退未经测试，33种类型和超8 KiB输入的自动测试会强制回到authority。

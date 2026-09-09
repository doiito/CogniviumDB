# ADR 0049：经验证提交区间的点查短路与不可变文件读视图

- 状态：Accepted / Implemented；完整性能门禁未通过，负路径退化与原始证据见 PERFORMANCE
- 日期：2026-09-09
- 关联：ADR-0028/0037/0044/0046～0048；HDD source/page 读放大、共享快照与历史一致性

## 已验证的问题

LocalSnapshot 每次复制 Base/Run Arc 数组，点查又收集所有 Run reader，进入通用跨 source 归并。通用归并器必须读取各 source 的可见头部，检查相同 MVCC key 是否重复，然后选 winner。即使最新 memtable 已有完整值或 tombstone，也仍读取旧文件；同一 SegmentReader 中，同 ID 跨多 row group 的历史也逐组读取。这保留了正确性，但忽略了 LocalStorage 已持久证明的提交区间顺序，造成 HDD 上不必要的串行元数据访问。

现有 Manifest v4 验证 Base rows 的 commit <= B，按 ID 互斥；Run 的 coverage 从 B+1 连续、不重叠地覆盖至 D，每个 Run 实际行版本都在其 coverage 中；memtable 只保存 D 之后的提交。v2/v3 reader 打开时深度验证全文件 CRC/强摘要、组内及跨组严格 `(ResourceID, commit_seq)` 顺序。上述事实允许专用短路，但不能把它推广到任意 reader 列表。

## 模块和实施计划

1. 新增 `storage-local::read_view`，把 Manifest 与已验证 Base/Run reader 作为单一不可变 `Arc<FileReadView>` 保存。State 只持有这一文件视图及独立共享 delta；禁止保留第二套可独立修改的 manifest/bases/runs。构造时验证结构、实际 reader 数量、Base ID/版本范围和 Run coverage/版本范围，并匹配已验证文件长度/摘要/CRC；legacy JSON 已在转换 reader 前验证原文件，转换后仅绑定逻辑范围。新视图在所有持久发布前构造成功，随后一次替换；失败不安装。
2. 打开、freeze、compaction、checkpoint（含 crossing residual）、history augmentation 都通过该构造器。Snapshot 在同一 State read guard 内捕获文件视图、delta root、head/请求序号，文件集合变更后旧快照仍 pin 旧 Arc。文件快照捕获不再逐次 clone 全部 reader 数组。
3. LocalSnapshot 点查走已验证区间路由，通用 storage-delta merge API 保持原有重复键检查与无序/重叠 source 语义。扫描/维护依旧完整 k-way merge，本轮不做无证明的统计下推。
4. SegmentReader 点查利用其打开时验证的全文件 key 顺序，反向访问候选 row groups，找到首个 `commit <= S` 的同 ID 版本即返回。缓存、v2 block 校验和 v3 延迟物化仍复用已有实现，不读/复制被覆盖 payload。
5. 完整历史/边界/损坏/维护及并发 oracle → source/page 计数硬断言 → 实际 HTTP memtable/run 路由 → 持久文件分项 A/B → 本地与原生双架构/双向备份门禁。

## 正确性证明与算法

对固定视图和 snapshot S：

- 先查 delta floor。命中记录必须 `D < commit <= S <= captured_head`，因此任何文件版本均更旧；Put 和 tombstone 都是最终答案。校验失败返回 corruption，不用错误数据短路。
- delta 未命中时，对 coverage_start 二分跳过完全未来的 Run，再按 coverage 逆序访问。键范围或实际 min_commit 可安全排除的 Run 不读文件。某 Run 返回一个可见版本，所有更旧 Run/Base 的最大提交都严格小于它，故可停止；没有该 ID 或只有未来版本则继续旧 Run。
- Run 全部未命中后，按有序互斥 Base ID 范围二分，最多访问一个 Base；仍用 S 过滤历史。S 可以小于 B，不能误把整个 Base 跳过。
- 每个 Segment 中同 ID 的候选组遵循严格递增 commit。反向扫描时，右侧所有已检查组都没有 `commit <= S` 的该 ID，当前组的可见 floor 因此是全文件 winner；更左侧组不可能更新。group 的全局 min_commit 只作为保守未来排除，不假定它就是该 ID 的最小 commit。
- tombstone 是终止答案，不把 None（未命中）和已删除混淆；A→B→A、删除→重建、空 mutation commit、稀疏 ID、混合 schema 与 crossing checkpoint 保持语义。

完整覆盖必须来自绑定的不可变视图，不能用“最后一个文件看起来更新”或最大 seq 推测。新 Manifest 结构若引入范围局部 coverage，必须重做证明/构造器，不能继承本路由默认开启。所有源的深度校验仍发生在打开和发布；通用 verify/scrub 继续读全库。本次点查只校验实际依赖的页，不承诺在一次已被新版本覆盖的查询中发现其他旧页的事后损坏；损坏未被读取不等于其被修复或可跳过启动校验。

## 观测与预算

增加 point 的 delta 命中、Run 探查、future/ID 范围剪枝、Base 实际触碰等低基数计数。定义“触碰”为实际调用候选 reader（页 cache hit 仍算），物理 source I/O 沿用 ByteSource counters；二者不能混用。delta 命中必须使 source read calls/bytes 与 lazy metadata/payload 计数均不变。固定 1/4/16 sources、高版本链时记录 source/page/extent、读取字节、materialization、P50/P95/P99 和原始样本。

FileReadView 只共享已存在的有界 reader 元数据，不引入全量 ID 目录、payload 副本或另一份持久真相。旧视图由 lease/Arc 延迟回收，仍受既有活跃文件数与磁盘保留策略；完整全进程预算仍是独立未完成要求。文件格式、WAL、CRC、压缩默认和同步耐久语义均不变。

## 必须验证的边界

- 独立全历史 BTree oracle 的所有 snapshot；连续/稀疏 ID、不同类型/schema、重复更新、删除/重建、缺失与未来记录；generic overlapping sources 仍拒绝重复键。
- 1/4/16 Run、当前 delta hit、最新/旧 Run hit、Base hit/miss；零 cache 下 delta hit 零文件读、最新 Run hit 不碰旧 Run/Base，历史点读正确跳过未来 Run。
- 一个 ID 跨大量组与混合邻居 ID 的组边界，v2/v3、Raw/adaptive、可缓存与不可缓存路径一致；最新单 ID 只读一个候选组，旧 snapshot 读量按实际必要组计。
- FileReadView 拒绝篡改 coverage、颠倒 Run、错 Base 范围、实际版本超界；构造失败发生在 Manifest/CURRENT 持久切换前。空库/空提交和 u64 边界正确。
- freeze/compaction/任意 target checkpoint/history migration 后旧快照保持答案和文件 lease，新快照读取新视图；并发读写和备份不混代。
- 真实 HTTP 验证非空 memtable 的 Resource 当前/历史读取不增加文件 source I/O；文件路径与现有损坏/readiness 检查保持 fail-closed。
- 30 样本交替 A/B 使用改造前通用合并作为 oracle 与旧读取工作量基线；不能用修改后同一短路函数充当旧算法。真实工作盘但 OS cache 未受控时只报告暖缓存/未知，不声称 HDD 冷读或完整 SLO。
- 3000 行、safe/依赖方向、fmt/clippy/workspace、auto/portable × Raw/adaptive E2E、原生 x64/ARM64、audit、双向 backup 均阻断；性能收益和不利结果一并记录。

## 负路径细化设计（首轮 A/B 后，实施前）

`cf4e81f` 的 30 样本包含 1/4/16 Run、Raw/adaptive、零驻留与真正可驻留的 64 MiB/256 group cache。缺失键位于每个第一组的范围内，强制最大候选读取；初始较容易的目录 gap 样本另存，不冒充该最坏场景。热 cache 16 Run 缺失查询的平均配对耗时 +4.76%（95% 区间 +3.22%～+6.25%），不能宣布通过无回归门槛。原始报告 `routing-raw/adaptive/cached.json` 保留。

检查可移除的固定开销：当前每个被探查/剪枝 Run 都单独更新共享原子计数；Segment point 即使没有可见候选组仍先获取 cache 工作集状态。下一步仅细化执行成本，不改变覆盖证明或持久格式：

1. 点查文件阶段使用栈上计数累计实际 reader 触碰及 future/range 排除，在成功/未命中/返回错误后各计数最多一次原子合并。进度中的中间计数不对外保证；query 返回后语义与原计数一致。memtable 快路不新增分配、文件探查或统计数组遍历。
2. SegmentReader 先确定首个可见候选组，空/全未来直接返回；只有存在候选时才查询 cache 工作集。复用该候选迭代器，不二次 seek，不增加 payload 物化。
3. 原始和细化后报告分别保留，最新/历史/缺失/Delete 全部重测；最坏缺失仍可能读全部来源，不能用 CPU 优化声称消除了 HDD 读放大。原生双架构与真实磁盘尾延迟门槛保持 pending。

## 实施验证记录

代码按上述模块落地，所有文件视图发布点都先构造并验证新视图再持久切换。完整历史、维护 pin、并发、CRC/范围身份拒绝、空提交/u64 边界和覆盖/胜出文件截断测试通过。真实 HTTP 四组合验证 memtable 当前/历史对象及 closure 三次以上 delta 命中，source/metadata/payload 读取计数保持不变。通用 overlap/duplicate 验证未删除。

30 样本持久文件对照证明新版本短路显著减少所需来源，但热 cache 负路径仍有回退；详见 PERFORMANCE 的全部早期/最终报告。先记录并细化固定成本，仍不宣称跨架构端到端或真实 HDD 性能达标。完整全进程内存治理、专用冷索引、范围 filter/source cap 与局部 checkpoint 继续作为原始全目标的未完成项。

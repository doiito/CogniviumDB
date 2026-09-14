# ADR-0170：MVCC 安全的类型化候选查询链

- 状态：Accepted（第二阶段 LocalStorage 固定快照 MVCC/权威复算已实现；continuation 与 Engine 领域复核待完成）
- 日期：2026-09-14
- 前置：ADR-0075、0158、0160、0165～0169；Engine 接入见 ADR-0171

## 问题

ADR-0168 的物理谓词扫描返回 row-group ordinal，并明确不代表 snapshot winner。仅把匹配 ordinal 转成结果是不正确的：同一 ResourceID 的新版本可能删除、改变类型或改成不匹配值；反之，缺少 typed capability 的旧 Base/Run 和当前 memtable 也可能包含匹配 winner。只过滤陈旧候选能去除 false positive，不能补回从未进入候选集的新对象。

Manifest v6 已能证明哪些不可变 source 可安全读取 typed statistics/value。下一步需要把该证明、完整候选补集、统一 MVCC winner selection 和当前 projector 的权威复算组合成一个有界查询链，并保留分页、deadline、I/O 收据及 HDD 友好的批量读取。

## 决策

### 两层 API

`storage-columnar` 新增物理候选原语。它在一次固定 `SegmentReader` 上：

1. 执行 ADR-0168 的统计裁剪和 typed value 比较；
2. 对 `MatchedOrdinals` 只读取对应 row-group 的 authority metadata 并返回 ResourceID；
3. 对 `FallbackRequired` 返回该组全部 ResourceID，形成完整补集；
4. 对 `PrunedByStatistics` 不读该组 authority metadata；
5. 保留物理重复 ID，绝不在本层选择版本或声称业务可见性。

`storage-local` 新增 Manifest-bound snapshot typed scan。它对每个 source 独立选择：

- `Eligible`：使用物理候选原语；
- `Unavailable`：读取该 source 全部 authority header ID 作为补集，不触碰 typed extent；
- memtable：加入 snapshot 之前全部可能 ID。

所有 ID 经过受预算的排序去重后，复用现有 batch point resolver，在固定 snapshot 对 Base、Run 和 memtable 选择唯一 winner。只有 winner 是 Put 且当前 registry projector 成功投影、目标字段 identity 与类型匹配、当前 predicate algorithm 对权威投影返回 true，才进入结果。最终输出来自 winner 的 authority payload；typed 列和统计永远不是返回真相。

### 候选完整性与失败语义

设 `E` 为有完整 Manifest proof 的 sources，`F` 为其余 file sources，`D` 为 memtable：

```text
candidates = typed_matches(E) ∪ all_ids(F) ∪ all_ids(D)
result = authority_predicate(mvcc_winner(candidates, snapshot))
```

`typed_matches(E)` 可以包含旧版本及重复项，但不得漏掉 source 内真实匹配的物理版本。`all_ids(F/D)` 是能力缺失时的完整性补集。point resolve 必须查询所有 sources，不能只回到候选来源，否则新 tombstone 或新不匹配版本会让旧匹配复活。

可解释的 optional capability absence 进入 fallback；已读取的 CRC、digest、offset、schema identity 损坏必须 fail closed。候选、point resolve 或权威 projector 任一步超限都返回无部分成功的稳定错误。分页 continuation 绑定 snapshot、registry digest、predicate digest 和 exclusive last ResourceID；不允许跨 generation 漂移。

### 资源与收据

请求具有独立硬上限：physical candidate rows、candidate ID bytes、unique IDs、authority materialized bytes、result rows/bytes、source I/O bytes 与绝对 deadline。候选内存按容器、ResourceID 内容、排序 scratch 和去重输出的同时存活峰值先准入；fallback group 的全部行计入相同上限，不能绕过 typed match limit。

收据至少报告：eligible/unavailable Base 与 Run 数、delta rows、groups pruned/evaluated/fallback、typed statistics/value calls/bytes、authority header calls/bytes、physical/unique candidate 数、point-resolved winner 数、fallback winner 数、projected/evaluated/matched 数、payload calls/bytes，以及 source/backend/device 分层工作量。错误收据不可伪装成零工作。

### LocalStorage 第二阶段详细合同

第二阶段先在具体的 `LocalStorage` capability 上提供固定快照查询，不把 columnar 物理类型反向注入基础 `storage-api` 依赖层。公开入口由 `LocalStorage::typed_snapshot(seq)` 取得持有 Manifest/Run/Base、delta root、codec registry 与共享查询内存池的 `LocalTypedSnapshot`；其 `scan(request)` 在该固定视图内完成，不重新读取当前 generation。Engine 后续通过自己持有的具体 LocalStorage authority repository 接入，并在领域层复核，不依赖向下转型的 trait object。

`TypedSnapshotScanRequest` 明确携带 selection、predicate、physical/unique/result row 上限、候选/物化/projector/结果 byte 上限、point batch rows、绝对 deadline 与可选 source observer。所有上限必须非零，point batch 与物化上限不得超过 storage 配置，其余上限还受共享 metadata memory 父账户约束；selection 必须由同一固定 registry 的 schema 构造，predicate algorithm 必须在该 registry 中可用。首版返回单个原子结果，不提供会让调用方误以为已稳定的弱 continuation；带 generation/snapshot/registry/predicate 摘要的分页令牌在第三阶段独立加入。

候选收集器在任何 source header I/O 前，按请求 physical 上限一次性准入 `Vec<ResourceId>` slots、最大 ResourceID 内容与排序 ordinal scratch 的同时存活上界。每次 push 仍检查实际 row/byte 计数；source 失败、deadline、allocation 或超限均丢弃整个结果并由 RAII 释放。排序后原地去重，不另建同规模 ID 副本；保留的候选内存直到查询结果完成，避免预算先释放而 allocator 仍持有容量。delta 仅加入 `commit_seq <= snapshot` 的 ID，文件 source 可保守加入未来物理版本，最终 point winner 仍是唯一权威。

columnar 增加 visitor 形态而不是要求 LocalStorage 同时持有每个 source 的候选向量：eligible source 访问 typed match/fallback ID，unavailable source 访问全部 authority ID。visitor 收据只描述 source 内物理工作，聚合、排序、去重和最终物化由 LocalStorage 独立计费。point resolver 按已排序的唯一 ID 分块；每个 winner 的 payload 只物化一次，然后以当前 registry `project`，校验 projected schema digest 和目标 field identity，再由当前 predicate registry 复算。Delete、无当前 schema、schema identity 不符或 predicate false 均不返回；projector/registry 错误失败关闭。

第二阶段首个实现提交必须覆盖混合 eligible/unavailable Base/Run 与 delta 的 update/delete/type-switch oracle、候选 `N/N+1` 拒绝、deadline、payload 最终读取、pruned source 不读 header，以及所有成功/失败/drop 路径共享内存归零。配置与收据字段放在独立模块，禁止继续扩大 `snapshot.rs`、`read_view.rs` 或 Engine 单体文件。

## HDD 与硬件加速设计

authority metadata 是候选映射的窄读取路径，不读取 payload。先按 `file generation + logical offset` 排序，只在同一文件内合并连续 metadata ranges；初始 extent 目标 256 KiB，扫描可在浪费字节、deadline、取消响应和父内存允许时自适应至 1～4 MiB。不同文件的 offset 不比较，单 HDD 默认保持浅队列；解码和谓词计算可以与设备读取流水并行，但不得造成无界 read-ahead。

CRC32C、BLAKE3、页压缩继续复用共通运行时分派与 portable authority。固定宽度 typed compare/bitmap 可增加对象安全的 batch kernel：x86-64 与 ARM64 分别运行时选择 SIMD，scalar 结果逐 bit 作为 oracle。`io_uring` 只作为 `ByteSource`/positioned-read SPI 的可选 backend，并与 pread 在相同缓存、QD、extent、结果和 durability 下 A/B；没有稳定 P95/P99 或吞吐收益时不改变默认后端。

性能测试根必须位于持久文件系统。tmpfs 只可用于功能测试，不进入 HDD 报告。报告同时记录文件系统 logical I/O、leaf block I/O、缓存状态、设备型号/旋转属性、压缩比、CRC/codec dispatch、CPU 时间和长期维护债务。

## 模块拆分

- `storage-columnar/src/typed/candidate.rs`：ordinal 到 authority ID、fallback 补集、预算和物理收据；不实现 MVCC。
- `storage-local/src/typed_scan/contract.rs`：请求、continuation、结果和稳定收据。
- `storage-local/src/typed_scan/candidates.rs`：逐 Manifest source 资格与全补集收集。
- `storage-local/src/typed_scan/resolve.rs`：排序去重、batch point winner 和权威 projector 复算。
- `storage-local/src/typed_scan/mod.rs`：固定 snapshot 编排；不包含领域 ACL/双时态策略。
- Engine authority adapter：把 storage 结果再次执行 tenant、ACL、system/valid time、Claim/Evidence 规则。

任何文件保持在 3,000 行以内；候选算法不得重新堆回 `format_v3.rs` 或 Engine 单体文件。

## 验证门禁

1. columnar oracle：所有 group state、重复版本、Delete、多 type/schema；候选逐项等于 typed match加fallback全组，pruned group 的 authority/value bytes 为零。
2. MVCC property：随机 Base/Run/memtable、更新/删除/类型切换、任意 snapshot；结果严格等于“全量 authority winner 后投影过滤”。
3. capability：exact Manifest proof 才读 typed；unbound/mismatch/旧格式完全补集且 typed I/O 为零；混合 generation 不漏行。
4. 预算：每项 exact、`+1`、checked overflow、deadline、source error、projector error、drop/unwind 后 reservation/lease/device permit 归零。
5. 持久化：checkpoint、range checkpoint、compaction、重启、备份恢复、schema generation 切换和旧 snapshot pin 保持相同结果与 continuation 拒绝规则。
6. E2E：Resource/Claim exact/range/prefix/null 跨当前与历史 snapshot，索引异常时整路回退，最终 ACL/双时态/Evidence 门禁不变。
7. 非功能：全 workspace test、strict Clippy、architecture/formal、单文件行数、x86-64 与原生 ARM64；真正 HDD cold/warm × QD 1/2/4 × selectivity/列宽/维护干扰至少 30 对交替样本。

## 实施顺序

1. 先实现独立 columnar candidate mapping 与 source receipt/property tests。
2. 实现 storage-local 请求合同、资格分派、全补集和受预算去重。
3. 接入已有 lazy batch point resolve，再用当前 registry 对 winner payload 复算。
4. 增加分页 continuation、Engine authority adapter、故障/E2E 矩阵。
5. 最后才分别评估 metadata extent 合并、SIMD batch、异步 I/O 与压缩策略；每项独立消融并保留 portable/pread 回退。

## 非完成声明

第一阶段已在 `typed/candidate.rs` 实现：匹配 ordinal 只映射选中 authority header，fallback group 纳入全部 ID，统计已剪枝组不读取 authority metadata；fallback 与 typed match 共用原子 candidate limit，ResourceID 容器和最坏内容在 header I/O 前准入并在结果 drop 后释放。收据分离 typed predicate 与 authority metadata source work。测试覆盖 prune/evaluate/fallback 三组组合、payload 零读取、候选精确边界和拒绝前 header I/O 为零。

第二阶段已以独立 `typed_scan/{contract,candidates,resolve}.rs` 实现 `LocalStorage::typed_snapshot(seq)`：固定 Manifest/delta/registry，按 Manifest proof 分派 eligible typed visitor 与 unavailable 全 authority-ID visitor，加入 snapshot 前 delta 补集，受共享父内存治理地原地排序去重，再分块调用全 source point winner。最终 Put 由当前 projector 重投影、schema/field identity 交叉验证并用当前 predicate algorithm 复算；Delete、无匹配 schema、type/schema switch 和 false winner 均不会让旧匹配复活。候选、point batch scratch、authority materialization、projector scratch/output 和结果同时存活峰值在 I/O 前准入，结果 permit 保留到结果 drop。测试覆盖混合 unbound Base/bound Run/delta、统计剪枝不读 header、更新/删除/type switch、精确 `N/N+1`、deadline、结果超限和成功/失败/drop 内存归零。

ADR-0171现已把无relationship/no-access-path的Resource/Claim scan接入Engine：锁外执行tenant候选后复用authority identity/closure解码，并重新执行时态、全部谓词与投影门禁；成功trace公开candidate/authority/closure的resident/source/backend证据。分页continuation、请求级source-I/O byte中断、错误路径的结构化部分收据、index失败后二级typed路由、Claim-Evidence关系路径及持久HDD收据仍未实现，因此本ADR保持Accepted。物理HDD和原生ARM64仍是独立开放门禁。

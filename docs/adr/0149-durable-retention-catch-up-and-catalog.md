# ADR-0149：耐久Retention连续追平与独立Catalog

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0134～0148、HDD存储最终优化设计第8、9、12、14、16、18节

## 问题

ADR-0148已经能在一次固定delta snapshot上组合HDD base和内存delta，但delta尚未由Engine的耐久提交连续生成，也没有
独立生命周期真相。只扫描当前Resource/Claim会遗漏已经发生后又被覆盖的key迁移和tombstone；只把watermark跳到最后见到的
提交会把空洞伪装成完整覆盖。通用Index Catalog的`advance_all`会在没有Retention运行时确认的情况下推进Ready/Active记录，
因此不能用于Retention。

## 决策

### 1. 耐久提交顺序游标

Authority端新增内部的有界durable-record visitor。调用方固定一个已持久化head，按连续`commit_seq`构造最多256个point key，
通过同一不可变storage snapshot批量读取；每行必须同时匹配规范key、type URL、schema、物理commit和DurableRecord内部commit。
缺行、重复、乱序、格式漂移或中途错误均失败，不允许扫描HashMap当前态猜测历史。

游标只拥有一批key/row，批次结束即释放；底层读取继续使用现有父内存和设备I/O governor。deadline在构造批次、每次读取及
每条回调前检查。它不是新的WAL，也不改变WAL裁剪条件。

### 2. old/new权威投影差分

每个耐久提交都产生恰好一个`RetentionDeltaBatch`，包括与Retention无关的空批次。投影器读取提交前`seq-1`与提交后`seq`
的固定authority view，并按四表规范生成old/new集合：

- Resource upsert/delete比较Schedule或Chunk；key变化先删除old-only，新增/变值写Put；同key变值只写一个Put；
- 新Evidence若带Artifact强绑定则写Evidence Put；无绑定不产生关系；
- 新Claim按每个Evidence展开Claim Put；Claim状态迁移比较旧新展开集合并更新`eligible_for_expiry`；
- 其他提交生成空批次，但仍从`seq-1`严格推进到`seq`。

差分以`(table, canonical_encoded_key)`排序并拒绝重复。post-authority重新投影必须与DurableRecord声明的新状态一致，避免只信任
WAL payload。每commit的mutation数、临时key/record所有权及delta apply scratch均有硬帽，并共享Retention父内存账户。

### 3. 连续追平与source-digest证明

catch-up请求绑定base publication中的`authority.head/source_digest`、固定durable head、最大commit数、最大单commit mutation数、
deadline及candidate预算。store的`base_seq`必须等于binding head，当前delta watermark必须位于`[base, head]`。

从base digest开始，对`(base, head]`每条DurableRecord重新计算既有authority source hash chain。已经apply的前缀只重算hash，未apply
后缀逐commit投影并原子apply；因此失败重试可从合法prefix继续，又不信任内存中的“最大序号”。最终hash/head必须与固定head的
epoch-2 authority coverage完全一致，然后固定snapshot校验delta四表。任何失败只留下已完整发布的连续prefix，绝不发布Ready。

### 4. 独立Retention Catalog

新增独立crate `cognivium-retention-catalog`，仅依赖Retention SPI/共通类型，不依赖Engine、HDD文件实现或通用Index Catalog。
Catalog以generation为键，状态为Building/Ready/Active/Retired/Reclaimed/Failed，记录：

- Retention descriptor和有界provider config；
- build target、base/delta watermark；
- Manifest强摘要、总字节、FullArtifact校验报告；
- authority base binding与publication digest；
- activation/retirement/reclamation commit及失败码。

Ready要求生产能力、完整artifact、`base_seq == authority.head == target_seq`且`delta_seq >= target_seq`。Activation使用
`expected_active` CAS，并要求调用方提供的`verified_through == activation commit`且不小于record watermark；Catalog不会随无关
提交自动推进。runtime watermark由实际overlay报告，重启后从artifact base按本ADR重建，不从Catalog伪造内存delta状态。

### 5. 发布、运行时和HDD边界

本ADR先交付可复用Catalog内核、耐久游标、差分与连续追平闭环；后续Engine发布事务才把Catalog事件写入统一WAL并安装Active
overlay。只有Catalog Active、runtime精确追到当前durable head、base/delta/authority交叉验证全部通过时，worker才能读取。

catch-up以point batch读取耐久记录和受影响authority对象，不重扫整个HDD generation；base构建仍走顺序外排、相邻extent、
逐页CRC和受控压缩。CRC/codec继续通过共通page-codec能力选择；SIMD、Direct I/O或异步I/O只能在x86-64与ARM64均有安全
fallback、且真实持久HDD A/B证明端到端P95/P99或维护吞吐收益后启用。本ADR不把tmpfs、热页缓存或虚拟盘结果记为HDD认证。

## 模块拆分

- `engine/authority/durable.rs`：连续耐久提交批量visitor与行交叉校验；
- `engine/retention_projection/delta.rs`：单commit old/new规范差分；
- `engine/retention_projection/catch_up.rs`：source chain、预算、prefix重试及最终校验；
- `crates/retention-catalog/`：独立生命周期状态机及不变量；
- 单元测试与持久storage集成测试分别覆盖纯算法和真实重开路径。

所有生产文件保持在3,000行以内；catch-up、Catalog、Provider和worker不合并回`engine.rs`。

## 验收

1. Resource retention key迁移、同key值变更、删除和类型变化产生精确Put/Delete；
2. 新Evidence/Claim、Claim eligible状态转换及多Evidence展开与全量authority oracle一致；
3. 每个无关commit生成空批次并严格推进，缺失/乱序/重复durable record失败；
4. 中途预算、deadline、内存、authority或delta apply失败只留下连续prefix，同请求重试收敛；
5. base source digest、重算chain与固定head coverage任一不一致时不得Ready/Active；
6. Catalog非法状态转换、generation回退、伪造FullArtifact、错误CAS及自动watermark推进均被拒绝；
7. restart从同一base重算到同一watermark与查询结果，过程内存和批次行数受硬帽；
8. strict Clippy、workspace、production fault/E2E、正式文档及3,000行门禁通过；
9. 原生x86-64/ARM64互开和真实物理HDD cold/warm/混合负载仍是最终发布硬门禁。

## 不采用

- 不从Engine HashMap当前赢家反推完整提交历史；
- 不用最后见到的最大commit或一个最终no-op填补中间空洞；
- 不让通用Index Catalog替Retention推进watermark；
- 不在Catalog中序列化或伪造易失delta树；
- 不以无条件SIMD、io_uring、Direct I/O或高压缩等级替代跨架构、真实介质验证。

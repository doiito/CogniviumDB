# ADR-0148：分页Retention Base/Delta流式组合Provider

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0134～0147

## 问题

ADR-0146的Provider只查询`base_seq == delta_seq`的不可变HDD generation，ADR-0147只提供严格连续的四表delta快照。
两者若由worker分别查询，会产生跨watermark撕裂；若先物化base结果再覆盖delta，tombstone较多时会截断分页，并使内存与
HDD读放大不可控。Evidence又是Artifact到Claim的内部桥，不能只合并公共dependency输出。

## 决策

### 1. 强绑定组合与固定快照

`PagedRetentionOverlayProvider::open`接收`Arc<PagedRetentionProvider>`和`Arc<RetentionDeltaStore>`，要求delta的
`base_seq`与base watermark完全一致、两者共享同一个父内存账户，并在开放前校验当前delta snapshot。Provider descriptor、
generation和不可变Artifact lease仍由base拥有；组合watermark固定为`(base.base_seq, delta.current_seq)`。

每次due/dependency/verify只捕获一次delta snapshot，随后释放store锁。并发apply发布新root不会改变进行中的查询；旧root的
真实节点费用由父账户保持到最后一个查询owner释放。dependency请求的snapshot必须等于该次捕获的delta watermark，否则在
HDD查询前失败关闭。

### 2. 流式有序合并

共通`MergedRetentionCursor`同时推进HDD range cursor和delta lower-bound cursor，以规范编码key比较：

- base key较小时返回base；delta key较小时返回delta Put或跳过tombstone；
- key相等时delta覆盖base，tombstone删除base；
- 两侧工作均计入同一个candidate/deadline/I/O预算，输出严格递增；
- 不收集完整base或完整overlay，也不在查询期间持有delta读锁。

due对schedule范围直接合并后过滤legal hold和应用exclusive continuation。dependency分别合并Chunk、Evidence和Claim原始表；
Evidence仅作为桥接，活动Evidence的Claim范围也在同一个delta snapshot中合并。所有最终Chunk/Claim仍先在硬帽内收集、排序、
拒绝重复并执行公共合同验证，最后才调用外部sink。

### 3. 内存、验证与失败语义

base已有operation reservation继续覆盖HDD tree/data、codec和输出集合；delta额外按最多并存cursor数、规范key和单条record
所有权预留read scratch。due最多1个delta cursor，dependency在Evidence游标内嵌Claim时最多2个。两笔reservation都来自
同一父账户且发生在相关I/O前。公开memory estimate使用checked arithmetic，retained包含base root和当前/被pin delta节点，
operation peak包含base上界与delta read/verify scratch的保守组合。

`verify`在固定delta snapshot上先完成base FullArtifact，再复核delta四表规范次序、record/key绑定和watermark；并发apply不
能让报告混合两个delta时刻。任何base/delta CRC、codec、预算、锁、内存或合同错误均返回失败，不回退到base-only结果。

### 4. Runtime边界

本阶段交付可被Engine持有和连续apply的组合Provider，但仍不直接写Catalog或启动删除worker。Engine接入必须从durable
authority为每个commit产生old-key Delete/new-key Put（无变化为空批次），从base连续追到固定head，完成历史引用真实性
交叉证明，再用独立Retention Catalog CAS发布Ready/Active。overlay硬帽失败必须令该generation精确降级并调度shadow rebuild。

## 模块拆分

- `provider/semantics.rs`：base与组合Provider共享的请求、dependency及错误合同；
- `provider/merge.rs`：只负责两路规范有序流的覆盖/tombstone合并；
- `provider/overlay.rs`：RetentionProvider适配、快照、内存与四表查询协调；
- `delta/config.rs`、`delta/store.rs`：read/verify scratch计划、base/父账户身份及固定snapshot校验；
- `publication/tests.rs`：真实持久发布后执行base+delta查询/并发/失败原子性闭环。

所有生产文件保持在3,000行以内，merge层不依赖Engine、Catalog、本地文件路径或具体ArtifactStore。

## 验收

1. base schedule被Delete、替换、legal hold和新Put覆盖，due分页顺序及exclusive continuation与完整oracle一致；
2. base/new Chunk、Evidence迁移和base/new Claim经原始四表合并后得到精确dependency集合；
3. dependency上限、重复、后页损坏或delta异常时sink保持空，只有sink自身失败可留下已接受前缀；
4. query固定旧delta snapshot期间并发apply不阻塞且结果不漂移，下一查询看到新watermark；
5. wrong base、独立父账户、stale dependency snapshot和delta校验失败在查询I/O/发布前拒绝；
6. due/dependency delta scratch及聚合父内存少1字节时零新增HDD payload I/O，错误/drop后归还；
7. composite verify覆盖同一base与固定delta snapshot，candidate/deadline/I/O预算失败不报告FullArtifact；
8. strict Clippy、全workspace、production fault/E2E、正式文档及3,000行门禁通过；
9. 原生x86-64/ARM64互开和物理HDD cold/warm认证仍作为独立硬门禁，不以虚拟盘结果替代。

## 不采用

- 不先截断base公共结果再覆盖delta；
- 不把Evidence桥接关系丢失后猜测Claim归属；
- 不在磁盘读取期间持有阻塞apply的store读锁；
- 不在delta错误时返回看似完整的base-only结果；
- 不因内存overlay无需磁盘I/O而改变CRC、压缩、SIMD或io_uring策略。

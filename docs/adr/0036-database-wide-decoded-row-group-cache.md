# ADR-0036：数据库级有界 decoded row-group cache

状态：Implemented
日期：2026-09-08

## 背景

Columnar v2 reader 已有选择性点读和有界 decoded row-group cache，但预算属于单个 `SegmentReader`。活动 Base、Delta Run、重建中的新 generation 和 pinned 旧 snapshot 都可各自持有 reader，因此进程实际 cache 上限是“单 reader 上限 × reader 数”，不能作为生产内存承诺。maintenance metrics 逐 reader 求和只能观测问题，不能阻止越界。

1m profile 还证明：工作集大于 cache 时，不应让顺序扫描污染热点或反复 materialize 整组来服务单点查询。扩大单 reader LRU 会恢复部分热扫描成绩，却重新引入不可证明的 RSS 上界。

## 决策

### 1. 所有权与模块

`storage-columnar/cache.rs` 提供不依赖 Engine、WAL 或文件系统的 `RowGroupCachePool`。一个 `LocalStorage` 在 open 时根据 `ColumnarLimits` 创建唯一 pool，并注入所有 Base 与 Run reader；reader clone、snapshot、checkpoint/compaction reopen 和 Manifest 恢复都共享它。`SegmentReader::open` 保留为独立使用者和测试的便利入口，内部创建私有 pool；生产组合根必须使用显式 pool API。

cache key 为经过 segment footer 强校验的内容摘要和 `first_row`。它不使用路径、地址或打开顺序，因此相同不可变 segment 的多个 reader 可以共享条目，文件名复用也不会串读。摘要比较使用完整固定宽度 bytes。

### 2. 硬预算与 admission

pool 同时限制 resident group 数和 decoded estimated bytes。单条目大于 byte limit 时直接 bypass；插入前必须驱逐到两个限制都满足。cache 内存统计只包含仍由 pool 持有的条目；正在被 cursor 使用的 `Arc` 是 request scratch/pin，驱逐时若仍有外部强引用则给予 second chance，不把仍被使用的内存误称为已释放。找不到可驱逐条目时本次解码结果仅交给调用者，不进入 cache，读请求保持正确而 cache 不超限。

每个请求同时最多拥有一个 row group 的 decoded scratch；该上界由 `row_group_rows`、`max_resource_id_bytes`、`max_type_url_bytes`、`max_payload_bytes` 和 group estimate 约束。未来 ResourceGovernor 可以在 cursor 创建前预留该 scratch，但不能把 pinned bytes 计入可驱逐 cache 预算。

### 3. 替换与并发

entries 以 `(segment_digest, first_row)` 查找，recency 以 `(logical_clock, key)` 独立有序维护，hit/insert/evict 为 `O(log N)`，禁止每次 miss 线性扫描全部条目。访问使用确定性单调逻辑时钟；同一锁内更新 entry 与 recency，任何 checked accounting 失败都返回稳定错误且不留下半更新。

解码在 pool 锁外完成，避免大 block codec 串行化。插入时再次检查 key：若并发线程已发布相同 group，则丢弃本线程的重复结果并返回 winner；不会重复记账。当前不在锁内等待 single-flight，因为慢解码持锁会放大所有 reader 的尾延迟；重复解码次数作为 metric，profile 证明需要后再引入分片 flight table。

### 4. 活动集合整体准入与 scan-resistant 策略

每个 reader 打开时按内容摘要向 pool 注册一次完整 decoded footprint；相同内容的多个 reader 只增加 owner count，不重复计算容量，最后一个 reader/clone/cursor 释放时注销并清理该内容的 cache entry。只有当前所有已注册内容的 group 数和 decoded estimate 总和都能放入 pool hard limit 时，reader 才允许全组 cache。任一上限不满足时，整个活动集合关闭全组准入：point 走 selective decode，scan 走逐组 owned streaming。禁止按“单个 reader 能放入”判断，因为两个分别可放入、合计不可放入的 reader 会在随机点查下交替驱逐并产生 cache thrash。

注册总量、owner count 和 cache entry accounting 在同一 pool 锁内原子维护；摘要重复但 footprint 不同视为内部损坏。cursor 第一次读取时固定本次准入决定，避免逐行加锁；并发 generation 切换即使改变后续准入，也只能影响 cache 策略，不能改变结果。该全有或全无策略优先保证稳定尾延迟和可证明内存，后续只有在 TinyLFU/分区 reservation 等策略用真实偏斜 workload 证明收益后才允许选择性 segment admission。

准入结论由注册锁内的精确 totals 派生，并以 release/acquire 原子布尔值发布。point selective fast path 只读取该布尔值，不争用全局 cache mutex；只有已整体准入的 cache hit/miss 才进入 LRU 临界区。注册完成后不得出现仍观察到旧准入结论的无同步 fast path，resident 的 groups/bytes 硬限制仍由插入锁二次执行。这样 generation open/drop 不进入每次 point 的固定开销，同时保留并发切换期间的容量安全。

选择性 point 不以点查触发全组 materialization。未整体准入的大 reader scan 也不污染 pool；整体可容纳的小数据库则在第一轮 point/scan 后形成热 cache。

本 ADR 不宣称解决大 reader 重复 scan 的 codec 成本。后续 decoded-column batch 应在固定全局预算下缓存轻量列状态并提供借用/批量 materialization；不得重新引入无界 `PhysicalRow` cache。

### 5. 指标

单一 pool 暴露当前 groups/estimated bytes/pinned groups，以及累计 hits、misses、insertions、evictions、oversized bypasses、capacity bypasses、duplicate decodes 和 pinned eviction skips。`LocalStorage` 直接读取一次 pool snapshot，禁止按 reader 求和造成重复统计。所有计数 checked 或 saturating，观测故障不得破坏读取正确性。

## 验收

1. 两个 reader 打开同一 segment 时第二次读取命中相同内容 key，resident bytes 不翻倍；不同内容即使范围相同也不得串读。
2. 多 Base、多 Run、reader clone、pinned snapshot 和并发读组合下，pool resident groups/bytes 始终不超过配置。
3. pinned oldest entry 不被当作已回收；全部候选 pinned 时新结果 bypass，旧 cursor 与新读都返回正确数据。
4. 8 个以上并发线程对同一 miss 解码后只发布一份 entry，accounting、recency 和指标一致。
5. 大 reader 全扫描不污染 pool；选择性点读保持 cache 零增长；小 reader 的第二轮 scan 产生 hits。
6. Manifest v1/v2/v3/v4 恢复、checkpoint、run compaction、backup/reopen 和 physical reclaim oracle 全部通过。
7. production profile 在 `${PERSISTENT_DIR}` 持久介质路径复跑 100k/1m；1m 峰值 RSS不得高于当前 1,053,812 KiB，point P95 不得回退超过 3%，checkpoint 不得回退超过 5%。scan 回归单独保留为 decoded-column gate。
8. x86-64 与原生 ARM64 都执行严格 Clippy、全量测试、production build 和 E2E；cache key/golden digest、驱逐顺序和结果完全一致。

## 影响

共享 pool 使 cache 配置从局部调优参数升级为数据库级硬预算，并消除 reader 数量带来的乘法上界。一个全局互斥锁可能在高并发热命中下成为瓶颈；先用结构化 hit/miss 与 contention profile 证明，再按 digest shard，不能预先牺牲 accounting 原子性。文件后端、异步 I/O 和 SIMD codec 不属于本变更，分别服从 ADR-0031 的证据门禁。

首个实现 profile 曾允许“每个 reader 自身可放入”即参与全局 LRU：1m 峰值 RSS 降至 895,408 KiB，但两个约 43 MiB reader 在 64 MiB pool 中交替解码，使 Run point P95 从 94 µs 回退到 496 µs。该版本未通过门禁并被拒绝；活动集合整体准入是对该反例的设计修正。

最终实现配合 ADR-0037 的有序目录 seek，在 1m `${PERSISTENT_DIR}` profile 中注册 495 groups/542,000,000 estimated bytes，超过全库预算后 resident/hit/miss/eviction 均为零；峰值 RSS 869,072 KiB，checkpoint 2,555,283 µs，Run/Base point P95 为 95/98 µs，分别通过内存、5% 与 3% 门限。100k profile 注册 51 groups/54,200,000 bytes并整体准入，checkpoint 后单一 Base resident 25 groups/27,100,000 bytes，累计 1,100 hits、25 misses、25 inserts、零 eviction。该证据仍是 warm/OS-cache-unknown 单样本，不替代发布级并发、30 样本和目标介质认证。

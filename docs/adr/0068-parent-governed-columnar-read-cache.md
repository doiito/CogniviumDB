# ADR 0068：父预算治理的列式读缓存与解码准入

- 状态：Implemented；本机功能/质量门禁通过，目标物理 HDD 与原生 ARM64 性能门禁待外部环境
- 日期：2026-09-11
- 关联：ADR-0032、0044、0048、0050、0059、0067；HDD 热点读取、全进程内存硬边界

## 问题与审计结论

列式存储已经把 row-group cache 和 point-filter cache 收口为单数据库共享实例，并分别限制条目数与估算字节数；但这两个局部额度尚未派生自 `ResourceGovernor` 的进程父预算。多个数据库、memtable、codec session 与缓存并发时，各自不越过局部上限仍不能证明进程总量受控。

row-group cache 还有更严格的所有权问题：旧流程在 cache miss 后先读取并解码完整 group，再尝试插入缓存。预算判断发生在分配之后；cache 满、对象过大或并发重复解码时，调用方仍会拿到没有 reservation 的 `Arc<[PhysicalRow]>`。条目被逐出后，外部 cursor 也可能继续持有该 allocation，而 cache 的逻辑计数已经减少。因此现有 `estimated_bytes` 是容量策略，不是可证明的内存准入。

point-filter cache 已使用“先预留、后 loader”的通用有界缓存，并把 reservation 与被 pin 的值绑定，但其 budget 仍由 cache 自行创建，未与进程父预算共享。

本 ADR 只收口持久读缓存和 cache miss 的 row-group 解码所有权。页/列编码结果、eager decode 中间列、lazy extent、请求返回 payload 与其他 scratch 仍必须由后续缓冲治理 ADR 接入；不得用本 ADR 宣称所有 Columnar heap 或全进程 heap 已治理。

## 决策

### 组合根与预算拓扑

`StorageResources` 明确携带两个不同用途的内存入口：

1. memtable retained 子池，只允许 delta 持久树使用；
2. Columnar read 父池，供 row-group cache、filter cache 和 transient group decode 派生子池。

Engine 必须把同一个 `ResourceGovernor::retained_memory` 根传给 Columnar read 父池；不得把 memtable 的局部子池复用成 Columnar 父池，否则 cache 会错误消耗 memtable 的局部额度。row-group resident 子池的局部上限为 `max_cached_row_group_bytes`，filter resident 子池为 `max_filter_cache_bytes`。transient decode 子池允许借用父池剩余容量，但所有成功 reservation 仍同时计入进程根。

公共 embedded 入口保留隔离式组合，但也必须建立固定、非零且 checked 的本地根，不能退回无预算分配。隔离入口的 metrics 只代表该实例，不能称作进程全局数据。

### 先准入后 I/O/解码

解析 segment 时已验证每个 group 并计算 decoded ownership estimate。该精确到持久内容的 estimate 写入只读 `GroupMetadata`，后续 cache miss 不重新猜测。estimate 覆盖 row 容器、每行固定 allowance、Resource ID、type URL 和 payload 的 owned bytes；它是稳定的 allocation ownership 口径，不宣称等于 allocator RSS。

cache miss 流程固定为：

1. 在锁内再次检查 key，并决定 resident 或 transient admission；
2. resident 路径按 LRU 驱逐未 pin 条目，在 resident 子池取得完整 estimate；
3. group 超过 resident 局部上限，或全部候选被 pin 时，在 transient 子池取得完整 estimate；
4. 任一 reservation 成功后才允许读取 block 和解码；
5. loader error 或 unwind 自动释放 token；
6. 解码值和 token 共同放入不可拆分的 `SharedDecodedRows` owner；所有 cache、cursor 与 lazy row 只能 clone 该 owner；
7. 并发重复 loader 发布时只保留一个 cache winner，loser 的 owner 在最后调用方释放时归还额度。

进程父预算不足时不运行 source read 或 decoder，返回 retryable `COLUMNAR_CACHE_MEMORY`。局部 resident cache 满不是请求失败：能取得 transient reservation 时旁路缓存继续服务；父池也不足才施加背压。资源不足不能映射成文件损坏。

### Pin、驱逐与注册集合

cache entry 保存 `Arc<SharedDecodedRows>`。是否可驱逐由该 owner 的 strong count 判断：cache 是唯一 owner 时可驱逐；cursor、point reader 或 lazy row 持有 clone 时必须 second-chance。驱逐只解除 cache owner，reservation 是否释放取决于最后一个 owner，因而不存在“已从 cache 计数删除但 allocation 未计入父预算”的窗口。

resident `estimated_bytes` 继续表示当前 map 内条目的内容 footprint，便于容量规划；resident budget 的 `used/peak/limit` 表示包括外部 pin 与已加载未发布 winner 的 owner 额度。两者在并发和 pin 场景下可以不同，这是预期语义。segment registration 只用于判断完整活动集合能否采用 cache 快路，不取得 allocation reservation。

### 通用 filter cache

`common::BoundedCache` 增加显式 `with_budget(max_entries, SharedMemoryBudget)` 构造器；原 `new` 仅作为隔离兼容入口。loader 的完整 allowance 必须在调用前取得，`Cached<V>` 继续持有 token，因此 clear、驱逐、cache drop 和外部 pin 都遵守最后 owner 释放。

Columnar 的 filter cache 只能使用由 Columnar read 父池派生的 filter 子池。未来目录页、字典页和索引页缓存复用同一构造器，不复制 LRU、pin 或 reservation 逻辑。

### 锁与并发约束

cache 锁只保护目录、LRU、计数和 admission 决策；不得在锁内做文件 I/O、CRC、解压或行解码。预算 reserve 是无阻塞原子操作。并发 miss 允许重复读取，但每个 loader 都必须先持有自己的额度，父预算因此覆盖最坏并发，而非只覆盖最终发布的一个 winner。

所有计数使用饱和更新。时钟回绕必须安全清空目录但保留已 pin owner 的 reservation。panic/unwind、loader error、duplicate publish、oversized bypass、cache clear、segment unregister 和 LocalStorage drop 都必须有零泄漏测试。

## 接口与模块拆分

- `common::cache`：只增加注入预算的通用构造器，不依赖存储模型。
- `storage-columnar::cache`：定义 `SharedDecodedRows`、resident/transient admission、LRU 与指标；不做格式解码。
- `storage-columnar::reader`：把已验证 estimate 交给 cache loader；loader 负责 source read 与 v2/v3 decode。
- `storage-columnar::model`：`GroupMetadata` 保存不可变 decoded estimate。
- `storage-local::resources`：组合 memtable 子池与 Columnar read 父池。
- Engine 只做资源装配，不把 cache 算法堆回 `engine.rs`。

每个源文件继续保持 3,000 行以内；若 cache 实现接近 1,000 行，应继续拆为 admission、metrics 和 LRU 模块。

## 可观测性

row-group cache snapshot 至少增加：resident memory `used/peak/limit`、transient memory `used/peak/limit`、admission rejection、resident loads、transient loads 与 loader failures。现有 hit/miss/insertion/eviction/oversized/capacity/duplicate/pinned 指标保留。

filter cache 的 `CacheUsage.used_bytes/peak_bytes/limit_bytes` 来自父预算子池；Engine 的 process retained peak 必须大于等于同时存在的 memtable、page-codec、row-group 与 filter reservation 合计。由于子池峰值发生时间可能不同，不能把各子池历史 peak 相加后与父 peak 比较。

## 实现顺序

1. 给通用 `BoundedCache` 增加注入式 budget 及父子竞争测试。
2. 将 row-group cache 的 decode API 改成 loader，并实现 owner-coupled reservation、resident/transient 路径和稳定错误。
3. 把 per-group decoded estimate 写入解析元数据，移除 miss 后再估算和先分配后准入。
4. 在 `StorageResources`/Engine 组合唯一父池，并把 filter cache 接入其子池。
5. 补齐 metrics、需求追踪、架构和运维语义，再执行格式、clippy、全量测试、故障/E2E 与持久工作盘基准。

## 实现与当前证据

`9f2cddc` 已实现注入预算的通用 `BoundedCache`、带 token 的 `SharedDecodedRows`、resident/transient admission、per-group validated estimate、无深拷贝 transient iterator、LocalStorage/Engine 父预算装配、启动前配置预检和完整 metrics。row-group/filter cache 与 page-codec/memtable 使用同一个 process root，但保持各自局部上限；LRU 驱逐、segment unregister 或 cache drop 后的外部 pin 继续计入 used。

模型测试覆盖两个 cache 子池竞争、八线程 duplicate loader、oversized/transient、父预算拒绝后重试、loader error、panic/unwind、pinned eviction、segment unregister 与最后 owner 释放。真实 `CountingSource` 测试证明额度拒绝前 source read calls/bytes 不变；Engine checkpoint/reopen 权威读证明 resident child peak 被 process peak 覆盖。不相容 row/filter limit 在数据库目录创建前失败。

[持久盘原始报告](../performance-reports/2026-09-11-parent-governed-read-cache.json)在 x86-64 `/dev/sdd1` ext4 路径以 production profile 完成 20 个配置，每个 30 个交替批次×128 point；1-byte cache case 另逐一完成 1,024 行 transient cursor oracle。可容纳 resident peak 最大 17,289,216 bytes；128 B/4 KiB 单 group transient peak 为 32,384/540,288 bytes，cursor drop 后 used 均归零。16-source 4 KiB planned P95 为 40.0～48.5 µs，原有选择性计划仍生效。该设备是 WSL2 Virtual Disk，计时窗口 physical read 增量为 0，不能称为物理 HDD 冷读认证。完整口径见[验证记录](../PARENT_GOVERNED_READ_CACHE_VERIFICATION.md)。

## 验收门禁

- 极小父预算时，row-group loader 不发生 source read，错误可重试，释放竞争 token 后同请求成功；
- resident、transient 与 filter 并发总和永不超过进程父额度；
- cache hit 不重复 reserve，duplicate loader 各自被计入 peak，winner/loser 均无泄漏；
- 被逐出或 clear 的条目由 cursor pin 后仍计入 used，最后 pin drop 后归零；
- loader error 与 unwind 后 used 归零且 cache 锁可继续使用；
- v2/v3、Raw/adaptive、point/filter/lazy/cursor、checkpoint/reopen 行为和持久字节不变；
- x86-64 与 ARM64 运行相同并发和错误门禁；单架构结果不得标记双原生完成；
- 性能必须在 production profile、`/dev-data` 持久文件系统上做至少 30 对交替样本，报告 point hot/cold、cache bypass、P50/P95/P99、source read calls/bytes 与父子 peak；该环境不是可证明物理 HDD 时必须明确标注，不能替代目标 HDD 认证。

本 ADR 不改变默认压缩、CRC 多项式、持久格式或 I/O backend。SIMD 仍由经过 portable oracle 的 CRC/codec 内核运行时分派；io_uring、Direct I/O 只有在独立基准证明目标 HDD 的队列深度与尾延迟收益且故障语义完成后才可启用。

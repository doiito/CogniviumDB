# ADR 0050：分页成员过滤、共享读取缓存与可扩展算法

- 状态：Accepted；先设计，再实现和验证
- 日期：2026-09-09
- 关联：ADR-0028/0031/0043/0048/0049；完整需求追踪表的 HDD、负路径和全进程预算要求

## 问题与交付顺序

ADR-0049 证明了新版本短路，但不证明缺失键不存在：16 Run + Base 的组内缺失键仍读 17 组 metadata。不能用最新版本的收益代替负路径验收，也不能用全量常驻 ID 集合或全库 Bloom 换取微基准分数。本次实现可持久、按需加载、预算受限、算法可替换的成员过滤，不改变事务覆盖、快照、WAL 或权威行格式。

按以下顺序实施，各项都有独立测试后再集成：

1. 共通有界缓存：固定大小键、带生命周期预算的缓存值、loader 前预留、并发/失败/固定条目及字节限制。
2. 独立 membership 算法包：版本化 envelope、完整键 fingerprint、可注册算法 SPI、分块 Bloom、安全解码与独立无假阴性/FPR oracle。
3. Columnar v3 可选过滤列与打开时覆盖验证；stream encoder 的有界构建、兼容旧文件和自定义算法注入。
4. 共享读取缓存、惰性 query fingerprint、point/lazy-point 访问与统计；接入 LocalStorage 和 CLI，不用于 scan/type/时间范围的空集证明。
5. 真文件/损坏/快照/维护/HTTP、30 样本关闭/开启 A/B、cache 不足和全量权威对拍、原生双架构/双向备份硬门禁。

## 不变量

- 过滤集合包含该 row group 中所有完整 ResourceID：Put、Delete、所有 schema/type、所有历史 commit 都加入。不得只包含当前可见 Put，否则会复活旧行或漏掉历史。
- 只允许 `definitely absent` 跳过该组；`may contain`、不支持的算法、无过滤列、关闭策略或预算不足都走原权威路径。过滤器不负责租户授权、MVCC 判定或范围查询。
- 打开/发布深度验证必须检查每个权威 ID 都被已知过滤算法接受；即使攻击者重算文件 CRC/摘要，错误的空过滤器也不能变成跳过真实数据的依据。
- 打开时对已验证过滤分区保存强摘要；按需加载同时核对 descriptor CRC 与该摘要。事后被修改的胜出过滤页返回 corruption，不伪装成 absence 或回退旧版本。
- 旧快照固定 reader、文件身份和过滤证明；同 ID 的跨组历史按原顺序查询。一个组的否定不能否定其他组、其他 source 或较新 delta。
- 已缓存完整 row group 时优先用精确数据；不为热命中再加一次 Bloom。无可见候选组不计算 fingerprint、不读取过滤页。

## 模块边界与复用

`common::cache` 提供通用 `BoundedCache<K,V>`：K 为固定大小 Copy/Ord 键，V 由 `Arc<Cached<V>>` 携带共享内存 reservation。字节预算覆盖 cache 值、在途 loader、被调用者 pin 的值与保守条目开销；条目上限约束 cache 目录。命中和 LRU 更新持有短 mutex，I/O/解码不在 mutex 内。加载前预留失败则返回明确 bypass；loader 错误释放额度并传播。重复并发加载只保留一个目录条目，多余 reservation 释放。缓存清除/淘汰不能让外部 pin 的值逃离预算。此计量是 allocation estimate，不冒充 RSS 或全进程治理。

`membership` 是无 Engine、WAL、文件系统依赖的 safe crate。`FilterAlgorithm` 提供稳定 ID/version、encoded-size、单遍流式 build、结构验证与 fingerprint 探测；`FilterRegistry` 拒绝重复 ID/version，注册后由 Arc 固定。未来算法必须声明独立 ID/version、构建 scratch 上限、无假阴性契约和对照证据，不准悄悄替换同一持久标识。

Columnar 的读取资源句柄扩展为 `ReadCachePool`，兼容保留 `RowGroupCachePool` 类型别名；row cache 和 filter cache 是两个独立预算子域，但同一数据库所有 Base/Run/旧 reader 共享同一个 pool。算法注册纳入既有 codec registry，encoder/reader 都能注入相同注册表。不得每个 reader 新建一份过滤缓存或预算。

缓存估计不能只按“已用键数 × 键大小”：目录为两个有序树，预留包含每条目各树完整节点槽位的保守余量及固定分配开销，避免小缓存的稀疏节点被漏算；pool 控制结构另有常数开销。此公式是工程估计，不是对标准库 allocator 或 RSS 的精确证明。

point 使用绑定 ResourceID 的不可变查询上下文，按需计算一次完整键 fingerprint，并在跨 Run/Base 查询复用。API 不接受互相独立的 ID 和外部 hash，防止错误配对导致假阴性。

## 初始算法与磁盘契约

首个候选为 `blocked-bloom-12`：固定 64-byte block、8 个 64-bit lane、约 12 bits/唯一 ID；每次 probe 只访问一个 block，按固定无符号混合规则选择每个 lane 的 bit。使用带域分离的 BLAKE3-128 完整键 fingerprint，磁盘均为 canonical little-endian；不使用进程随机 hash。它是 safe portable 实现，不声称新增 SIMD；SIMD、其他 block 尺寸或更紧凑算法必须独立测量后选择。

成员数据 envelope 固定 magic、algorithm ID/version、hash ID、flags、key count、body length 和保留字段；未知算法/版本是可选能力而不是数据存在性证明。所有长度、乘加、block count、reserved bytes 在访问 body 前验证。FPR 是输入和配置的统计结果，不能对任意对抗性输入承诺固定百分比；碰撞只增加读量，不能改变答案。

Columnar v3 保留 1～9 权威列不变；新增 ID=10、optional/non-paged 的成员过滤列（codec=8）。每个 row group 是一个可独立读取的过滤分区，logical_values 仍为该组行数，列内 key count 记录完整不同 ID 数。descriptor CRC、block CRC、文件摘要继续保护其字节；旧 v3 reader 按既有 optional 规则验证并跳过，v2/旧 v3 无过滤列继续可读。Manifest、Run envelope 和 WAL 无格式改动。

打开时在已有逐组完整验证过程中检查过滤结构与权威 ID 覆盖，不再扫描一遍文件，不保留全文件 keys/hashes/filter payload。仅保留分区位置和已验证强摘要。filter cache miss 按固定位置读取一个分区，加载/验证后才可返回否定；过滤分区不在 cache 时会产生额外 I/O，不能承诺所有冷查询都更快。

构建在已排序的单 row group 内去重计数，再流式传入算法，无全文件 key/hash buffer。初始单分区构建/读取上限为 64 KiB，格式允许的绝对上限另行校验；不足以容纳、额外列数或组字节空间不足时省略可选过滤列，保留权威可读性并通过分区统计反映实际覆盖。新增字节纳入编码长度与临时缓冲报告，不改变 WAL 前事务候选准入的语义。

细化：64 KiB 是 encoded partition 上限；block 组装期间 filter column 与输出副本同时存在，`maximum_filter_scratch_bytes` 以两倍实际分区字节计入，最高 128 KiB。这只报告过滤新增缓冲，不表示整个组或 allocator RSS 已被全局治理。写组前同时检查当前输出、可选列、最终目录与 footer 的完整 segment 大小，不把超限延迟到最终发布。

## 策略和可观测性

初始 `off` 为兼容默认，`blocked-bloom-12` 为显式选项。关闭禁止写入/使用加速过滤，但不关闭已知过滤数据的深度完整性验证。开启只代表采用该算法写入新段，已有文件在 checkpoint/compaction 后自然获得过滤列；不做无声明的全库重写。

filter cache 默认上限候选为 16 MiB / 16k entries，可独立配置为 0 以验证预算 bypass；不把预算表当成真实 HDD 最优参数。必须记录实际分区数/字节、filter probe/negative/bypass、filter source calls/bytes、cache used/peak/entries/hit/miss/load/error/eviction/bypass。source calls 包含真实过滤页读取，禁止只展示减少的 authority metadata。

只有目标双架构和端到端收益/回归门槛通过后才讨论默认开启。范围目录/source cap、局部 checkpoint、全进程 governor 和物理设备 QoS 仍是原始完整目标的独立必需项，本 ADR 不取代它们。

## 验证与验收

- 独立集合 oracle：0/1/重复 key、Unicode/长键、全零/高熵 fingerprint、u64/尺寸溢出、随机与偏斜输入、确定性字节、所有 present key 无假阴性；50k 以上 absent key 记录 FPR 和 block 分布，不把概率测试作为正确性唯一证据。
- 注册表：重复/零 ID 与版本拒绝；自定义算法真实派发；未知 optional 算法可安全不用；已知损坏 header/body/伪造全部 checksum 后的漏键仍拒绝。
- 缓存：loader 前额度、异常/取消释放、pin 后淘汰/清空、重复并发/预算竞争、条目与字节双限、0 预算、recency overflow；所有已加载和在途值计入共享 peak。
- 存储：Raw/adaptive、v2/旧 v3/带过滤 v3、off/on、cache 足够/不足/禁用、Delete/重建/type 变化/全历史/跨组、维护和跨快照 pin；filter bitrot/截断/错误摘要 fail-closed，不返回旧版本。
- HTTP 与备份：真实文件负查询计入过滤读取，命中与历史结果不变；双架构 producer 生成带过滤文件，另一架构使用 portable CRC 读取/查询；off 读取已有过滤文件也正确。
- A/B 必须在相同持久文件、总预算明确、相同 oracle 下开关过滤，包含最新/历史/命中/组内 miss/Delete、1/4/16 Run、缓存命中与过滤页冷 miss、读字节/调用/物化/FPR、构建与恢复增量成本。30 样本及所有不利结果入库；虚拟盘/暖缓存不能冒充真实 HDD。
- 最终 fmt/clippy/workspace/production、3000 行/safe/依赖方向、正式文档、E2E、原生 x64/ARM64、审计、双向备份全部阻断；ignored 基准不计作已执行。

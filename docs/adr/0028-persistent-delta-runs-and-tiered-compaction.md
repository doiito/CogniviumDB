# ADR 0028：持久 Delta Run、连续覆盖 Manifest 与分层压实

- 状态：Implemented（逻辑 freeze/compaction 与 ADR-0029 物理回收均完成）
- 日期：2026-09-08
- 上位决策：[ADR-0027](0027-columnar-base-and-delta-store.md)

## 背景

Storage Engine v2 第一阶段已经用不可变列式 Base 替代 JSON checkpoint，并用有界有序 memtable 承接 checkpoint 后的 WAL mutation。该状态解决了全量 base clone 和不可验证 checkpoint，但进程重启仍要从 Base 水位重放全部尾部 WAL；memtable 达到硬限制时只能降级；checkpoint 仍会吸收全部增量。生产实现需要把 memtable 自动冻结为持久 run，并用有界分层压实控制文件数和读放大。

WAL 仍是唯一提交真相。run 是可重建物化，不能拥有独立事务结果，也不能使已返回的 commit 在 WAL 与主存储之间产生不同语义。

## 决策

### 1. 模块边界

本切片按以下职责实现，任何文件在接近 2,500 行时提前拆分，并由架构门禁保证所有源码文件不超过 3,000 行：

```text
storage-delta/
  run.rs             run envelope、覆盖区间、强校验
  cursor.rs          有序 source cursor
  merge.rs           稳定 k-way MVCC merge
  compact.rs         无版本回收的分层压实

storage-local/
  config.rs          冻结/文件数/字节/层级限制
  manifest.rs        v1/v2 兼容读取、v3 canonical model
  manifest/verify.rs 文件角色、区间和集合校验
  maintenance.rs     freeze/compact 选择与发布
  checkpoint.rs      base 构建、跨 target run 拆分
  snapshot.rs        pinned view 和批量输出
```

`storage-delta` 不接触路径、fsync、Manifest 或 Engine；`storage-local` 不重复实现 codec 和 MVCC merge。run 与 Base 共享 `PhysicalRow` 和列式内部块，但 run 有独立 magic、版本、覆盖范围、内部长度、摘要和 footer 校验，因此文件角色不由扩展名或调用方猜测。

### 2. Run 格式与不变量

每个 run 按 `(resource_id, commit_seq)` 严格升序，封装字段为：

```text
magic | major/minor | features | level
coverage_start | coverage_end | row_count | inner_length
header_crc | inner_columnar_segment | inner_digest | footer_crc
```

- `coverage_start..=coverage_end` 是该 run 对 WAL commit 的完整连续覆盖证明，允许覆盖区间内存在空 mutation commit。
- 每一行的 commit 必须位于覆盖区间，精确 MVCC key 不得重复；空 run 合法，但只用于证明空提交区间或 checkpoint 拆分结果。
- decoder 在分配和切片前验证版本、feature、reserved bytes、checked length、外层 checksum/digest、内层 segment 全量结构以及 Manifest 绑定。
- level 是物理维护提示，不影响查询语义；打开时同时校验 envelope level 与 Manifest level。

### 3. Manifest v3

Manifest v3 是唯一活动视图，canonical 字段包括：

```text
format_version = 3
generation
base_watermark
durable_delta_watermark
base: optional FileBinding
runs: ordered RunBinding[]
```

`FileBinding` 保存安全文件名、角色、长度、BLAKE3、CRC、row count 和实际 commit min/max；`RunBinding` 另存 level 与 coverage start/end。配置不从 Manifest 静默覆盖进程限制，文件始终按当前更严格限制重新验证。

清单必须满足：

1. Base 只含 `<= base_watermark` 的行；水位为零时允许没有 Base。
2. run 按 coverage 排序，第一段从 `base_watermark + 1` 开始，后续段与前段严格相邻，最后一段结束于 `durable_delta_watermark`。
3. `durable_delta_watermark >= base_watermark`；没有 run 时二者相等。
4. 活动文件名、文件 ID 和路径均唯一；只接受同目录 regular file，拒绝 symlink、路径穿越、未知角色、重复绑定和未通过深度校验的文件。
5. v1/v2 读取时规范化为单 Base 的内存 view；下一次 freeze/checkpoint 才原子发布 v3，不原地修改旧文件。

恢复后的 Storage head 是 `durable_delta_watermark`。Engine 用既有 WAL overlap 对拍验证 `<= head` 的 canonical payload，再从 `head + 1` 重放未物化尾部；storage 领先、缺洞或同 sequence 内容不同一律启动失败。

### 4. 自动冻结协议

配置同时提供 soft freeze 阈值和 hard admission 上限。默认按行数或逻辑字节任一达到 soft threshold 触发，soft threshold 必须为 hard 上限保留至少一个最大 batch 的 headroom。

冻结状态机：

```text
CAPTURE rows <= captured_head
 -> BUILD RUN -> SYNC IMMUTABLE FILE -> DEEP REOPEN VERIFY
 -> BUILD generation+1 MANIFEST -> SYNC TEMP -> RENAME -> SYNC DIR
 -> INSTALL VIEW -> REMOVE CAPTURED MEMTABLE ROWS
```

实现首先采用单 maintenance mutex 串行 freeze/checkpoint/compact。publish 在短写锁内原子写入 memtable 和推进逻辑 `head`；达到 soft threshold 后执行冻结。冻结失败时已进入 memtable 的 commit 仍保持可读且不能回滚 head，记录 maintenance debt；后续 publish 在达到 hard limit 前重试。若 preflight 将越过 hard limit且冻结仍失败，则返回可重试 `STORAGE_BACKPRESSURE`，WAL 仍可在重启时重放，不能伪造 storage 成功。

Manifest 发布前的任何失败只留下未引用 orphan；发布后的恢复只看到完整新 view。安装内存 view 前验证 generation、base watermark、durable watermark 和捕获上界未被其他 maintenance 改变。

### 5. 快照与稳定 k-way merge

snapshot 捕获 requested sequence、`Arc<Base>`、有序 `Arc<Run>[]` 和当时的 memtable snapshot。point get 只访问 ID range 可能重叠且 `min_commit <= snapshot` 的 source，并选择最大可见 commit。

scan 使用每个 source 的有序 cursor 和最小堆进行 k-way merge：

1. 每个 source 最多一个 heap head，复杂度为 `O(total_rows log source_count)`，额外 source 状态为 `O(source_count)`。
2. 相同 resource ID 的版本连续消费，只保留 `<= snapshot` 的最大 commit；精确 key 跨 source 重复视为损坏。
3. tombstone 与 type 过滤在选出最终可见版本之后执行。
4. 直接生成有界 batch 并尊重 visitor early-stop，不构造全量 visible-ID map。
5. 相同输入无论 run 分层和 batch size 如何都产生相同 ResourceID 顺序与结果摘要。

后续 typed property projection 可在同一 cursor/batch 接口中增加列裁剪，不改变 Storage API 的可见性语义。

### 6. 分层压实

run 按 `(coverage_start, coverage_end)` 保持时间连续，level 仅用于选择策略。L0 数达到 `fan_in` 时选择最早一组相邻同层 run，稳定 k-way merge 为一个 `level + 1` run；更高层用同一规则级联。选择和输出受单次输入文件数、输入字节、输出字节及最大 level 限制。

当前没有由事务管理器提供的 oldest-safe-snapshot 水位，因此压实保留所有版本和 tombstone，只消除文件边界和重复物理开销，不做语义 GC。输出必须与输入逐 PhysicalRow 对拍，再深度重开；新 Manifest 用一个输出原子替换完整输入集合。旧 snapshot 持有 reader `Arc`，所以内存语义不受切换影响；物理文件现由 ADR-0029 的 lease-aware quarantine/purge 在 Manifest 切换后有界回收。

### 7. 任意 target checkpoint

checkpoint 继续接受 `base_watermark <= target <= logical_head`：

- 完全位于 `<= target` 的 run 被吸收进新 Base；
- 完全位于 `> target` 的 run 原样复用；
- coverage 跨越 target 的 run 被确定性拆成 Base 部分和新的 residual run，residual coverage 从 `target + 1` 开始，即使没有行也保留覆盖证明；
- memtable 中 `<= target` 的行进入 Base，`> target` 的行继续留在 memtable；
- 新 durable watermark 为 `max(target, old_durable_watermark)`，run 集合继续从新 Base 水位无缝覆盖。

所有新文件先完成 sync 与 reopen，对拍成功后一次发布 Manifest。CAS 失败不安装输出。该规则保持 checkpoint-ahead-of-durable、checkpoint-inside-run 和 checkpoint-behind-logical-head 三种情况都不丢行、不重复、不回退恢复水位。

### 8. 配置、反压与可观测性

首轮配置暴露并验证：memtable hard rows/bytes、freeze rows/bytes、最大活动 run 数/字节、L0 hard count、compaction fan-in、最大 level 和单次 compaction bytes。非法组合 fail-fast。

Storage maintenance 快照至少给出 base/durable/logical 三个水位、memtable rows/bytes、各层 run count/bytes、freeze/compaction 次数、debt reason 和最近失败 code；不能包含资源 ID、payload 或 tenant 内容。该 DTO 在本切片先供内部测试和 benchmark 使用，Engine metrics 接入属于下一纵向切片。

## 故障与测试矩阵

- run codec：空/单/多 row group、确定性 bytes、非法 coverage/level/length/feature、截断、bit flip、内外 checksum、尾随字节和随机 round-trip；
- Manifest：v1/v2/v3 打开、连续覆盖、重复/不安全文件、错误角色/level/range/count/size/digest、run 缺失、base 或 run 损坏 fail-closed；
- MVCC：base/run/memtable 任意组合、update/delete/type change、同 commit 多 ID、任意 snapshot、batch size/early-stop，与独立 `BTreeMap` oracle 对拍；
- freeze：soft trigger、hard backpressure、重开后减少 WAL replay、文件发布和 Manifest 各故障点保持旧/新二选一；
- compaction：选择确定性、跨层级联、行级等价、重开、pinned snapshot、旧文件仍存在且不活动；
- checkpoint：target 在 run 前/中/后、并发新 publish、residual empty coverage、备份/恢复；
- 非功能：100k 与 1m 的 point/scan/freeze/compact/checkpoint，报告 P50/P95/P99、吞吐、峰值 RSS、文件数、读写放大和 oracle digest；全量 fmt、strict Clippy、workspace test、production build、架构/禁词/文件行数和 HTTP E2E。

## 实施顺序

1. `storage-delta` run envelope、cursor/k-way merge、compaction oracle及单元/属性测试。
2. `storage-local` v3 Manifest codec/验证和 v1/v2 compatibility fixture。
3. 自动 freeze、重开、备份、任意 target checkpoint 与分层 compaction集成。
4. benchmark、故障/恢复测试、Engine/HTTP E2E、文档与运维更新。

设计提交通过门禁后才进入第 1 步；每步保持可编译、可测试和可回滚。

## 后果

该方案把 WAL 尾部物化从一次性 checkpoint 升级为有界、可恢复且可压实的增量层，显著降低重启重放量并控制读取 source 数。代价是 Manifest 覆盖证明、任意 target run 拆分和 maintenance CAS 增加实现复杂度。旧文件物理回收已由 ADR-0029 完成；后台调度、typed property 列与 multi-Base segment 仍须独立设计。

## 实现记录

2026-09-08 已实现独立 run magic/envelope、内外 checksum 与强摘要、无二次排序的 sorted build、惰性 row-group cursor、最小堆 k-way MVCC merge、流式 bounded batch、Manifest v3 canonical model/连续 coverage/角色与文件交叉验证、v1/v2 compatibility、自动 soft freeze、hard backpressure、L0 级联 compaction、维护指标和任意 target checkpoint residual run。单元与集成测试覆盖随机 oracle、跨 source 重复 key、损坏/未知 feature、pinned snapshot、L0→L1→L2、重开、checkpoint 位于 run 内/持久水位后以及达到 run hard limit 后的原子反压。

100k/1m production benchmark 均逐点及逐轮扫描校验 oracle。工作盘 1m、128-byte payload、10k freeze、fan-in 4 产生 100 次 freeze 和 32 次 compaction，最终 4 个活动 run；run 点查 P50/P95/P99 为 5/7/10 µs，全扫描约 262 ms。ADR-0029 实现后纯 run 的活动/受管文件均为 175,161,165 bytes，checkpoint 回收后均为 175,157,930 bytes（1.000×）；此前无物理回收实现的 769 MiB 历史结果仅作为回归对照。

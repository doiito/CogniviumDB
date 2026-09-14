# ADR-0164：Deadline 感知的索引化设备 I/O 调度器

- 状态：Implemented；物理 HDD 与原生 ARM64 认证待完成
- 日期：2026-09-14
- 前置：ADR-0048、0059、0065、0124

## 问题

现有按设备 governor 已具备 operation/byte/queue 硬上限、四级加权轮转、同级 workload 轮转、同 workload FIFO、绝对 deadline、超时和完整账本，但同一 class 的选择只看上次 workload，不比较 deadline。较晚登记但即将超时的交互请求可能排在仍有充足时间的请求之后，与 HDD 方案要求的“同等级采用 deadline 与租户公平性”不一致。

当前选择还会遍历全部 waiter，再用 `BTreeMap` 重建每个 workload 的队首。一次释放可以连续准入多个请求，因此最坏调度工作接近 `O(A × Q log W)`：`A` 为本轮准入数、`Q` 为总排队数、`W` 为所选 class 的活跃 workload 数。队列配置允许远大于默认值，不能把默认 4096 当作算法复杂度证明。全队列过期扫描也会让不同 class 的大量等待者放大前台释放路径。

CRC 和页压缩不在本决策中改格式或默认策略。共通 IEEE CRC 已有 portable authority、运行时 capability 派发、自检与 x86-64/ARM64 等价合同；Raw/LZ4/Zstandard 已通过版本化 codec 接口和父内存准入。未经双原生和物理 HDD 端到端证据，不增加手写 SIMD，不把显式压缩候选切成默认，也不把 `io_uring` 或 Direct I/O 与本次调度变化混合归因。

## 决策

### 两级选择语义

设备级第一层继续使用固定槽位的 class 加权轮转，默认权重保持 commit-recovery/interactive/maintenance/bulk = 8/4/2/1。空 class 被跳过；deadline 不能跨 class 抢占槽位，因此恢复优先级和 maintenance/bulk 的非零服务机会不变。

第二层只比较选中 class 中每个 workload 的 FIFO 队首：

1. 找到所有有效队首中的最早绝对 deadline；
2. 以 `deadline_slack_millis` 形成闭区间，deadline 不晚于“最早值 + slack”的 workload 均为 eligible；
3. eligible 集合内，从上次获准 workload 之后按稳定 workload ID 轮转并回绕；
4. 只允许取得所选 workload 的最早 ticket，后来的小请求或更短 deadline 不能越过同 workload 队首。

默认 slack 为 5 ms，配置范围为 0..=60,000 ms。零值表达严格 earliest-deadline-first；非零窗口吸收线程唤醒/登记抖动，并在相近期限请求间保留租户公平。该值是调度参数而非持久格式，进入 runtime 配置摘要和同设备注册表冲突比较；CLI/env 显式公开，启动前校验。修改值必须重建 runtime，不能在在途队列上热切换。

该策略不承诺任意调用方自选 deadline 时的绝对租户带宽隔离。服务端必须继续给同类操作使用受控 deadline policy；持续提交极短期限以操纵优先级属于上层准入/配额问题。class 权重、队列硬上限和 operation/byte 上限仍是防止单类或单租户把物理设备无限占用的必要边界。

### 索引结构与复杂度

authoritative waiter 表继续按单调 ticket 保存等待线程所需的 request、登记时间、deadline 和 admission 状态。另增加四个 class 独立的 `workload -> ordered ticket set` 调度索引：

- enqueue 同时写 waiter 表并把 ticket 插入对应有序 set，复杂度 `O(log W + log D)`，`D` 为该 workload 的队列深度；
- 单调 ticket 的最小值就是 workload FIFO 队首，选择只读 set 的 first；
- waiter 自身超时、取消或锁故障同时从 authoritative 表和对应 set 精确删除，复杂度 `O(log D)`；不能用 deque 中部线性删除，也不能留下可在设备持续满载时无界累计的 tombstone；
- 选择某 class 时若观察到已不存在、已获准或已过期的防御性残留，仍同步清理；过期项精确记一次 timeout，空 set 随即删除；
- 有效 workload 队首经过一次 earliest pass，再通过有序 range 的轮转 pass 选择 eligible 项；一次选择为 `O(W)`，不再扫描其他 class 或同 workload 的深队列；
- ticket 空间可安全归零时必须同时清空所有惰性索引，防止旧 tombstone 与新 ticket 冲突。

等待线程按自身 absolute deadline 通过 condition variable 醒来并删除 authoritative waiter 与索引 ticket；若调度线程先清理同一过期项，等待线程观察缺失后返回相同稳定超时。两条路径都在同一 queue mutex 下竞争，只有实际删除者计数，不能双减 queued。已 admission 的 ticket 从调度 set 删除，但保留在 authoritative 表直到线程接收 permit；这维持现有线程交接和锁中毒回滚语义。

选择过程不分配与排队深度成比例的临时容器。索引自身只增加每个排队 ticket 一个 `u64` 和每个活跃 workload 的有界树开销，且每次离队同步删除，因此严格受既有 `max_queued_operations` 约束；后续若实测表明 allocator 或树遍历仍主导 CPU，heap/calendar queue 只能在保持本语义 oracle 后独立消融。

### 可观测性与兼容

`DeviceIoSnapshot` 增加 `deadline_slack_millis`。每个 class 增加单调 `deadline_promoted_total`：先按不考虑 deadline 的原 workload 轮转算出公平候选；如果最终 deadline eligible 候选不同，则计一次 promotion。它是调度决策计数，不代表最终未超时，也不等于介质 I/O 次数。

快照字段只做向后兼容的 JSON 增加，不改变磁盘格式、WAL、Manifest、页 codec、CRC、多架构 canonical bytes 或现有稳定错误码。历史未包含新配置字段的 serde 输入使用 5 ms 默认值；显式配置摘要因字段加入而变化是预期行为，避免不同调度策略静默共享同一设备 governor。

## 模块拆分

- `resource-governor/src/io/scheduler.rs`：调度索引、class 槽、deadline eligible 与惰性清理；不包含线程等待、permit 或原子账本。
- `resource-governor/src/io.rs`：acquire/release、condition variable、authoritative waiter 生命周期与模块组合。
- `resource-governor/src/io/counters.rs`：promotion 和既有 admission/completion 原子计数。
- `resource-governor/src/config.rs`：slack 默认值、serde 兼容和边界校验。
- `src/bin/cogniviumd.rs`：CLI/env 映射；Engine、storage、WAL 和索引继续只依赖通用 governor 契约。

拆分后所有文件继续低于 3,000 行，调度算法不得回流到 `engine.rs`。

## 验证与硬门禁

1. 确定性模型证明：不同 slack 边界、较近 deadline promotion、窗口内 workload 轮转、同 workload FIFO、class 权重与空 class 跳过、maintenance/bulk 最终服务。
2. 状态测试证明：队首/中部 timeout、调度与等待线程竞态、索引精确删除、ticket 归零、queue/operation/byte 计数静止归零、锁损坏 fail closed。
3. 复杂度仪器证明：大量同 workload 深队列不会增加一次选择检查的 waiter 数；大量 workload 时检查数有明确 `O(W)` 上界。基准保留 1/64/4096 workload 和短/深队列的原始样本。
4. 生产并发测试覆盖不同 class、租户、请求大小、deadline、短读/错误/unwind；任何时刻不越过 operation/byte 硬限额，promotion 计数与模型一致。
5. x86-64 与 ARM64 都执行 format、clippy、全 workspace、scheduler 并发、HTTP E2E；cross compile/QEMU 只能诊断，不能关闭双原生门禁。
6. 性能报告必须使用 production profile 和持久硬盘目录，禁止 `/tmp`/tmpfs。先做调度 CPU 消融，再在独占物理 HDD 上以 queue depth 1/2/4、1/64/4096 workload、前台点查+checkpoint/backup 干扰至少 30 对交替样本，记录 P50/P95/P99、deadline miss、promotion、wait/service、进程 I/O、leaf block stat 与维护债务。

只有正确性、无饥饿、两种原生架构以及物理 HDD 核心 P95/P99 门槛同时通过，才可把本变化标记为生产性能认证完成。当前虚拟持久盘可以验证功能和软件复杂度，不能宣称真实 HDD 收益。CRC 硬件路径和压缩默认选择继续由各自 ADR 的双架构、冷热数据及物理 HDD 门禁独立裁决。

## 实施顺序

1. 独立提交本设计，冻结选择语义、索引不变量、配置、指标和失败边界。
2. 拆出 scheduler 模块并实现索引，不同时改变 I/O backend、CRC 或 codec。
3. 完成模型、竞态、复杂度、配置兼容和 CLI/metrics 测试，再运行全库静态与功能门禁。
4. 在仓库所在持久文件系统运行非 tmpfs 软件基准；环境不满足物理 HDD 或 ARM64 时如实保持门禁开放。
5. 独立提交实现与验证记录；后续 CRC/压缩或 I/O backend 优化分别设计、分别消融。

## 实现结果

设计提交为 `d1aeb5c`，有界索引修订为 `1df3826`，实现提交为 `cca40c6`。调度算法已从 `io.rs` 拆入独立 `io/scheduler.rs`；四个 class 各自维护 `workload -> ordered ticket set`，节点缓存 FIFO head deadline。正常选择只遍历活跃 workload heads；只有最早 head 已过期时才进入清理 pass。等待线程超时、取消和 admission 都在同一 queue mutex 下同步删除索引 ticket，索引项数不会越过当前排队 ticket 数。

同 class 现在以绝对 deadline 的 5 ms 默认窗口形成 eligible 集合，再按 workload ID 轮转；同 workload 仍严格 FIFO，class 加权槽未改变。`--device-io-deadline-slack-millis` / `COGNIVIUM_DEVICE_IO_DEADLINE_SLACK_MILLIS` 可在 0..=60,000 ms 配置，旧 JSON 缺字段时使用 5 ms。snapshot 公开 slack 与每 class 的 `deadline_promoted_total`，配置摘要及同设备 policy 比较自动绑定新字段。

production-profile 软件消融保留三个不可覆盖报告。首个“ordered set + 每次回查 waiter”原型在 4,096 个不同 workload 时回归约 105.18%；缓存 head deadline 但仍每次全量防御清理的中间实现仍回归约 100.30%，两者均被拒绝。最终实现只在最早期限已过期时清理，4,096 waiter 下 1/64/4,096 workload 的配对均值分别改善 99.35%/99.39%/95.01%，95% 区间均不跨零。该矩阵是 resident scheduler CPU，不执行文件或块设备 I/O；报告位于持久 ext4，但设备为非独占 Virtual Disk，因此不构成物理 HDD 或 cold-cache 认证。

resource-governor 29 项通过；workspace all-target/all-feature 测试通过，根库 211 passed、2 ignored；strict Clippy、production workspace build、架构/3,000 行和正式文档检查均通过。当前运行环境是 x86_64；原生 ARM64、物理 HDD query+maintenance、deadline miss/P95/P99、长稳与完整双架构性能门禁继续保持开放。

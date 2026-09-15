# ADR-0188：有界 ExternalObservation 隔离区 TTL

- 状态：Implemented（持久软件门禁通过；物理 HDD 与 ARM64 原生认证开放）
- 日期：2026-09-15
- 关联：ADR-0028、0043、0066、0124、0143、0165、0185、0186

## 问题

`ExternalObservation` 的 `ReviewRequired` 与 `Rejected` 状态已与默认知识查询隔离，但当前没有 TTL。
如果 reaper 扫描全部 Observation，HDD 上会随总历史量退化；如果只维护进程内 `BTreeMap`，启动需要全量
恢复且常驻内存随隔离记录线性增长。直接删除 observation 又会破坏幂等响应、审核证据和审计解释，且无法
安全处理 reaper 与人工晋升的竞态。

TTL 是逻辑可见性策略，不是立即回收物理字节。物理回收还必须等待历史窗口、快照、备份、CDC、审计和
legal hold 等独立条件，不能把目录递归删除当作原子事务。

## 决策

### 生命周期与持久契约

`ObservationStatus` 新增终态 `Expired`。`Observation` 新增可选的 `quarantine`，记录：

- `retention_class`：`review` 或 `rejected`；
- `expires_at`：摄取提交时固化的绝对毫秒时间；
- `policy_version`：当前内建策略为 1。

只有 `ReviewRequired` 和 `Rejected` 可以携带 quarantine；`Committed`、`Expired` 不携带。摄取配置分别提供
review/rejected TTL，`None` 表示审计策略要求无限期保留。默认 review 为 30 天、rejected 为 7 天；有效值
为 1 秒至 10 年，使用 checked timestamp arithmetic，溢出时拒绝摄取。配置仅决定新记录，重启或修改配置
不得改变已写 observation 的绝对期限。

到期操作使用新的 durable management operation，携带 observation ID、预期 commit sequence、预期状态、
预期到期时间和策略版本。它把当前 observation 原子转换为 `Expired`，保留 input、violations、created_at
和旧 durable history，写入 audit 与 outbox。Expired 不创建、删除或改变 Claim/Evidence；已经 Committed 的
记录永不由本 reaper 处理。重复 worker 请求通过内部确定性幂等键收敛。

人工晋升与到期均取得同一 commit lock，并在锁内对磁盘 authority 做完整 CAS。先提交者获胜：晋升成功后
到期候选变陈旧并跳过；先到期后晋升返回稳定 conflict。不得出现 Expired observation 对应新 Claim。

### HDD 有序到期投影

每个有期限的隔离 observation 与 authority object 在同一 storage prepare/WAL/publish 事务中维护一个派生
schedule row：

```text
system:observation-expiry:1/<tenant-digest>/<biased-expires-at>/<observation-digest>
```

时间使用保序 64-bit 编码；tenant 与 observation ID 使用固定 digest 控制键长，payload 保存并校验完整原值、
状态、commit sequence、期限和策略版本。key/payload 必须双向重算一致。晋升或到期写 observation 新版本时，
同事务 tombstone 精确旧 schedule key；不会依赖目录范围删除。

schedule 是可重建投影，不是事实 authority。它必须参与 projection source coverage、迁移、checkpoint、backup
和恢复校验；缺失、重复、悬空、状态/版本不一致均使 readiness 失败关闭，而不是漏过到期记录。旧 WAL 中没有
quarantine 字段的 observation 按无限期保留读取，不在迁移时凭当前配置补期限。

候选查询固定一个 authority snapshot，以 tenant 前缀和 cutoff 构造半开 ID range，通过
`scan_id_range_page` 顺序分页。请求必须同时限制候选数、schedule materialized bytes、authority validation
bytes 和 deadline；所有 checked allocation 先从父级 resource governor 取得 retained reservation。每行必须
点查当前 observation 并验证 tenant、ID、commit sequence、状态、期限与 key，之后才能返回候选。读取收据区分
logical、backend、CRC 与物理设备观察值，不把 page cache 命中冒充 HDD I/O。

### API、权限与可观测性

新增 `POST /v1/knowledge/observations/maintenance/reap-expired`，使用独立的
`knowledge.manage` capability；普通 `knowledge.write` 不能运行维护回收。请求字段包括 `cutoff`、opaque cursor、
`max_items`、两个 materialization byte budgets 和 `deadline_ms`。cutoff 不能晚于服务器当前时间，cursor 必须
属于同租户且不越过 cutoff。响应包括 authority head、scanned/reaped/concurrent skips、last commit、next
cursor、deadline exhausted 和 storage read receipt。

metrics 只使用有界低基数计数：runs、candidates、reaped、concurrent skips、deadline exhausted、failures、
last cutoff、last commit 和读取字节/调用；不得使用 tenant、observation ID 或 retention class 标签。audit action
为 `knowledge.observation.expire`，outbox event 为 `observation.expired`。

### 模块边界与文件规模

- `observation_quarantine/format.rs`：key、payload、编码和严格解码；
- `observation_quarantine/selector.rs`：有界磁盘分页与 authority 复核；
- `observation_quarantine/reaper.rs`：worker、CAS 和事务组装；
- `observation_quarantine/policy.rs`：配置验证与摄取期限固化；
- authority/persistence 只分派 durable transition，不复制格式或选择算法；
- API 只做鉴权和 envelope 映射。

正式源文件和文档保持在 3,000 行以内；新模块优先低于 1,000 行。共通 deadline、resource governor、storage
read receipt、stable error 和 checksum 能力继续复用，禁止另建无预算缓存或第二套 WAL。

## 原子与安全门禁

1. 摄取在 WAL 前完成 policy、timestamp、schedule key/payload、storage capacity 和父级内存准入；失败无可见
   observation、schedule、audit 或 outbox。
2. 到期必须验证 schedule 候选与当前磁盘 authority；不得信任 cursor、进程缓存或旧候选 payload。
3. durable replay、authority projection 与 state apply 独立验证同一允许转换：
   `ReviewRequired|Rejected -> Expired`，字段只能按规范改变。
4. schedule put/delete、observation 更新、audit/outbox 与 coverage 同一 commit sequence 发布；崩溃后只能看到
   完整旧状态或由 WAL 恢复出的完整新状态。
5. idempotency replay 不延长 TTL；到期后原摄取幂等键仍返回原提交响应，不能重新创建 observation。
6. 任何 Expired/Committed/期限变化/版本变化/跨租户候选都计 concurrent skip，绝不删除较新状态。
7. x86_64 与 ARM64 使用完全相同的 key、JSON 与 digest bytes；无平台本地整数或未验证 SIMD 路径。

## 验证计划

1. policy 边界、None、时间溢出、review/rejected/committed shape、旧 JSON/WAL 向后兼容和 canonical key golden。
2. schedule key/payload 每字段变异、跨租户、重复/缺失/tombstone、超长 ID、分页 cursor、1-byte-short 内存与
   materialization budget、deadline/cancellation。
3. 晋升先赢、reaper 先赢、候选后版本变化、重复 reaper、并发多 worker、重启/WAL 尾损坏/prepare-publish
   fault；state、storage authority、schedule、audit/outbox 始终一致。
4. checkpoint、range checkpoint、projection migration、backup/restore、WAL retention/recovery pack 后仍能分页
   选择同一候选；旧无 TTL fixture 不被错误过期。
5. API 鉴权先于 body parse；knowledge.read/write 被拒绝，knowledge.manage 可执行；tenant/cursor 隔离。
6. 在非 `/tmp` 持久存储生成至少百万条混合 observation，30 轮记录候选页 P50/P95/P99、logical/backend/
   physical I/O、CPU、内存峰值、并发前台读写干扰；虚拟盘或缓存命中只形成软件证据。
7. x86_64 与 ARM64 原生分别通过 format golden、恢复、竞态、E2E 和性能硬门禁；交叉编译不替代原生证据。

默认性能门禁：`max_items<=1000` 时 selector 内存不随总 observation 数增长；warm/cold 单页 backend source
数量受 storage provider 现有 range-source 上限约束；引入 schedule 后摄取 P95 回归不超过 5%，前台查询 P95
不超过 3%、P99 不超过 5%；维护不得绕过每设备 I/O governor 或造成 checkpoint/backup 永久饥饿。

## 不采用

- 不每轮扫描全部 Observation，也不以全量常驻到期树作为生产 authority；
- 不在读取时按当前配置临时计算期限；
- 不直接物理删除 observation、WAL、audit 或其所在目录；
- 不让 TTL 级联删除已晋升 Claim/Evidence；
- 不接受客户端提供的未来 cutoff、裸 storage key 或跨租户 cursor；
- 不把 tmpfs、page cache 或虚拟盘成绩描述为物理 HDD 结论。

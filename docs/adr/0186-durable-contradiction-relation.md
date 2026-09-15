# ADR-0186：持久 Contradiction 关系与有界端点目录

- 状态：Implemented
- 日期：2026-09-15
- 关联：ADR-0015、0123、0158、0160、0185

## 问题

当前检索只按同一 `(subject, predicate)` 出现不同值临时生成字符串 `conflicts`，它不能证明两条
Claim 确实互斥，不能保存反证、裁决主体和历史，也不能在重启、备份或固定快照中作为关系读取。
Claim 已具备 `Verified -> Contested -> Verified/terminal` 生命周期，但没有把状态变化与冲突图放进
同一耐久事务。若客户端分别写关系和状态，中途故障会产生开放关系指向非争议 Claim，或 Claim 已
进入 Contested 却没有可审计原因。

关系还需要适合 HDD。仅按关系 ID 保存会让“列出某 Claim 的全部冲突”退化为全域扫描；把新对象
直接加入既有 authority 核心域摘要则会使历史 coverage 标记与新二进制不兼容。该能力需要独立、
可恢复、可扩展且不破坏已有格式的物理域。

## 决策

### 关系模型与规范身份

新增 `ContradictionRelation`，保存：tenant、严格升序的两个 Claim ID、Open/Resolved 状态、
有界 Evidence link、稳定 `reason_code`、说明、首次创建与本次打开 commit、system-time 区间，
以及可选 resolution、resolver 和 resolved commit。Evidence link 包含 Claim ID、Evidence ID 与
`support/refute` polarity；按 `(claim_id, evidence_id, polarity)` 严格排序且不得重复。

关系 ID 为版本化 BLAKE3 上下文对 tenant 和两个长度分隔 Claim ID 的摘要。调用方顺序不进入身份；
相同租户和无序 Claim pair 始终得到同一 ID。ID、payload、storage key 和 endpoint 行在每次读取时
交叉验证，不能只相信 JSON 字段。

每个 Open 请求包含两个 Claim 的 `expected_system_from`、Evidence links、actor、reason code 和
reason，以及可选 `expected_relation_system_from`。无 expectation 只允许首次创建；有 expectation
只允许从当前 Resolved 版本 CAS reopen。两个 Claim 必须同租户、不同 ID、非终态，具有相同
subject/predicate、不同 object，并且 valid-time 区间真实重叠。Evidence 必须属于同租户且由两个
端点 Claim 之一引用；link 目标只能是端点 Claim。

### Claim 状态与多关系一致性

Open 关系与必要的 Claim `Verified -> Contested` 转换使用一个 Management operation、一个 commit、
一个 WAL record 和一个 storage `MutationBatch`。已经 Contested 的端点不产生同状态版本，因此一条
Claim 可以同时参与多条开放关系。

普通单项/批量 Claim 转换若要让 Contested Claim 离开 Contested，而该 Claim 仍有开放关系，必须
失败；只有 relation resolution operation 可以在关闭当前关系的同时决定状态。若端点仍被其他开放
关系引用，它必须保持 Contested。这样解决一条边不会错误地清除另一个争议。

Resolution 保存以下显式决策之一：

- `dominant_claim`：指定一个端点为主导；若两个端点均无其他开放关系，主导端转换为 Verified，另一
  端转换为 Rejected；存在其他开放关系的端点保持 Contested；
- `context_dependent`：在没有其他开放关系时将两个端点恢复为 Verified，保留关系历史说明适用范围；
- `false_positive`：在没有其他开放关系时将两个端点恢复为 Verified，记录本次冲突识别被撤销。

resolver 必须声明 `reviewer` 或 `policy`、非空 ID；policy 还必须带非空版本。Resolution 请求对关系
版本和两个 Claim 当前版本均做 CAS，避免锁外准备结果漂移。少数意见不会删除：被 Rejected 的 Claim
仍保留完整双时态版本，strict/audit 查询可读取已解决关系与 Evidence links。

### 独立物理域与 HDD 访问

关系不塞入通用 Resource attributes，也不修改既有 object-projection domain digest。新增两个独立
storage type：

1. `contradiction.relation.v1`：键为 tenant/pair 摘要，Put 新关系版本，支持固定快照精确点查；
2. `contradiction.endpoint.v1`：每个关系版本写两行，键为固定宽 tenant digest、Claim digest、
   relation digest，payload 保存完整逻辑身份、peer 与当前 relation system version 并反向校验。同键
   Put 让当前快照指向当前关系版本，历史快照仍指向当时版本；因此 strict/audit 无需全域扫描，
   Open-only 查询在读取主关系后按状态过滤。

端点页使用 storage `scan_id_range_page`，必须提供 `max_rows`、`max_materialized_bytes`、deadline 和
不可跨范围的 continuation。页返回后批量点查 relation 主行，并再次验证 tenant、Claim、relation、
snapshot 与 Open 状态；任一缺失、重复、伪造或前后不一致整页失败关闭，不返回部分可信结果。
固定宽 digest 保持 key 有序且避免超长 Claim ID 放大 B+tree；payload 保留原 ID 以检测摘要碰撞。

关系/端点行随 durable record 进入在线 authority projection。epoch migration 增加对应 logical event
与 physical row 重建，使 coverage 丢失后的受治理重投影不会遗失冲突域。它仍使用既有外排计划、
父内存、同设备 scratch、容量准入和原子 history augmentation，不建立旁路迁移器。

### 完整性、压缩和硬件策略

该域复用 storage page 的 encoded/decoded CRC、版本化 codec、Manifest 强摘要和请求级 I/O receipt；
不在每条小 JSON 行再叠加一次 CRC。CRC `auto` 继续在 x86-64 与 ARM64 使用已验证的运行时硬件分派，
`portable` 保持格式等价回退。关系行小且读取以点查/窄范围为主，默认不改变 Raw/adaptive 策略；是否
压缩由真实 HDD 的 bytes、page calls、CPU 和尾延迟对拍决定。

此路径不引入专用 `io_uring`、Direct I/O 或手写 SIMD。只有当物理 HDD cold/warm 30 对测试证明
调用合并仍受 syscall 限制，并且取消、内存 owner、文件生命周期和 ARM64 fallback 均有实现时，
才允许通过后续 ADR 启用异步批量读取。当前优化点是有序窄范围和批量点查，而不是增加并发随机寻道。

### 模块与接口

- `engine/contradiction/` 分为 model validation、format/key、transaction、query 和 replay；测试独立；
- authority 只负责从 durable operation 生成 relation、endpoint 和 Claim closure/object mutations；
- retention delta 复用 Claim transition 投影内核，关系自身不进入 Artifact retention 四表；
- HTTP 提供 open、resolve、exact get 和按 Claim 分页；写操作要求 `knowledge.write` 与
  Idempotency-Key，读操作要求 `knowledge.read`；
- Retrieval 增加有上限的结构化 conflict relations，同时保留旧 `conflicts` 字符串字段兼容旧客户端；
- Rust、Go、Java 8 SDK 提供路径、幂等和 continuation helper，C ABI 的通用 execute 分发增加操作号
  前必须单独冻结 ABI 版本，本次不复用保留编号。

所有新增模块尽量低于 1,000 行，任何源码/正式文档文件不得达到 3,000 行。共通 key digest、边界
校验、Claim 状态变更和 storage 分页能力必须复用，禁止在 handler 中复制。

## 原子与资源门禁

1. Open/resolve/reopen 的全部 Claim、relation、endpoint、audit、Outbox 和幂等响应在 WAL 前完成形状、
   CAS、行数、encoded bytes、Evidence 数和内存准入；失败不推进任何 head。
2. 请求最多 64 条 Evidence link；关系查询每页最多 256 条、materialized bytes 最多 16 MiB、deadline
   1..30,000 ms；跨租户、越界 cursor 和 digest collision 失败关闭。
3. durable replay 先在影子计划中验证全部前任、关系/Claim 状态和统计变化，预留 history 容量后才
   修改 State；authority projector 先构造完整 mutation vector，再交给 storage prepare。
4. recovery、backup/restore、历史 snapshot、checkpoint/WAL tail、migration 和索引同步必须看到同一
   关系版本与 Claim 状态；已同步 WAL 但未发布 storage 的恢复必须收敛。
5. x86-64 与 ARM64 都是功能、格式、portable/auto CRC、压缩和 E2E 发布硬门禁；虚拟持久盘结果不能
   替代物理 HDD cold/warm、cache 扰动、混合维护与 soak。

## 验证计划

1. 身份规范、Evidence link 排序/重复/租户/归属、事实槽、对象差异和时间重叠做穷尽边界测试。
2. 首次 Open、多个关系共享 Claim、逐边 resolve、三种 resolution、CAS、reopen 和幂等均验证一个
   commit/WAL/storage batch，历史区间无缝且统计一致。
3. storage row/bytes、请求内存、endpoint 页 rows/bytes/deadline/cursor 以及后部坏项均证明零部分提交
   或零部分结果；错误码稳定。
4. relation/endpoint 每个 header、key、payload、CRC、版本覆盖和摘要身份损坏均失败关闭；
   migration、checkpoint、backup/restore 和独立进程重启覆盖。
5. Retrieval/verify-answer/HTTP/OpenAPI/三语言 SDK/E2E 验证结构化冲突不会被旧字符串 heuristic 覆盖，
   strict/audit 可取得已解决关系。
6. 在非 `/tmp` 新目录执行至少 30 对：全域扫描基线对比 endpoint 范围页 + 批量 relation 点查，记录
   wall/CPU、logical/physical bytes、page/extents/calls、cache 状态和最终集合 oracle。未认证设备只
   能形成虚拟持久盘证据。

## 不采用

- 不把 `(subject, predicate)` 字符串冲突当作持久关系；
- 不用两次 Claim transition 加一次 Resource 写来模拟原子关系；
- 不用全 State/WAL 扫描实现按 Claim 查询；
- 不把 relation JSON 隐藏在通用 attributes；
- 不因“可编译”就修改既有核心 authority domain digest；
- 不为窄范围 HDD 查询默认制造并发随机 I/O。

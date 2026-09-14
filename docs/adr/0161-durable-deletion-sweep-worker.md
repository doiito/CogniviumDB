# ADR-0161：耐久退避的有界 Deletion Sweep Worker

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0134、0153、0155～0160

## 问题

Deletion Ledger 已经具备六域 pending schedule、固定 head 选择、可扩展 proof provider 和单域 CAS
确认，但仍需要外部调用者逐条提供 tenant、deletion ID 与 provider。直接循环选择器返回的整页存在两个问题：

1. 每次 proof 成功都会推进 durable head，并重写其余域的 schedule revision；旧页不能继续充当删除授权；
2. provider 暂时不可用、超时或受资源背压时，原 schedule 会持续到期，进程重启或多 worker 会形成 HDD
   热循环；只在内存中 sleep 既不可恢复，也没有并发 CAS。

自动执行还必须保持 proof provider 的扩展边界。worker 只负责编排，不按域硬编码存储、WAL、索引、缓存、
lease 或备份算法，也不能把 retry 成功写盘解释成物理擦除成功。

## 决策

### 1. 一次只消费一个固定 head 候选

`run_deletion_sweep` 是单物理域、单 provider 的有界操作。它按 opaque cursor 分页查找一个当前可执行候选，
随后携带 selector 的 authority head、source commit、expected revision 与 revision commit 进入 reconcile。provider
I/O 在 Engine 锁外执行；提交前再次要求固定 head、Ledger predecessor 和 pending domain 完全一致。

成功、retry 写入或观察到并发 head/revision 变化后，worker 丢弃旧 cursor 并从新 head 重新选择。只有连续的
无提交扫描可以沿原 cursor 前进。这样不会把页缓存成长期删除 capability，也不会因同一 sweep 自己的提交
使后续候选使用陈旧授权。

### 2. 独立耐久 retry overlay

失败退避不修改 append-only DeletionRecord，也不伪造 proof revision。每个
`(domain, tenant digest, deletion digest)` 有一个固定键 retry overlay，记录：

- tenant、deletion ID、domain、source commit 与 target digest 绑定；
- 单调 attempt、下次允许时间、分类后的低基数错误码及错误消息摘要；
- 写入该状态的 durable commit sequence。

schedule selector 在同一 snapshot 中精确点读 overlay。overlay 身份或摘要与 Ledger 不一致属于 corruption；
`next_at > cutoff` 时跳过，已经到期时用 overlay 的 attempt/next_at 形成候选。不存在 overlay 保持原始
retention deadline 和 attempt 0。

retry 更新使用 `expected attempt + expected retry commit` CAS，并再次验证 Ledger domain 仍 pending、无 hold，
避免双 worker 覆盖。成功 proof 的同一 Storage batch 无条件 tombstone 对应 retry key；不存在的 key也只能产生
无害 tombstone。其他域的 revision 推进不清除本域 overlay，因为 deletion intent 和 target digest 在 revision
链中不可变。

WAL 中保存完整 retry application，恢复与在线路径使用同一前任验证和规范 mutation，不能依赖进程内计时器。

### 3. 退避、时钟与错误分类

调用者提供正数 `base_delay_ms`、`max_delay_ms`，且 base 不大于 max。第 `attempt` 次失败使用饱和指数退避：

```text
delay = min(max_delay, base_delay * 2^(attempt-1))
next_at = max(cutoff, now) + delay + deterministic_jitter
```

jitter 由 deletion ID、domain 和 attempt 的 BLAKE3 规范字节生成，范围为 delay 的 0～12.5%，跨 x86-64/
ARM64 一致；所有算术 checked/saturating 并拒绝非正或越界时间。系统 wall clock 只用于“不得早于现在”，测试
可注入固定 now，持久状态存绝对 UTC 毫秒。

provider unavailable、deadline、retryable budget/backpressure 和 authority conflict 可重试。输入错误、格式/
provider evidence corruption、认证/授权错误和 I/O 不确定性不自动推进 retry：worker 失败关闭并把原错误返回。
WAL append 或 Storage publish 是否成功不确定时也不得假定 retry 已提交，交给现有恢复协议裁决。

### 4. 总预算、公平性与结果

一次请求显式限制：

- 最大成功确认数、最大 retry 数、最大扫描页数；
- 每页 rows、schedule materialized bytes、Ledger/retry validation bytes；
- 每次 provider candidates、logical bytes 和 backend calls；
- 整个 sweep deadline。

每次 selector/provider/commit 前检查同一个总 deadline。达到任一上限正常结束并返回 receipt，不启动无界循环。
结果分别报告 pages、schedule rows、acknowledged、rescheduled、concurrent skips、provider logical/backend 工作量，
并聚合 selector 的请求级 Storage read receipt。physical provider counter 继续保持 `Option`：任何一次未知会使聚合
physical 值为 unknown，不能把零 backend syscall 或页缓存命中记成 leaf-device 零读取。

跨域公平由 maintainer 对六个域轮询调用本API完成；单次API不在一个循环中混用不同 provider 或工作量预算。
这使慢备份 provider 不会吞掉 cache 域预算，也允许每域独立替换算法。

## 模块边界

- `engine/deletion_ledger/retry.rs`：retry 行格式、CAS application 验证和规范 mutation；
- `engine/deletion_ledger/worker.rs`：有界编排、错误分类、退避与 receipt 聚合；
- `engine/deletion_ledger/selector.rs`：同 snapshot overlay 点读和候选过滤；
- `engine/deletion_ledger/reconcile.rs`：固定候选 proof 验证和最终 CAS；
- `engine/authority/write.rs`、`engine/persistence.rs`：WAL/recovery 共用 retry transition；
- maintainer/API/SDK 后续只调用公开请求，不复制状态机。

所有源文件保持 3,000 行以内。CRC、压缩、BLAKE3、positioned I/O、request observer、资源治理和 device receipt
复用共通实现；worker 不增加私有 codec、SIMD 或 I/O backend。

## 硬门禁

1. 成功或 retry commit 后必须重新选择新 head，旧 candidate/revision/head 无法提交；
2. retry 在 restart、checkpoint、backup/restore 后保持 attempt/next_at，成功 proof 原子清除 overlay；
3. 双 worker 的同一 expected retry 只有一个 CAS 成功，另一方不得覆盖或重复增加 attempt；
4. future retry 不执行 provider；到期 retry 恰好执行，cursor 跨大量 future overlay 不漏掉后续 due 项；
5. retry 身份、target digest、source commit、row commit 或 attempt 漂移全部失败关闭；
6. deadline 和所有 rows/bytes/pages/actions/provider work 上限少一单位时不返回部分伪成功；
7. provider I/O 期间不持有 commit/state 锁，普通提交可并发推进并由最终 fence 拒绝旧 proof；
8. WAL/storage 任一故障后恢复结果只能是旧 retry 或完整新 retry，不得出现未记账的删除确认；
9. x86-64/ARM64 的 key、jitter、WAL JSON、错误分类与状态结果一致；
10. 持久非 tmpfs 软件回归必须记录 source/backend 收据；物理 HDD 认证仍需独占真实旋转介质的 cold/warm、
    1/4/16并发、混合维护、leaf I/O、P95/P99和长稳证据。

## 性能裁决

retry 是每个扫描行最多一次额外精确点读，使用相同 snapshot、批量 point API 和请求 observer。先以实际
`future-retry`比例、页数、source/backend calls 与尾延迟判断是否需要批量化；只有对照结果证明有效才引入
retry Bloom/目录，且摘要只能快速拒绝，完整键仍为 authority。

CRC 和压缩继续由页codec运行时在 x86-64/ARM64选择已验证实现。`io_uring`、Direct I/O、新 SIMD 或扩大队列
深度只有在相同结果、durability、错误语义、资源预算和 receipt 下通过真实物理 HDD 消融后才能变更默认。

## 非目标

- 本ADR不实现或伪造六个物理 proof provider；
- 不把自动调度、retry commit、逻辑 tombstone 或普通 compaction称为物理不可恢复；
- 不在 worker 内扫描全 Ledger、WAL、目录或 Engine State；
- 不允许调用者提供任意 jitter 字节、未验证 evidence 或绕过 revision/retry CAS；
- 不用 `/tmp`、tmpfs、虚拟盘 warm-cache 或交叉编译结果关闭物理 HDD/双原生发布门禁。

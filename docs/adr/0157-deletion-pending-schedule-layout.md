# ADR-0157：Deletion Pending Schedule 有序布局与原子生命周期

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0052、0124～0127、0153～0156

## 问题

Deletion Ledger 以 deletion ID 精确读取，不能靠扫描全部 ledger、Engine State、WAL 或所有业务对象发现待证明
任务。六个物理域的处理速度和重试时间不同，调度器需要在 HDD 上从明确游标继续，而不是把全类型扫描后截断
结果称作分页。

schedule 又不是第二个真相。初始 deletion transaction、单域 acknowledgement、hold 和重试必须与 ledger
revision 原子变化；否则崩溃可能留下丢失任务、已完成任务重复执行或 schedule 指向错误 revision。

## 决策

### 1. 有序键与固定记录

独立 schedule 行按以下逻辑顺序编码为可排序 Resource ID：

```text
format / domain / next_at_signed_order / source_commit / tenant_digest / deletion_digest
```

`next_at` 使用符号位翻转后的固定宽度大端十六进制，数值顺序等于字节顺序；commit 也用固定宽度大端编码。
tenant/deletion 使用带上下文的 BLAKE3，完整 tenant、deletion ID、domain、next-at、source commit、expected
revision/commit 和 attempt 保存在严格 payload 中，读取后必须从 payload 重建 key 并逐字节相等。

初始 deletion revision 在同一 Storage `MutationBatch` 写入六个物理域 entry。一个 verified proof revision 在同一
batch 更新 ledger 并删除恰好一个对应 entry。LogicalVisibility 永不进入 schedule。key/payload 格式版本固定，
未知版本失败关闭。

### 2. 分页运行时边界

本 ADR 先交付有序格式及原子增删基础；只有底层实现以下能力后才启用生产 worker：

- 按 domain + next-at 上界做真正 key-range seek，并以 exclusive cursor 返回下一页；
- 单页限制 rows、materialized bytes、logical/backend calls、deadline 和 device governor；
- 相邻目录/数据页合并为受限 extent，不能每页从键空间起点重扫；
- cursor 绑定固定 authority head，提交前仍由 revision CAS 防并发；
- retry/hold 通过独立 durable revision 原子删除旧 key、写入新 key；不能原地覆盖未知状态。

在 range seek 接入前，不以 Storage 全类型扫描运行 schedule worker，也不声称 HDD 分页调度完成。

### 3. HDD、CRC、压缩与硬件路径

schedule 行很窄，首版依赖共享 Columnar 页的 CRC、强摘要和 adaptive page codec，不再给每行叠加独立压缩。
页 CRC 的 auto/portable dispatch必须在 x86-64/ARM64 字节一致。只有真实物理 HDD 的 cold/warm、1/4/16并发、
混合维护与 leaf I/O 收据证明收益后，才调整页/extent、压缩策略或启用 `io_uring`/Direct I/O；`/tmp` 与虚拟盘
缓存结果不参与发布裁决。

## 模块边界

- `engine/deletion_ledger/schedule.rs`：首版规范 key/payload、严格 decode 和原子 mutation 生成；
- 后续 `deletion-paged`：range cursor、页预算、retry/hold schedule transition；
- `engine/deletion_ledger/reconcile.rs`：provider token、revision CAS 与 schedule mutation 的组合；
- Storage SPI/provider：真实 range seek、连续读取和分层 I/O 收据。

## 硬门禁

1. 每个新 intent 恰有六个物理 entry，key 严格递增且无 LogicalVisibility；
2. ledger 初始 revision 与六 entry 同 batch，任一预检失败零 mutation；
3. 单域 ack 与对应 schedule delete 同 batch，其他五域不变；
4. tenant、ID、domain、时间、commit、revision 或 attempt 篡改必须 decode 失败；
5. crash/replay/backup restore 后 schedule 与 ledger obligation 集合一致；
6. range worker 接入前保持禁用，不用全扫描伪装分页；
7. 真实 HDD、x86-64/ARM64 与长稳门禁未完成前保持 Partial。

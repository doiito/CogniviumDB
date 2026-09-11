# 索引制品租约、保留与安全回收设计

状态：Approved for implementation

## 目标

持久索引 generation 不得无限占用磁盘，也不得因回收破坏正在执行的查询、回滚、备份或崩溃恢复。本设计在现有不可变 ArtifactStore 和 durable IndexCatalog 之上增加确定性的逻辑回收与延迟物理清理，不改变索引只是候选加速器这一边界。

## 不变量

1. `active`、`ready`、`building` generation 永不进入回收候选集。
2. retired generation 只有同时满足保留数量、commit-age、无 reader lease、无进行中 backup 四个条件才可回收。
3. catalog 先持久化 `reclaimed`，再把制品移入 quarantine；因此任何崩溃点最多造成可清理的孤儿文件，不能造成 catalog 宣称可回滚但文件已经被删除。
4. quarantine 不是立即删除。只有达到独立 wall-clock grace、通过受限目录检查并受单次条数预算约束后才允许 purge。
5. 当前查询通过 `Arc` pin generation。回收只接受 `strong_count == 1` 的 retained handle；有并发 reader 时跳过，不等待或强制失效。
6. backup、activate、rollback、reclaim 共用 management commit lock。已开始的 backup 在复制结束前阻止回收，新 backup 不引用 `reclaimed` generation。
7. 历史查询继续走权威存储，不依赖 retired index；回收不改变 snapshot 结果。
8. 回收操作必须幂等、tenant 仅允许 system、参数有上限，路径不由请求提供。

## 状态机

```text
building -> ready -> active -> retired -> reclaimed
              |        ^          |
              v        |          +---- rollback（仅未 reclaimed）
            failed     +--------------- retained generation

artifact generations/<key>
  -> quarantine/<opaque-entry>
  -> purge after wall-clock grace
```

`GenerationRecord` 增加向后兼容的 `retired_at` 和 `reclaimed_at` commit sequence。激活新 generation 时记录旧 generation 的 `retired_at`；回滚时清空目标的 retired/reclaimed 标记，并为被替换者记录新的 `retired_at`。`reclaimed` 是终态，不能再激活或回滚。

## 回收协议

请求参数：

- `index_id`：由 URL 解析，只允许已注册逻辑索引；
- `retain_retired_generations`：每个逻辑索引至少保留的最新 retired 数量，默认 1，上限 64；
- `minimum_retired_commits`：retired 后必须经过的 durable commit 数，默认 1,000；
- `max_reclaims`：单次最多处理数量，默认 16，上限 256；
- `quarantine_grace_seconds`：物理清理 grace，默认 86,400，生产下限 3,600；测试可通过内部时钟/直接 store contract 使用零 grace。

Engine 在 management commit lock 内执行：

1. 从 catalog 读取 retired generation，按 generation 从新到旧保留指定数量；
2. 检查 `head - retired_at >= minimum_retired_commits`；
3. 检查 retained handle 的 `Arc` lease；大于 1 则记为 `leased` 并跳过；
4. 用单条 WAL integration record 将候选原子标记为 `reclaimed`；
5. 从 retained map 移除 handle，并调用 ArtifactStore quarantine；
6. 对已是 `reclaimed` 但仍在 generations 命名空间的 orphan 重试 quarantine；
7. 按 grace 与条数预算 sweep quarantine。

如果步骤 5 或 7 失败，数据库保持 ready，报告 `physical_pending` 并增加指标；后续请求或启动恢复重试。逻辑回收已使 generation 不可回滚，因此不会出现错误地打开残缺文件。若步骤 4 失败，则不移动任何制品。

资源背压不属于内容失败。启动读取 Catalog 已引用的 active artifact 遇到 `ARTIFACT_MEMORY` 时必须原样返回可重试错误，不能进入 quarantine、pending rebuild 或精确降级；释放父池竞争 owner 或提高显式上限后重试同一 generation。在线 build 在原子发布之后、Catalog commit 之前打开自己刚产生的输出失败时，该 generation 尚无 durable 引用，可以用明确的资源失败 reason 移入 quarantine，使同编号重试不违反不可变 namespace。

## ArtifactStore 扩展

SPI 增加：

- `contains(key)`：只检查受控 generation namespace 中是否存在实体，不打开内容；
- `sweep_quarantine(before_unix_millis, limit)`：返回 scanned/purged/bytes，拒绝零 limit 和未来边界；
- quarantine receipt：报告移动字节数，便于审计和指标。

本地实现只遍历 `quarantine` 的直接子目录，拒绝符号链接和特殊文件，按 `(mtime, opaque name)` 稳定排序。purge 前递归验证每个条目仍位于 quarantine 根下且仅含普通文件/目录；不跟随链接。每删一个条目同步 quarantine 目录，确保断电后命名空间状态可恢复。

## 恢复与幂等

WAL replay 使 `reclaimed` 状态成为真相。启动时不因 orphan 阻塞 active generation 打开；首次 maintenance 会对 `reclaimed` 记录补做 quarantine。相同 idempotency key 返回原响应，不重复 catalog transition。不同请求对同一 generation 竞争时，后者看到终态并报告无新增逻辑回收。

旧 checkpoint/WAL 中没有新字段时，serde default 为 `None`。只有状态为 `reclaimed` 时 `reclaimed_at` 才允许存在；非 active generation 的 `retired_at` 必须与状态一致。

## 可观测性

管理响应报告：eligible、reclaimed、leased、retained_by_policy、physical_pending、quarantine_purged、purged_bytes。低基数 metrics：logical reclaim、lease skip、physical pending、quarantine purge、purged bytes；不得使用 index ID、tenant 或 generation 作为 metric label。

## 验收门禁

- catalog：激活/回滚时间戳、非法状态转换、reclaimed 终态、旧记录兼容；
- lease：reader pin 跨 activation，回收跳过；reader 释放后可回收；
- backup：backup 与 reclaim 串行化，恢复不引用 reclaimed artifact；
- crash：catalog commit 前不移动；commit 后 quarantine 失败可重试；orphan 启动后可协调；
- store：symlink/special file、grace、limit、稳定顺序、目录 sync、重复 sweep；
- API/E2E：build→activate→retire→受策略保留→reclaim→rollback 拒绝→restart→purge；
- 性能：1k retired generations 的候选扫描有界，单次 purge 不超过配置预算。

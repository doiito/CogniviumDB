# 后台制品隔离清理

ADR-0424 将有界隔离扫描接入实际 Database 维护入口与 daemon 串行 worker。
这是显式启用的物理清理，不改变逻辑回收、持久格式或已确认提交。
专项证据见[验证记录](BACKGROUND_ARTIFACT_PURGE_VERIFICATION.md)。

## 配置

| CLI（对应环境变量） | 默认值 | 合法范围 |
|---|---|---|
| `--artifact-purge-enabled` / `COGNIVIUM_ARTIFACT_PURGE_ENABLED` | `false` | 显式 `true` 或 `false` |
| `--artifact-purge-grace-seconds` / `COGNIVIUM_ARTIFACT_PURGE_GRACE_SECONDS` | `31536000` | `3600..=31536000` |
| `--artifact-purge-window-candidates` / `COGNIVIUM_ARTIFACT_PURGE_WINDOW_CANDIDATES` | `256` | `1..=65536` |
| `--artifact-purge-batch-limit` / `COGNIVIUM_ARTIFACT_PURGE_BATCH_LIMIT` | `16` | `1..=4096` |
| `--artifact-purge-cycle-interval-millis` / `COGNIVIUM_ARTIFACT_PURGE_CYCLE_INTERVAL_MILLIS` | `60000` | `1000..=86400000` |

全部配置在数据库文件系统操作前验证，即使 enabled=false 也拒绝非法边界。
API key 等凭据沿用既有保护环境配置，不应出现在命令行或运维日志。
在已配置认证的可写服务中，可显式启用默认一年 grace：

```bash
cogniviumd serve --data-dir /srv/cogniviumdb \
  --artifact-purge-enabled true \
  --artifact-purge-grace-seconds 31536000
```

缩短 grace 是管理策略变更，会使既有隔离目录更早满足物理删除条件。
当前全局 grace **不是已持久化的逐代保留承诺**，不能声称旧单次请求的 grace
被永久保存。默认关闭；真实 HDD、原生双架构、性能及完整认证之前不更改默认。

## 调度和完成语义

daemon 默认每 1000ms 调度既有 index maintenance worker。每次先推进耐久债务
恢复，再推进一窗 purge，即使 rebuild queue 为空；之后处理原 rebuild。
设置 `COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS=0` 可停自动 tick，system 身份仍可
调用 `POST /v1/indexes/maintenance/run` 驱动。只读实例拒绝维护写入，不自动清理。

每周期冻结一次 age cutoff，持有同一 owned 游标与原资源域；每窗使用有限工作
预算和原 default_wait 期限，不借新 scope 延长或绕过旧账户。完成或错误后使用
单调时钟 cooldown；正常 partial 是续跑，不是错误，也不新开目录重新全量扫描。

严格 borrowed/owned/sync sweep 仍是完整根验证后处理全局最老 K。后台模式则
在同一根游标上分批收集最多 K 个到期候选，批内排序后清理，再继续原位置；
不保证跨批全局最老。未修改且 lease busy 的候选延后至下一周期，后续合法候选
可以继续。每个目标树仍须完整校验后删除，marker 最后，最终收据须经过父 sync。

后台后续遇到未知/不安全根项时返回错误，但此前合法子树的耐久清理前缀仍有效，
不提供整个 namespace 原子删除。只有实际 root EOF 才报告 scan_complete；complete
表示本次观察周期及其候选处理完，不保证并发新增项已被看见或整个根目录为空。
维护响应中的 attempted/success 仍表示 rebuild，不能据此判断 purge 全局完成。

## 指标、故障及边界

已完成子树的 purged 和 purged_bytes 由纯 progress getter 返回，Engine 以累计
差额记入既有指标一次，包括错误/unwind 后的已完成前缀。pending_total 包括
busy 观察与错误尝试，是累计事件数，不是独立 live generation 数量。

执行错误保留 owner 并退避，不能把失败包装成维护成功。私有 cursor mutex
poison 可恢复，但不会清除 commit/WAL/Storage fence；账户 sealed、身份错误等
不能以换账户重开游标绕过。恢复后的第一步先补记耐久前缀，不再删除已完成项。

ADR-0426在已实际删除成员后保留原父费的候选独占保护，直到完整树收据和父
sync完成；协作reader无法在窗口间重新pin该已修改树。未修改计划仍逐窗释放
并可defer，namespace锁仍逐窗释放。见[保护专项](BACKGROUND_MUTATION_PROTECTION_VERIFICATION.md)。
这不是对永久namespace锁、未协作raw修改或取消后持久计量的完整证明。取消/reset、
持久 per-generation grace、公开 Retention HTTP/SDK/MCP、完整历史预算和生命周期
验收仍待完成。禁止绕过正式接口直接删除 generations/quarantine 目录。

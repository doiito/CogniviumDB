# Retention目录容量配置

目录同时受原共享父内存硬预算及四项逻辑配额保护。配额不是预分配内存，
提高配额不能绕过父池。当前公开管理面仍只提供读取；配额已接入内部耐久
Register/Ready/Fail和恢复，不表示公开构建/切换/回收全部交付。

| DatabaseConfig.retention_catalog_limits字段 | 默认值 | daemon参数 / 环境变量后缀 |
|---|---:|---|
| maximum_history_generations | 65536 | `--retention-catalog-max-history-generations` / `HISTORY_GENERATIONS` |
| maximum_live_generations | 1024 | `--retention-catalog-max-live-generations` / `LIVE_GENERATIONS` |
| maximum_building_generations | 16 | `--retention-catalog-max-building-generations` / `BUILDING_GENERATIONS` |
| maximum_provider_config_bytes | 67108864 | `--retention-catalog-max-config-bytes` / `CONFIG_BYTES` |

环境变量统一前缀`COGNIVIUM_RETENTION_CATALOG_MAX_`。四项都是精确u64整数，
必须非零且building≤live≤history；CLI参数优先于环境变量。所有使用同一
StorageTuning的命令接收这些参数，启动前验证，错误配置不创建数据目录。

历史包括Reclaimed墓碑；live等于历史减Reclaimed，Failed仍算live。
config按逻辑长度累计，包括已回收历史，单条原64KiB限制另外保留。
Building→Ready替换原条目，不额外消耗history/config。building配额不是
并发worker数，不能据此启动16个构建worker或绕过独立构建permit。

嵌入式配置（类型由根crate公开）：

```rust
use cogniviumdb::{DatabaseConfig, RetentionCatalogLimits};

let mut config = DatabaseConfig::new("/srv/cogniviumdb/data");
config.retention_catalog_limits = RetentionCatalogLimits {
    maximum_history_generations: 65_536,
    maximum_live_generations: 128,
    maximum_building_generations: 4,
    maximum_provider_config_bytes: 64 * 1024 * 1024,
};
```

对已有目录做配置校验和verify（需取得数据库排他锁，不应与服务同时运行）：

```bash
cogniviumd verify --data-dir /srv/cogniviumdb/data \
  --retention-catalog-max-history-generations 65536 \
  --retention-catalog-max-live-generations 128 \
  --retention-catalog-max-building-generations 4 \
  --retention-catalog-max-config-bytes 67108864
```

## 拒绝与运维

`RETENTION_CATALOG_LIMIT_EXCEEDED`是可重试背压，信息指出当前值和上限。
新登记拒绝先于WAL、Storage、audit/receipt及Catalog record clone/reserve，
不写入半条历史。达到Building/live上限需按生命周期完成、失败废弃或回收；
历史/config满则重复请求、重启或回收均不能腾出累计额度。应评估父池容量，
显式提高配置并重开，不手工删WAL或墓碑。暂不提供自动历史压缩/淘汰。

恢复时历史/config上限从第一条记录持续执行；Building/live按最终已证明head
校验，过去曾短暂超出新配置但最终已回收的历史可以打开。最终仍超额的数据库
不进入Ready；verify同样拒绝。恢复失败可能已经执行原有WAL尾Storage修复，
排他锁也会更新LOCK中的进程ID，不能承诺整个open绝对零文件变化。
配置不写入持久格式或backup；恢复backup时需提供能容纳其真实历史的配置。

JSON metrics提供`retention_catalog_limits`和`retention_catalog`，后者包含
total、counts、provider_config_bytes、referenced_artifact_bytes和revision。
用total-counts.reclaimed计算live并与上限比较，不扫描/复制全部记录。
既有专属retention health读取合同不变。

设计见[ADR-0435](adr/0435-retention-catalog-hard-limits.md)，实际测试及开放门禁
见[验证记录](RETENTION_CATALOG_LIMITS_VERIFICATION.md)。双原生、物理HDD及完整
公开生命周期的生产认证不能由本单元结果替代。

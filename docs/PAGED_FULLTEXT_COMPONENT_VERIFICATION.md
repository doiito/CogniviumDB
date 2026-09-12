# 分页全文索引组件验证记录

日期：2026-09-12。范围：ADR-0089步骤2～6功能闭环及1m Raw单样本容量/资源门禁；不包含物理HDD性能或原生ARM64认证。

## 已验证合同

- `index-bm25-core`集中配置规范化、Analyzer文档建模、Any/All/Phrase、BM25公式和稳定tie-break。既有eager fixture的三个artifact长度与BLAKE3保持逐字节不变，score以IEEE-754 bits锁定。
- `index-bm25-paged`使用`fulltext.meta.json`、`fulltext.directory.bin`和`fulltext.data.bin`。目录始终为top→branch→leaf，top上限4 MiB；叶以完整tenant/term或tenant/ResourceID作为authority，摘要只路由。30,000项测试强制跨多个branch并验证首、中、末key。
- posting按term连续分页，文档metadata独立点查；页头绑定kind、tenant、term/ID和首末文档ID。Raw页单次CRC，压缩页依次验证encoded CRC、受限解压和decoded CRC；codec ID/version由共享registry解释。
- range query按term边界执行256 KiB～1 MiB合并读取，不跨无关term；Provider私有I/O上限与调用方`ResourceBudget`同时扣减。页/目录、候选posting及positions分别进入共享query-memory子池，预算失败不返回部分结果。
- overlay首次修改分页base文档时执行受限metadata point read，保留base length/distinct terms，随后事务式替换或tombstone；documents、terms、positions、bytes和apply I/O分别设硬限制，失败不推进watermark。
- 生产构建入口声明`External + VerifiedRange`。source tagged run、固定fan-in归并、目录项外排及data/directory/metadata流式发射都通过受治理的同设备workspace；冻结计划绑定snapshot/config、run/pass/scratch/final和零retained内存上界，成功后三个final存在且scratch清零。
- source shape分别冻结总records/bytes、最大单record和最大单text；Store与Provider双层复核。Analyzer必须提供单文档单调内存上界，Runtime在读取source前准入，逐文档估算超过冻结上界即失败关闭。
- Engine把组件注册为`builtin.bm25.paged`，允许Claim/Memory全文logical index显式选择；它复用通用External publication、generation和fallback协调器，并使用独立的分页全文查询内存子池与I/O指标。默认Provider保持不变。

## 本轮证据

执行：

```text
cargo test -p cognivium-index-bm25-paged --offline
cargo clippy -p cognivium-index-bm25-paged --all-targets --offline -- -D warnings
```

组件测试覆盖空generation、三种codec、Any/All/Phrase、多tenant、eager/paged候选顺序和score bits、stream publish/range reopen、30,000项分级目录、目录top CRC、有效Manifest下data页损坏、页fence、跨页排序、单次合并source read、Provider/调用方预算、query memory、Runtime build/open/apply所有权，以及overlay新增/替换/删除/Noop/回退。外部路径另覆盖run/目录spill与归并、三文件逐字节oracle、空receipt、重复投影、单记录shape和冻结计划篡改的发布前拒绝。Engine测试覆盖Claim build/activate/base+overlay/restart/backup/restore、Memory build/activate/base+overlay/restart、External与I/O指标、错误logical index组合和启动前内存配置拒绝。测试工作目录由仓库所在持久`/dev-data`目录创建；这些是功能证据，不作为HDD延迟数据。

## 尚未关闭

- buffered producer只负责小数据格式oracle；生产Runtime已走external run/merge/workspace receipt。1m Raw在默认2 GiB Provider Runtime内以65.03 MiB声明峰值完成，83 runs/3 passes及scratch/final守恒通过；偏斜数据、并发重建和故障注入扩展矩阵尚未完成。
- Engine generation、直接应用层查询和真实HTTP管理/检索进程场景已闭环，但分页全文专项故障注入扩展矩阵尚未完成；默认Provider仍未切换。
- x86-64持久虚拟盘的两分布×三codec×30组交替样本已完成并拒绝切换Raw默认；尚无指定物理HDD的cold/warm、干扰、队列深度样本，也无当前格式的原生ARM64生产测试，现有证据不授权默认启用压缩、`io_uring`或Direct I/O。

1m单样本原始证据见[规模报告](performance-reports/2026-09-12-paged-fulltext-1m-scale.json)。路径为持久虚拟ext4，查询physical read接近零，故只关闭容量/资源合同，不关闭HDD延迟或codec裁决；容量计划46.62 GiB的保守预留也保留为优化项。

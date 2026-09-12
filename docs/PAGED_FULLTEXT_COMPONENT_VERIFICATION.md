# 分页全文索引组件验证记录

日期：2026-09-13。范围：ADR-0089步骤2～6功能闭环、ADR-0095输出形状证明、1m Raw基线、ADR-0096偏斜/并发容量门禁及ADR-0100阶段指标；不包含物理HDD性能或原生ARM64认证。

## 已验证合同

- `index-bm25-core`集中配置规范化、Analyzer文档建模、Any/All/Phrase、BM25公式和稳定tie-break。既有eager fixture的三个artifact长度与BLAKE3保持逐字节不变，score以IEEE-754 bits锁定。
- `index-bm25-paged`使用`fulltext.meta.json`、`fulltext.directory.bin`和`fulltext.data.bin`。目录始终为top→branch→leaf，top上限4 MiB；叶以完整tenant/term或tenant/ResourceID作为authority，摘要只路由。30,000项测试强制跨多个branch并验证首、中、末key。
- posting按term连续分页，文档metadata独立点查；页头绑定kind、tenant、term/ID和首末文档ID。Raw页单次CRC，压缩页依次验证encoded CRC、受限解压和decoded CRC；codec ID/version由共享registry解释。
- range query按term边界执行256 KiB～1 MiB合并读取，不跨无关term；Provider私有I/O上限与调用方`ResourceBudget`同时扣减。页/目录、候选posting及positions分别进入共享query-memory子池，预算失败不返回部分结果。
- overlay首次修改分页base文档时执行受限metadata point read，保留base length/distinct terms，随后事务式替换或tombstone；documents、terms、positions、bytes和apply I/O分别设硬限制，失败不推进watermark。
- 生产构建入口声明`External + VerifiedRange`。source tagged run、固定fan-in归并、目录项外排及data/directory/metadata流式发射都通过受治理的同设备workspace；冻结计划绑定snapshot/config、run/pass/scratch/final和零retained内存上界，成功后三个final存在且scratch清零。
- source shape分别冻结总records/bytes、最大单record和最大单text；Store与Provider双层复核。Analyzer必须提供单文档单调内存上界，Runtime在读取source前准入，逐文档估算超过冻结上界即失败关闭。
- 可选External profiler在Engine既有权威shape pass内以有界额外空间累计Provider/config/source绑定的主run与目录run上界。Unicode Analyzer以共享scanner生成正式token和shape；每文档最多跟踪4,096个distinct term/256 KiB term payload，超过即整组回退token上界。shape临时内存先从共享Index父池准入；Runtime拒绝错误绑定，分页全文builder重算source摘要并复核主/目录实际record与payload。无Projection调用方保持旧计划，摘要篡改或上界变化不发布。
- Engine把组件注册为`builtin.bm25.paged`，允许Claim/Memory全文logical index显式选择；它复用通用External publication、generation和fallback协调器，并使用独立的分页全文查询内存子池与I/O指标。默认Provider保持不变。
- Provider构建账本以总计时和plan复核、source spill、source merge、目录布局、目录merge、final发射/复核/回收六个阶段快照组成；每阶段只执行一次单调时钟和固定原子更新，不进入逐document/term/page循环。普通错误归入实际阶段，unwind只保留attempt且不伪造completion/failure；Engine沿用`paged_fulltext_io`透传，新进程重启后从零开始。

## 本轮证据

执行：

```text
cargo test -p cognivium-index-bm25-paged --offline
cargo clippy -p cognivium-index-bm25-paged --all-targets --offline -- -D warnings
```

组件测试覆盖空generation、三种codec、Any/All/Phrase、多tenant、eager/paged候选顺序和score bits、stream publish/range reopen、30,000项分级目录、目录top CRC、有效Manifest下data页损坏、页fence、跨页排序、单次合并source read、Provider/调用方预算、query memory、Runtime build/open/apply所有权，以及overlay新增/替换/删除/Noop/回退。外部路径另覆盖run/目录spill与归并、三文件逐字节oracle、空receipt、重复投影、单记录shape、冻结计划篡改、Projection绑定前置拒绝、构建期source摘要变化失败关闭，以及Projection证明大于旧启发式时仍选择安全证明。Engine测试覆盖Claim build/activate/base+overlay/restart/backup/restore、Memory build/activate/base+overlay/restart、External与I/O指标、错误logical index组合和启动前内存配置拒绝。测试工作目录由仓库所在持久`/dev-data`目录创建；这些是功能证据，不作为HDD延迟数据。

## 尚未关闭

- buffered producer只负责小数据格式oracle；生产Runtime已走external run/merge/workspace receipt。Projection版1m Raw在默认2 GiB Provider Runtime内以68,188,406 B声明峰值完成，83 runs/3 passes、三文件字节、run-chain、查询摘要及scratch/final守恒与旧基线相同；workspace计划由50,055,539,840降至7,497,471,360 B并覆盖1,216,409,737 B实际峰值。
- clean-tree 20k偏斜门禁覆盖hot positions、唯一term、长多语言文本、Delete/Noop；四类计划均覆盖实际workspace，查询内存有准入且零拒绝，所有资源归零。hot实际30 runs超过旧输入估算19-run硬帽，验证有Projection时必须使用其证明。ADR-0097复测保持artifact、run-chain、查询摘要和并发receipt逐项相同，将hot计划降低48.34%、multilingual降低95.29%并使计划/实际降至6.68倍；两个共享设备governor的10k构建容量重叠由5,758,034,080降至2,981,814,080 B并精确释放。
- ADR-0098只在整个主/辅助阶段的Projection charge可装入较小buffer时整形run内存；大输出继续使用32 MiB。clean-tree复测保持前三类计划、四类制品/查询及并发receipt不变，Delete/Noop workspace由37,455,200降至16,900,512 B（-54.88%），实测仍为1 run/1 pass且所有资源归零。
- ADR-0099以真实Provider/builder/Store覆盖13个source/scratch/final错误和1个unwind分支；每次都保持旧generation查询、新generation不可见、无staging残留并释放内存/容量，最终健康重建成功。真实设备写回失败、断电以及默认Provider切换仍未关闭。
- ADR-0100复用同一真实多run故障矩阵，健康路径断言总账本及六阶段全部完成，13个`Result`错误逐例断言总失败和至少一个阶段失败增加，unwind断言总attempt增加但completion/failure不变；Engine Claim分页全文E2E同时验证指标透传和重启清零语义。两轮clean-tree 30对metrics开/关消融都保持全部制品/receipt/workspace I/O相同，CPU区间上界分别0.897%/0.850%通过单项门槛；逐样本阶段复测把wall长尾分别定位到final耐久写区间与Provider外Store/Manifest发布区间，但P95仍回归10.75%，故组合门禁继续失败，须在独占runner和指定物理介质复测。
- ADR-0101直接把既有governor service/wait按样本与Provider阶段关联；第三轮30对逐次保持1,941个data、35个metadata请求及105,558,123字节完全相同，wait与所有错误/残留为零。CPU区间上界0.654%通过但100 Hz P95量化回归2.13%，wall P95回归0.20%通过但区间上界5.05%失败；device-service P95两侧为212.73/213.29 ms，无固定长尾方向。裁决为虚拟盘wall未认证、CPU改用schedstat复测，不新增生产计时或切换I/O后端。
- ADR-0102以严格Linux thread schedstat纳秒修复CPU分辨率，非忽略测试覆盖解析、倒退和单调增长。clean-tree 30对精确CPU区间上界1.347%、P95回归2.942%，仍未通过；wall一次3.564 s长尾对应3.125 s device service和3.132 s final，而CPU仅476.29 ms、governor wait为0。该共享虚拟盘不能关闭1%开销门禁，需独占物理介质/固定电源频率复测。
- x86-64持久虚拟盘的两分布×三codec×30组交替样本已完成并拒绝切换Raw默认；尚无指定物理HDD的cold/warm、干扰、队列深度样本，也无当前格式的原生ARM64生产测试，现有证据不授权默认启用压缩、`io_uring`或Direct I/O。

1m基线与Projection复测原始证据分别见[旧规模报告](performance-reports/2026-09-12-paged-fulltext-1m-scale.json)和[输出形状报告](performance-reports/2026-09-13-paged-fulltext-output-shape-1m.json)；偏斜/并发证据、distinct优化及run内存整形复测分别见[对抗性容量报告](performance-reports/2026-09-13-paged-fulltext-projection-adversarial.json)、[distinct容量报告](performance-reports/2026-09-13-paged-fulltext-distinct-projection-adversarial.json)与[run内存报告](performance-reports/2026-09-13-paged-fulltext-run-memory-adversarial.json)。clean报告分别绑定`9596aba`、`b52be9a`、`96fa778`与`259d712`。路径仍为持久虚拟ext4，未执行受控cold cache，故只关闭容量/资源合同，不关闭HDD延迟或codec裁决。

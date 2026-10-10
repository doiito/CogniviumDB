# 原生显式回收与失败废弃验证记录

日期2026-10-11（Asia/Shanghai）；[先行设计](adr/0461-native-explicit-retention-terminal-control.md)。
原生单元L1/L2通过；完整ADR-0387及生产认证仍开放，execution_ready=false。

## 实现与反例

2ec0a0f6先设计，9433852d增加外部crate公共surface反例，8194ff8b实现。
33b24264补实际WAL/独立进程及提交前后deadline边界，164f6c13补架构门禁，
08985ceb补父费、末项pin和最大重放集合。最终15e0772f仅修正测试cfg接线，
没有生产表达式变化。旧接口实际编译E0432/E0599、exit101；原wrapper因
匹配诊断措辞不符exit1，独立只读核验确认旧接口缺失，不重新编译挑结果。

公开Rust入口reclaim_retention_generations与discard_failed_retention_generations
接收显式1..256个严格递增非零generation及目录revision；Retired另要求至少
一条耐久提交的grace，Failed独立废弃，不悄悄跳过、排序或自动重试。整批
生命周期/CAS/claim在WAL前拒绝，已提交后逻辑Reclaimed与物理pending分离。
保留原artifact binding和失败来源，不清fence、不purge、不宣称物理删除。

模块分别负责command/receipt/replay/test，新增文件最大533行；共通Integration
协调器可借用调用者原reclamation账本，旧消费者保留默认入口。真正物理动作
仍经ReclamationBatch、跨Store lease/claim和耐久quarantine，未复制WAL、
第二套删除器或provider-specific控制接口。engine.rs未扩入算法。

重放先于CAS/昂贵permit，以原commit单点读取有界durable payload；新Authority
byte visitor默认fail closed，实际Local port检查current head、key/seq/schema/type
和32KiB上限，保留governed Storage费用。RawValue窄投影及有界256项visitor
复核原tenant/key/digest/audit/kind/commit/完整集合/count，不全历史扫描、
不从现目录拼造原结果。返回owner保持父内存费用，重放physical progress为
None，但实际point-read设备收据仍可读取；不伪造零I/O。

## 候选与终态

所有证据在持久ext4的target/verification，不使用/tmp证明磁盘性能。
下列时间为2026-10-10 UTC；本地日期为2026-10-11。

| 证据目录末段 / handle | 终态及用途 |
|---|---|
| adr-0461.red.4xCZfpUe / 9778 | 15:58:16 wrapper exit1；旧surface编译exit101留存 |
| adr-0461.l1.KziydO58 / 38444 | 16:08:19 exit0；8194ff8b，DTO2/原生6/public surface1 |
| adr-0461.boundaries.hm2VBg3Z / 23526 | 16:13:47 exit0；164f6c13，两项真实expiry及strict/static |
| adr-0461.l2.cYJYixAT / 68405 | 16:24:51 exit101；08985ceb全部相关模块执行通过，默认编译cfg反例 |
| 同目录finish.sh / 70269 | 16:28:02 exit1；15e0772f默认/strict/cross/static/普通服务通过，清单输入混入diagnostic非ignored项被拒绝 |
| 同目录e2e.sh local / 21451 | 16:29:12 exit101；正确closed清单通过，沙箱loopback PermissionDenied |
| 同目录e2e.sh approved / 10286 | 16:29:58 exit0；授权后仅续三条普通HTTP进程及结果门禁 |

ce0bb736先记录cfg修正计划；15e0772f仅增加fault-injection/Unix测试保护。
reuse-review.diff保存三个文件差异（两测试文件及设计补充）；原all-feature
测试行为未变，复用08985ceb成功程序，而非声称最终源码重新执行所有矩阵。
未覆盖旧输出或修改原期限/内存/I/O cap/默认并发/样本数量。所有具体handle
都等到终态，未因观察超时重启；审批/观察等待不算产品耗时。

source.sha256/resume-source.sha256、runner/finish/E2E摘要、Cargo JSON、程序
摘要及Engine/服务gzip归档核验通过。postflight.py只读审计源差异、完整
795项root inventory中实际筛选的全部结果、唯一summary和明确ignored集合、
原失败终态、40/60场景集合及closed18清单；最终输出292去重通过。
public surface实际属于8194ff8b L1；公共入口、DTO、receipt及外部test源码
未变，之后生产变化仅cfg(test)hook，未把旧成绩冒充重新执行。

| 实际程序及源码 | SHA256 |
|---|---|
| Engine lib / 08985ceb | 11bd3b79c3665b3b6711c50667a9c48fb5611e8a8698eeed9e28845ec40936cf |
| 普通dev daemon / 15e0772f | 94b664ee75b2027adac2a6c031044ff563774860c710e048ff0b748ec3f01a2e |
| 普通dev MCP / 同批构建、未执行 | 5844611ac847845177a96b8ea96b582cdb0af2b9f9d67461be1506a87fd00a6c |

product-build门禁检查正常default features、opt0/debug assertions/overflow
checks，未带fault-injection/hdd-benchmark/fuzzing。三条E2E运行正常daemon，
不是all-feature测试服务；MCP构建不算MCP功能执行。

## 去重覆盖与成本

| 实际范围 | passed / ignored | harness wall秒 |
|---|---|---|
| Engine retention_control，原默认并发 | 91 / 3 | 158.21 |
| retention_runtime | 30 / 1 | 5.26 |
| retention_projection | 13 / 0 | 1.72 |
| retention_catalog_tests | 29 / 1 | 7.16 |
| authority::tests | 20 / 0 | 34.39 |
| artifact_reclamation | 19 / 1 | 42.49 |
| artifact_debt | 10 / 1 | 2.03 |
| HTTP retention，排除显式process模块 | 53 / 0 | 10.31 |
| control API crate | 23 / 0 | 0.00 |
| 普通daemon HTTP build/switch/scrub | 3 / 0 | 0.63 / 1.01 / 0.67 |
| 外部public surface（L1） | 1 / 0 | 0.00 |

合计292不同命名case（16新/276相关）。L1及精确新增三项已被相同L2集合
覆盖，不重复相加；DTO2+原生13+外部1是新合同。两原生父矩阵实际验证
2操作×10 WAL点×Error/Panic=40及×Exit/TERM/KILL=60场景，不再加到292。
既有Ready/switch/物理quarantine恢复矩阵也真实执行，但子场景不计新case。

7个ignored均不计通过：三个控制child、一个回收child、一个债务child、
一个需要独立production配置的CPU基准、一个目录CLI进程合同。closed18
仅实际执行其中三HTTP，其他15项不冒充执行；diagnostic四项被本轮HTTP
过滤排除，不计入结果。完整root795只做清单，未声称全Engine795执行。

本L2编译/guard wall：Engine测试39.043秒、服务32.041秒；strict15.038秒，
cfg修正后default11.038/strict12.038秒、原cross16.038秒。原失败default
13.039秒另计；guard采样不等于上表harness时长。L1编译和此前边界验证
单独保留，不能只报告执行秒数而隐藏编译成本。

采用Rust1.98.1/GCC14.2.0/原ARM64交叉链、jobs2/incremental0、持久TMPDIR
及8GiB容量保护。cross为原workspace/all-target/all-feature编译门禁，
不是ARM64原生执行。不重复完整workspace软件测试/production/全SDK/18链，
未专门清盘、上云或改变main用户.gitignore。

## 剩余范围

后续2026-10-11：0462已完成下述原生有界只读plan，见
[原生计划专项](RETENTION_RECLAMATION_PLAN_VERIFICATION.md)；0463已完成HTTP三入口，
见[最新专项](RETENTION_HTTP_RECLAMATION_VERIFICATION.md)。以下保留0461验收时边界。

这里只交付两个原生显式终态入口，不是完整生命周期客户端。受预算只读
reclaim-plan、HTTP/五SDK/显式MCP回收与废弃、独立公开catch-up和稳定
生命周期组合仍待实现/验收；没有用三条旧HTTP消费者冒充新接口E2E。

0453原四表30秒build及1秒scope并发慢尾根因仍开放，0460类型修复/本轮
成功不能冲销旧失败。paged算法/依赖未改，其0460证据按差异复用而非再跑
完整paged；本轮没有新增性能、SIMD/io_uring或物理HDD认证。
完整18客户端/production/L3、双原生/互换、30对/RSS/P99、真实near-full/
断电、fuzz/安全/长稳仍开放。Virtual Disk和ARM64 cross不能代替真实介质
或原生认证；功能分支未合主线、未发布，execution_ready=false。

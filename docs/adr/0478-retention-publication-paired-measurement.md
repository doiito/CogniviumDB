# ADR-0478：Retention耐久策略的真实Engine配对测量

- 日期：2026-10-11；状态：测量基础设施及相关L1/L2交付；正式180臂完整，数值门槛未通过
- 基线3b804506；C测量基础设施，不改变默认或缩减完整生产认证范围

## 计划及不变量

先实现可复用Linux进程内存观测，再独立fixture/actor/series模块和离线
裁决工具，精确合同收敛后一次相关L2及production-profile配对。原生产
算法、deadline/cap、默认并发、格式、SDK及0477故障矩阵不变。此测量
不能关闭旧三项混合并发期限失败，物理HDD/原生ARM64仍须真实硬件证据。

不以CPU微基准代替真实构建：每臂全新独立子进程，复制同一已关闭并
checkpoint的Building输入目录，使用原公开build_retention_generation，
计时包含原source捕获、prepare、真实四表发布/final-open及Ready/WAL。
复制、打开、输入检查和输出验证不计入build wall，单独记录。每臂保留
完整日志、目录及结果；不使用drop_caches、全局sync或/tmp/tmpfs。

固定三类输入：非零head空四表；8组真实Artifact/Chunk/Evidence/Claim的
resident构建；32组相同四表关系的external构建。使用原upsert/ingest及
register，后者只把两个配对臂相同的sort policy maximum_records_per_run
设为2，强制多run；不把小数据外排称为超内存规模认证。所有生成键、
内容及关系确定，单一checkpoint输入复制保证业务时间等也完全一致。
检验四表关系/八final文件、authority/proof/Manifest摘要和同key唯一Ready。

## 配对与证据

主候选固定Batched(4)对Immediate；按pair奇偶交替AB/BA，三个case各
30对，至少180个新进程，全部样本保留。Smoke每case1对，显式另一种
运行模式，不可冒充30对；1/8配置敏感性留后续同合同测量，不在本单元
据4路局部收益改默认。先smoke验证工具，再冻结候选正式一次执行；失败
保留终态，不自动重复、改样本数、丢极端值、延长期限或挑选较好一轮。

父进程只负责复制/启动/接收/原样journal，不作为测量进程；子进程记录
真实PID、原请求、配置、source/最终摘要、精确build wall、原I/O收据、
原父内存峰值、/proc/self/io差值及独立进程VmRSS/VmHWM。复用testkit
distribution/paired bootstrap/进程I/O/copy_tree/ChildGuard/挂载拓扑，
缺观测明确失败/缺失，不能补零。VmHWM是整个新进程包含open的高水位，
before/after只作上下文，不能声称差值等于build专属RSS。

每个臂物理同步复制输入文件及目录在计时外完成，防止复制脏页被混入
build定时。原请求30秒deadline保持；父actor监控120秒仅是独立工具
守护上限，不替代或延长子进程原请求。失败停止本系列，最后summary
complete=false，已成功样本和失败child状态/缺报告保留；没有失败成功化。
journal逐臂flush/sync在计时外；环境、源码/实际Cargo artifact及SHA、
production opt3/debug=false/overflow=true必须可审计。完整源/runner在
实际handle终态前冻结，独立目标只jobs2/incremental0、8GiB保护。

测量输出原始arm JSONL和完整性summary；离线工具严格闭合字段/重复JSON
键/有界输入，验证pair顺序、原PID、case覆盖、同输入/输出/账本、无失败、
30对完整后，按case给wall P50/P95/P99及固定2000次配对bootstrap95%区间。
默认候选数值证据需每case区间上界<0且P95不回退，另外保留RSS/原预算和
正确性结果；即使数值通过，共享Virtual Disk/非独占/未双原生/未全部N
必须default_eligible=false。这只是本单元判定，不覆盖原全产品SLO。

## 验证层级及失效范围

L1：进程内存缺失/重复/单位/溢出、case/模式/环境/配对顺序、完整性及
摘要/账本/失败/截断反例、真实六臂smoke。L2一次testkit受影响模块、
新测量模块及离线工具、root strict/default/原cross/static；生产算法
完全未变，0477的runtime/paged/Ready/WAL/进程成功证据按源差异复用，
不重复完整Retention、Local清理循环、全SDK/26E2E/workspace软件链。
正式180臂仅在稳定工具和实际production artifact上一次执行，编译与
执行分记；若编译或工具失败只修受影响项，不重跑已有效的无影响测量。
正式程序使用普通默认features（不带fault-injection等诊断开关），实际
Cargo JSON须证明仅有`default`标记且Cargo.toml的default组为空，以及
production profile；严格检查和原ARM
cross仍保留all-features。编译前以干净提交冻结revision/dirty=false，
启动前校验实际程序/profile/源码身份并归档，不能只相信目录名。

原Rust1.98.1/GCC14.2.0/ARM链、持久ext4/每源≤3000保持；不专门清盘、
上云或改用户main .gitignore，不合主线/发布。C仍需目标HDD、原生双架构/
互换、规模/RSS/混合尾延迟、安全/fuzz/长稳、原全部L3/N才能裁决默认，
execution_ready=false，完整产品目标保持。

## 实施后裁决与工具收尾

123853e5先设计，f71ed3ef实施。实际三类各30对完成，完整性/源身份/原
账本/四表查询及归档通过；外排区间跨零且P95回退，不满足全case数值
门槛，默认保持Immediate。详情见[专项记录](../RETENTION_PUBLICATION_PAIRED_VERIFICATION.md)。
启动前工具错误把空default组等同空Cargo特性列表，在任何正式样本启动
前拒绝。保留终态，仅按实际Cargo语义修正工具，不重编译/重跑已通过L2。
将实际artifact默认特性断言也收进共通离线工具，并补诊断特性/profile/
路径漂移反例；工具收尾仅Python定向及同一原始系列离线重放，不重复180臂。
后续外排优化须先归因、设计并验证耐久边界，不能由元数据操作多直接
断言同步就是全部瓶颈，不能降低原同步/期限/资源帽换取通过。

# ADR-0220：运行场景 HDD Fixture 的确定性生产与原子发布

状态：Implemented；双fixture生产路径已实现，物理HDD认证仍由ADR-0219跟踪

日期：2026-09-17

实现状态：`packages`与`query`子命令及库级生成器均已交付。前者从选择清单生成六个确定性package，复用正式导出器、codec/probe注册表、内存与I/O治理，
执行六倍逻辑容量预准入、逐包强校验、同盘hard-link组装、严格输入装载器重开和整树no-replace发布。后者生成不少于选择逻辑bytes且不少于显式cache两倍的查询数据，
通过正常事务、checkpoint、只读重开和三类查询oracle完成校验，并生成独立checkpoint namespace。v2前台清单绑定row-group/filter cache上限与精确数据库普通文件bytes，运行入口会再次
核对物理数据严格大于应用cache。缩小规模功能测试已通过；正式1 GiB生成及双架构物理HDD运行未在当前虚拟设备执行。

## 背景

ADR-0219 已交付严格输入装载、六臂矩阵、真实前台工作负载和单场景生产入口，但入口刻意不创建测试数据。若由临时脚本手工拼接 manifest、压缩页或 CRC，
会形成第二套格式实现，也无法证明 current/candidate 使用了生产导出路径。若直接在报告命令中隐式生成，又会把昂贵的数据生产混入 cache/介质计时并破坏六场景共享
同一不可变输入的要求。因此 fixture 必须是独立、可重复、失败关闭的生产阶段，并以选择清单作为唯一配置来源。

## 决策

新增显式`hdd-benchmark`能力`cognivium-replication-hdd-fixture`。一次调用分两个独立子命令；第一实现步只开放`packages`，第二实现步开放`query`：

1. `packages`读取已经通过的候选选择清单，在一个不存在的输出根中生成current/candidate×low/mixed/high六个package和运行清单；
2. `query`在不存在的数据库目录中通过正常数据库事务生成超应用缓存数据集、checkpoint、关闭并只读重开验证，同时输出点查、短范围和payload回读查询清单。

生成器只生产输入，不采集或声明性能。它拒绝`/tmp`、`/dev/shm`、tmpfs/ramfs、相对路径、symlink、已存在输出和跨mount workspace；因此功能单测可以缩小逻辑bytes，
但正式CLI固定使用选择清单中至少1 GiB的逻辑bytes，不能通过参数降低认证规模。

## 六 package 生成算法

每个case使用`replication-local`正式`RawPackageExporter`及内建codec/probe注册表；生成器不得直接调用压缩库、手工计算页CRC或组装`ReplicationPage`。选择清单的
页目标完整覆盖16 KiB到最大合法复制页，因此导出器的目标页上界与`MAX_REPLICATION_PAGE_BYTES`统一；内存仍由计划上界、codec session和共享预算在I/O前准入。

每个逻辑record含16字节正式Raw frame头。普通页以`target_page_bytes-16`作为record payload，使完整页精确命中目标；最后不足一页时仍保留至少一个合法frame头。
低熵payload使用固定17字节周期，混合payload在每个record内固定前半低熵、后半确定性高熵，高熵payload使用版本化xorshift64字节流。种子绑定选择摘要、variant、dataset
和commit序号；它不是安全随机数，也不依赖主机endianness、线程调度或系统RNG。不同case使用不重叠commit范围、source身份和previous摘要，保证package摘要唯一。

输出必须满足：每包decoded bytes精确等于选择清单；Raw只含Raw页；adaptive包允许按probe回退Raw，但low/mixed至少有一个所选压缩页；六个package摘要互异；生成完成后
再由生产store全量verify及ADR-0219严格输入装载器复核。运行清单按variant再dataset固定顺序编码并绑定选择文件BLAKE3。

## 容量、namespace与发布

输出父目录和显式workspace必须已经存在、为普通非symlink目录且解析到相同mount major:minor。开始任何package前，以六倍逻辑bytes、manifest上界、workspace元数据和
1 GiB emergency reserve计算保守容量并通过共通device capacity governor一次性持有到整棵fixture发布完成。每包仍保留store内部逐输出容量准入。

生成过程只写输出父目录下的唯一私有staging。生产store完成包发布和verify后，最终case目录以同文件系统hard-link引用已经同步的不可变manifest/payload，逐目录同步；
`run.json`以create-new写入并同步。最终根目录完成全量严格重开后，使用Linux no-replace rename一次公开，再同步父目录。正常错误由RAII清理私有staging；进程崩溃留下
带固定前缀和唯一运行ID的私有目录，后续运行不自动删除无法证明归属的内容，运维方须先隔离核验。已经存在的最终输出永不覆盖。

## 查询 fixture 合同

query数据库按固定记录schema和版本化payload生成器写入，逻辑数据量必须不小于显式应用cache预算的两倍且不小于选择清单逻辑package bytes。写入使用正常
`Database::ingest`，随后checkpoint、关闭、以只读副本模式重开并verify。查询集合固定包含exact point、短范围和必须读取payload的有序投影；生成器执行每条查询并保存
完整稳定结果摘要。v2输出清单绑定两类cache硬上限和数据库普通文件精确总bytes；运行入口拒绝symlink、特殊文件、总bytes漂移及数据库不大于cache的输入，并按清单应用相同cache配置。
输出清单只使用相对数据库目录，供ADR-0219入口重新捕获oracle。checkpoint干扰使用另一个空数据库namespace，禁止与query数据库或package重叠。

## 验证门禁

- 小型功能测试覆盖六包确定性、三种熵、Raw/adaptive命中、严格装载及重复输出拒绝；小型bytes不生成认证报告。
- mutation测试覆盖选择摘要、payload、manifest、额外成员、symlink、跨mount及容量不足。
- 最大页、最小页和非整除逻辑bytes测试证明frame/page计数及精确decoded bytes。
- production构建、strict Clippy、正式文档和3000行架构门禁必须通过。
- 只有目标物理HDD上正式1 GiB六包、超cache查询fixture及x86-64/ARM64完整场景报告通过，才能关闭ADR-0219的外部认证门禁。

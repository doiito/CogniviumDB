# ADR-0434：Ready前中断发布的精确隔离与原源重建

- 基线：9964d7be；日期2026-10-09；状态：内部恢复L1/L2及strict/static/cross通过；公开编排未完成
- 完整原始生产目标与ADR-0387所有生命周期/接口/性能门禁不变
- 实际证据：[专项验证](../RETENTION_INTERRUPTED_PUBLICATION_VERIFICATION.md)

## 事实与选择

PreparedRetentionBuild已经冻结source pin、seed、config、workspace和原验证账户；
发布最终目录后若final-open或Ready WAL失败，重试遇到ARTIFACT_EXISTS。现有
publication_digest包含临时External Sort run-chain，最终八文件不存原构建收据，
不能只凭存在、Manifest或新scrub假造旧publication proof。按0387既定规则选择
精确隔离再从同冻结源重建，不新增持久sidecar、格式分支或猜测兼容。

这是一条少见失败路径，代价是多占一份隔离空间及重做构建/完整校验；正常发布
保持原行为。不能声称恢复改善HDD吞吐，不因源丢失换用当前head或新generation。
未知/冲突Manifest失败关闭并原位保留；只有精确seed匹配的中断制品可以移动。

## 模块化合同

1. index-api的ArtifactStore追加可选claim_interrupted_publication(seed, budget)，
   默认明确unsupported，不退回普通key-only quarantine。它只认证物理精确身份，
   不认证Catalog未绑定；调用者必须证明该generation仍是Building、无artifact引用。
   返回复用不可复制ArtifactReclamationClaim，含真实Manifest digest/原父费用。
2. Local BoundReclamationClaim复用原父预付/独占inode保护/累计候选与I/O/绝对期限，
   扩展私有ManifestBinding为Digest或完整Seed。bound_manifest只保留一份安全parser，
   读取有界普通文件、校验canonical body digest/每个文件元数据/总字节，Seed路径
   必须逐字段相等（format/key/provider/descriptor/config/全部watermark）。取得保护后
   才读Manifest，直到隔离完成不释放；不先inspect、释放锁后再按key移动。
3. quarantine继续走原namespace try-lock、受治理flat inventory、no-replace rename、
   generations/quarantine双sync和真实moved_bytes；不复制payload，不删除旧制品。
   只读/预算/父费/busy/冲突/错误/unwind均保留原拒绝与释放规则。
4. retention-runtime独立recovery模块为PreparedRetentionBuild新增显式
   quarantine_interrupted_publication(&self, store)。重验冻结plan/source/parent及
   原验证账户deadline，然后同账户claim并隔离，返回实际receipt；不自动补写Ready。
   原prepared保留source，随后现有publish_and_open从同源重建/staging scrub/final
   reopen FullArtifact，才产出VerifiedRetentionBuild。两步显式分开，使调用者可在
   重建失败前记下已成功隔离的实际收据，不把失败抹成零物理工作。
5. 不把这个SPI直接暴露HTTP。后续公开build必须在原单build/open permit下、短
   commit gate内核对Building完整identity及Ready幂等key，再执行隔离；锁外重建。
   不能在仍有Ready/Active/Retired/Failed引用时使用此能力。该控制编排、注册/激活/
   回滚、取消持久计量仍需实现；本单元不能宣称完整Ready控制面已交付。

资源约束：claim候选与Manifest读取扣原验证ResourceBudget，device metadata/
rename/sync沿用已捕获scoped I/O账户；后续staging/final verification不补预算或
续期限。生产代码仍按模块拆分且各文件≤3000行，Engine不新增算法大块。

## 先反例、再实施、分层验收

- 先仅添加默认unsupported SPI及Runtime入口；真实四表发布后丢弃旧candidate，
  同identity/source重试隔离必须成功的测试在旧Local实现上应实际失败，不把编译
  或纯mock失败当反例。之后实施Local exact-seed claim及共享parser扩展。
- L1：真实八文件重建、联合原/隔离内容及未选制品不变；完整seed每一字段冲突、
  malformed Manifest/未知digest/只读、零candidate/I/O/过期/父竞争、escaped reader
  pin、原scoped metadata cap/收据seal、Error/panic/exit/TERM/KILL实际rename边界。
  错误不写Ready；正常publish仍insert-only、不自动隔离现有代。
- L2：Local Manifest/export/range/原claim/quarantine相关消费者、retention-runtime、
  paged factory全部build/open及Engine真实Building→发布中断→隔离重建→Ready WAL/
  checkpoint/reopen/backup消费者；同源/原父预算及费用归零证明。不测试未接线的HTTP。
- root及受影响组件strict/static/固定工具链cross；先精确反例与新行为，稳定后一次
  相关L2。无需重复读取SDK、完整workspace/production或无关全产品E2E。
- 稳定生命周期批次升级L3/N，双原生、HDD、空间压力/真实ENOSPC/断电、30对性能/
  RSS/P99/fuzz/安全/长稳仍保持硬门禁；交叉检查和虚拟盘功能不替代原生/物理认证。

## L2消费者合同补充（2026-10-09，先于测试修正）

dde5afaa的Local全模块实际172通过、1失败、7忽略，287.02秒；失败为原
drop_unwind_and_caller_deadline_expiry_release_exclusive_without_moving。原错误码
IO_ADMISSION_TIMEOUT正确，两个完整快照唯一差异是Maintenance timed_out_total
恰好增加1。ADR-0427已要求未入队的过期请求也计量；原测试仍要求整个快照不变。
本单元未修改governor/quarantine/namespace，旧测试本体也未变，仅增加child模块声明。
没有保留可绑定的0427之后、0434之前Local测试程序，不声称已执行旧程序复现。

选择只修测试：期望快照仅增加该计数1，仍精确比较全部其他字段，保留原一秒
期限、默认并发、错误码、零隔离、owner退款和原制品可读证明；不修改生产计量。
先补此细节设计，之后精确重测原失败并执行未运行的L2/strict/static/cross范围。
172个原通过结果按原source/program身份保留，不因测试oracle改变重跑2048目录
规模门禁；完整链仍记原失败，分阶段通过不能拼为最终HEAD全产品L3。

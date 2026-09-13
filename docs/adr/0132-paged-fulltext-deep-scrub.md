# ADR-0132：分页全文制品的顺序深扫与可交换目录绑定证明

- 状态：Implemented；物理HDD与ARM64性能认证仍开放
- 日期：2026-09-14
- 关联：ADR-0083、0121～0127、0131

## 问题

ADR-0131已让Engine稳定调用全部活动provider的`scrub`，分页向量能返回`FullArtifact`；分页全文仍继承
默认`Structural`。它的VerifiedRange正常打开只读取metadata、directory resident top和data header，查询仅
解码命中term/document extent。因此未命中的directory branch/leaf、posting页、document页与codec损坏
必须有受治理的管理路径覆盖，同时不能把全扫放回普通open。

全文directory按key digest排序，data则为tenant/term postings段后接tenant/document段。直接按directory
顺序点读data会把顺序文件变为随机I/O；保留全量entry map又违反超内存目标。深扫需要在两个不同物理
顺序之间证明每个locator、计数及辅助统计一一对应。

## 决策

### 1. 共通range artifact强校验器

`index-api`增加独立`artifact_scrub`模块。调用方先取得自己的内存reservation，再传入非零buffer上限和
共享`ResourceBudget`。工具重新序列化并验证Manifest body digest、文件集合、每文件声明长度、全文件
BLAKE3与total bytes；每次read前消费预算，I/O错误保留稳定`ARTIFACT_RANGE_IO`。返回files/bytes计数，
不解析provider格式、不拥有设备governor，也不谎称语义正确。分页向量迁移到该共通实现，删除重复工具。

### 2. directory前向枚举

`DirectoryIndex::scrub`从resident top开始，先顺序读取branch区并生成叶route流摘要，再顺序读取leaf区并
重建同一route流；逐层验证外层CRC、node header/payload CRC、route连续覆盖、完整key digest、entry结构、
叶内及跨叶严格顺序。callback一次借用一个entry；只保留一个branch、一个leaf和常量摘要。结束时branch/
leaf恰好覆盖文件尾，entry数等于header。budget在每个node I/O前消费。这种两段前扫避免“读branch后跳到
leaf、再回退读下一个branch”的主轴往返。

### 3. data单遍语义扫描

`DataIndex::scrub`从96-byte header末尾严格前向扫描全部页，复用extent reader与codec decoder pool。页
header自行给出EntryKey，不依赖directory输入；decoder验证kind、tenant/value、span、header/encoded/
decoded CRC、codec与膨胀上限、record count和完整first/last fence：

- 同一term的相邻页合并为一个逻辑entry，posting document ID跨页严格递增；逐记录解码position并汇总
  posting数与position数；
- document必须单页单记录，resource ID、length、term map、source watermark全部验证；document按tenant
  分组流式派生tenant document count与总长度；
- physical key只允许严格有序的term段，随后严格有序的document段；空文件只有checked header。

每个完成的term/document/tenant生成规范化`DirectoryEntry`并送入绑定累加器。全局pages、terms、documents
及file end必须等于data header和metadata。

同一扫描还生成两份posting关系证明：倒排侧按`tenant/term/document/source_commit/document_length`生成，
document侧从完整term map生成；两者必须相等。因此重签名但语义不一致的posting/document制品也会失败，
而不是只证明目录locator自洽。

### 4. 不同顺序的绑定

directory与data分别对每个完整规范entry编码domain-separated BLAKE3叶摘要，并更新两个独立domain的
256-bit逐字节进位加法累加器、一个XOR累加器及entry count。两侧最终`(count, sum-A, sum-B, xor)`必须
全部相等。加法保留重复项的倍数，XOR提供独立位混合；双domain防止把同一摘要代数关系用于两份sum。
这不是Manifest替代品：三文件全量BLAKE3已先证明当前字节等于发布时制品，directory和data仍各自完整
语义解码；可交换证明负责避免随机seek和全量map，并检测实现/元数据关联错误。

规范entry编码固定包含kind、tenant/value长度与原字节、data start/end、page/record count及两个auxiliary
值，所有整数little-endian。实现放在独立`binding.rs`，不得依赖平台字宽或SIMD结果。

### 5. 资源、报告与故障

分页全文在首次I/O前从既有query-memory子池保守预留：hash buffer、directory branch/leaf、data extent、
最大decoded page、codec session及当前逻辑entry。scrub使用调用方管理deadline与I/O预算，不受在线查询
`max_query_io_bytes`截断；仍通过相同ArtifactByteSource/device maintenance context。

只有Manifest全文件、directory枚举、data语义扫描、双累加器和overlay structural verify全部成功才返回
`FullArtifact`，精确报告3 files、base documents、data pages和实际重复检查字节。任一budget/deadline、
memory、I/O、CRC、codec、顺序、计数、binding失败立即终止；reservation必须归零。普通open/readiness
I/O保持不变。

## 实施顺序

1. 实现并测试index-api共通artifact scrub，迁移分页向量；
2. 实现directory borrowed全枚举和direct/multi-branch/损坏/预算测试；
3. 实现独立`binding.rs`与固定向量、重复敏感和顺序无关测试；
4. 实现data顺序scrub及term跨页、document/tenant汇总、三codec和损坏矩阵；
5. provider接线，执行Engine分页全文generation→activate→verify→restart/backup测试；
6. 在持久盘记录逻辑/物理bytes、read calls、P50/P95/P99、内存峰值与三codec，物理HDD和原生双架构
   仍按硬门禁声明。

所有新增模块保持3,000行以内。

## 实现与验证记录

- `index-api/artifact_scrub.rs`已成为共用range强校验器，分页向量已迁移，预算在每次读取前扣减；
- 分页全文实现拆分为`binding.rs`、`format/data/scrub.rs`、provider `scrub.rs`，没有全量entry map；
- 组件测试覆盖空制品、Raw、adaptive LZ4-fast、adaptive Zstd-level1、重签名页损坏、预算失败释放内存，
  以及30,000 entry多branch目录的双区顺扫；
- Engine测试覆盖generation构建、激活、`Database::verify`返回`FullArtifact`、overlay、进程重开、备份恢复；
- 当前自动化结果不等于物理HDD或原生ARM64性能认证；这些仍受项目双架构与真实介质发布硬门禁约束。

## 不采用

- 不按digest目录顺序随机读取每个data extent；
- 不收集全量directory/data entry map；
- 不仅凭Manifest hash或构建时验证报告返回`FullArtifact`；
- 不在普通open、readiness或查询热路径触发深扫；
- 不因批量管理路径默认启用自定义SIMD、`io_uring`或Direct I/O。

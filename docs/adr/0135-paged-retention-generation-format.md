# ADR-0135：HDD分页保留索引generation格式与有界构建

- 状态：Accepted；部分实现
- 日期：2026-09-14
- 关联：ADR-0048、0059～0074、0078～0083、0093、0124、0134

## 问题

ADR-0134冻结了保留worker的语义和Provider SPI，但没有冻结磁盘字节、路由结构、构建资源上界与增量
追平协议。如果把完整schedule或反向依赖表载入内存，数据量会随Artifact、Chunk、Evidence和Claim无限
增长；如果按对象随机扫描权威Storage，HDD seek会随候选数乘上全表规模；如果目录只保存hash fence，
schedule的时间顺序和碰撞边界又不能由hash证明。

本ADR只定义派生retention generation。Artifact/Chunk/Evidence/Claim的文件权威、WAL和旧snapshot仍是
最终authority。generation损坏可隔离重建，绝不能反向修复或删除权威对象。

## 决策

### 1. generation文件集合

每个完整generation包含八个不可变文件和一个由共通ArtifactStore发布的Manifest：

~~~text
schedule.data      schedule.tree
chunk.data         chunk.tree
evidence.data      evidence.tree
claim.data         claim.tree
~~~

- schedule按`tenant || retention_until || artifact_id`定位到Artifact版本、`system_from`、class和hold状态；
- chunk按`tenant || artifact_id || chunk_id`保存current Chunk版本和`system_from`；
- evidence按`tenant || artifact_id || evidence_id`保存Evidence `system_from`及其绑定的Artifact版本/
  `system_from`；
- claim按`tenant || evidence_id || claim_id`保存current Claim `system_from`与可失效状态。

完整UTF-8键是排序、去重和碰撞处理authority。record value中的字符串使用`u32 length || bytes`；
排序键中的每个字符串segment则使用保序终止编码：普通非零byte原样写入，`0x00`写为
`0x00 0xff`，segment结束写`0x00 0x00`。这样短前缀、内嵌NUL与任意UTF-8均保持原始byte
lexicographic顺序，不能用会先按长度排序的length prefix冒充order key。整数为固定宽度大端；时间只
允许正`i64`并编码为符号位翻转后的`u64`，使字节序与数值序一致。禁止依赖宿主字节序、`usize`宽度、
结构体padding、浮点比较或平台hash。相同逻辑输入在x86-64与ARM64必须生成逐字节相同文件与Manifest
摘要。

Artifact更新或删除产生一个替换记录；Chunk/Claim同理。Evidence不可变，evidence表按同一Artifact ID
保留所有仍被current Claim引用的历史精确版本绑定，不能只保留等于current Artifact版本的记录；不再被
任何current Claim引用的Evidence posting可在完整build中省略。其他表只保留目标snapshot的current
winner，tombstone不进入base。legal hold仍写入schedule记录以支持verify，但候选seek在页内过滤；关闭
或开启hold不需要改变键。

### 2. data页

每个`.data`文件使用128-byte文件头和独立页序列。文件头固定包含magic、major/minor、table kind、
generation、base/delta watermark、page/record计数、目标decoded page bytes、codec policy、目录边界、
规范化payload摘要和header CRC。未知major、kind、保留位、非规范偏移或计数立即拒绝；minor只能通过
显式reader分支升级。

每页包含96-byte固定头、encoded payload和64-byte footer。页头固定包含ordinal、首末完整键在payload中
的offset/length、记录数、decoded/encoded长度、codec id/version、decoded CRC、encoded CRC及header CRC；
footer以8-byte magic、8-byte页ordinal、8-byte物理总长、32-byte完整BLAKE3页摘要和8-byte零保留位
组成；摘要覆盖规范化页头（header CRC字段置零）与encoded payload，footer保留位也由外层文件摘要绑定。
Manifest再以BLAKE3绑定每个完整文件，形成header/page/file三层独立完整性证据。

页decoded目标默认64 KiB，允许单条最大合法记录形成受限oversize页；构建计划必须在读取输入前证明
该页的codec bound、encoded buffer、decoded buffer和目录fence均能进入父级内存额度。记录不得跨页，
同一posting owner应尽量连续装页；owner过大时用`continuation ordinal/last`显式分段，禁止单次物化完整
posting。

Raw页只计算一次payload CRC并把decoded/encoded CRC字段绑定到同一值；压缩页先校验encoded CRC，
解码到已准入缓冲，再校验decoded CRC。CRC格式固定IEEE，调用共通checksum runtime的
auto/portable/hardware内核；硬件内核必须启动self-test并与portable oracle一致。文件格式不记录CPU
指令集，任何架构都能用portable路径读取。

codec只通过共通版本化PageCodecRegistry按`id + version`分派。v1允许Raw、LZ4 fast block和Zstandard
level 1；默认仍是Raw，adaptive策略必须把版本化probe参数写入descriptor/config digest。未知codec、
声明长度溢出、实际输出越界或session内存不足均在发布前失败，不静默退回另一codec。

### 3. 精确B+tree路由

每个`.tree`是独立的变长键B+tree：128-byte文件头后为breadth-independent节点区域，Manifest绑定完整
文件。节点默认不超过64 KiB；节点头含level、entry count、首末完整键、next-leaf、encoded bytes、
header/payload CRC。branch entry保存完整分隔键与child offset/bytes/CRC，leaf entry保存完整首键、末键、
`.data`页offset/bytes/ordinal。根offset在文件头中，打开只读取并pin一个受父池计费的根页；其他branch/
leaf按需range read。

branch分隔键使用child的完整last key，查找取第一个`last >= target`的child。长键通过页内prefix
compression降低空间，但解码后必须恢复完整键并验证严格递增、父子fence、相邻child无重叠及全叶
链连续。hash只可作为页内快速拒绝，不能代替完整键比较。schedule range从`tenant/cutoff/cursor`
lower-bound下降到首叶，沿next-leaf顺扫到tenant或cutoff上界；不会扫描其他tenant或更晚时间。

反向表对`tenant/owner`做lower-bound并顺扫相同owner。一个Artifact的chunk和evidence extent先收集为
有界locator流，再按物理offset排序/合并相邻range；Evidence→Claim同样逐Evidence处理。合并不得跨越
未请求页或配置gap，所有逻辑source、backend attempt、governor、leaf读数与字节分别计量。调用方候选/
I/O/deadline和Provider自身每请求上限同时生效，任一层耗尽停止且不返回成功游标。

### 4. base、delta与watermark

完整generation绑定`base_seq`。运行时可以持有受父池硬限制的current delta overlay，`apply`只接受同一
commit sequence的一整个批次，先验证全部Resource/Claim delta、估算替换后retained bytes并取得父级
reservation，再一次性发布新root与`delta_seq`。同sequence内多个对象不是多次事务；任何一项错误保持
旧root/watermark不变。

overlay是可丢弃派生状态，不单独冒充权威durability。正常提交先由权威WAL/Storage耐久，再apply；进程
重启从`base_seq+1..durable head`按commit batch重放。overlay达到对象/字节上限时retention readiness变为
degraded并拒绝回收，随后触发新shadow generation的external build；不得清空overlay后继续报fresh。
只有新generation完整scrub、watermark等于durable head且Catalog CAS发布成功，才能切换并释放旧代际。

### 5. 有界external build与发布

build source按commit顺序流式提供四表projection，不把完整Engine State复制进Provider。每类记录先编码
规范键和值并写入受治理scratch run；共通external sort按完整键、commit、operation排序，多路归并选择
目标snapshot winner，同时流式形成data页和tree leaf。branch层逐级外排直到单根，不能保留全量leaf
目录。每个阶段的source/scratch/final读写、fsync、目录发布和回收接入显式workload class与相同device
governor。

在创建scratch namespace和消费source前，计划必须checked计算：输入记录/bytes上限、run memory、merge
fan-in、每表最大页/文件/branch层、codec session、根页、输出allocation-unit上取整、Manifest与namespace
metadata。实际每个新extent在写前再取得容量permit并持有到文件sync、no-replace发布、目录sync和重开
校验完成。Error和unwind都释放permit、内存和scratch owner；旧generation保持可读。

发布顺序为：全部data/tree temporary写完并sync → 逐文件readback/header/页/树semantic scrub → 生成并
sync Manifest → no-replace安装generation目录 → sync父目录 → Catalog ready/CAS → runtime切换。未知文件、
symlink、special file、重复generation和摘要相同但语义错误全部拒绝或按既有隔离策略处理。

### 6. verify、backup与恢复

open先校验Manifest、八文件大小/强摘要、全部文件头和根节点，只声明Structural。`verify`的
FullArtifact模式必须在预算内遍历每个tree节点和每个data页，证明页序、全键顺序、父子fence、leaf链、
record count、watermark、codec/双CRC和派生关系：Chunk父存在、Evidence ref字段规范且同Artifact ID
分组、Claim的Evidence存在且状态合法。ref所指历史Artifact版本、URI和digest的真实性只能由Engine文件
authority交叉verify证明，不能由只保存current schedule的派生generation自证。仅校验已访问页不能声明
完整scrub。

backup复制被Catalog引用的完整generation并readback，或明确标记retention generation absent并在restore
后关闭worker直至重建；不能复制半个generation。恢复包/WAL足以重放overlay，但如果authority范围不足以
覆盖`base_seq`，必须使用已验证base generation或从完整authority external rebuild，不允许跳过缺口推进
watermark。

## 模块边界

- `retention-paged/src/format/`：字节codec、data页、B+tree、跨表scrub；
- `retention-paged/src/build/`：projection、计划、run、merge、stream emitter；
- `retention-paged/src/query/`：schedule seek、posting游标、range合并；
- `retention-runtime`：父内存reservation、base+delta handle、catch-up、generation切换和指标；
- 共通crate继续拥有CRC、PageCodec、positioned I/O、ArtifactStore、external sort与device governor。

每文件以500～2,000行为目标，3,000行为硬上限。不得把format/build/query/runtime重新聚合进
`engine.rs`或一个巨型provider文件。

## 实施顺序

1. 固定键/记录/page/tree字节codec及跨架构golden vectors，完成内存source round-trip与损坏矩阵；
2. 实现逐页stream emitter、分层tree构建及small buffered oracle差分；
3. 接入external sort workspace、父内存/设备I/O/容量计划和原子ArtifactStore发布；
4. 实现range open、schedule/posting查询、coalescing、metrics与full scrub；
5. 实现retention runtime的batch delta、catch-up、rebuild、backup/restore与failure isolation；
6. 最后接入ADR-0134的Engine原子worker和管理面。

## 验收门禁

1. 空、单条、最大键、oversize、页/branch边界、同deadline、跨tenant和多页posting与独立oracle一致。
2. fixed golden bytes/digest在原生x86-64/ARM64相同；两架构互建互开、query、full scrub和损坏拒绝。
3. header/payload/footer、encoded/decoded CRC、Manifest摘要、offset/length/count/fence/leaf链任一bit损坏
   均失败关闭；重算外层摘要不能隐藏合法编码但错误语义。
4. build/open/query/apply/rebuild/error/unwind内存与设备permit归零；首次相关分配/I/O/namespace前准入。
5. 同sequence多对象apply在每个失败点保持旧root/watermark；重启catch-up结果逐字节等于完整rebuild。
6. workspace测试、全特性strict Clippy、production build、架构/正式文档、restart/backup/E2E通过。
7. 持久虚拟盘只作为软件回归；发布性能必须在独占物理HDD记录mount→leaf、ROTA/model、cache协议、
   1/4/16并发、source/backend/governor/leaf I/O、CPU、RSS、build/fsync和P50/P95/P99。
8. SIMD CRC/codec与portable结果逐字节相同且在双架构目标CPU净收益；`io_uring`或Direct I/O只有独立
   backend消融在HDD queue depth、尾延迟、CPU、取消/短读/中断/对齐和故障矩阵全部通过才可启用。

## 不采用

- 不把完整schedule、tree或posting常驻内存；
- 不以hash fence代替有序完整键；
- 不让一条超大posting形成无界Vec或单页；
- 不把derived watermark推进到权威durable head之前；
- 不在overlay满、generation损坏或catch-up缺口时退化为全State扫描；
- 不用warm page cache或零leaf I/O结果宣称HDD性能；
- 不因CPU支持某指令或内核支持某接口就默认启用新SIMD/I/O backend。

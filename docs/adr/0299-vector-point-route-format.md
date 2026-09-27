# ADR 0299：向量精确Point Route格式与有界批量定位

- 状态：Accepted；节点codec、文件header、staging writer、批量reader与structural scrub已实现，FP32双向scrub尚未实现
- 日期：2026-09-27
- 关联：ADR-0129、ADR-0130、ADR-0298

## 问题

现有分页向量page-route利用FP32页内Resource ID连续且全文件按ID排序的性质，以页首末ID范围定位
候选。format 1.3将FP32记录改为`(tenant, partition, locality, resource_id)`物理顺序；同一页的ID
不再构成可用于二分的连续区间。继续使用页fence会漏掉候选，把全部页范围加载到内存会破坏HDD
和超内存目标，仅为显式rerank另存一份按ID排序的FP32数据又会接近复制authority。

因此format 1.3需要独立的精确point-route：按ID排序的树只保存固定宽度locator，FP32向量仍只在
局部性数据文件中保存一次。

## 模块边界

point-route作为`index-vector-paged::point_route`内的独立子系统，按`format`、`writer`、`reader`、
`scrub`和`tests`拆分；不得加入Engine或已有`lib.rs`大文件。它复用`ArtifactByteSource`、
`ResourceBudget`、共通CRC/BLAKE3、受治理range read和External sorted-output port，但不依赖具体
partition或quantization算法。分页provider只使用类型化`PointLocator`，不解析树节点。

page-route继续服务1.1/1.2；point-route只服务1.3，二者使用不同magic、错误边界和文件身份，不做
启发式格式探测。缺失、版本不匹配或损坏均失败关闭，不回退成page-route或全文件搜索。

## 规范键与值

唯一键为规范UTF-8 `(tenant, resource_id)`，比较顺序是tenant原始字节、随后Resource ID原始字节；
摘要只用于完整性，绝不代替原值比较，因而不存在摘要碰撞改变查找语义。构建输入必须严格递增，
重复键在写任何可见final artifact前拒绝。

叶值固定为：

```text
partition_ordinal: u32
fp32_page_offset: u64
fp32_page_bytes: u32
record_ordinal: u32
page_header_crc32: u32
```

`record_ordinal`是页内记录序号，不是未经证明的字节offset。reader拿到locator后仍须读取并校验完整
FP32页的header/payload CRC、tenant、partition、ordinal和精确Resource ID，才可返回向量；locator
不能成为第二份authority。offset+bytes必须checked、不落入data header、不得越过Manifest绑定的
FP32文件长度。partition范围由partition directory在组合scrub和查询时再次交叉验证。

## 文件与节点格式

文件使用规范little-endian、无宿主padding。固定256字节header至少绑定：

- magic、major/minor、header bytes和配置的最大node bytes；
- entry/node/leaf数量、最大height、root offset/bytes/CRC；
- FP32 data文件长度、partition model digest与locality layout digest；
- 所有节点区的BLAKE3、header CRC和保留零区域。

空索引只有header，entry/node/leaf/height/root全部为零且具有唯一字节表示。非空节点按后序写入，
root最后出现；child offset必须小于parent，所有节点区从header末尾到EOF无gap、无重叠。

node固定头绑定kind、level、entry/restart数量、完整长度、首末完整复合键摘要、payload CRC、node
header CRC和叶链offset。条目对tenant与ID分别做前缀压缩，每16项一个restart；restart表严格递增、
首项为零并完全落在entry payload内。叶条目保存精确键和上述固定值；内部条目保存child首末精确键、
offset/bytes/level/entry count和完整child CRC。内部范围严格递增且不重叠，parent fence精确等于首末
child fence。每个node 16 KiB～4 MiB可配，树高硬上限8；无法容纳单条最大记录时在构建计划阶段
拒绝。

Manifest仍保存完整文件长度和BLAKE3；header内节点区摘要用于独立格式检查，二者形成不同绑定域。
CRC用于局部损坏快速定位，BLAKE3用于完整身份，不能以其中任一层替代另一层。

## 有界流式构建

writer只接受按规范键排序的游标，可直接消费第二个External sort的final run。它最多持有每层一个
未完成node、一个编码node、前一个键和摘要状态；不收集全量locator。叶溢出时先封存前缀，再把
最后一项移入新叶；内部层使用相同规则逐层折叠。所有容量计算在读取source前用checked arithmetic
冻结：最大entry bytes、node数/height、final bytes、writer peak、External run/pass/scratch及最终
readback工作量。

point-route自身的正式plan输入由前置shape pass冻结为record count、最大tenant字节和最大Resource ID
字节，并绑定最大node bytes。按无前缀共享、每条均独占restart的保守编码计算leaf/internal entry上界；
node固定头及首末完整键单独计入。由此求leaf/internal最小保证fanout，逐层ceil-div直到唯一root，得到
height、node/leaf数和`header + node_count × maximum_node_bytes`最终字节上界；多leaf而internal fanout
小于2、单项放不下、超过8层或任一checked算术失败均在正式record流首读前拒绝。peak内存覆盖pending+
待回填前叶、每层child frontier、双编码node和64 KiB最终摘要readback；source/External sort内存由上层
计划另行相加，不能重复声明。writer逐条核对键长/数量不超过plan，finish要求数量恰好相等，且实际
height/node/leaf/final bytes不得超过冻结上界；计划低报失败且staging不可发布。

header在私有staging内最后回填；完整sync、reopen、header/节点摘要、全量semantic scrub和Manifest
绑定均成功后才参与generation原子发布。Error、panic、进程退出、ENOSPC或计划低报不产生可见1.3
generation，旧generation保持可读。

第二个External sort与point-route之间使用独立typed cursor端口，不泄漏某个sort实现的run reader。
sort key必须与规范tuple比较逐字节同序：固定domain后，tenant和Resource ID的每个原始字节编码为
`0x01, byte`，字段终止为`0x00`；因此字段前缀、任意UTF-8字节和tuple边界均保持顺序且可无歧义解码。
sort value为固定48字节little-endian locator envelope，绑定magic/version/reserved及完整CRC。decoder先
限制总长度和单字段上限，再构造typed key并验证locator局部FP32边界。对象安全cursor只暴露
`advance/current`借用，adapter每次只解码一个record并交给带正式plan的writer；乱序、重复、shape少/
多、cursor错误或非规范wire全部失败，不收集完整输出。

canonical writer需要私有`Read+Write+Seek` staging完成header/叶链回填和最终readback。ADR-0300已提供
store-owned、受容量与I/O治理、禁止稀疏洞的seekable scratch，且不允许以全量内存缓冲替代；point-route
typed cursor现可直接包装为声明正式plan上界的consume-once emitter。组合构建仍须把已验证scratch以
range source顺序复制为final并重开scrub；第二sort计划、最终发布接线和完整故障矩阵是后续交付项。

## 有界批量读取

公开内部API接收严格递增且唯一的`PointRouteKey`切片并返回等长`Vec<Option<PointLocator>>`，由调用方
保持原候选顺序映射。开始树I/O前一次性消费输入候选预算并按`candidate_count × max_height`冻结
任务/visited/output内存；少1必须在首个source read前失败。空输入不读取文件。

reader只常驻已校验header/root locator。一次batch从root开始，将连续候选范围分派到child；同一
node只读一次，task按child物理offset正序执行，避免候选逐项重复树遍历。每个node在read前消费其
完整I/O预算并检查deadline，之后验证parent CRC、node双CRC、tenant/ID、level、fence和child位置。
所有结果只在整批成功后返回，后段损坏或预算失败不会暴露部分locator。缺失键产生`None`，不会触发
FP32扫描。

随后caller按`(page_offset, record_ordinal)`排序、去重page读取并恢复请求顺序；同页只读一次。任何
候选locator或FP32页错误使整个rerank分支失败，不静默丢候选。

## Scrub与恢复证明

`FullArtifact`按两个方向证明：

1. 顺序扫描point-route节点区，验证无gap后序布局、CRC/摘要、全局键严格递增、leaf chain、每个
   child恰好被一个parent引用、root归约、header计数与所有locator局部边界；
2. 顺序扫描按locality排序的FP32 data，为每条记录重算`(tenant,id)→locator`并与point-route有序
   visitor做merge equality；同时验证partition directory范围与assignment重算。

只验证第1项不得声明`FullArtifact`。普通open只验证header、外部Manifest身份和根形状；触及node
逐次验证。备份发布、跨架构消费和管理verify必须执行完整双向证明。

第1项由独立structural scrub实现，不复用查询遍历：从256字节header末尾到EOF严格顺序读取。每个node
先读取固定192字节size prefix，在扣除剩余node I/O后读取余段；两段共同进入节点区BLAKE3。解码后的
后序node归约为有界proof stack：leaf产生包含offset/bytes/CRC/level/fence/subtree count的proof；
internal只能消费stack末尾恰好等于自身child数量的连续proof，并逐项匹配parent声明，然后生成父proof。
EOF时stack必须只剩header声明的root。这样可拒绝orphan、alias、提前parent、gap、重叠和重签CRC后的
locator/fence/count篡改，而无需常驻全树。

scrub同时维护独立于树归约的全局leaf序列：键必须跨leaf严格递增，前一leaf的`next_leaf_offset`必须
等于下一leaf物理offset，末leaf必须为零；每条locator先做FP32局部文件边界验证，再通过严格有序visitor
交给第2项merge equality。header计数、height、root、节点摘要和实际读字节全部匹配后只返回
`PointRouteStructuralScrubReport`。该类型名称和API不得被上层解释为`FullArtifact`；第2项尚未成功时，
备份/激活/管理verify仍失败关闭。scrub公开保守内存估算，覆盖最大fanout×height proof stack、单node
压缩键展开和读取buffer；candidate预算留给visitor，结构扫描只扣I/O/deadline。

## 指标和失败语义

独立记录root/node读取次数与字节、唯一node数、候选/命中/缺失数、共享node与共享FP32页次数、
CRC/摘要失败、candidate/I/O/deadline拒绝、树高和每级任务数。logical/source/backend/leaf-device
字节继续分离，缓存命中不得声称为物理HDD读取。

稳定错误至少区分`INCOMPATIBLE_FORMAT`、`PAGED_VECTOR_POINT_ROUTE_CORRUPT`、
`PAGED_VECTOR_POINT_ROUTE_LIMIT`、`BUDGET_EXCEEDED`、deadline与`ARTIFACT_RANGE_IO`。任何损坏
不进入自动exact fallback；只有planner在route I/O前基于完整成本估算作出的显式exact选择才合法。

## 测试与硬门禁

实现必须先通过：

- buffered/streaming/External三条构建路径逐字节相同，空/单条/多层/最大键golden；
- 重复、乱序、超长、所有checked overflow、node少1字节、height+1和计划少1均在正确边界拒绝；
- 每个header/node/entry/restart/child/locator字段的损坏矩阵，以及重签CRC后语义损坏；
- 批量查找与内存`BTreeMap`随机oracle等价，候选预算少1在零I/O失败，I/O少1不返回部分结果；
- 同node/同page去重、缺失键、跨tenant、错model/layout/data长度和并发reader隔离；
- 构建/发布全Error、panic、进程退出、重开、备份恢复与完整双向scrub；
- safe Rust格式fuzz、Miri关键codec、ASan/LSan进程矩阵、原生x86-64/ARM64 golden互换。

性能激活还需在持久工作盘先做软件门禁，再在独占物理HDD执行不少于30个平衡样本，覆盖cold/warm、
随机/同页/同partition候选、1/25/200/1000 batch、前台查询与重建干扰。目标相对逐候选route是node
calls至少降低80%，相对1.2离散FP32 rerank是FP32 extent至少降低80%，P95/P99不得回退。未通过时
format 1.3保持不可激活；该设计不授权`io_uring`、Direct I/O或新增SIMD。

## 结果

point-route保留按ID精确定位能力，同时允许FP32 authority按语义局部性只存一份。代价是新增一棵
强校验树、第二次External sort和双向scrub。该ADR冻结实现合同，不表示代码、format 1.3或生产性能
已经完成。

## 实施快照（2026-09-27）

第一项格式基础已落地为独立`point_route/format.rs`：规范复合键比较、tenant与Resource ID分别前缀
压缩、每16项restart、精确叶locator、内部child首末fence、little-endian固定头、header/payload CRC、
完整node CRC、固定golden以及严格的长度/排序/level/reserved/UTF-8/类型验证。decoder在重建字符串前
检查配置长度上限，locator提供checked FP32文件边界验证；叶精确命中与内部range路由语义分离。

规范256字节文件header也已实现：绑定最大node、FP32文件长度、partition model/locality layout摘要、
全局计数、末尾root locator/CRC和节点区BLAKE3；空文件具有唯一表示，非空文件强制root恰好结束于
EOF，header每个byte的单bit损坏均被拒绝。

受限staging writer现也已实现：只接受空的`Read+Write+Seek`私有输出，严格递增逐条输入，节点满时
逐层折叠；每层至多保留一个未完成node，叶链只额外保留前一叶到下一物理offset确定。child均先于
parent、root最后写入。finish顺序回读最终节点区计算BLAKE3，再回填header；buffered helper与直接
writer逐字节相同。10,000条fixture验证多叶/多层计数、child CRC、叶链与root末尾约束。

正式build plan也已接入writer：规范shape与node配置重新计算后必须逐字段相等，writer在push前限制
数量/键长并在finish要求精确count，实际node/leaf/height/final bytes逐项不得超过冻结上界。固定
10,000条shape的容量、字节和内存golden及超高树、少/多输入、伪造plan测试已覆盖低报边界。

External sorted-record端口现已实现：order-preserving tuple key对tenant/Resource ID逐字节转义并以字段
终止符分隔，固定48字节locator value绑定版本、保留零区与完整CRC；decode执行长度、UTF-8、typed ID、
规范重编码和FP32局部边界验证。对象安全`advance/current` cursor逐项驱动正式planned writer，5,000条
fixture与buffered路径逐字节一致；cursor错误、逆序、非规范key及value每一bit翻转全部失败关闭。
`PointRouteSeekableEmitter`进一步把该cursor、规范build plan和身份绑定成consume-once workspace端口，
声明的最大值恰为final上界，成功后才暴露summary，重复消费失败关闭。通用Store接线见ADR-0300。
ADR-0301又以O(1)只读cursor把受治理`ArtifactByteSource`接到通用External Sort run reader；PointRoute
run cursor要求精确48字节value shape、Reject重复策略与Raw framing，并仍逐条执行本层规范decode；
独立`point_route/sort.rs`现已把切块spill、固定fan-in多轮归并、跨run重复拒绝、完整run重开验证及
input+output同时存活的scratch容量跟踪接入同一Store workspace。
ADR-0302进一步交付常量空间精确pipeline shape、组合plan及独立生产构建内核；同一record的tuple最大值
与tree所需的两个独立字段最大值分别统计，sort、最终run+tree scratch及tree scratch+final三个生命周期
分别计算上界。内核成功返回前完成tree强摘要重开、structural scrub和最终sort run删除，空输入走唯一
空树且不制造run。

`ArtifactByteSource`批量reader现也已实现：open只读取并常驻256字节header；严格有序候选在任何node
I/O前一次性扣除候选预算，并用架构稳定的保守公式公开output、双level frontier、累计visited与最坏
前缀解压node工作集。查询逐层推进，每层任务按物理offset递增，同一物理node每批至多读取一次；每次
读取前扣除完整I/O并检查共同deadline。child位置、level、CRC、精确首末fence和子树entry count均与
parent声明交叉验证，root count与header绑定。结果只在完整batch成功时返回；候选预算少1/过期在零
node I/O失败，后段I/O少1、源错误或损坏不暴露部分locator。独立原子metrics区分root/node read、
共享候选、命中/缺失、CRC、source read失败与budget/deadline拒绝。

structural scrub现按上述设计实现：固定prefix/余段两次有界顺序读取，节点区增量BLAKE3，后序proof
stack逐项绑定child offset/bytes/CRC/level/fence/subtree count，全局leaf key顺序与物理链验证，以及
locator FP32局部边界和严格有序visitor。EOF必须唯一归约到header root并匹配全部计数、height、字节与
摘要；公开报告类型明确命名为`Structural`，并提供最大fanout×height proof、node前缀展开和读取buffer
的保守内存估算。空树不触发node I/O。

这仍不是point-route功能完成。第二External sort及独立PointRoute生产构建内核已实现；正式format 1.3
组合producer接线、FP32双向
scrub、组合故障矩阵及物理介质性能认证仍按本ADR保持开放。
验证边界见[Point Route格式基础验证](../VECTOR_POINT_ROUTE_FORMAT_VERIFICATION.md)。

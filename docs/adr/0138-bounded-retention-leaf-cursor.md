# ADR-0138：保留索引有界叶游标与语义范围

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0135～0137

## 问题

tree/data文件对已经支持root-pinned定位、单页读取和完整scrub，但尚无可供保留任务使用的跨页语义游标。
现有`lower_bound`还把“目标落在首键之前或两个fence之间”解释为不存在；这适合exact fence membership，
不符合“返回第一个不小于目标的记录”的lower-bound定义，会让tenant前缀扫描漏掉首条记录。

查询层必须在不常驻整棵树、不物化整个结果集的条件下，保证tenant边界、跨leaf连续性、候选数、I/O和deadline
均失败关闭。HDD路径还必须优先保持单调物理读取，不能为了减少调用而引入未计费的大型合并缓冲。

## 决策

### 1. 模块和职责

- `format/tree_reader.rs`提供格式级`TreeLeafCursor`，负责真正的lower-bound、leaf entry推进和next-leaf证明；
- `query/range.rs`只构造不可伪造的语义范围，不暴露任意未验证字节边界；
- `query/cursor.rs`组合`TreeIndex`、`DataIndex`、双read session和调用方`ResourceBudget`，按记录流式返回；
- codec、CRC和页格式仍只由`format/data_reader.rs`负责，查询层不得复制decoder或完整性逻辑。

每个模块保持单一职责，目标500～1,500行，3,000行为硬上限。

### 2. 真正的lower-bound

节点内使用`last_key < target`的partition point选择第一个可能包含或位于target之后的entry。target小于entry的
`first_key`表示正常键空间空洞，不再返回空；只有target大于节点最后fence才返回空。branch逐层采用相同规则，
leaf返回entry index而不是只返回一个locator。

现有公开`lower_bound`同步采用该定义。exact-hit由调用方读取页后比较完整key，不能借用lower-bound的旧错误语义。

### 3. leaf状态机和跨leaf证明

`TreeLeafCursor`只持有当前leaf、其物理offset/bytes和下一个entry位置。当前leaf耗尽后才读取next leaf，并在返回
任何新locator前证明：

1. next offset等于当前leaf物理尾，bytes非零且range位于tree文件；
2. next node是level 0，ordinal恰为当前ordinal加一且不超过header leaf count；
3. node自身header/payload CRC有效，首键严格大于前leaf末键；
4. 新leaf首个data locator的offset、page ordinal均恰接前leaf最后locator；
5. 末leaf必须无next，非末leaf必须有next；整个游标只沿level-0物理正向移动。

leaf内entry已由node codec证明offset连续、键fence有序。每个locator仍由`DataIndex`验证完整页CRC、三层页完整性、
table、ordinal、record count和首末完整键，tree不能替代data证明。

### 4. 不可伪造的语义范围

`RetentionRange`字段保持私有，只提供以下构造器：

- schedule：指定tenant和包含式cutoff，编码为该tenant起始prefix到
  `successor(tenant + ordered(cutoff))`的半开区间；
- relationship：指定Chunk/Evidence/Claim表、tenant和owner，编码为owner prefix及其字典序successor；
- exact/closed：由完整、同表且规范的`RetentionKey`生成半开区间。

prefix successor从末尾找到首个非`0xff`字节加一并截断；无successor、空tenant/owner、非正schedule cutoff、
错误表或逆序范围均在任何source I/O前拒绝。范围始终绑定单一table，查询打开时再交叉验证tree/data的
table、generation、base/delta、page count。

### 5. 查询游标、预算和内存

打开游标只执行tree lower-bound路径；空范围不读data。每次推进按以下顺序执行：

1. 检查绝对deadline和游标最大页数/记录数；
2. 从leaf cursor取得下一个locator；若locator首键已达到exclusive end，立即完成且不读页；
3. 通过`DataIndex`读取并验证一页；首个页以完整编码key二分定位，其余页顺序消费；
4. 返回记录前再次验证`start <= key < end`并消耗一个调用方candidate预算；
5. 页耗尽立即释放其records，再推进locator。

Provider的tree/data read call与byte上限继续由独立session控制，调用方I/O预算在实际source调用前消费。查询层另设
非零`maximum_pages`和`maximum_records`；超限返回稳定错误而不是把部分结果伪装为完整结果。receipt区分读取页、
返回记录、跨leaf次数和完成原因。

当前阶段一次读取一个data page，使峰值查询内存受单页上限约束。相邻页coalescing必须等父内存reservation和
合并extent上限接入后再启用；届时只能合并leaf已明确选择、data offset/ordinal连续且不跨range end的页。

## 验收

1. before-first、fence gap、exact、after-last和最大键与`BTreeMap::range` oracle一致；
2. schedule cutoff及三类relationship范围不跨tenant/owner，跨page/leaf结果仍严格有序且无重漏；
3. 查询tree读取不超过height加跨越leaf数，data读取不超过选中页数；空结果和range end不产生多余data I/O；
4. next offset/bytes、leaf ordinal/fence、跨leaf data offset/ordinal任一损坏都在返回受影响记录前失败；
5. candidate、I/O、Provider page/record上限和deadline均在首次超额工作前失败并保留精确receipt；
6. Raw/LZ4及后续获准codec结果完全一致，x86-64与ARM64读取相同golden文件。

## 不采用

- 不用exact membership语义冒充lower-bound；
- 不公开任意字节范围破坏tenant边界；
- 不预加载全部leaf locator或结果记录；
- 不在没有父内存计费时引入多页合并缓冲；
- 不用页缓存命中或零backend I/O声明HDD收益。

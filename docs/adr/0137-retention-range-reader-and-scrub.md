# ADR-0137：保留索引HDD范围读取与有界完整校验

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0124～0127、0135、0136

## 问题

`.data`与`.tree`可以有界顺序生成后，查询仍不能把整个文件读入内存，也不能在每次打开时扫描全部节点。
另一方面，只校验root和被查询路径不能声明`FullArtifact`，因为未访问leaf、孤儿node或冷data page仍可能损坏。
HDD路径还必须区分逻辑range read、backend调用、短读/中断、leaf读取和实际字节，避免用页缓存命中冒充介质
性能。

## 决策

### 1. 两阶段打开与root pin

`TreeIndex`和`DataIndex`仅接收`ArtifactByteSource`，不接收路径或具体I/O实现。打开分两阶段：

1. 读取固定128-byte header，验证CRC、期望table/generation/base/delta、Manifest长度及tree/data互相绑定；
2. 上层按header中的root bytes、codec decoder和单页上限向父内存池取得reservation后，读取并验证root。

空树不读取root。非空root必须匹配header locator、level、CRC、全局末ordinal和文件尾；打开结果只声明
`Structural`。root完整bytes在index生命周期内pin且只计费一次，其他node与data page按需读取并在游标推进后
释放。格式层提供精确的open memory estimate，运行时负责持有父reservation。

### 2. 节点range读取

所有node读取先验证locator的offset/bytes/level位于tree文件且不与header相交，再在实际I/O前同时检查调用方
`ResourceBudget`和Provider内部每请求read/byte上限。读取后按以下顺序失败关闭：

- child完整CRC；
- node header CRC与payload CRC；
- table、level、ordinal、完整首末键和entry规范；
- parent entry与child offset/bytes/ordinal/subtree record count/CRC/fence完全一致。

branch使用完整`last_key`二分查找第一个`last >= target`的entry，再用`first_key <= target`拒绝fence gap。
同一批有序target先按child分组并按物理offset正序执行，禁止为每个target重复读取同一branch。任何cache命中仍
记录logical lookup，但只有真实source调用计入backend与I/O receipt。

### 3. lower-bound与leaf顺扫

lower-bound从pinned root下降到level 0，每层最多一次node range read；到leaf后在entry的`last_key`上二分，
返回第一个可能包含target的data page locator。schedule查询随后读取、解码该页并从页内完整key lower-bound
开始，沿leaf next和data page物理顺序向前扫描，达到tenant/cutoff上界、candidate限制、任一I/O限制或deadline
立即停止。

leaf next必须精确等于下一leaf的offset/bytes；下一leaf的首键必须大于当前末键。游标不能只信next：每次还要
验证下一leaf level、ordinal、CRC以及前后fence。反向posting按相同方式限定`tenant/owner`前缀，并只合并已由
leaf明确选中的相邻data ranges，不能跨gap或未请求页。

data page读取先验证leaf entry指向data header后的规范range和page ordinal，再验证完整页CRC、page三层完整性、
table及完整fence；codec只通过已准入的版本化decoder pool分派。页内record使用二分或顺序游标，不物化完整
posting。

### 4. FullArtifact scrub

tree文件按level 0、1……、root顺序布局，而不是后序布局。禁止用需要保留整层child proof的单遍stack算法。
完整校验采用有界多遍：

1. 第一遍从header后顺序读取96-byte node prefix和剩余node，验证payload BLAKE3、全局ordinal、level单调、
   每层物理连续、首末键覆盖、node/leaf计数、唯一root和文件尾，并记录每层固定宽度`start/end/count`；
2. 对每个相邻level使用两个顺序游标，证明每个parent entry精确且唯一覆盖前一层child，校验level、locator、
   CRC、fence和subtree record count，无孤儿、别名或遗漏；
3. 顺序遍历所有leaf，证明next链、data page ordinal/range/key fence/record累计值，并逐页调用完整data decoder；
4. 跨表语义校验再按schedule/chunk/evidence/claim有序游标执行，不能把全表装入内存。

每个pass和每页都在读取前消耗调用方与Provider双重预算并检查绝对deadline。只有全部步骤、全部八文件、Manifest
摘要和跨表关系都完成，Provider才报告`full_artifact=true`。预算耗尽返回失败，不降级为成功的结构校验。

### 5. 指标与HDD证据

每请求记录root cache hit、branch/leaf/data逻辑读、source calls/bytes/errors、backend calls/interrupts/short
progress、governor等待/拒绝、codec、CRC bytes/failures和deadline/budget终止。scrub另外记录pass数、每level
bytes和data decoded bytes。

持久虚拟盘用于正确性与故障注入。物理HDD性能报告必须记录mount→leaf、ROTA/model、文件系统、readahead、
cache protocol、1/4/16并发、cold/warm、P50/P95/P99、CPU、RSS及全部上述I/O层。SIMD、Direct I/O或
`io_uring`仅在独立backend A/B和故障矩阵证明双架构收益后启用；默认路径保持portable positioned I/O。

## 模块拆分

- `format/tree_reader.rs`：header/root open、node loader和精确下降；
- `format/data_reader.rs`：data header、页range读取和解码；
- `format/tree_scrub.rs`：level发现、父子证明与leaf/data证明；
- `query/`：schedule与posting语义游标、range coalescing及Provider内部限制；
- `metrics/`：逻辑/source/backend/governor/codec分层计数。

每文件目标500～1,500行，3,000行为硬上限。

## 验收

1. exact hit、fence gap、before-first、after-last、跨leaf和最大键与`BTreeMap` oracle一致。
2. 查询读取次数受`height + selected leaves/pages`约束，批量target不重复读取同一child。
3. 每个header/node/entry/next/data locator/CRC/count/fence bit损坏均失败关闭；重算外层摘要不能隐藏语义错误。
4. full scrub检测冷页损坏、孤儿、别名、level跳跃、错误root、leaf链断裂和data/tree不一致。
5. 所有预算边界在首次超额I/O前失败；短读、中断、零进度和取消保留精确receipt。
6. x86-64与ARM64互开、查询与full scrub全部通过后才关闭架构硬门禁。

## 不采用

- 不在open时扫描整棵树；
- 不因root和访问路径有效就报告FullArtifact；
- 不让full scrub保留整层proof；
- 不跨越未被索引选择的页合并range；
- 不用tmpfs、共享warm cache或零backend I/O声称HDD收益。

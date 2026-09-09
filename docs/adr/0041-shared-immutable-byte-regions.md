# ADR-0041：共享不可变 byte region

状态：Accepted
日期：2026-09-09

## 背景

Delta Run v1 是 `outer header || Columnar v2 inner || outer footer`。`ImmutableRun::open` 当前把完整 outer bytes存入一个 `Arc<[u8]>`，同时用 `bytes[72..footer].to_vec()` 为 `SegmentReader`复制 inner。活动 runs因此永久持有约 `outer + inner` 两份字节；文件 sink虽已减少构建期副本，但不能降低这一稳定所有权，并在ADR-0040首两轮1m profile中表现为总峰值832,928/845,136 KiB，没有通过相对Base-only 819,504 KiB“不增加”门禁。

未来file-backed random-access reader也必须表达“一个source中的受限逻辑region”，因此先在内存backend建立同一所有权模型，而不是针对Run做特殊裸指针或自引用结构。

## 决策

### 1. SegmentReader region模型

`SegmentReader` 持有共享 `Arc<[u8]>` 加checked `start/end`，所有parse、verify、block slice和选择性decode都只能通过逻辑region slice访问。普通Base/测试Vec转换为覆盖完整Arc的region；Delta Run使用同一outer Arc的inner范围。不得缓存借用slice、自引用指针或unsafe映射。

新增显式 `open_shared_region_with_cache` 构造器，要求：

- `start <= end <= source.len()`且region长度满足Columnar limits；
- parse只看region，所有持久offset仍以region 0为基准；
- cache key继续使用inner content digest和first row，不包含outer地址或Arc identity；
- `verify`、cursor、point、scan的语义与owned完整region相同。

`encoded_bytes()` 若需要精确所有权返回，只有完整region可零复制；为避免隐藏复制，本阶段删除未使用的SegmentReader整Arc访问器。格式/Manifest层使用显式encoded length与integrity统计，不从reader反向取大对象。

### 2. ImmutableRun打开

Run先对完整Vec执行outer size/header/footer/coverage校验，再一次性转换为`Arc<[u8]>`。inner reader用该Arc的`72..footer_offset` region打开；Run自身保存同一Arc。因此稳定encoded ownership为一个outer allocation，inner metadata、directory与bounded decoded cache除外。

打开过程中不得先构造inner Vec；outer与inner强摘要仍各自完整验证。`ImmutableRun::verify`可以作为显式深度诊断重新打开一次，但正常启动、freeze/compaction publish和查询路径不产生第二份inner。

### 3. 后续source SPI

`Arc<[u8]> + range` 是内存backend，不等于完成file-backed reader。后续source trait必须保持相同region语义，提供checked长度、bounded range read和顺序verify；local file backend才能把长期outer allocation也移出heap。调用方与cache key不得依赖具体backend。

## 验收门禁

1. Base full-region、Run shared-region、非零encoder region的canonical bytes/digest和所有现有MVCC oracle不变。
2. region越界、截断、外层合法但inner损坏、inner合法但outer损坏均fail closed；reader clone/Run clone必须共享同一source。
3. 测试提供可观察的strong-count或等价证明，确认Run与inner reader没有第二个encoded allocation。
4. `/dev-data` 1m workload相对ADR-0039 Base-only基线819,504 KiB不增加峰值，并保持publish吞吐/Run与Base point P95/checkpoint门限及1.000×物理放大。
5. x86-64/ARM64质量、审计和双向backup门禁全绿；region边界不使用native endian、指针宽度或unsafe。

## 影响

该变更减少活动Run常驻heap并为file-backed source统一接口语义。Arc clone只增加引用计数；每次slice多两个checked边界字段，预计相对decode成本可忽略。若基准显示热路径回退超过3%，需profile边界检查并优化，不能改为unchecked slicing。

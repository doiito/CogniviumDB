# ADR-0087：有界 BM25 构建所有权与阶段化内存估算

- 状态：Implemented；默认配额100k门禁通过，1m/物理HDD/原生ARM64开放
- 日期：2026-09-12
- 关联：ADR-0031、0048、0080、0081、0083、0086；HDD 低内存档、全文制品构建、父级内存治理

## 背景与证据

ADR-0086 的100k Memory检索基准证明persistent BM25查询路径可把P95改善46.86倍，但构建需把Provider子池临时提高到32 GiB。报告中的父级账本显示实际静止used约470.94 MiB，声明peak却约25.62 GiB。默认2 GiB子池会在Provider `create`之前安全拒绝，因此没有OOM、半成品或Catalog污染；但100k短文档无法使用默认生产档，仍是实际可用性缺口。

现有公式把每个文档的Analyzer `peak_bytes`相加，再对总和重复乘以build/final扩张倍数。逐文档分析的scratch不会同时存活，应该取最大值；只有已转换的term/position结构随文档数累积。当前`Builder::finish`又借用完整`documents`树构造第二份`BaseData`，迫使估算覆盖builder、base、artifact三份保守展开。简单调低倍率会破坏ADR-0081的先准入合同，扩大默认配额则掩盖不必要的复制。

## 决策

### 1. 构建阶段与同时存活对象

Buffered BM25 build按以下阶段建模：

1. caller持有输入`IndexDelta` slice；Runtime在Provider调用期间保守计入其深度shape；
2. ingest逐条执行Analyzer，只有单条Analyzer peak scratch与已累计builder文档同时存活；
3. finish消费builder文档树，逐项搬移tenant/id/term/position到`BaseData`，任一时刻“剩余builder + 已形成base”不超过同一个累积结构上界，不保留完整双份文档树；
4. encode期间base与三个artifact buffer同时存活；返回时runtime handle与artifact buffers同时受`GovernedBuildOutput`的peak owner保护；
5. publish前丢弃build handle，只保留按实际capacity重算的artifact charge；publish后释放build owner，再由独立open合同准入decoded handle。

估算拆为以下checked量，不再复用含义不清的统一倍率：

```text
input_owned       = Σ deep(IndexDelta)
builder_retained  = fixed + Σ(upsert key/shape + Analyzer.retained)
analyzer_scratch  = max(Analyzer.peak - Analyzer.retained)
artifact_bound    = builder_retained + fixed file-map overhead

retained = builder_retained
peak     = input_owned + builder_retained + artifact_bound + analyzer_scratch
```

Delete/Noop只计输入，不增加最终文档上界；重复Upsert首版仍按全部Upsert累加，保持保守而不在估算阶段分配去重表。所有加减乘和`usize`转换使用共通checked primitive。公式必须覆盖返回时`actual resident + actual artifact capacity`；Runtime现有合同复核继续作为独立失败关闭边界，不能因新公式移除。

该公式仍是Buffered构建上界，随输入规模增长；它不声称让1m或超内存全文构建变成常数内存。超过子池的任务必须拒绝，后续通过独立External/分区posting构建SPI解决，不能在分配失败后隐式切换语义。

### 2. 消费式Base形成

`codec::build_base`改为取得`BTreeMap<DocumentKey, IndexedDocument>`所有权。DocumentKey直接移入document table；term与positions直接移入posting table，只为一个文档的多个term复制必要的tenant和document ID。构建输出的排序、artifact字节、摘要、watermark与查询分数必须逐字节/逐结果兼容。

Builder ingest的事务性保持不变：一个batch先在候选树完成，验证失败不改变已接纳状态。finish消费只发生在builder已完成之后，失败不发布generation。

### 3. Unicode Analyzer紧确上界

标准Analyzer对UTF-8输入的token数上界改为：

```text
min(input_bytes, configured_max_tokens)
```

证明：Latin/数字/下划线/连字符的每个连续段至少消费一个输入byte且只产生一个token；标点不产生token；每个CJK字符消费至少3个UTF-8 bytes并至多贡献一个unigram与一个相邻bigram，因此`2n-1 <= 3n`；其他字母数字字符进入连续段，不按每个byte扩张。空输入为零。term/string、token Vec、规范化buffer与固定scratch的既有逐token/逐byte常数不变。

该结论只属于当前版本化Unicode Analyzer，不能由BM25假设所有可注册Analyzer都满足。BM25只组合`Analyzer::analyze_memory`返回的合同；自定义Analyzer仍必须提供自己的安全上界。

### 4. 模块与兼容性

- `analyzer-unicode/lib.rs`：Analyzer自身token/byte上界；
- `index-bm25/memory.rs`：阶段shape与checked组合；
- `index-bm25/codec.rs`：消费式base形成；
- `index-bm25/lib.rs`：Builder所有权转移与现有query/verify；
- `engine/memory_bench.rs`：默认配额100k持久build/publish/open及查询A/B。

不改变artifact magic、format major/minor、编码顺序、Analyzer identity/config digest、C ABI或HTTP契约。生产文件继续低于3,000行。

## 正确性与资源门禁

- empty/单项/多tenant/重复Upsert/Delete/Noop和最大合法文本的`actual <= retained <= peak`；
- Analyzer 0/ASCII/Latin分段/CJK/混合/最大token截断与实际token数不超过声明上界；
- consuming build与上一已提交format的document/posting bytes、Manifest digest、Any/All/Phrase/中文结果和score逐字节一致；
- build exact limit与limit-1：不足必须在`create/ingest/finish`前拒绝，无artifact、Catalog或watermark变化，释放后同输入可重试；
- Runtime仍检查`resident + artifact capacity <= peak`，伪造低报继续触发contract violation；
- publish/open/apply、损坏、unwind、restart/backup和Memory generation E2E不得回退。

## 性能与平台门禁

100k Memory短文本在默认`index_provider_memory_hard_bytes=2 GiB`和默认4 GiB父池中完成persistent BM25 build/publish/open；报告保留声明peak/retained、实际used/peak、artifact bytes、process I/O和30对查询样本。相对ADR-0086的32 GiB准入报告，artifact digest与查询oracle必须一致，构建时间不回退超过10%，选择性查询继续满足P95至少5倍且authority复核不超过20%。

测试根与报告必须在`${PERSISTENT_DIR}`等非tmpfs持久文件系统。查询仍是resident路径；physical read为零不得称为HDD cold-read收益。物理HDD需另测cold/warm build/open、并发query、checkpoint/backup干扰。x86-64与原生ARM64运行相同format、Clippy、全量测试、production build、CRC策略、SDK/ABI和E2E；cross compile不关闭原生门禁。

不为本改动启用手写SIMD、`io_uring`、Direct I/O或新压缩。它们不解决堆对象同时存活问题，且没有相同字节、故障和双架构目标介质证据。

## 实施顺序

1. 独立提交本ADR并冻结阶段、公式、兼容和门禁。
2. 先补Analyzer上界与BM25内存shape单元测试，再实现消费式base形成。
3. 运行BM25差分、Runtime拒绝/所有权、Memory generation和全workspace门禁。
4. 在默认配额重新运行100k持久报告；失败则保留原设计状态，不扩大默认配额或取消安全准入。
5. 更新验证记录与需求矩阵；物理HDD、1m External全文构建和原生ARM64证据完成前保持Partial。

## 不采用的方案

- 不把32 GiB写成100k生产要求；实际静止所有权远低于该数值。
- 不删除Analyzer/collection/Artifact上界或只在分配后观察RSS。
- 不把每条文档scratch累加，也不把数据规模相关常驻量错误取最大值。
- 不以`Vec::shrink_to_fit`、allocator偶然capacity或当前短文本实测替代数学上界。
- 不在一次分配失败后切换无治理builder、跳过artifact或直接激活内存handle。

## 实施验证

Unicode Analyzer上界、BM25阶段shape和消费式Base已经按本ADR实现。随后ADR-0088消除了Scalar Builder的完整delta副本，使同一次100k联合门禁可在默认4 GiB父池/2 GiB Provider子池完成。新报告`2026-09-12-memory-search-100k-default-memory-final.json`记录Provider peak 1,666,429,632 bytes、used 470,941,184 bytes、零拒绝和零合同违反；旧32 GiB报告的peak为27,508,020,280 bytes，声明峰值下降93.94%。

新旧报告的artifact bytes均为19,603,107，查询结果BLAKE3摘要相同；BM25 build为0.8622秒，相对旧报告0.9136秒无回退。新报告scan/indexed P95为344.533/7.839 ms，即43.95倍，通过5倍门禁。测试位于持久ext4，但cache为warm resident，因此物理HDD和原生ARM64结论仍开放。

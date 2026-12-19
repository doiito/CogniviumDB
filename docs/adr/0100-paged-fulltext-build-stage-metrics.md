# ADR-0100：分页全文构建阶段性能账本

- 状态：Accepted；实现与功能门禁完成，首轮虚拟盘消融未通过wall门禁
- 日期：2026-09-13
- 关联：ADR-0048、ADR-0059、ADR-0067、ADR-0083、ADR-0092、ADR-0094、ADR-0099

## 问题

现有Runtime记录External构建总成功/失败墙钟，Store记录scratch/final调用与字节，分页全文Provider记录查询页、CRC和codec工作量。这些指标能证明总资源守恒，却无法回答构建时间消耗在Analyzer/source spill、主run归并、目录布局/外排、目录归并还是三文件final。缺少阶段证据时，不能可靠决定压缩、SIMD、fan-in、run buffer、Direct I/O或`io_uring`优化方向。

阶段计量必须是Provider内部可复用能力，不把分页全文细节加入通用Store或Engine编排，也不能按document/page执行高频时钟和原子操作。实现将独立低频计量内核放在`build_metrics`模块，由通用`metrics`外观持有和暴露，避免producer同时承担计数器实现。

## 指标模型

`PagedFullTextMetricsSnapshot`增加Provider构建总账本和六个阶段快照：

```text
provider build total
  plan_revalidation
  source_spill
  source_merge
  directory_layout
  directory_merge
  final_emit_verify_retire
```

每个快照固定包含：

```text
attempts / completions / failures
elapsed_micros_total / elapsed_micros_max
```

总账本使用同一字段。时间由单调`Instant`得到，纳秒向上收敛为微秒且使用饱和累计；一次极短成功也至少记1 µs，避免“已执行但总时间为0”的歧义。计数使用低争用Relaxed原子，因为它们只用于可观测累计，不参与正确性或调度决策。

## 阶段边界

- `plan_revalidation`：source shape、Projection绑定、run spec及冻结plan重算；发生在首次source读取和workspace写入前。
- `source_spill`：逐条source消费、Analyzer、主记录展开、chunk排序和初始run写入。
- `source_merge`：主run的固定fan-in归并；无主run时仍记一次完成的零工作阶段。
- `directory_layout`：读取最终主run、两遍data layout计划和目录记录外排；包括空data run准备与显式scratch reopen。
- `directory_merge`：目录run固定fan-in归并及目录层级计划。
- `final_emit_verify_retire`：data/directory/metadata顺序发射、摘要/长度复核、run-chain形成和owned scratch retire。

Provider总阶段从进入真实builder至成功receipt返回或任一错误；不包含Runtime内存准入、Store capacity准入、Manifest序列化、fsync/rename和Engine Catalog提交。这些继续由Runtime/Store/Engine现有账本承担，文档和报告必须注明边界，不能把Provider时间冒充端到端构建延迟。

## 错误与unwind

统一`measure_stage`闭包在`Result`返回时记录completion或failure，确保ADR-0099的source/scratch/final错误归入实际阶段；未到达阶段保持attempt为0。总Provider失败数必须等于正常返回错误的构建数。

Rust unwind沿用现有传播合同：RAII资源仍释放，但不承诺执行普通`Result`失败计数。计量辅助对象不得在`Drop`中加锁或panic，也不得捕获并掩盖Provider panic。指标溢出饱和，不得导致构建失败。

## 模块化与兼容

阶段计数器和通用计量函数位于分页全文`metrics`模块，producer只标记阶段边界。Engine继续暴露同一个`paged_fulltext_io`快照，不新增Provider专用编排逻辑。序列化只增加字段；持久文件、配置、SPI和查询结果均不变。源文件继续低于3,000行，算法不依赖字节序或指令集，x86-64与ARM64使用同一合同。

## 验证与裁决

1. metrics单元测试覆盖成功、错误、极短耗时、累计/max和饱和；
2. 真实多run健康构建断言总账本及六阶段各1次完成、0失败，阶段总计不大于Provider总时间加计时分辨率余量；
3. ADR-0099矩阵断言每个可恢复错误只增加总失败，且至少一个阶段失败；成功逻辑量不受失败污染；
4. Engine分页全文E2E断言阶段快照透传且重启后新进程计数语义明确；
5. 通过相关crate/全工作区测试、strict Clippy、production build、架构/正式文档及E2E。

随后在`${PERSISTENT_DIR}`对同一数据、格式、durability和输出摘要做metrics开/关30对消融。若没有独立关闭路径，则用等价的no-op recorder测试专用构造，不能通过删除生产可观测性伪造收益。P95构建回归95%区间上界必须不超过1%，CPU时间上界不超过1%，且I/O字节/调用与制品摘要完全一致；未通过时保留总账本、减少阶段粒度或改用线程本地汇总。该消融仍不是物理HDD或原生ARM64性能认证。

## 实现结果

分页全文Provider现以一次总计时和六次阶段计时包围真实External builder；每次计量只在阶段边界读取单调时钟并更新固定原子计数，不进入document、term、page或I/O分块循环。公开快照作为既有`paged_fulltext_io`的兼容新增字段透传到Engine指标，数据库重启后新进程计数从零开始，持久制品与SPI均未改变。

真实多run健康构建证明六阶段全部完成且阶段时间总和不超过Provider总时间加微秒向上取整余量。ADR-0099的13个可恢复错误逐例证明总失败增加且至少一个实际阶段失败增加；unwind继续传播，total/stage attempt可见但completion/failure不伪造，owned staging和资源仍由既有RAII清理。相关crate、全工作区、strict Clippy、production build、架构/正式文档和E2E门禁均须通过后提交。

30对metrics开/关消融基准已经实现：`benchmark-internals`仅允许测试构造no-op recorder，不改变默认生产路径；每对交替执行相同真实多run External构建和耐久发布，逐次比较watermark、verification、receipt、workspace I/O账本及三文件摘要。

首轮clean-tree持久虚拟ext4报告绑定`d084131`。全部60次构建的三文件摘要、receipt和workspace I/O账本相同；CPU相对变化均值为-0.026%，95%区间上界0.897%，经验P95无回归，单独CPU门槛通过。wall P50从622.54 ms降至615.97 ms，但enabled出现一次6.306 s的非CPU长尾，导致wall P95回归11.39%、配对区间上界95.12%，所以正式组合门禁失败。该结果不能证明计量造成长尾，也不能在未受控虚拟盘上删去样本或放宽1%阈值；当前仍不声明计量开销全面达标。

第二轮实现了逐enabled样本的总计时和六阶段分布，clean-tree报告绑定`786a03d`。CPU相对变化均值0.153%、95%区间上界0.850%，P95同为49 ticks；wall P50由617.82 ms降至613.90 ms，但P95回归10.75%、区间上界4.28%，组合门禁再次失败。最大806.30 ms样本对应Provider total 765.26 ms，`final_emit_verify_retire`为366.54 ms；另一个721.60 ms样本的Provider total仅602.18 ms，说明一次长尾在final耐久写区间，另一次在Provider返回后的Store/Manifest发布区间，二者CPU ticks均无对应增长。

这证明诊断指标能区分CPU阶段与耐久I/O停顿，但不能证明虚拟盘wall门禁通过。组合门禁继续失败关闭，不以CPU通过替代wall通过；只有独占runner/指定物理介质上的同规则复测通过才能关闭wall门禁。当前证据也不授权改变Raw默认、启用scratch压缩、自定义SIMD、Direct I/O或`io_uring`。

# ADR-0088：Scalar二级索引结构化构建与内存上界

- 状态：Implemented；默认配额100k门禁通过，1m/物理HDD/原生ARM64开放
- 日期：2026-09-12
- 关联：ADR-0031、0081、0086、0087；Memory temporal、Resource scalar、默认低内存档

## 背景

ADR-0087使100k Memory BM25在默认2 GiB Provider子池中完成，但同一次默认配额复测随后在`memory-temporal`构建前以`INDEX_MEMORY`拒绝。Scalar现有build/apply公式是`16 × deep(IndexDelta)` retained与额外`2 × input` peak；Builder还先把整个输入slice克隆进`Vec<IndexDelta>`，finish时才构建索引。该公式没有对应document、exact、ordered或interval结构，既产生大幅假拒绝，也确实遗漏了“caller input + builder clone +最终index”的清晰所有权说明。

扩大默认配额或在BM25前后调整顺序不能建立规模稳定的保证。需要消除完整delta副本，并依据Scalar实际结构逐项计算架构稳定的保守上界。

## 决策

### 1. Builder直接持有候选索引

`ScalarIndexProvider::create`建立尚未发布的空`ScalarIndex`。每次`IndexBuilder::ingest`直接调用该候选的事务性batch apply：先验证全部sequence和valid interval，再修改document及secondary结构；验证失败不改变候选。`finish`只转移候选所有权，不再保留或复制`Vec<IndexDelta>`。

Runtime仍在`create/ingest/finish`前按完整输入一次准入；Builder不可被查询或发布，只有finish、verify和Runtime合同复核全部成功后才成为`GovernedBuildOutput`。该变化不改变Provider SPI、watermark、candidate、排序或错误语义。

### 2. 逐结构的上界

对每个Upsert，不在估算阶段去重，按最坏“新document与每个secondary key均唯一”累计：

- build的document Hash槽按每项三个稳定槽预算（覆盖首项capacity 3，后续总capacity低于文档数三倍）；apply另按`3 × (current documents + batch upserts) - current capacity`计完整扩容headroom，覆盖单次插入跨越112→224等capacity台阶；另计tenant/id、Document固定字段、fields和ordered-fields的BTree节点及字符串/scalar allocation；
- 每个exact field计外层key BTree节点、ID集合节点以及tenant/field/value/id四个字符串owner；
- 每个ordered field计field map、scalar posting map、ID集合三个BTree节点，另计tenant/field/scalar/id owner；
- temporal对每条记录计一个tenant map节点、tenant owner、`INTERVAL_NODE_V1`和ID owner；重复tenant仍按每条计，保持保守；
- Delete/Noop不增加最终结构上界。重复Upsert也按全部版本累加，不在估算阶段创建去重集合。

使用`MemoryEstimator`的固定v1 Hash/BTree/allocation常数和checked算术。定义：

```text
growth(deltas) = Σ shaped_upper(upsert)
prepared       = allocation(len(deltas) × PREPARED_INTERVAL_V1)
input_owned    = Σ deep(IndexDelta)

build.retained = INDEX_FIXED + growth
build.peak     = build.retained + input_owned + prepared

apply.retained = current + hash_growth_headroom + growth
apply.peak     = apply.retained + input_owned + prepared
```

实际Hash capacity、去重secondary key、替换/删除只会降低最终所有权。成功后`resident_memory_bytes`仍遍历真实Data并缓存结果，Runtime强制`actual <= retained <= peak`；低报会阻断generation并计contract violation。估算不读取RSS、不分配候选结构，也不信任外部shape header。

### 3. 兼容与模块

- `index-scalar/memory.rs`：纯checked shape函数；
- `index-scalar/lib.rs`：直接候选Builder；
- `engine/memory_bench.rs`：默认配额100k BM25+Scalar组合门禁。

Scalar是非持久fallback，本改动不改变artifact格式。Resource与Memory仍用不同Domain/逻辑index，候选继续回权威状态复核。文件保持低于3,000行。

## 门禁

- empty、单项、多tenant、多field、ordered number/string、重复Upsert、Delete、Noop、替换及最大合法输入证明actual不超过声明；
- exact limit和limit-1在Builder调用前拒绝，候选index/watermark不变；错误/unwind释放reservation；
- build与逐条apply产生相同watermark、statistics、exact/range/prefix/temporal候选和稳定顺序；
- Resource/Memory commit、catch-up、fallback、rebuild、restart及全workspace/E2E不回退；
- 100k Memory在默认4 GiB父池/2 GiB Provider子池顺序完成BM25 build/publish/open与Scalar build，静止used和peak写入新报告；P95≥5倍与authority≤20%门禁继续成立；
- x86-64/原生ARM64执行相同fmt/Clippy/tests/production/SDK/ABI/E2E；本地cross compile不替代原生结果。

物理HDD只对persistent BM25 publish/open产生介质证据；resident Scalar与查询不能声称HDD收益。不启用SIMD、`io_uring`、Direct I/O或新压缩。

## 实施顺序

1. 独立提交本ADR。
2. 先实现纯shape helper与边界测试，再切换Builder所有权。
3. 运行Scalar、Runtime、Memory定向与全量门禁。
4. 以全新报告路径运行默认配额100k；失败保留证据并继续设计，不提高默认限额。
5. 更新ADR状态、验证记录与需求矩阵；1m external FTS、物理HDD和原生ARM64仍保持开放。

## 实施验证

Scalar Builder现直接持有未发布候选并复用事务性batch apply；内存准入逐项覆盖document、exact、ordered、temporal、caller input与prepared interval。单元测试验证构建和apply的实际驻留量不超过retained声明；100k联合生产门禁记录Scalar实际驻留331,967,856 bytes，Provider总peak 1,666,429,632 bytes，低于默认2 GiB限制，且零合同违反和零拒绝。

报告中的BM25制品字节数与旧报告相同，结果摘要相同，选择性查询P95加速43.95倍。测试目录位于`${TEST_BLOCK_DEVICE}` ext4，不位于`/tmp`或tmpfs；该设备在环境中属于持久虚拟存储，不能替代指定物理HDD cold/warm认证。

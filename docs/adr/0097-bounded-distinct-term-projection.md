# ADR-0097：有界Distinct-Term输出证明与目录容量收紧

- 状态：Accepted；实现与clean-tree默认规模证据完成
- 日期：2026-09-13
- 关联：ADR-0081、ADR-0093、ADR-0095、ADR-0096

## 问题与证据

ADR-0096的clean-tree偏斜门禁证明source-bound Projection能覆盖真实构建，也暴露`multilingual_long`的workspace计划比实际峰值高141.76倍。当前profiler把Analyzer的token总数当作每文档distinct term数；连续重复文本有645个token但只有少量不同term，导致主posting record、文档term表和全局目录全部按重复token放大。

不能用141.76或样本平均重复率缩放硬帽，也不能用存在碰撞的概率型基数估计作为容量证明。下一步应在单文档范围内精确去重；跨文档仍取各文档distinct上界之和，所以无需持有全库term集合，空间不随文档总数增长。

## 通用Analyzer合同

`AnalyzerOutputShape`增加`distinct_term_count_upper_bound`与`distinct_term_bytes_upper_bound`。两者必须满足：

- 空输出的token、distinct计数和字节同时为零；
- distinct计数不大于token数，distinct字节不大于全部token term字节；
- 非空时distinct计数、字节均非零，最大term字节不大于distinct字节；
- 返回值是确定性硬上界，不要求所有Analyzer都给出精确值；无法安全去重时返回token计数/字节即为合法回退。

Analyzer另声明`output_shape_memory_bound`。默认实现失败关闭，避免实现新增隐藏分配却没有内存合同。Unicode实现以一个共享scanner驱动materialized token与shape路径，消除两套分词状态机漂移；shape路径不构造完整token向量。

## Unicode有界精确算法

单文档tracker保存完整规范化term，不保存摘要，因而没有hash碰撞低报。固定上限为4,096个term且term payload合计不超过256 KiB：

1. scanner每产生一个term，先累计原有token shape，再尝试插入当前文档的有序exact set；
2. 未超过双上限时返回exact distinct计数与字节；
3. 任一上限将被超过时立即清空set并进入fallback，最终返回token计数与字节；
4. 每个文档结束即释放tracker，内存与数据库文档数、全局term数无关；
5. profiler声明`2 MiB + 2 × min(max_input_bytes, max_term_bytes)`的零retained峰值，Engine在权威shape pass之前从共享Index父池准入，成功、错误和unwind都归还。

2 MiB固定部分覆盖256 KiB term payload、4,096个String/树节点的保守owner开销和scanner状态；另按Latin规范化缓冲的最坏扩容单独计费。实现不得依赖allocator实际容量小于该上界；超出跟踪上限走安全回退，不得返回部分set计数。

## 分页全文推导

令每文档token数为`T`，distinct上界为`U`，全部token term字节为`BT`，distinct term字节为`BU`，tenant/document字节和固定record头保持现有定义：

```text
posting records <= U
posting payload <= U * posting_fixed + BU + T * max_position_varint
document payload <= document_fixed + U * u16_term_length + BU
primary records <= U + 1

term-directory records <= U
term-directory payload <= U * directory_fixed_with_tenant + BU
auxiliary records <= U + document_entry + tenant_entry
```

对全source逐文档checked求和仍是上界：跨文档相同term最终只生成一个目录项，按每文档重复计数只会高估。Delete和Noop公式不变。单posting仍允许某个term持有全部`T`个position，因此最大单record继续按`T * 5`推导。

## 信任边界与构建期复核

Projection仍绑定Provider、规范化配置、source snapshot/count/bytes和完整delta摘要。builder必须同时复核实际主record/编码字节与实际目录record/编码字节不超过Projection；只校验主run不足以证明新目录上界。`DirectorySpiller`只增加checked的record/payload计数，不持有额外目录集合。

存在有效Projection时继续强制使用profile计划；缺少Projection才走旧输入估算。任何Analyzer distinct shape不一致、profiler内存拒绝、主/目录实际越界、摘要变化或算术溢出都在可见generation发布前失败关闭。

## 模块化与兼容性

- distinct shape与shape内存属于Analyzer SPI，不把Unicode或分页全文细节写入Engine；其他Analyzer可以精确实现或安全回退。
- 临时profiler内存准入属于`index-runtime`通用能力，并暴露admission/rejection/peak；Engine只编排Provider profiler。
- 分词scanner、distinct tracker、分页全文profile公式和目录实际计数分别放在独立职责中；所有源文件继续低于3,000行。
- x86-64与ARM64使用相同Unicode、checked算术和完整term比较，不以平台hash或字节序决定Projection。

## 测试与裁决

先增加shape精确/回退边界、materialized token等价、内存拒绝零source读取和unwind归零测试；再覆盖分页全文公式、目录实际复核篡改与既有输出逐字节不变。通过全工作区测试、strict Clippy、production build、架构/正式文档和E2E后，在`${PERSISTENT_DIR}`重跑ADR-0096默认矩阵。

必须保持四类artifact、run-chain和查询摘要与`b52be9a`报告一致；所有计划继续覆盖实际值。目标是将`multilingual_long`计划/实际workspace降到10倍以内；若安全上界仍超过10倍则记录原因并继续优化，不能删除证明字段或按观测比例放宽。该复测不是物理HDD延迟或SIMD/`io_uring`启用依据。

## 实施记录

- `AnalyzerOutputShape`已增加distinct计数/字节上界和完整一致性校验；Unicode materialized与shape路径改由同一scanner驱动。4,096-term/256 KiB exact set越界后整组回退token上界，并有精确值、回退边界和内存合同测试。
- `ExternalBuildProfiler`新增临时内存合同。`index-runtime`在Engine权威source shape pass前从共享父池预留，暴露profile admission/rejection；容量拒绝不执行闭包，错误和unwind均归零。标准配置声明峰值为2,105,344 B、retained为0。
- 分页全文主run和目录run公式已改用逐文档distinct上界；`DirectorySpiller`增加checked的实际record/payload计数，builder在发布前同时复核主与目录输出。测试覆盖目录Projection低报时零可见generation。
- `${PERSISTENT_DIR}`的20k×四类、双10k dirty-tree预检通过。相对`b52be9a`报告，hot workspace计划由5,743,352,736降至2,967,132,736 B（-48.34%），multilingual由14,456,072,736降至681,372,736 B（-95.29%）且计划/实际降至6.68倍；unique与Delete/Noop不变。四类artifact、run-chain、查询摘要及并发receipt逐项相同，并发重叠容量由5,758,034,080降至2,981,814,080 B。
- clean-tree提交`96fa778`复测保持上述计划值，并保持四类artifact、run-chain、查询摘要及并发receipt与`b52be9a`逐项相同；所有计划覆盖实际workspace、查询零拒绝、scratch写删和全部资源归零。原始报告为`docs/performance-reports/2026-09-13-paged-fulltext-distinct-projection-adversarial.json`，SHA-256 `0170a2c723973be3d40ed5fa5a1b18a4349281645d47de7cd8fcf8dc7f8cd623`。

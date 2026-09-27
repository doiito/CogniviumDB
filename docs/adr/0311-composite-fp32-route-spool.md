# ADR 0311：FP32数据与Point Route复合派生Scratch

- 状态：Accepted；spool wire、流式body writer与有界cursor已实现，复合scratch与组合生命周期继续推进
- 日期：2026-09-28
- 关联：ADR-0299、ADR-0300、ADR-0301、ADR-0302、ADR-0308、ADR-0310

## 问题

FP32最终页编码时才能得到point locator所需的真实page offset、bytes、页内ordinal和header CRC。workspace现有
接口一次只向一个emitter提供一个Store-owned输出，不能在写final的回调中再打开第二个scratch；把全部route
保存在内存违背百万级RSS门禁，写入路径型临时文件又绕过容量、I/O、故障回收和租户隔离治理。

发布FP32 final后重新解码完整文件虽可工作，但会重复读取、校验和解压全部authority，在机械盘构建阶段增加
额外I/O。仅依据规划期模拟生成locator则不能证明最终writer没有重放漂移。

## 决策

### 单个Store-owned seekable scratch、两个不相交区域

组合producer先创建一个受治理seekable scratch：

1. `[0, fp32_file_bytes)`保存逐字节规范的完整FP32 data file；
2. `[fp32_file_bytes, scratch_bytes)`保存仅供构建期使用的point-route spool。

FP32页按正常顺序编码到第一区域。每页写完后，emitter临时seek到spool尾部，把ADR-0310观察产生的route record
追加到第二区域，再seek回下一个FP32 offset。最终scratch的全文件BLAKE3由workspace独立readback计算；两个区域
各自另有格式级摘要。provider永远不接触路径。

FP32区域通过有界subrange source完成语义校验，然后以`VerifiedArtifactCopyEmitter`顺序复制为final；复制过程
重新计算FP32区域摘要但不解压page。spool区域通过独立cursor顺序读取并送入既有Point Route External Sort，
不把记录集合物化到内存。

### Spool wire

spool使用固定128字节little-endian header，绑定版本、FP32 file digest、record count、body bytes、完整spool bytes、
最大key/value/record bytes及body BLAKE3；header CRC和全零reserved覆盖其余字段。空输入有唯一header。

每条frame为固定前缀加既有规范point-route sort key/value：key/value长度、二者CRC和frame长度均显式编码；所有
加法使用checked算术。spool按locality输入顺序，不能伪称已按point-route key排序；cursor逐条复核wire、CRC、
数量、总长度、body摘要和精确EOF，再由External Sort执行`DuplicatePolicy::Reject`。

### 计划与生命周期

规划从locality shape和FP32 data plan计算route spool严格上界；不得使用实际写入后再扩容。组合workspace计划
覆盖以下可能并存阶段：

- 复合scratch写入；
- 复合scratch + FP32 final copy；
- route spool + External Sort runs；
- route final tree + data finals及后续directory artifacts。

每一阶段分别冻结scratch bytes、entries、final bytes、file count和peak memory，组合值取真实生命周期最大值而非
简单遗漏或无依据相加。复合scratch只能在FP32 final语义readback成功且route sort不再引用它后删除。任何emit、
seek、CRC、摘要、copy、sort、scrub或remove失败均不得返回可发布结果，workspace负责回收私有代。

## 性能与取舍

该方案只编码/压缩FP32页一次，并避免发布后解压重扫；代价是一次顺序scratch→final字节复制和seekable scratch
写入期间在两个连续区域间切换。切换发生在页粒度而非record粒度；实现应批量缓冲一页的route frames后单次切换，
缓冲上界由`maximum_records_per_page × maximum_route_record_bytes`进入内存计划。

若物理HDD实测表明页粒度往返seek代价过高，可在不改变wire的情况下使用两个固定内存窗口累积多个页，但必须
保持显式上界。不得以`/tmp`或tmpfs结果选择默认值；需报告cold/warm/mixed、实际物理读取、写放大和P95/P99。

## 验收

- 多页、多tenant/partition、最大ID与空输入的复合scratch可完整重开，两区域无gap/overlap/trailing bytes；
- 每个spool locator反向打开FP32页并命中同一typed key/source commit，header CRC逐项一致；
- spool任意bit损坏、长度/摘要/CRC/FP32 digest错配、截断/尾随、重复route及source重放漂移失败关闭；
- MemoryWorkspace与持久`LocalArtifactStore`均完成scratch→FP32 final→route External Sort→tree scrub并回收scratch；
- 百万级测试证明RSS受页缓冲与sort plan约束，x86-64/ARM64 wire一致；物理HDD报告决定批量窗口。

本ADR不解除format 1.3硬闸；量化range、partition directory、跨文件FullArtifact scrub及查询仍须完成。

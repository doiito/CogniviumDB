# ADR 0311：FP32数据与Point Route复合派生Scratch

- 状态：Accepted；顺序复合scratch、双cursor、External Sort/tree、Store-owned双final生命周期及全workspace调用故障矩阵已实现
- 日期：2026-09-28
- 关联：ADR-0299、ADR-0300、ADR-0301、ADR-0302、ADR-0308、ADR-0310

## 问题

FP32最终页编码时才能得到point locator所需的真实page offset、bytes、页内ordinal和header CRC。workspace现有
接口一次只向一个emitter提供一个Store-owned输出，不能在写final的回调中再打开第二个scratch；把全部route
保存在内存违背百万级RSS门禁，写入路径型临时文件又绕过容量、I/O、故障回收和租户隔离治理。

发布FP32 final后重新解码完整文件虽可工作，但会重复读取、校验和解压全部authority，在机械盘构建阶段增加
额外I/O。仅依据规划期模拟生成locator则不能证明最终writer没有重放漂移。

## 决策

### 单个Store-owned顺序scratch、页级交错块

组合producer创建一个受治理顺序scratch，格式为固定header、零或多个page block和固定footer。每个block连续保存：

1. block header；
2. 一个逐字节规范的最终FP32 page；
3. 该页全部point-route frames。

emitter只缓冲当前一个page及其route frames，完整block形成后一次顺序写出；不在record级seek，也不预写巨量零
占位。footer绑定真实FP32文件BLAKE3、FP32 page-region摘要、route body摘要、精确计数和总长度。最终scratch的
全文件BLAKE3由workspace独立readback计算，provider永远不接触路径。

选择交错格式而不是“两段区域”：现有受治理seekable输出禁止越过已写high-water mark，两个最终长度区域会迫使
实现先写满零占位再重写FP32，造成接近双倍scratch写放大。交错块可在普通顺序`write_scratch`上工作，并把故障
面和I/O记账保持在已有合同内。

FP32 extraction cursor顺序遍历block，只复制规范data header及page bytes为final，同时复核block/page链与摘要，
不解压page。route语义cursor第二次顺序遍历同一scratch，在单页窗口内解码page与frames，逐locator反向匹配
authority typed key/source commit后送入既有Point Route External Sort；两次均保持单调offset，不把全量记录集合
物化到内存。这里选择构建期一次解压换取跨文件语义证明，禁止把仅校验frame的cursor误报为完整证明。

### Spool wire

独立spool使用固定128字节little-endian header，绑定版本、FP32 file digest、record count、body bytes、完整spool
bytes、最大key/value/record bytes及body BLAKE3；header CRC和全零reserved覆盖其余字段。空输入有唯一header。
复合scratch在block中复用完全相同的frame编码，footer携带等价的全局spool summary；frame codec和限制逻辑只有
一份实现。

每条frame为固定前缀加既有规范point-route sort key/value：key/value长度、二者CRC和frame长度均显式编码；所有
加法使用checked算术。spool按locality输入顺序，不能伪称已按point-route key排序；cursor逐条复核wire、CRC、
数量、总长度、body摘要和精确EOF，再由External Sort执行`DuplicatePolicy::Reject`。

### 计划与生命周期

规划从locality shape和FP32 data plan计算route spool严格上界；不得使用实际写入后再扩容。组合workspace计划
覆盖以下可能并存阶段：

- 复合scratch写入；
- 复合scratch + FP32 extraction final；
- route spool + External Sort runs；
- route final tree + data finals及后续directory artifacts。

每一阶段分别冻结scratch bytes、entries、final bytes、file count和peak memory，组合值取真实生命周期最大值而非
简单遗漏或无依据相加。复合scratch只能在FP32 final语义readback成功且route sort不再引用它后删除。任何emit、
CRC、摘要、extract、sort、scrub或remove失败均不得返回可发布结果，workspace负责回收私有代。

## 性能与取舍

该方案只编码/压缩FP32页一次，并避免发布后再次读取final；代价是FP32 extraction与route语义读取各顺序遍历
一次复合scratch，后者解压每页一次完成locator证明。页及对应route frames在内存中各只有一个有界窗口，峰值由`maximum_page_bytes +
maximum_records_per_page × maximum_route_record_bytes`进入计划。

cursor跳过非目标区间时优先用单调定位读取，是否合并相邻block header与目标payload由物理HDD实测决定。不得以
`/tmp`或tmpfs结果选择默认值；需报告cold/warm/mixed、实际物理读取、写放大和P95/P99。

## 验收

- 多页、多tenant/partition、最大ID与空输入的复合scratch可完整重开，block链无gap/overlap/trailing bytes；
- 每个spool locator反向打开FP32页并命中同一typed key/source commit，header CRC逐项一致；
- spool任意bit损坏、长度/摘要/CRC/FP32 digest错配、截断/尾随、重复route及source重放漂移失败关闭；
- MemoryWorkspace与持久`LocalArtifactStore`均完成scratch→FP32 final→route External Sort→tree scrub并回收scratch；
- 百万级测试证明RSS受页缓冲与sort plan约束，x86-64/ARM64 wire一致；物理HDD报告决定批量窗口。

本ADR不解除format 1.3硬闸；量化range、partition directory、跨文件FullArtifact scrub及查询仍须完成。

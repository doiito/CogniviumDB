# ADR-0145：Retention相邻数据页有界合并读取

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0048、0124、0135、0137、0138、0143～0144

## 问题

Retention B+tree叶节点已按`.data`物理offset连续返回页locator，但范围游标仍对每页调用一次positioned read。
在HDD上，同一Artifact的大量Chunk/Evidence或同一Evidence的大量Claim会把本可顺序传输的extent拆成大量小请求；
即使设备顺序读吞吐足够，系统调用、Governor准入和HDD队列切换也会放大P95/P99。

不能简单把整个posting一次读入：owner可能跨越大量页，查询可能在页内到达上界，调用方candidate/I/O/deadline可能随时耗尽，
压缩页还必须在解码前执行encoded长度/CRC和膨胀上限。无界预读会把减少调用数变成不可控内存与读放大。

## 决策

### 1. 查询级双硬帽

`RetentionRangeLimits`增加`maximum_coalesced_pages`和`maximum_coalesced_bytes`。页数必须在1～256，字节必须在
1～16 MiB，且合并页数不能超过本次范围的总页上限。调用方必须显式选择；不存在隐藏的设备默认值。

游标只收集物理offset和ordinal连续的locator。下一页满足任一条件时停止当前extent并保留给下一批：

- 页数或encoded字节将超过合并硬帽；
- 本次范围总页数将超过`maximum_pages`；
- locator声明的record数会越过尚未消费的`maximum_records`；
- locator声明的record数会越过调用方尚未消费的candidate budget；
- offset或ordinal不连续。

第一命中页可能包含比剩余record或candidate额度更多的记录；这与原单页语义一致：只读取该单页、只返回额度内记录，
下一次调用在任何新data I/O前失败。candidate额度为零时，首个相关locator定位完成后、data payload I/O前直接失败。

### 2. 不跨语义边界预读

收集下一locator时先比较完整`first_key`与查询`end_exclusive`。已完全位于范围后的页不进入extent，也不产生data I/O；
当前批次返回完毕后状态变为`UpperBound`。若树结束则在当前批次消费后变为`TreeExhausted`。

首个locator的`last_key`仍必须覆盖lower-bound；每个返回record继续逐项复核完整键范围并消费candidate budget。
合并不能改变tenant、owner、截止时间或闭区间语义。

### 3. 一次读取、逐页独立证明

`DataIndex::read_pages`先对全部locator执行checked offset/length/file/page/record验证，再将连续范围的总字节作为一次
`ResourceBudget`与`DataReadSession`准入，随后只发起一次`ArtifactByteSource::read_exact_at`。内存中的extent按每个locator
精确切片，并逐页独立执行：

1. tree locator保存的完整页CRC；
2. 页header、encoded CRC、codec身份和膨胀上限；
3. 解码后decoded CRC、record规范编码；
4. record count与完整first/last key fence。

任一页失败则整个调用失败，不返回后续记录。`verified_pages`按已实际完成验证的逻辑页计数；`read_calls/read_bytes`按真实
合并extent计数。这样性能报告能证明调用减少，同时不会把一次extent伪报成一个逻辑页。

### 4. 内存与介质边界

本次改动把encoded extent限制在显式字节帽内，decoded页总量同时受页数、每页decoded硬帽及record上限约束；后续
Retention runtime仍必须在首次查询I/O前从父内存账户预留完整operation峰值。当前范围层不能因为有上限就宣称全进程内存已治理。

功能测试在仓库所在持久文件系统执行，证明7个相邻逻辑页由7次data payload调用降为1次且结果逐字节相同。该证据不代表
物理HDD性能认证。默认值、是否扩大到更大extent、Direct I/O或`io_uring`仍必须由独占物理HDD cold/warm、1/4/16并发、
P95/P99、CPU、RSS和物理I/O消融裁决。

## 模块拆分

- `retention-paged/format/data_reader.rs`：locator批量预检、单extent读取与逐页证明；
- `retention-paged/query/cursor.rs`：语义边界、预算感知batch形成及pending locator；
- `retention-paged/query/tests.rs`：跨页/跨leaf结果oracle与后端调用数证明。

不修改ArtifactStore、positioned I/O内核、codec registry或设备调度器；每个生产文件继续低于3,000行。

## 验收

1. Raw/LZ4跨7页、跨leaf的三类relationship范围结果与原oracle完全一致；
2. 7个连续payload页只增加1次data source调用，逻辑`receipt.pages`仍为7；
3. 下一页完全越过查询上界时不读取该页；
4. exact gap继续保持零data payload I/O；
5. 页/record/candidate/I/O/deadline及coalesced页/字节限制均在越界I/O前失败；
6. 任一locator offset/ordinal/CRC/fence或任一压缩页损坏失败关闭；
7. 全workspace、strict Clippy、正式文档、架构、production E2E与3,000行门禁通过；
8. x86-64/ARM64原生格式互开及物理HDD报告完成前不宣称关闭对应门禁。

## 不采用

- 不按owner把全部posting读入一个无界缓冲；
- 不跨tenant/owner/截止时间上界预读；
- 不因合并读取而省略任一页CRC、codec或完整键验证；
- 不用逻辑页数冒充backend调用数；
- 不以持久虚拟盘调用数下降推导物理HDD延迟收益。

# ADR 0301：受治理Artifact Source与External Sort桥接

- 状态：Accepted；只读cursor、PointRoute run cursor及Store workspace外排内核已交付
- 日期：2026-09-28
- 关联：ADR-0115、ADR-0299、ADR-0300、ADR-0302

## 问题

PointRoute构建需要消费按规范wire key排序的第二路External Sort输出。通用排序组件已经拥有可复现的
`SortPlan`、架构稳定run framing、逐record CRC、run body BLAKE3、完整重开验证、固定fan-in归并和重复
策略；分页向量若复制一份私有run codec，会产生两套格式、容量公式、损坏矩阵和性能调优路径。

另一方面，通用排序reader接收标准`Read+Seek`，而索引workspace只暴露受治理、强摘要验证过的
`ArtifactByteSource`。把Store私有路径或原始`File`交给Provider会破坏命名空间与I/O治理，先把run全量
读入内存又违反超内存构建目标。

## 决策

`index-api`提供`ArtifactSourceCursor`，把一个`Arc<dyn ArtifactByteSource>`适配为只读`Read+Seek`：

- cursor只保存共享source与当前位置，不缓存完整文件；
- `Read`按剩余长度截断并调用source的positioned exact read，因此继续经过底层range/device治理；
- `SeekFrom::Start/Current/End`全部使用checked有符号算术，只允许`0..=len`，失败不改变逻辑位置；
- 不暴露路径、不实现`Write`，clone source仍遵守原有snapshot/lease生命周期；
- EOF、空读、负位置、越过EOF、算术溢出和底层I/O错误具有标准`io::Error`语义。

PointRoute新增`PointRouteExternalRunCursor`。它以规范`SortPlan`打开通用`RunReader<ArtifactSourceCursor>`，
只持有reader当前一条`SortRecord`，并实现现有对象安全`PointRouteSortedCursor`。PointRoute decoder仍负责
tuple wire、固定48字节locator、typed ID、FP32局部边界和规范重编码；排序层只负责opaque key/value的
顺序与完整性，两层不得互相代替。

非空PointRoute run要求source shape的value总量恰为`records×48`且最大值为48、key上限不超过
PointRoute规范上限、重复策略为Reject；首个桥接版本只接受Raw run framing，adaptive block codec须在
公开同等完整验证reader后才能启用。run header绑定完整sort plan摘要。未知计划、损坏run、重复/逆序
key、非规范PointRoute wire或locator越界均在进入最终树前失败关闭。空输入不制造虚假run，直接走规范
空PointRoute文件。

## workspace组合

`point_route/sort.rs`已经交付独立的spill/merge kernel，复用通用`SortRecord`、`SortPlan`、
`RunWriter`/`StreamingRunWriter`和`RunReader`，文件生命周期全部走`ArtifactBuildWorkspace`：

1. 每个内存chunk按计划上限排序后写普通scratch并完整重开；
2. merge reader通过`ArtifactSourceCursor`读取，输出通过seekable scratch回填run header；
3. 每组输出完整验证成功后才删除输入，最大并存字节/条目覆盖input+output；
4. 最终run由PointRoute cursor驱动正式planned tree writer；
5. 组合producer必须在tree structural scrub、verified copy、final重开和FP32双向证明成功后才发布。

内核按每条record真实owned字节与record数双边界切块，初始run拒绝块内重复键；固定fan-in最小堆归并
在不同run边界再次拒绝重复键。每个输出run先经Store强摘要封装，再由通用reader完整检查header、record
CRC、body摘要、footer、顺序及冻结plan；验证成功后才删除该组输入。scratch tracker在每次写入前按
`current + emitter.maximum_bytes`准入，并以实际文件字节维护峰值，覆盖归并时input与output同时存活。
空source产生唯一的零run/零scratch收据。

run打开已经完成一次顺序完整性扫描，因此中间层不再进行语义等价的第二遍扫描；初始run只接受typed
canonical encoder的输出，归并只复制已经CRC保护的opaque record，最终run仍由PointRoute cursor对每条
记录执行typed decode和规范重编码检查。这样删除了每个中间run的一次冗余顺序I/O，又不降低发布前证明。

External Sort自己的路径workspace不得嵌套在索引Store staging内，也不得把它的容量收据冒充Store总容量。
组合计划必须在读取authority前同时冻结sort run/pass/memory、PointRoute tree、copy窗口、final与最大并存
workspace边界。

上述组合计划和sort→tree→structural scrub成功路径已由ADR-0302收口为独立生产内核；完整format 1.3
调用者仍须在同一更大计划内加入partition-local data、partition directory、双向证明及全部final文件。

## 模块边界

- `index-api/artifact_source.rs`：Provider-neutral只读cursor；
- `external-sort`：opaque record、run codec、计划与归并算法；
- `index-vector-paged/point_route/external.rs`：PointRoute wire和run cursor适配；
- `index-vector-paged/point_route/sort.rs`：Store workspace spill/merge编排，不扩张`engine.rs`或Provider主文件。

## 门禁

- cursor覆盖所有seek原点、EOF/空读、负数、越界、溢出、短源和底层错误；
- 同一run经通用reader→PointRoute cursor生成的树必须与buffered oracle逐字节相同；
- run header/body/footer、plan摘要和record任一bit损坏必须失败；
- 多run、多pass、重复key与容量守恒已覆盖；计划少1及该组合层的Error/panic/进程退出矩阵在生产接线前
  必须补齐；
- x86-64与ARM64必须交换同一run/tree golden；持久盘与物理HDD性能证据不得使用tmpfs代替。

## 结果

PointRoute第二外排复用既有通用排序格式和算法，Store仍掌握所有物理资源。适配层只有O(1)常驻状态和
单record reader工作集；sort kernel的内存由单chunk、fan-in reader及最小堆界定，不收集全量输入。
run打开执行的通用完整body验证必须进入构建I/O收据，不能隐藏。当前剩余边界是把该内核接入正式分页
format 1.3 producer，并完成FP32双向证明、组合故障矩阵与物理介质性能认证。

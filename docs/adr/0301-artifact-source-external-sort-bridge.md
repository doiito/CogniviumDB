# ADR 0301：受治理Artifact Source与External Sort桥接

- 状态：Accepted；只读cursor与PointRoute run cursor为首个交付项
- 日期：2026-09-28
- 关联：ADR-0115、ADR-0299、ADR-0300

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

## 后续workspace组合

后续spill/merge kernel复用通用`SortRecord`、`SortPlan`、`RunWriter`/`StreamingRunWriter`和`RunReader`，
但文件生命周期必须走`ArtifactBuildWorkspace`：

1. 每个内存chunk按计划上限排序后写普通scratch并完整重开；
2. merge reader通过`ArtifactSourceCursor`读取，输出通过seekable scratch回填run header；
3. 每组输出完整验证成功后才删除输入，最大并存字节/条目覆盖input+output；
4. 最终run由PointRoute cursor驱动正式planned tree writer；
5. tree structural scrub、verified copy、final重开和FP32双向证明成功后才发布。

External Sort自己的路径workspace不得嵌套在索引Store staging内，也不得把它的容量收据冒充Store总容量。
组合计划必须在读取authority前同时冻结sort run/pass/memory、PointRoute tree、copy窗口、final与最大并存
workspace边界。

## 模块边界

- `index-api/artifact_source.rs`：Provider-neutral只读cursor；
- `external-sort`：opaque record、run codec、计划与归并算法；
- `index-vector-paged/point_route/external.rs`：PointRoute wire和run cursor适配；
- 后续独立`point_route/sort.rs`：Store workspace spill/merge编排，不扩张`engine.rs`或Provider主文件。

## 门禁

- cursor覆盖所有seek原点、EOF/空读、负数、越界、溢出、短源和底层错误；
- 同一run经通用reader→PointRoute cursor生成的树必须与buffered oracle逐字节相同；
- run header/body/footer、plan摘要和record任一bit损坏必须失败；
- 多run、多pass、重复key、计划少1、Error/panic/进程退出与容量守恒在生产接线前全部覆盖；
- x86-64与ARM64必须交换同一run/tree golden；持久盘与物理HDD性能证据不得使用tmpfs代替。

## 结果

PointRoute第二外排复用既有通用排序格式和算法，Store仍掌握所有物理资源。新增适配层只有O(1)常驻
状态和单record reader工作集，避免全量内存与重复实现；代价是run打开会执行通用完整body验证，这一
顺序读成本必须进入构建I/O收据，不能隐藏。

# ADR-0042：文件后端的随机访问 Segment Source

状态：Accepted
日期：2026-09-09

## 背景

ADR-0039/0040已把Base和Delta Run输出改为有界文件sink，ADR-0041消除了Run outer/inner的重复allocation，但活动Base/Run仍由`Arc<[u8]>`常驻完整encoded bytes。1m共享region实现的峰值约493–499 MiB，稳定状态仍随active encoded bytes线性增长；10+ GiB生产库不能依靠全文件heap加载。

直接mmap会引入unsafe调用或新的平台依赖，映射页也会混淆heap/RSS门禁；给每个reader独立seek cursor又会让并发点查串行。需要一个显式、可测试的随机访问SPI，使memory和file backend共享格式、cache及查询语义，并为后续prefetch/异步I/O保留边界。

## 决策

### 1. ByteSource SPI

`storage-columnar`定义object-safe `ByteSource: Debug + Send + Sync`：

- `len() -> u64`返回创建时固定长度；
- `read_exact_at(offset, buffer)`必须处理短读、checked offset与EOF，不能改变共享cursor；
- `resident_slice(offset, length)`为可选零复制快路径，memory backend返回受source生命周期约束的slice，file backend返回None；
- source错误映射为稳定I/O或corruption错误，不在trait中暴露OS fd、路径或平台feature。

内存backend封装`Arc<[u8]>`；`storage-local`的Linux file backend持有只读`File`并使用标准库positioned read，同一handle在Manifest checksum与、格式open及后续查询间复用。x86-64/ARM64走相同实现。非Linux目标没有静默的低质量fallback；在正式支持前编译期明确拒绝或由另一经过门禁的backend实现。

### 2. Region和读取所有权

`SegmentReader`持有`Arc<dyn ByteSource>`与checked `u64 start/length`。逻辑offset映射到source物理offset时全部checked；memory source返回borrowed block，file source只为当前block分配owned Vec。统一`SourceBytes<'a>`封装borrowed/owned，decoder只接收`&[u8]`，不感知backend。

`ImmutableRun`持有同一source的outer region，inner `SegmentReader`使用其子region；Base使用完整文件region。reader clone只clone source Arc、metadata和cache注册，不复制文件内容或打开新fd。lease继续pin reader/source，文件即使从目录quarantine也能由已打开handle读完。

### 3. 有界深度打开

Columnar parse改为source驱动，不先读取完整文件：

1. 读取固定header，验证magic/version/features/header CRC及count/offset上限；
2. 读取受`max_row_groups * 32`限制的directory和固定footer，验证布局；
3. 按directory顺序每次只读取一个block，验证block CRC、canonical columns和row limits，decode一次即同时累计payload/decoded estimate、commit范围及跨group MVCC边界；不得像旧实现再二次decode全segment；
4. 按物理顺序增量计算segment BLAKE3和整文件BLAKE3/CRC，与footer及Manifest binding对拍；
5. 只保留`GroupMetadata`、source Arc和cache registration，释放block scratch。

新增`max_row_group_bytes`硬配置，必须非零且不大于`max_segment_bytes`。encoder seal后和reader allocation前都执行；旧格式无需迁移，因为该值是本地resource limit，不进入持久bytes。

Run outer header/footer同样由source分块校验；inner继续由Columnar parser深验。Manifest验证函数返回已通过regular-file、size、BLAKE3/CRC的同一file source，避免`fs::read`及“校验一个path、再打开另一个inode”的切换。legacy JSON小文件仍受原有总上限并可使用memory backend迁移。

### 4. 查询、scan与cache

point lookup继续对有序group目录做`O(log G + K)`候选定位，只从file source读取候选block；cache miss计入实际source bytes，cache hit不得触发read。full scan按directory物理顺序读block，依赖内核readahead；首版不加并行预取，以免放大冷盘队列和内存。

数据库级decoded cache维持content digest key和all-active-set准入。encoded source与decoded cache预算分别观测：新增source backend、read calls/bytes/errors、open verify bytes/time指标，不能把OS page cache宣称为heap cache命中。

### 5. 安全、durability与加速决策

打开前拒绝symlink/non-regular，打开后所有校验和查询使用同一File handle；路径后续替换不改变pinned reader authority。目录生命周期仍由Manifest、maintenance lease和quarantine控制。短读、文件截断、digest/CRC不符、越界directory及超大group全部fail closed。

首版不用mmap、direct I/O或`io_uring`。positioned read已经消除共享seek锁并可并发；只有在指定HDD/NVMe的冷缓存、多线程、queue-depth与取消/磁盘故障矩阵显示至少10%收益，且ARM64/x86-64均有同步fallback时，异步backend才可默认启用。SIMD只由BLAKE3/CRC库安全runtime dispatch及独立decode kernel门禁采用，不改变格式。

## 验收门禁

1. memory/file backend对empty、单/多group、Base、Run inner、point/scan/cursor/verify产生相同结果与错误码；golden digest不变。
2. mock source覆盖短读、EOF、offset overflow、读错误和并发读；恶意group length在allocation前被`max_row_group_bytes`拒绝。
3. open只decode每group一次；测试/metrics证明1m打开不分配完整segment，Run outer/inner共享一个file source。
4. symlink、path replace/unlink、truncate、bit flip、Manifest size/digest/CRC不符、pinned quarantine/reclaim均有fail-closed或lease语义测试。
5. `/dev-data` 100k/1m报告open、point、scan、source read calls/bytes、P50/P95/P99、峰值RSS和oracle；相对共享memory source，峰值RSS至少再下降20%，热point P95回退不超过3%，full scan P95回退不超过10%。
6. 原生Linux x86-64/ARM64质量、审计与双向backup消费全部成功；两架构使用同一format/source契约。

## 影响

file backend把稳定encoded bytes从heap移到内核文件缓存，随机cache miss增加一次bounded allocation与positioned read。启动仍会读取并深验全部活动bytes，但heap峰值受单group、directory和decoded scratch限制；冷启动I/O量不会被隐藏。若目标介质point SLA不能接受该miss成本，应调整decoded cache或验证prefetch backend，而不是恢复全库无界heap加载。

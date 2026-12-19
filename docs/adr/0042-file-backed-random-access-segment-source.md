# ADR-0042：文件后端的随机访问 Segment Source

状态：Implemented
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

内存backend封装`Arc<[u8]>`；`storage-local`的Linux file backend持有只读`File`并使用标准库positioned read，同一handle在Manifest checksum、格式open及后续查询间复用。x86-64/ARM64走相同实现。非Linux目标没有静默的低质量fallback；在正式支持前编译期明确拒绝或由另一经过门禁的backend实现。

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

Run outer header/footer同样由source分块校验；inner继续由Columnar parser深验。Manifest先在同一打开句柄上绑定regular-file与size，Columnar深验顺带按物理顺序生成整文件BLAKE3/CRC并和Manifest对拍，使Base只读一遍；Run outer校验顺带生成整Run的Manifest摘要，再以同一source深验inner，共读两遍。这样既避免`fs::read`及“校验一个path、再打开另一个inode”的切换，也避免独立Manifest checksum pass。legacy JSON小文件仍受原有总上限并使用显式verified read迁移。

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
5. `${PERSISTENT_DIR}` 100k/1m报告open、point、scan、source read calls/bytes、P50/P95/P99、峰值RSS和oracle；相对共享memory source，峰值RSS至少再下降20%，热point P95回退不超过3%，full scan P95回退不超过10%。
6. 原生Linux x86-64/ARM64质量、审计与双向backup消费全部成功；两架构使用同一format/source契约。

## 影响

file backend把稳定encoded bytes从heap移到内核文件缓存，随机cache miss增加一次bounded allocation与positioned read。启动仍会读取并深验全部活动bytes，但heap峰值受单group、directory和decoded scratch限制；冷启动I/O量不会被隐藏。若目标介质point SLA不能接受该miss成本，应调整decoded cache或验证prefetch backend，而不是恢复全库无界heap加载。

## 实现与本地证据

提交 `c2bf259` 增加object-safe `ByteSource`、memory source、Linux positioned file source、borrowed/owned `SourceBytes`、checked `u64` region、source驱动单次group decode、`max_row_group_bytes`、Base/Run同句柄绑定、校验融合及维护/Engine/benchmark指标。测试覆盖短读、EOF/overflow、超大group预分配拒绝、并发positioned read、symlink、size/digest/CRC、path replace、打开句柄pin和截断；Run strong-count证明outer/inner共享source。完整本地 `scripts/verify.sh` 已通过fmt、strict Clippy、全workspace测试、locked production build、架构规则和HTTP E2E；最大Rust文件为2,766行。

同一 `${PERSISTENT_DIR}` production 1m workload先否决默认4,096-row group：峰值虽降至52,608 KiB，但Run/Base point P95为167/172 µs，超过3%门禁。随后对512/1,024/2,048做相邻样本：512有最低point但publish与syscall成本最高，1,024居中，2,048同时取得48.275k/s publish、Run/Base P95 85/88 µs、scan P95 348/345 ms与16,680 KiB峰值，因此成为默认。校验融合后的两次复跑结果如下：

| 指标 | 样本1 | 样本2 |
|---|---:|---:|
| publish | 40.093k/s | 41.689k/s |
| Run point P95 | 92 µs | 92 µs |
| Base point P95 | 91 µs | 90 µs |
| Run scan P95 | 350.261 ms | 348.250 ms |
| Base scan P95 | 344.872 ms | 345.021 ms |
| checkpoint | 2.371 s | 2.372 s |
| Base reopen | 187.865 ms | 187.790 ms |
| peak RSS | 17,112 KiB | 16,800 KiB |

两次Base open source bytes都精确为175,206,958，等于四个活动Base文件总长，证明Manifest与格式深验融合为一遍；source errors均为0。相对共享memory region相邻样本492,536 KiB，峰值下降约96.5%；相对其Run/Base point P95 100/98 µs没有回退；相对数据库级cache基线scan 332.935/330.196 ms，第二次约回退4.60%/4.49%，低于10%。文件大小因默认group从4,096调至2,048而由175,158,402增至175,206,958 bytes（约+0.028%），物理放大仍为1.000×，两次oracle digest均为`f8f3d1ac6bf8e674731002d40f21e447d78c37ccd0606d0d3df7ca52424af621`。

这些是热OS页缓存、单线程的架构裁决样本，不是HDD/NVMe容量SLA；指定介质冷缓存、并发、30样本置信区间与原生双架构性能仍属于外部发布认证。当前结果继续否决默认mmap、direct I/O或`io_uring`。

提交 `1b4b070` 的远端 CI run `34312168465` 已在原生 Linux x86-64 与 ARM64 上分别通过 architecture、fmt、strict Clippy、全workspace测试、locked production build和HTTP checkpoint/backup/restart E2E；audit及`portable-x86-64-to-arm64`、`portable-arm64-to-x86-64`两个备份互换作业同时成功。因此本ADR的双架构格式/source契约门禁已经闭合。

# ADR-0082：HDD 分页向量冷层与范围制品合同

- 状态：Partially Implemented；软件路径与持久盘回归已落地，外部硬门禁仍开放
- 日期：2026-09-12
- 关联：ADR-0010、0029～0031、0039～0042、0063、0067～0070、0075～0081

## 实施状态

Provider-neutral range source、受设备治理的本地 positioned source、打开时全文件 BLAKE3、页内双 CRC、分页 exact provider、分级 tenant 目录、Raw/LZ4/Zstandard、查询内存预准入、流式 producer/publisher、Engine generation 生命周期和 HTTP E2E 已实现。目录 direct root 超过固定 4 MiB target 时，canonical writer 自动切换为兼容 reader 支持的 minor-1 top→branch→leaf；常驻 top 与 leaf 总数解耦，查询最多增加一个有界 branch 层。data writer使用minor-1可变页头，以原始UTF-8首末ResourceID、各自摘要和整页头CRC绑定完整page key fence，reader保持minor-0真实fixture兼容。单租户扫描使用受查询内存计费的 256 KiB～4 MiB 顺序 extent 窗口；窗口不跨 tenant range，仍以单页为 CRC、解压和错误原子边界。Engine 还从权威 Claim 版本区间生成 `prior_vector_presence` 前置条件，使磁盘 base 的新增、替换和删除精确更新基数而不做全租户回表；缺失提示在修改水位或 overlay 前失败。Provider 共享的原子指标已覆盖目录层、实际 data extent、读取/成功验证页、encoded/decoded/checksum 字节、codec 页型、tenant/overlay 扫描和预算/deadline 中止，并通过 Engine metrics 输出跨 generation 的单调快照。

[分页向量 HDD 验证记录](../PAGED_VECTOR_HDD_VERIFICATION.md)保存 100k×64 的优化前、中间、coalesced及完整fence production 报告。最终虚拟持久盘回归将 Raw source calls 从每次 219 降到 29，且可变页头不增加source call；新增逻辑字节等于实际fence bytes。旧格式曾由原生x86-64/ARM64 CI覆盖workspace、codec、portable/auto CRC和分页generation HTTP E2E；当前minor-1格式仍需新的原生ARM64结果，且GitHub账户计费限制使新提交的原生任务未启动。当前本地性能报告只有x86-64 warm cache，不能替代原生ARM64性能或物理HDD验收。

尚未关闭：权威输入的外部归并构建、tenant内点查页路由、超内存/偏斜维度矩阵、1/4/16 并发与 query+rebuild/backup、受审计 cold cache、物理 HDD、长稳和当前格式的双架构报告。未完成项保持硬门禁，不用扩大内存、隐式 eager fallback 或无证据启用异步/Direct I/O规避。

## 背景与问题

现有持久 ANN generation 在打开时把每个 artifact file 完整读入 `Vec<u8>`，再把精确向量表和候选图完整解码为堆对象。该实现适合作为热层和小数据集的低延迟路径，却有三个不能靠调大配额解决的边界：artifact 大于可用内存时无法打开；精确 rerank 向量与原始 artifact 同时存在会产生明显解码放大；查询无法利用 HDD 上按租户连续的大块读取。现有 build 输出同样固定为 `BTreeMap<String, Vec<u8>>`，会在发布前物化整份制品。

HDD 需要减少 seek、控制并发和放大，而不是照搬面向低延迟固态介质的随机图遍历。冷层首先应按租户/分区缩小搜索域，再以连续 extent 扫描紧凑编码，维护有界 top-k；高频数据仍可由独立热层算法承载。两层都必须服从同一个 Provider SPI、水位、权威复核和资源预算，不能在 Engine 写死算法分支。

此外，CRC、压缩、SIMD、异步 I/O 和 Direct I/O 都是实现选项而非功能标签。只有在 x86-64、ARM64 和目标持久介质上保持同一 canonical format、错误语义和结果 oracle，并达到 ADR-0031 的端到端收益门槛后才能成为 `auto` 默认。

## 决策

### 1. Provider-neutral 范围制品 SPI

`index-api` 增加只读、对象安全的范围 source 和 snapshot：

~~~rust
pub trait ArtifactByteSource: Debug + Send + Sync {
    fn len(&self) -> u64;
    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()>;
    fn backend_name(&self) -> &'static str;
    fn usage(&self) -> ArtifactSourceUsage;
}

pub struct ArtifactRangeSnapshot {
    pub manifest: ArtifactManifest,
    pub files: BTreeMap<String, ArtifactRangeFile>,
}
~~~

每个 `ArtifactRangeFile` 同时携带 manifest 中的 byte length、强摘要和 `Arc<dyn ArtifactByteSource>`。snapshot clone 只共享 source、generation pin 与一次内存 charge。source 长度在打开后固定，所有 offset/length 加法检查 overflow，越界在发起 I/O 前拒绝；短读、文件替换、截断和设备 governor 失败使用稳定错误码失败关闭。

`ArtifactStore` 增加 `open_range`，默认实现返回明确的 capability error，保持外部实现源码兼容。`IndexProvider::artifact_open_mode()` 默认 `Eager`；只有声明 `VerifiedRange` 的 Provider 才由 runtime/Engine 走 `open_range_memory` 与 `open_range`。不得先试调用再按错误猜测 capability，也不得在范围打开失败后静默退回整文件加载。

本地 store 打开范围 snapshot 时先验证 MANIFEST identity、文件集合、类型和长度，再用 128 KiB 有界缓冲顺序计算每个 payload 的强摘要。这样首次打开的内存与最大文件大小无关，且不会把仅有页 CRC 的文件误当成已经通过强完整性验证。打开后的每次页读取仍验证页 CRC，以检测打开后的介质变化。全文件验证是可观测的 `open_verify_bytes`，未来只有引入 manifest 绑定的强 Merkle page proof 后才能省略；不能只凭文件名、mtime 或普通 CRC 跳过。

本地 source 使用受 `DeviceIoGovernor` 管理的 positioned read，并持有已打开的 regular-file handle。首次全文件验证走顺序、低 queue-depth 读取；交互查询按 workload class 计费。generation 进入隔离或回收命名空间后，已取得的文件 handle 继续服务既有 lease，最后 owner 释放后才允许物理清理。

### 2. 流式 artifact 生产合同

范围读取不能被 build 端的整文件 `Vec` 抵消。`IndexBuildOutput` 后续增加可消费的 `ArtifactBuildSet`，其中每个文件是以下两种之一：

- 已在内存中的 bounded bytes，供现有小制品 Provider 使用；
- 实现 `ArtifactFileProducer` 的单次流式 producer，向 store 提供的 governed writer 按顺序写入。

producer 必须预先声明最大输出 bytes、working/retained memory 上界和 deterministic format identity。store 在写入过程中同时计算 byte count、BLAKE3 与 CRC 统计，完成 file sync 后才把实际 length/digest 写入 manifest。超出声明、short write、producer 重入或第二次消费均失败关闭并隔离临时目录。Provider 不接触最终路径，不自行 rename/fsync，也不能借临时文件绕过设备、容量和 publication governor。

`GovernedBuildOutput` 在 publish 完成前持有 producer 及其内存 reservation；共享 `Arc` 数据只计一次，由 build output 报告 ownership graph charge。发布顺序仍为写完并同步所有 payload、同步临时目录、不可变 rename、同步 generations 目录。旧 `Vec` 发布 API 保留兼容适配层，但生产冷层必须使用 streaming producer。第一版 producer 可从已排序输入顺序编码；当权威 state 仍不能流式提供输入时，外部归并排序使用同一父内存池、受管临时空间和固定 fan-in，不能回退为全量复制。

### 3. 可扩展的冷热向量架构

新增独立 `index-vector-paged` Provider，稳定 ID 为 `builtin.vector.paged-exact`。它直接实现通用 `IndexProvider`，不依赖现有热图算法。`claim-vector` 可选择热层或分页精确 Provider；Engine 只按 registry capability、artifact open mode 和 descriptor 分派。

冷层是 exact oracle 和 HDD 基线：

1. 按 `(tenant_digest, tenant_bytes, resource_id)` 排序；
2. tenant 的向量页物理连续，查询只读取该 tenant 的目录叶和数据范围；
3. 每页批量解码并以有界最大堆维护 top-k；
4. base 命中与内存 overlay 按 resource ID 合并，overlay 的替换/删除遮蔽旧 base；
5. score、稳定并列顺序、水位、候选预算和权威复核语义与现有向量查询一致。

Provider 的候选策略仍是可扩展 SPI。后续可在相同页文件上增加小型路由层、量化 code scan 或热点缓存，但候选层只能产生待复核 ordinal，不能改变原始向量、租户边界或 canonical score。任何近似策略必须保存 raw vector 做最终 exact rerank，并通过 recall、错误放大和跨架构差分门禁；`paged-exact` 永远保留作为正确性 oracle。

### 4. canonical 两级目录与数据页格式

正式格式全部显式 little-endian，不写入 native struct、`usize`、padding 或平台 endian。文件分为：

- `vector.meta.json`：descriptor binding、format、metric、dimension、page policy、codec policy、计数与构建验证；
- `vector.directory.bin`：固定 header、稀疏 root entries、64 KiB 左右的 tenant leaf pages；
- `vector.data.bin`：按 tenant 连续排列的 vector data pages。

root entry 保存叶页首个 tenant digest、leaf offset/length、entry count 和 CRC。leaf entry 保存完整 tenant digest 与 tenant bytes、data start/end、page count、record count；相同 digest 的 entry 按原始 tenant bytes 排序并允许跨相邻叶继续查找，不能把摘要当成无碰撞 identity。打开时只读取并校验固定 header 与 root；tenant 查询二分 root 后最多读取命中叶及具有相同边界 digest 的相邻叶。root 大于配置上限时增加同格式上一级，不允许无界常驻。

data page 的固定 header 至少绑定：magic、major/minor、header bytes、codec ID/version、decoded/encoded length、record count、encoded CRC、decoded CRC、tenant digest、first/last resource key 和下页 offset。payload 逐项存储 bounded resource ID、source commit 和 `dimension` 个 canonical IEEE-754 `f32` bits。decoder 先验证 header、长度、扩张率、页/记录上限和物理连续性，再预留并读取 payload；每个分配都发生在相应 shape 校验之后。NaN、Inf、零范数 cosine、重复 key、逆序 key、tenant mismatch、commit 越过 watermark、尾随 bytes 和非 canonical 编码全部拒绝。

默认 decoded page target 为 256 KiB，合法范围 16 KiB～4 MiB；超大单向量可独占一页但仍受 4 MiB hard limit约束。连续页不为了 4 KiB 对齐填充无效空间；HDD 依靠大页和顺序 readahead，Direct I/O 未启用时不施加其 alignment 成本。目录页固定在 64 KiB 量级，root 与 data page 分开，避免一次 tenant seek 读取冷 vector payload。

#### 4.1 超大 tenant 目录分级格式细化

目录 `major=1, minor=0` 保持现有 direct root→leaf 格式和 byte-for-byte reader 兼容。writer 仅在 direct root 超过 4 MiB resident target 时选择 `minor=1` 的 top→branch→leaf 三级格式；格式选择只由 canonical leaf plans 和固定阈值决定，不依赖主机内存、CPU 或文件系统。header 的 `root_count/root_bytes` 在 minor 1 表示常驻 top route，`leaf_count` 仍表示权威 leaf 总数，`leaf_offset` 表示全部 branch pages 之后的首个 leaf。top 和 branch route entry 共用固定 88-byte little-endian shape。

每个 branch page 不超过配置的 directory leaf bytes，包含固定 96-byte header、连续 leaf route entries、entry payload CRC 和 header CRC；top entry 绑定 branch 的 first/last digest、offset/length、entry count 和整页 CRC。branch pages 与 leaf pages 各自在文件中连续排列，top 的 child ranges 必须无缝覆盖 branch 区，branch entry count 总和必须等于 header leaf count；header 还用 `leaf_offset = header + top bytes + branch_count×96 + leaf_count×88` 的 checked identity 拒绝空洞、重叠和低报。单次 tenant lookup 先二分常驻 top，只读取 digest range 相交的有限 branch，再二分 branch route 并读取有限 leaf；digest collision 最多跨 16 个 branch 和 16 个 leaf，超限按 corruption 失败。

I/O budget 分两次预准入：读取任何 branch 前原子消费全部候选 branch bytes；branch 全部验证并得到 leaf route 后，在读取任何 leaf 前原子消费全部候选 leaf bytes。两次均发生在 data range I/O 之前，因此预算失败不会返回部分候选或触碰 vector data。query memory 继续一次性覆盖一个 branch、一个 leaf、collision route 集及已有 scan scratch；top retained estimate 在 Provider open 前按 header root count 准入。目录指标把 branch 与 leaf 都计入 directory calls/bytes/checksum work，data source 指标不混入目录层级。

minor 1 已通过：阈值前后 canonical 选择、minor 0 writer 字节不变、多 branch 首/中/尾/缺失 tenant、digest 边界和16页碰撞上限、branch整页/header/payload与leaf CRC、offset/count/coverage伪造、branch/leaf 两阶段预算、打开常驻内存下降，以及 direct/hierarchical 对相同 tenant location 的差分 oracle。生产阈值4 MiB、默认64 KiB branch 下，top route 约为原 direct root 的1/743，非碰撞 lookup 从一个leaf read增加为一个branch加一个leaf read；两者均进入目录I/O指标。该软件功能门禁关闭，但其物理 HDD 大目录延迟仍属于介质性能矩阵，不能用内存 fixture 替代。

#### 4.2 完整资源键页 fence 格式

现有 data `major=1, minor=0` 及128-byte page header保持只读兼容；它只绑定首资源摘要，writer不再产生。新 writer使用data `minor=1`：96-byte data header在offset 64记录最大page-header bytes，在offset 68记录覆盖前68 bytes的CRC，其余保留字段必须为零；旧minor-0仍在offset 64读取原CRC并要求offset 68以后全零。reader由data minor选择解析合同，不能按页内容猜测或静默降级。

minor-1 page header由160-byte fixed prefix和两个原始UTF-8资源ID组成，`header_bytes = 160 + first_id_bytes + last_id_bytes`，上限为`160 + 2×4096`。fixed prefix绑定codec、flags、encoded/decoded bytes、record count、tenant digest、first/last BLAKE3 digest、next offset、encoded/decoded CRC、两个ID长度和header CRC；CRC以自身四字节为零覆盖完整prefix及两个原始ID。first/last ID必须分别通过类型解析、摘要复算和`first <= last`验证；record count为1时两者必须相同。这样摘要用于固定宽度快速拒绝，原始ID才是无碰撞身份authority。

scan先从已有顺序extent读取当前版本的最小fixed prefix，只检查`header_bytes/encoded_bytes`的checked shape；随后以一次逻辑slice取得完整header+encoded payload，再做header CRC、原始fence、页CRC、解压和记录解析。解析器必须把payload实际首末ID与header原始fence逐字节比较，同时保持跨页严格递增；任一不一致使整个查询失败，不返回部分top-k。extent reader不得因可变header增加source call或跨tenant读取，query scratch增加的最坏8 KiB fence容量必须在首个目录/data I/O前准入。

minor-1正确性门禁包括：minor-0真实fixture读取、单记录/多记录/多页、最大ID、first/last长度差、header/摘要/原始键/next-offset伪造、页内和跨页乱序、encoded/decoded CRC、Raw/LZ4/Zstandard canonical top-k差分，以及x86-64/ARM64 golden bytes。性能门禁比较相同tenant与codec的minor-0/1 source calls、bytes、CPU和P95/P99；header扩展不得增加source call，logical byte放大必须等于实际fence bytes。完整fence落地后，点查页路由仍需独立的tenant page-route层，不得谎称顺序exact scan已经具备点查性能。

revision `3505749` 的持久盘回归记录在 `docs/performance-reports/2026-09-12-paged-vector-hdd-key-fence.json`：ext文件系统、100,000文档×64维、六组Raw/LZ4/Zstandard可压缩与不可压缩数据、每组30次open和warm exact scan，源码基线无实现脏改动，CRC runtime选择x86 PCLMULQDQ。相对紧邻的minor-0 coalesced基线，每组data artifact都精确增加7,630 bytes，30次查询的source call分别保持870/60/60/870/870/690不变；跨两次独立运行的query P95变化范围为-4.01%到+4.14%，不能作为因果置信区间，且不可压缩LZ4出现一次P99抖动。因此本轮关闭“无额外source call和字节增量可解释”的软件门禁，不关闭物理HDD、cold-cache、并发或原生ARM64门禁。

### 5. CRC、压缩与 CPU kernel

页格式同时记录 encoded 与 decoded CRC-32/ISO-HDLC。Raw 页要求两个值相同，只计算一次；压缩页先校验 encoded CRC，再解压并校验 decoded CRC。实现必须调用 common checksum adapter，由其在 x86-64 和 ARM64 runtime dispatch 到已经自检的硬件 backend；portable kernel 是格式 authority。CRC 不替代 manifest 的 BLAKE3 强完整性绑定。

压缩通过版本化 `PageCodecKey` 与 registry 分派。默认候选为 adaptive LZ4-fast；只有 probe 通过且压缩后至少节省 12.5% 才落压缩页，否则写 Raw。可配置 Zstandard level 1 用于离线容量优先构建，不能在交互查询隐式改变。codec 的最大输出、扩张率、session memory 和 output buffer 都在调用前准入，未知 codec 返回 incompatible-format 而不是尝试猜测。

向量距离保留 scalar canonical authority。手工 SIMD 的浮点归约会改变加法顺序，因此第一版不得直接替代公开 exact score。SIMD 只可用于量化 code 候选阶段，或在给出误差包络且最终 scalar rerank 不会漏掉候选后启用。候选 kernel 使用安全 adapter、启动一次 dispatch、x86-64/ARM64 差分测试和强制 portable 模式；未达到 ADR-0031 的 HDD E2E 10% 收益门槛时保持 experimental。CRC/压缩依赖已经提供且自检通过的硬件实现不受此限制。

### 6. 查询、内存与 I/O 治理

增加 `index_query_memory_hard_bytes` 子池，默认 256 MiB 且不得大于进程父池。每个冷层查询在第一个 page I/O 前一次性预留：最大 encoded page、最大 decoded page、decoder output、top-k heap、tenant leaf 和 overlay merge scratch；不足返回 retryable `INDEX_QUERY_MEMORY`，不读盘、不返回部分结果。codec session 继续使用共享 page-codec 池，两者都派生自同一进程父池。

查询先依据 leaf 中的 record/data counts 原子消费候选与 I/O 预算；若总预算不足，在读取第一个 data page 前失败。随后以一个 data page 为最小校验单位顺序读取，页间检查 deadline。默认同一物理设备的 HDD interactive scan queue depth 为 1；全局 `DeviceIoGovernor` 仍在 commit/recovery、interactive、maintenance 和 bulk 间加权。并发 query+rebuild 不得超过 inflight bytes、operation count 或工作类债务边界。

指标至少包含 range snapshot count/bytes、full-digest verification bytes/time、page reads/bytes、directory reads/bytes、CRC bytes/failures、raw/compressed pages、decoded bytes、query memory admissions/rejections、tenant records scanned、overlay records、deadline/budget abort、source backend 和所选 checksum/codec/kernel。查询 trace 记录逻辑候选、实际 base scan、物理 bytes 和 amplification，不能把 OS page cache hit 宣称为零 I/O。

已实现的 `paged_vector_io` 快照采用以下稳定语义：directory 计数是 tenant lookup 实际发起的 leaf range；data source 计数是合并 extent 对 source 发起并成功完成的调用和字节，不是 OS physical sector；pages read/raw/compressed 在合法页头声明的完整 encoded payload 取回后递增，pages verified 仅在页头、encoded CRC、解压、decoded CRC 和记录解析全部通过后递增；checksum bytes 包含目录叶、页头、encoded payload及压缩页 decoded payload 的实际 CRC 工作量；tenant records 仅在整个 tenant range 验证完成后提交；checksum failure、budget abort 与 deadline abort 即使查询失败也保持。计数器跨同一 Engine 内的 generation handle 共享、饱和递增，读取快照不阻塞查询。range snapshot、全文件强摘要、source backend 和 checksum kernel 继续由 artifact store、resource governor 与 page-codec/common 指标承担，避免重复且含义冲突的计数。

### 7. 增量、checkpoint 与生命周期

分页 base 不原地修改。commit 后 delta 进入受 ADR-0081 治理的 bounded overlay；达到 document/byte hard limit时切到精确 fallback并排入 shadow rebuild，行为与现有持久 Provider 一致。未来 local checkpoint 以 tenant range 为独立输出单位，只重写受影响 range，再由 manifest 原子切换；第一版 generation rebuild 仍可重写整个冷层，但必须流式且有 maintenance space admission。

打开的 range snapshot 是 generation lease 的一部分。activate/rollback/rebuild/backup/reclaim 必须覆盖范围 handle；backup 从 manifest 的原始 file set 复制并核对强摘要，不通过 Provider 重新编码。损坏页使整个 generation 本次查询失败并进入既有健康处理，不能只跳过该页返回不完整 top-k。内存或设备背压不算 corruption，不触发 quarantine。

### 8. I/O backend 决策

生产默认保持 blocking positioned read。对单租户连续页，HDD 主要收益来自布局、页大小、单队列和内核 readahead；`io_uring` 只有在共享 device governor 下实现 bounded completion/cancel/short-read 语义，并在物理 HDD 与两种架构达到端到端门槛后才能进入 `auto`。初始化 `EPERM`、`ENOSYS` 或 opcode 缺失必须安全回退。

Direct I/O 当前不启用。它需要独立对齐 allocator、文件尾、页缓存一致性、backup/recovery 和两架构验证，且可能损害目录小读和热查询。只有工作集明显超过 RAM、physical read 证据完整且 P95/吞吐收益成立时另立 ADR。

## 模块拆分

- `index-api/artifact_source.rs`：范围 source、usage、range snapshot 与 open mode；
- `index-artifact-local/range_open.rs`：manifest-bound source 构造与全文件强校验；
- `index-artifact-local/file_source.rs`：governed positioned read；
- `index-runtime/range_open.rs`：Provider range-open 内存准入与 governed handle；
- `index-vector-paged/config.rs`：规范化配置与 hard limits；
- `index-vector-paged/format/{header,directory,page}.rs`：canonical codec 与无分配 inspection；
- `index-vector-paged/build/{builder,producer}.rs`：排序输入、分页和流式 producer；
- `index-vector-paged/read/{tenant,scan,topk}.rs`：目录 seek、连续扫描和稳定 top-k；
- `index-vector-paged/memory.rs`：build/open/apply/query ownership 公式；
- `engine/indexes/registry.rs` 与 `engine/indexes/open.rs`：仅做组合根和生命周期分派。

所有生产源文件继续受 3,000 行硬门禁；目标是每个上述实现文件不超过约 1,500 行。不得把 range-open、format decoder、距离算法或 benchmark 回填到 `engine.rs`/`engine/indexes.rs`。

## 验收与非功能硬门禁

### 正确性与故障

- eager/range 外部 store 和 Provider capability contract tests；未声明 capability、缺文件、额外文件、symlink、替换、截断、增长、short read、offset overflow 和 digest mismatch 全部稳定失败；
- empty、单 tenant、多 tenant、digest collision fixture、跨叶边界、单页/多页、最大合法 vector、overlay replace/delete/noop、同分并列、预算差 1 byte和 deadline；
- Raw/LZ4/Zstandard、unknown codec、压缩炸弹、encoded/decoded CRC 损坏、header shape 低报、重复/乱序 key、非有限浮点和尾随数据；
- eager hot Provider 的旧 artifact 与行为不变，分页 Provider 的同一 fixture 在 portable/x86-64/ARM64 产生相同 bytes、digest、候选、score 和错误码；
- build/publish/reopen/catch-up/activate/rollback/rebuild/backup/restore/reclaim、进程崩溃矩阵、sanitizer、SDK/ABI 和 HTTP E2E 不回退。

### HDD、超内存与性能

测试目录必须位于记录清楚的持久文件系统，禁止使用 `/tmp`、tmpfs 或 ramfs形成介质结论。component 与 E2E 至少报告 30 个轮换样本、P50/P95/P99、95% 配对区间、wall/CPU、RSS、major/minor fault、`/proc/self/io`、source usage、device governor、filesystem/mount、logical/physical device、ROTA、scheduler、虚拟化和 cache 状态。

必须覆盖：100k/1m/大于可用查询内存的数据集；64/384/768/1536 dimensions；单大 tenant/多 tenant/Zipf；Raw/可压缩/不可压缩；warm 与有审计依据的 cold；1/4/16 并发；query-only、query+rebuild、query+backup。超内存 open 的 provider retained bytes 必须与 vector data bytes 解耦，查询峰值不超过声明 scratch，失败前不发 I/O。

相对 eager exact oracle，分页 cold open 的峰值 RSS 至少下降 80% 且能打开大于配置 artifact-load pool 的合法 generation；同 tenant 顺序扫描的物理 read amplification 不高于 1.10，directory seek 不超过设计层数；同一 HDD 上并发维护时 interactive P95 回退需受配置门槛约束。压缩或 SIMD 进入默认仍需 ADR-0031 的至少 10% 端到端收益、核心回退 P95 不超过 3%/P99 不超过 5%。共享 `ROTA=1` 虚拟盘只能关闭软件路径门禁，不能替代物理 HDD 结论。

x86-64 与 ARM64 原生 runner 都必须执行 workspace、golden format、强制 portable/auto CRC、codec、range I/O、内存拒绝和 HTTP E2E。cross compile/QEMU 只作诊断。任一原生架构或物理 HDD 证据缺失时，对应门禁保持开放并在正式文档中如实标注。

## 实施顺序

1. 单独提交本 ADR，冻结 SPI、格式、资源、失败和门禁。
2. 实现 Provider-neutral range artifact API、本地受管 source、强摘要打开和 contract/fault tests；现有 eager 路径完全不变。
3. 实现 runtime range-open 内存 ownership，并让 Engine 只按显式 open mode 分派。
4. 实现分页向量 format、exact scan oracle、overlay、内存/I/O budget 和旧热层差分测试，先使用 bounded bytes fixture。
5. 实现 streaming artifact producer/local publisher，切换冷层 build，补容量、崩溃、backup 和 reclaim 矩阵。
6. 接入 `claim-vector` 可选 Provider、健康/rebuild/metrics/CLI、HTTP E2E 与正式运维文档。
7. 在 `${PERSISTENT_DIR}` 持久盘执行 component/E2E 报告；再在受控 x86-64、ARM64 和物理 HDD runner 关闭各自门禁。
8. 仅依据报告决定 adaptive codec、量化 SIMD candidate、`io_uring` 或 Direct I/O 是否进入下一份优化 ADR。

## 后果

该设计把冷向量容量从进程内存中解耦，并把范围 I/O、制品生产、候选算法、page codec 和 CPU kernel 都放在可替换合同后。代价是首次打开需要有界但线性的强摘要扫描，exact HDD scan 的延迟随 tenant 向量量增长，流式 build 和两级目录增加了格式与故障测试面。它不会对纯 HDD 上的大规模近实时近邻查询作不可信承诺：高 QPS/超大 tenant 应通过分区、热点层或经验证的专用介质扩展；分页 exact 层提供可审计的容量基线与最终正确性 oracle。

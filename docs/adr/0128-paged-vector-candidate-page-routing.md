# ADR-0128：分页向量候选页路由、去重回读与精确重排

- 状态：Implemented（软件路径）；物理 HDD 与双原生性能认证开放
- 日期：2026-09-13
- 关联：ADR-0031、0048、0066、0082、0083、0124～0127

## 问题

分页向量冷层已经按 tenant 连续保存可校验、可压缩的数据页，并可用顺序 extent 完成全 tenant
精确 Top-k。该路径是全局精确查询的正确性基线，但不能高效执行“已有小候选集上的精确重排”：
现有 tenant 目录只给出整个 tenant 的 `data_start/data_end`，即使候选只有一个 ResourceID，也会
扫描该 tenant 的全部向量页。把全部 `ResourceID -> offset` 放入内存会破坏超内存目标；按摘要
排序会丢失 ResourceID 的全序；只相信页头摘要又不能处理碰撞。

HDD profile 要求小候选先按向量物理位置归组、去重页后读取。实现还必须保持：

- 完整 ResourceID 是身份 authority，摘要只能快速拒绝；
- 数据页仍是 CRC、codec、解压上限和错误原子边界；
- 查询在第一次 I/O 前完成候选、内存、逻辑 I/O 与 deadline 准入；
- 构建不能按总页数或总向量数形成无界内存目录；
- 原有 format 1.0 generation 可读，新 writer 不用隐式 fallback 伪造页路由；
- x86-64 与 ARM64 产生相同 canonical bytes、score 和错误语义。

全 tenant `VectorKnn` 与小候选重排是两种不同语义。前者若要求全局精确结果，仍必须访问全部
合格原向量，不能把稀疏页路由包装成安全剪枝。后者的候选集合已经由上游全文、标量、权限或
可审计候选算法限定，页路由只减少回读放大，不改变候选集合。

## 决策

### 1. Provider-neutral 查询语义

`index-api` 增加独立的 `QueryCapability::VectorRerank` 与查询：

~~~rust
IndexQuery::VectorRerank {
    tenant: TenantId,
    vector: Vec<f32>,
    candidates: Vec<ResourceId>,
    limit: usize,
    snapshot: CommitSeq,
}
~~~

查询只在显式候选内返回 exact score；空候选返回空集，`limit`、维度、有限浮点数、snapshot 和
候选数量均受 Provider 配置及 `ResourceBudget` 约束。实现先按 ResourceID 排序、去重，再应用
overlay：overlay upsert 直接精确计分，overlay tombstone 遮蔽 base；其余候选才进入 base 页路由。
返回的 `CandidateSet` 保持稳定 score 降序、ResourceID 并列升序、tenant filter provenance 与
policy generation。Provider 只有真正实现该语义才能声明 capability；`supports_pre_filter` 不能
代替可调用能力。

内存 Provider 实现同一语义作为小数据 oracle。分页 Provider 的 format 1.0 generation 不声明
`VectorRerank`，避免收到查询后退化成全 tenant 扫描；format 1.1 generation 同时声明
`VectorKnn` 与 `VectorRerank`。Catalog/Engine 按 descriptor capability 分派，不按 Provider 名称
写死格式分支。

### 2. format 1.1 与四文件制品

descriptor `format={major:1, minor:1}` 的 canonical artifact 精确包含：

- `vector.meta.json`；
- `vector.directory.bin`；
- `vector.page-route.bin`；
- `vector.data.bin`。

format 1.0 继续精确接受旧三文件集合并只支持全 tenant 精确扫描。format minor 未知时失败关闭，
不能把 1.1 的缺失 route 文件当作 1.0，也不能忽略额外文件。metadata 1.1 增加 route bytes、node
count、leaf count、height 上限和 route-entry count；这些计数与 tenant 目录、route header、data
page count及 Manifest 文件长度交叉验证。Manifest 的 BLAKE3 是 generation 强绑定；以下 CRC 用于
页级故障定位和打开后介质变化检测，不能互相替代。

`vector.directory.bin` 增加新内部 minor，tenant entry 在现有 data locator 后追加：

~~~text
route_root_offset: u64
route_root_bytes:  u32
route_height:      u16
route_leaf_count:  u32
route_entry_count: u32
~~~

空 tenant 不产生 entry。所有 offset/length 是 little-endian、checked `u64`，且必须落在 route 文件
声明的同 tenant 连续范围；相邻 tenant route range 无缝、互不重叠。旧目录 minor 的 entry shape
保持只读兼容，但不能和 descriptor 1.1 混用。

### 3. tenant-local 不可变 fence B+tree

`vector.page-route.bin` 是顺序构建、按 tenant 分段的不可变 B+tree。每个节点不超过配置的 route
page limit（默认与 64 KiB tenant directory page 相同），包含固定 header、前缀压缩的完整 UTF-8
ResourceID payload、restart table、payload CRC 和覆盖 header 的 CRC。节点不使用 native struct、
`usize` 或平台 endian。每个节点绑定 tenant digest、level、entry count、first/last 完整键、next
leaf offset和文件范围；原始键经类型解析并复算摘要，节点内及兄弟节点间严格递增。当前 canonical
postorder writer 将 `next_leaf_offset` 固定为 0，查询不依赖兄弟链；该字段只为后续新 minor 的顺序
叶遍历预留，不能被 reader 猜测补全。

叶项一一对应数据页：

~~~text
first_resource, last_resource,
data_offset: u64, data_bytes: u32,
record_count: u32,
data_header_crc32: u32
~~~

内部项保存 child 的 first/last 完整键、child offset/bytes、level、entry count和child CRC。搜索使用
`first <= id <= last`，摘要不参与排序；键范围必须无空洞、无重叠，child 物理 locator 必须单调且
互不重叠。postorder 布局会在同层 child 之间穿插更低层节点，因此不要求 child locator 字节相邻。
最大 ResourceID、共享长前缀
与恶意摘要碰撞都由完整键保持正确。prefix compression 每固定 restart interval（起点 16）保存
完整键，节点内二分先定位 restart，再有界顺序重建；配置和格式固定 restart 规则，避免依赖主机。

树按确定性 postorder 流式构建，直到每 tenant 只剩一个 root；writer 每层至多保留一个未完成节点，
完成的 child 立即落盘并向父层进位。高度有硬上限（起点 8），单节点放不下一个最大合法 entry 时
在构建前拒绝。route 节点默认 Raw，因为它体积小且处于随机点查关键路径；键
prefix compression 是格式内编码，不调用通用 payload codec。以后若增加 route codec，必须用新的
minor 与 `PageCodecKey`，并证明减少的 HDD bytes 足以抵偿解压 CPU 和额外 scratch。

### 4. 有界、流式、可复现构建

数据页 writer 在关闭每一页时发出 `PageFence`：tenant、完整 first/last ResourceID、data offset/span、
record count及header CRC。该回调属于格式 writer 的复用接口，不依赖 buffered/external builder。

buffered builder 可以在其已经受准入的 record map 上两遍编码，但 route builder 每层只保留一个
未完成节点。external builder 的 layout pass 对冻结 final run 做确定性 data/route dry-run，将 routed
directory leaves、data/route summary、完整制品 digest 与 tenant locator digest 写入带 CRC 的 bounded
layout proof；它不把全部 `PageFence` 收集为 `Vec`。最终 data 与 route emitter 各自重放同一冻结
final run，逐项复核 bytes、计数、data digest、route node digest 与两类 locator digest；directory
emitter只接受已经校验的 routed leaves。该方式多付出受控的顺序 CPU pass，换取无界 fence scratch
和最终 emitter 间隐式共享状态的消除。不得在最终发布目录之外另开不受治理的临时文件。

冻结 `ExternalBuildPlan` 对 format 1.1 将最终文件数精确设为 4，并分别计入：最坏 data bytes、route
entry/node/header bytes、扩展 tenant directory bytes和metadata；scratch 计入 routed directory leaf、
layout proof footer及逐层route构建的最坏同时存活层；memory计入data page、route node、restart、
codec session和emitter reader。format 1.0 的兼容 external builder 仍精确计划三个文件。所有最坏
界按 Raw、最大合法键和最小页装载估计，实际压缩不能用来缩小容量准入。

空制品仍产生四个合法空文件；任一 emitter 超界、计数/digest 不一致、短写、sync/publish 故障都
隔离整个 generation。backup、restore、quarantine、generation pin与回收沿用通用 artifact 集合，
测试不得假定固定三文件。

### 5. 查询页归组与 I/O 合并

分页重排按以下固定阶段执行：

1. 校验 query 并对候选排序去重；消费候选预算，预留 query-local route/data/top-k scratch；
2. 查询 tenant 目录，得到 data 与 route locator；在触碰 route/data 前消费最坏 route traversal
   bytes和deadline；
3. 对候选进行 batched B+tree traversal。同一 query 只让一个 node payload 存活，以已访问 locator
   集合阻止重复读取及环路；每个 route node至多读取和校验一次；
4. 将命中映射为 data page locator，按 `(offset, span)` 排序去重；只合并物理相邻且不超过交互
   extent上限的页，不能跨 tenant 或未验证页边界；
5. 每个数据页先校验 header、tenant、完整 fence、encoded CRC，再按 codec/膨胀上限解压并校验
   decoded CRC；解析全页顺序和首末身份，只为命中候选计分；
6. 合并 overlay，形成稳定 exact Top-k。任一 corruption/budget/deadline错误使整个查询失败，不
   返回部分结果。

预算中的 logical I/O 先以候选数、最大树高、最大route node及最大data page计算保守上界，并在第一次
route I/O 前完成无副作用预检；实际每次route/data读取再按真实bytes扣减。若真实读取将超过预算即
在该次I/O前失败，不能追加透支。指标分开记录 route node calls/bytes/verified、candidate
input/unique/found/missing、distinct pages、coalesced extents、data bytes、CRC/codec work
和 amplification；source/backend/governor/leaf block 五层账本继续分离。

### 6. CRC、压缩、SIMD 与 I/O backend

所有 route/data CRC 都调用 `cognivium-common::checksum` 的 IEEE CRC-32/ISO-HDLC adapter。portable
kernel 是格式 authority；x86-64 PCLMULQDQ 与 little-endian ARM64 CRC extension 只在启动自检后
runtime dispatch。Raw data页只计算一次相同的 encoded/decoded CRC；压缩页先验 encoded CRC，
解压后再验 decoded CRC。LZ4-fast与Zstandard level 1继续由版本化 PageCodec registry、输出上界、
共享 session预算和adaptive probe管理，不在 page-route 中复制算法。

公开 exact score继续以 scalar canonical加法顺序为 authority。可选 SIMD kernel必须满足以下之一：

- bit-for-bit 等价于 canonical score；或
- 只做不会漏掉候选的安全预计算，最终排名全部由 canonical scalar rerank决定。

任何改变浮点归约顺序且没有安全误差界的实现不得成为 `auto`。CRC硬件加速与codec已有各自门禁，
不因本 ADR 重复实现 intrinsic。`pread` 仍是默认 positioned backend；route batching形成了未来
`io_uring`/Direct I/O 可使用的显式 range batch，但后端只有通过ADR-0124的独占物理HDD、queue
depth 1/2/4、P95/P99、资源守恒和双原生门禁后才可注册，不能因接口存在自动启用。

## 兼容、故障与安全边界

- format 1.0 reader保持 golden fixture；1.0 writer停止作为新 generation默认，但迁移采用shadow
  build、verify、Manifest CAS，不原地改写。
- 1.1 route locator必须与data page header的完整fence、span、record count和header CRC逐项一致；
  route只能缩小读取，不能授权身份或绕过当前ACL权威复核。
- header/payload CRC、restart offset、child range、height、循环/重复child、tenant交叉、页重叠、
  尾随bytes、未知codec/minor均失败关闭。
- 每次分配前校验encoded/decoded/node/string/count上限；候选与query-local cache受父内存池控制。
- 恢复和scrub必须能遍历全route树并与data页一一对应；抽样验证不足以发布新generation。

## 实施状态与尚未关闭的门禁

- 已实现：provider-neutral capability/query、内存 oracle、format 1.0 只读兼容、format 1.1 四文件
  buffered/external canonical 构建、bounded postorder route writer、冻结 layout proof、候选去重、
  overlay 语义、批量树遍历、相邻页 extent 合并、逐页 CRC/codec/fence 校验、预算零 I/O 拒绝及指标。
- 已实现的软件测试：buffered/external 四文件逐字节一致、空制品、长键、多层树、route/data 篡改、
  exact 重排差分、相邻页单 extent、Engine build/open/query/reopen 与 strict Clippy。
- 尚未关闭：恢复/scrub 的全树逐页一一对应验证、publication/backup/故障矩阵的专门 route 覆盖，
  以及独占物理 HDD 和原生 x86-64/ARM64 性能认证。未关闭项保持发布硬门禁，不得由交叉编译、
  tmpfs、共享虚拟盘或 warm cache 报告替代。

## 实施顺序

1. 先实现并测试 `PageFence`、canonical route node codec和纯内存B+tree oracle；不接生产查询。
2. 接入data writer回调及buffered四文件producer，完成1.0读取兼容与1.1 corruption矩阵。
3. 扩展external layout proof、冻结plan、四文件发布及backup/restart故障矩阵。
4. 增加Provider-neutral `VectorRerank`、内存oracle、分页batched traversal、overlay与Engine调用链。
5. 完成持久卷软件A/B，再在独占物理HDD做cold/warm/mixed、1/4/16并发及query+rebuild/backup；
   原生x86-64/ARM64均通过后才关闭发布门禁。

每一步保持单文件不超过3,000行；route格式、构建、查询、指标和测试分别成模块，不继续扩大
`lib.rs`或`data.rs`。

## 验收门禁

1. 与内存oracle差分覆盖空/重复/缺失候选、overlay新增/替换/删除、所有limit/snapshot和两metric。
2. 最大/长公共前缀ResourceID、多层树、tenant边界及每个CRC/offset/count/fence/restart伪造均失败。
3. 相同输入的buffered/external canonical四文件逐字节一致；超内存build的峰值在冻结计划内。
4. 重排只读去重后的页；指标证明每个route node/data page每query至多验证一次，预算失败零data I/O。
5. Raw/LZ4/Zstandard结果bit-for-bit一致，portable/auto CRC及强制架构kernel与golden一致。
6. publication、restart、backup/restore、quarantine、旧generation pin、磁盘满和进程故障矩阵通过。
7. workspace all-features、strict Clippy、正式文档、架构、production E2E及3,000行门禁通过。
8. 性能报告必须位于持久非tmpfs目录并记录文件系统、mount到leaf拓扑、设备型号/ROTA、cache协议、
   process/source/backend/governor/leaf统计。Virtual Disk或零物理读取只能记软件回归。
9. 物理HDD 30对中，在相同候选/codec/cache/结果下报告候选数、distinct page、logical/physical bytes、
   wall/CPU/P95/P99；route相对全tenant扫描须达到预设E2E收益且不恶化混合前台尾延迟。
10. 当前format在原生x86-64和ARM64完成build/open/query/corruption/E2E与性能；交叉编译不能替代原生。

## 不采用

- 不建立全量常驻 `ResourceID -> offset` 哈希；
- 不把摘要当作有序或无碰撞身份；
- 不让format 1.0重排静默退化成全tenant扫描；
- 不把页路由称为全局exact KNN安全剪枝；
- 不为少一次CRC、关闭decoded校验或提高压缩等级制造基准收益；
- 不在`/tmp`、tmpfs、共享Virtual Disk或warm page cache上宣称物理HDD性能；
- 不因x86-64单机结果默认启用SIMD、`io_uring`或Direct I/O。

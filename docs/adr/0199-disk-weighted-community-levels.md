# ADR-0199：磁盘可扩展加权社区层级与 Leiden refinement

- 状态：Accepted（实现进行中）
- 日期：2026-09-16
- 关联：ADR-0190、0191、0196、0198

## 问题

Louvain 的 local-moving 需要加权无向邻接，层级 aggregation 又会产生新的加权超点图。最终
`topology.bin` 是保留 Claim 多重边的无权 CSR/CSC，不能把临时社区权重偷偷写入该格式。把全图转成常驻
`BTreeMap` 只能服务小图 oracle，不是 HDD 生产路径。Leiden 还必须在原始顶点图上验证社区内连通性，
不能仅重命名 Louvain 输出。

## 边界

新增内部 object-safe `WeightedLevelAccess` SPI，算法只依赖：

- `vertex_count()` 与流式 `scan(range, visitor, budget)`；
- 稀疏 `scan_vertices(sorted_ordinals, visitor, budget)`，用于按稳定伪随机顺序分批 local-moving；
- 每条记录为 `(source:u32, destination:u32, weight:u64)`，source/destination 有序，weight 非零；
- 明确的 decoded records/bytes、checked pages、backend reads/bytes 预算与收据。

权重使用 `u64` 保存原始边重数，避免多层聚合的浮点次序漂移；candidate score 只在固定 ordinal
顺序中把已校验的权重转为 `f64`。原始图 adapter 把每条非自环有向 Claim 边向两个端点各贡献 1，自环
对本顶点贡献 2；多重边不去重。

SPI 不暴露文件、codec 或 I/O backend。level-0 adapter 使用 `GraphAccess` 的 outgoing/incoming 顺扫与稀疏批读；
level-N adapter 读取下述临时 weighted run。因此算法核可替换存储实现，不复制 CRC、压缩或硬件探测。

## weighted level run

每层临时图属于 generation workspace，失败或取消可整体回收，不进入最终六文件。逻辑文件包含：

1. 按 `(source,destination)` 排序的加权页；
2. 末尾 root 中的 source fence、page offset/span、record/weight 总数与 continuation；
3. 外层 v2 envelope、页 codec ID/version、encoded/decoded CRC-32/ISO-HDLC、root/content BLAKE3。

页和 extent 参数继承图 v2 配置。Raw/LZ4/Zstandard 使用共享 `PageCodecRuntime` session；CRC 使用全局
checksum adapter 的 runtime dispatch 和 portable 自检，不增加私有 CRC 表或 intrinsic。当前不启用 `io_uring`、Direct I/O
或 mmap；只能在物理 HDD cold/warm 配对测试证明 P95/P99 收益且预算、取消、错误与持久语义不变后，
以可替换 backend 引入。

### 规范字节布局

临时文件使用 v2 envelope 的独立 `WeightedLevel` kind，不与最终六文件混用。data page decoded payload 由
64-byte header 和连续 16-byte record 构成；record 固定为 little-endian
`source:u32, destination:u32, weight:u64`。header 固定 magic/version/header bytes、continuation flags、
record count、first/last source、first record ordinal 与 page weight sum；其余字节必须为零。页内及跨页 key
严格递增且唯一，weight 必须非零，ordinal 必须连续。只有相邻页边界 source 相等时才允许
`continues_to_next/continues_from_previous` 同时为真。

root header 固定 64 bytes，记录 `vertices:u32, route_count:u32, records:u64, total_weight:u64`；随后每个
48-byte route 保存 continuation flags、first/last source、page id、物理 offset/span、record count、first record
ordinal 与 page weight sum。route 必须完整、连续地证明所有 data page，root decoded bytes 在读取前受配置硬上限
约束。空图仍产生显式 root，但没有 data page。

writer 通过可重开 factory 执行 plan/emit 两遍；两遍的 file layout、root digest、page chain 与 content digest
必须相同，否则发布失败。reader 打开时先绑定完整 `FileSpec`，随后校验 envelope/footer；root route、routed data
page、decoded/encoded CRC、codec bound、continuation、record ordinal、总记录数和总权重任一不一致均 fail-closed。
稀疏读取先对请求 ordinal 去重并按 route 排序，使相邻物理页由 extent reader 合并为 HDD 顺序读；回调仍按
请求 source 过滤，不得把未请求边暴露给算法。

## local-moving

每层首先顺扫一次计算 `degree:u64[]`、`total_weight:u64` 和完整性摘要，再初始化
`community:u32[]` 与 `community_total:u64[]`。每个 pass 使用规范 splitmix64 `(seed,level,pass)` 无放回顺序。
顶点顺序被分成有上限的 batch；每批 ordinal 排序后经 `scan_vertices` 合并页读，然后恢复伪随机顺序消费。
候选社区权重使用有序、受限的 `(community,weight)` 工作区；打平相同分数时选最小社区 ordinal。一个顶点的
community total 先减后加，与 oracle 相同，不做改变结果的并行归约。

`degree/community/community_total/original_to_level/order` 全部在读图前计算 capacity 上界并准入。每批邻接与
候选工作区计入峰值；任意 weight 加法、整数转换、分数或预算溢出都 fail-closed。
为保持与 `f64` oracle 的整数精确转换，任一 degree 或 total weight 超过 `2^53` 时在 local-moving 前拒绝；
不允许以静默舍入换取继续执行。

## aggregation

一层 partition 稳定规范为稠密 community ordinal 后，顺扫当前 weighted level，将每条记录映射为
`(partition[source], partition[destination], weight)`，写入受 `run_memory_bytes` 限制的初始 run。固定 fan-in 外排归并按键
合并，以 checked `u64` 累加权重，边读边生成下一 weighted level 页；禁止将所有聚合边放入内存 map。

每轮发布下一层前必须证明：记录严格有序且唯一；weight sum 与上层一致；source/destination
均在新顶点 fence 内；root route 完整覆盖所有数据页。旧 level 在新 level 完整回读后才回收。
原始顶点到当前层的映射按 partition 每层更新，最终以原始社区最小 ordinal 作为稳定 membership。

## Leiden refinement

Leiden 先执行与 Louvain 相同的层级 partition，随后回到原始 `GraphAccess`。按原始 ordinal 扫描尚未访问的
顶点，仅跟随与当前 partition 相同的 outgoing/incoming 邻居；frontier 使用 ADR-0198 的排序稀疏批读，
保留无向集合语义。每个连通子集以其最小原始 ordinal 标记，再规范化 membership。refinement 返回的每个
社区必须通过独立连通性复核，迭代数是 Louvain levels + 1。

## 门禁

- 与内存 oracle 对拍自环、多重边、孤点、断开图、tie、单/多层聚合、无移动和最大 pass/level。
- 人工构造 Louvain 社区内断开的图，证明 Leiden 拆分且每个输出社区连通。
- run/page/root/CRC/digest/codec/continuation 每层损坏注入，以及聚合发布前各边界 Error/Panic 故障。
- scratch、run、fan-in、passes、decoded bytes/records、I/O 和 iterations 的精确上界少 1 都在结果流打开前失败。
- `${PERSISTENT_DIR}` 持久介质上的多层 cold/warm 报告；虚拟 `ROTA=1` 只做回归，物理 HDD 认证独立保持。
- x86_64/ARM64 portable/auto CRC、Raw/LZ4/Zstandard、格式交换、oracle 与 E2E 为发布硬门禁。

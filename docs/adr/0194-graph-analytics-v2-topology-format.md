# ADR-0194：图分析 v2 CSR/CSC 拓扑页与整数列格式

- 状态：Accepted（实现进行中）
- 日期：2026-09-16
- 关联：ADR-0187、0191、0192、0193

## 目标与不变量

`topology.bin` 在同一不可变文件内顺序保存 forward CSR 与 reverse CSC。每个接纳的 Claim edge 在两个方向各出现一次；
自环保留一次/方向，多重边按 ClaimID 区分。发布前的语义证明、页 readback 和文件 checksums 三层都通过后才能运行算法。

拓扑只引用同 generation `vertices.bin` 的 global `u32` ordinal。边不保存外部 ResourceID；ClaimID 继续持久化，用于证明
多重边身份、scrub 和诊断。relationship 已在固定 snapshot/profile 阶段按 normalized config 过滤，2.0 拓扑不重复保存。

## 排序与 fence

forward 输入严格按 `(tenant, source ordinal, destination ordinal, ClaimID)`；reverse 输入严格按
`(tenant, destination ordinal, source ordinal, ClaimID)`。文件先放全部 forward data pages，再放全部 reverse data pages，
随后是 root pages。

页封套 32-byte fence token 为：`0x01 || direction:u8 || primary_ordinal_be:u32 || neighbor_ordinal_be:u32 || zero[22]`。
direction forward=1、reverse=2，因此两个阶段整体字节单调；ordinal 0 不与全零“无 fence”冲突。ClaimID 不进入粗 fence，
同一 `(primary, neighbor)` 的多重边允许相同 fence，完整顺序由 decoded ClaimID 验证。

## Data payload

每个 topology data payload 先放固定 96-byte header：

| Offset | Bytes | 字段 |
|---:|---:|---|
| 0 | 8 | magic `CGATOPD2` |
| 8 | 2 | logical version = 1 |
| 10 | 1 | direction |
| 11 | 1 | flags；bit0=first group 从前页续接，bit1=last group 向后页续接 |
| 12 | 4 | edge count |
| 16 | 4 | group count |
| 20 | 4 | first primary ordinal |
| 24 | 4 | last primary ordinal |
| 28 | 4 | primary column offset |
| 32 | 4 | primary column bytes |
| 36 | 4 | degree column offset |
| 40 | 4 | degree column bytes |
| 44 | 4 | neighbor column offset |
| 48 | 4 | neighbor column bytes |
| 52 | 4 | Claim record area offset |
| 56 | 4 | Claim record area bytes |
| 60 | 4 | Claim restart directory offset |
| 64 | 4 | Claim restart count |
| 68 | 8 | first source-run record ordinal |
| 76 | 8 | last source-run record ordinal |
| 84 | 2 | integer codec id |
| 86 | 2 | integer codec version |
| 88 | 8 | reserved zero |

primary column 保存每个 group 的 primary ordinal，degree column 保存该页中 group slice 的边数，neighbor column 保存每条边
的 neighbor ordinal。三列均使用可扩展 integer-codec registry 的 versioned representation；2.0 默认内置 FOR+bitpacking，
每个整数块自带 encoded/decoded CRC。拓扑模块只依赖 registry SPI，不复制 bitpacking、SIMD 探测或 CRC 实现。

Claim area 按 edge 顺序保存 `shared:u16 + suffix:u16 + suffix`，每 16 条 restart；第一条、每个 restart，以及 primary 或
neighbor 变化后的第一条都强制 `shared=0`。area 后的 restart directory 保存 `u32` area-relative offset。ClaimID 必须非空、
合法 UTF-8、最多 4,096 bytes；ClaimID 的 canonical 比较与 external run 相同，先比较 UTF-8 byte length，再比较 bytes。
恢复后的 `(primary, neighbor, ClaimID)` 在方向内严格递增。

`sum(degree)=edge count=neighbor count=Claim count`。primary 严格递增；neighbor 在同 group 内非递减，重复 neighbor 的
ClaimID 严格递增。所有 ordinal 小于 vertex fence。source-run record ordinal 跨页连续，用于把最终页与已经证明的 scratch
run 精确绑定。

## 极端度数与分页

单个顶点的邻接可以跨任意多个 data page。`continues_from_previous`/`continues_to_next` 明确 group slice 边界；相邻页方向、
primary、source-run ordinal 和 continuation flags 必须闭合。每页 decoded payload 仍不超过 32～64 KiB；一条最大 Claim
加三个整数列 envelope 不能装入页时在规划阶段以资源错误失败。

分页器增量维护三个 integer column 输入、Claim 压缩尺寸和目录尺寸，达到 page bound 前停止；禁止通过反复重编码整个候选
页形成平方复杂度。最终编码使用同一 size estimator 并核对实际长度。

## Root payload

root 是连续逻辑 payload，固定 48-byte header 为：

| Offset | Bytes | 字段 |
|---:|---:|---|
| 0 | 8 | magic `CGATOPR2` |
| 8 | 2 | logical version = 1 |
| 10 | 2 | route entry bytes = 48 |
| 12 | 4 | route count |
| 16 | 8 | vertex count |
| 24 | 8 | unique edge count |
| 32 | 4 | forward page count |
| 36 | 4 | reverse page count |
| 40 | 4 | topology proof version |
| 44 | 4 | reserved zero |

固定 48-byte route entry 为：`direction:u8`、`continuation flags:u8`、`reserved:u16`、first/last primary 各 `u32`、
page id `u64`、physical offset `u64`、physical span `u32`、edge count `u32`、group count `u32`、first source-run record
ordinal `u64`。last source-run ordinal 由 `first + edge_count - 1` checked 恢复。

route 依物理 offset/page id 连续，方向只能从 forward 迁移到 reverse；每方向 source-run ordinal、edge count 和 continuation
链连续。forward/reverse route edge sum 必须各等于 unique edge count，degree sum 也各相等。root decoded bytes受
`maximum_root_bytes` 硬限制；超过时必须引入分级 directory 页，不能静默扩大 resident root 或在打开时扫描整个文件。

空图 root 仍存在，route 和两个方向页数、边数均为零。只有一个方向存在、方向重复、ordinal 越界、Claim 重复、continuation
断裂、root 路由越过 root offset或正反总量不一致均 fail closed。

## 构建、查询与算法读取

专用 topology source 在每个方向上顺序读取已验证 `SpillRun`，用 placement 回调获得实际 page id/offset/span 并构造 root；
两遍重开必须绑定相同 artifact digest、run summary、snapshot、config digest 与 topology proof digest。

算法顺扫直接读取所需方向的连续 extents，先解码 primary/degree/neighbor 数值列；不需要 Claim 时跳过 Claim 逻辑解析，但页
封套 encoded/decoded CRC 和完整文件身份仍覆盖 Claim bytes。单顶点查询由 resident root 找出所有 continuation pages，去重、
排序并合并 extent，不能退化为每条边一次 HDD I/O。

## 性能与架构门禁

功能门禁覆盖空图、自环、多重边、跨 tenant、单顶点超页度数、方向边界、每个 continuation 组合、Claim restart、integer
block/页/file CRC 损坏、ordinal/source-run 缝隙以及两遍来源漂移。结果与 portable 图 oracle 逐边、逐 degree 对照。

持久 `${PERSISTENT_DIR}` 与真实 HDD 测试分别记录 raw ordinal bytes、integer-column bytes、page-codec bytes、页/extent/backend reads、
CRC/integer/page-codec backend、CPU/RSS、顺扫吞吐和冷单顶点 P50/P95/P99。SIMD integer kernel、CRC、`io_uring` 和 Direct
I/O 都是独立 capability，只有相同数据、结果、预算、durability 与缓存条件下有统计显著收益才启用。

x86_64 与 ARM64 原生 runner 必须互相读取对方 golden 文件，并分别运行 portable/auto integer kernel 和 CRC backend；交叉
编译只能证明可构建，不能替代 ARM64 原生正确性与性能门禁。

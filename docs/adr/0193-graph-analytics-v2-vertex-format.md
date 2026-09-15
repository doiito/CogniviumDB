# ADR-0193：图分析 v2 顶点页、Restart 与 Ordinal 路由

- 状态：Accepted（实现进行中）
- 日期：2026-09-16
- 关联：ADR-0191、0192

## 目标与边界

`vertices.bin` 保存一个 authority snapshot 内 `(tenant, ResourceID) ↔ global ordinal` 的不可变映射。公开稳定身份不依赖
ordinal；ordinal 只供同 generation 的 topology/result 文件引用。本文冻结顶点数据页与 root route 的 2.0 逻辑 payload，
外层文件头、页头、CRC、codec、footer 和 extent 服从 ADR-0192。

顶点由 external run 按 `(tenant, ResourceID)` 严格全序去重后分配连续 `u32` ordinal。空图仍写一个非空 root 页，数据页
可以为零。构建、打开和查询均不得建立全量 ID hash map。

## Identity 与顺序

一条 decoded identity 编码为：

| 字段 | 编码 |
|---|---|
| tenant bytes | `u16 little-endian length + UTF-8 bytes` |
| ResourceID bytes | `u16 little-endian length + UTF-8 bytes` |

tenant 与 ResourceID 都必须非空、合法 UTF-8，单字段最多 4,096 bytes，总 identity 必须能装入一个数据页。identity 编码只
用于页内前缀压缩和恢复，不作为跨页比较编码；external canonical order 与连续 ordinal 是排序真值。

页封套的 32-byte fence token 使用 `0x01 || ordinal.to_be_bytes()` 后补 27 个零字节，因此按字节比较保持 ordinal
顺序，并且 ordinal 0 不会与全零“无 fence”哨兵冲突。它不是 identity hash，也不参与稳定身份判等。

## 顶点数据页 payload

数据页 payload 先放 32-byte header：

| Offset | Bytes | 字段 |
|---:|---:|---|
| 0 | 8 | magic `CGAVTXD2` |
| 8 | 2 | logical version = 1 |
| 10 | 2 | restart interval；2.0 固定为 16 |
| 12 | 4 | record count |
| 16 | 4 | first ordinal |
| 20 | 4 | last ordinal |
| 24 | 4 | record area bytes |
| 28 | 4 | reserved zero |

record area 中每条记录为 `shared_prefix_bytes:u16 + suffix_bytes:u16 + suffix`。ordinal 由 `first ordinal + row index`
隐式恢复，不重复存储。第 0 条及每个 `row % 16 == 0` 的 restart 记录必须 `shared=0`；其余记录相对前一条 decoded
identity 压缩，shared 不得超过前一 identity，恢复总长不得超过 identity 上限。

record area 后是每个 restart 的 `u32` record-relative offset，最后 4 bytes 是 restart count。restart count 必须等于
`ceil(record_count / 16)`，offset 严格递增、首项为零且精确指向对应 restart record。页内 ordinal 必须连续且
`last = first + count - 1`；所有算术和长度先 checked。

这个布局支持通过 `row / 16` 定位最近 restart，再最多解码 15 条。scrub 顺序解码所有记录并验证 UTF-8、长度、restart、
ordinal fence 和相邻页连续性。

## Root payload 与物理路由

root 是可跨多个 envelope root 页的一个连续逻辑 payload，先放 32-byte header：

| Offset | Bytes | 字段 |
|---:|---:|---|
| 0 | 8 | magic `CGAVTXR2` |
| 8 | 2 | logical version = 1 |
| 10 | 2 | route entry bytes = 32 |
| 12 | 4 | route entry count |
| 16 | 8 | vertex count |
| 24 | 8 | data page count |

随后每个固定 32-byte route entry 为：

| Bytes | 字段 |
|---:|---|
| 4 | first ordinal |
| 4 | last ordinal |
| 8 | envelope page id |
| 8 | physical page offset |
| 4 | physical page span（128-byte page header + encoded payload） |
| 4 | record count |

route 按 ordinal 连续且按 offset 单调，page id 连续，span 不得越过 root offset；每项 count 必须等于 ordinal 闭区间
长度。root vertex/page 总数必须与文件头、数据页 readback 一致。root decoded bytes 不得超过配置的 root resident hard
cap；超过时必须在构建规划阶段拒绝，不能退回全量扫描打开。

空图 root 的 entry/data page/vertex count 均为零，但仍保留 32-byte root header。任何尾随字节、未知版本、非零 reserved、
ordinal 缝隙/重叠、offset 回退或总量不一致均 fail closed。

## 两遍构建

物理 offset 取决于逐页 codec 结果，因此专用 vertex emitter 的规划遍顺序编码数据页并生成 route，随后构造 root；写入遍
重新打开同一 scratch artifact、重新分页和编码，并与规划所得 page-chain、route/root digest、总量逐项一致。route 内存
由 `maximum_root_bytes` 预留和限制，每页只保留 decoded/encoded/lookahead 三个有界缓冲。

final staging 写完后通过 range source 全量 readback，再以 root 做抽样首/末/跨页 ordinal lookup；只有 readback 与
external vertex count、snapshot、config digest 完全一致才允许参与六文件发布。

## 查询与 HDD I/O

结果页给出 ordinal 后，先在 resident root 上二分 route，把同一 vertex page 的请求去重并按 offset 排序；相邻页在同一
file/generation 内合并为 extent。一个 vertex page 解压一次并服务该页全部 ordinal；不得逐结果执行一次 HDD `get`。
恢复 identity 后必须再次比较 tenant，跨租户 mismatch 视为 artifact corruption，不返回数据。

## 门禁

单元与集成测试覆盖：空图、单条、restart 两侧、恰好一页/跨页、4,096-byte 字段、非法 UTF-8、前缀越界、restart
offset 损坏、ordinal 溢出/缝隙/重复、root offset/span 损坏、页 CRC 与 codec 损坏、tenant mismatch、两遍来源漂移及
失败不发布。x86_64/ARM64 producer-consumer 必须得到相同 golden bytes 和查询结果。

持久介质测试记录 batch ordinal 数、去重后 vertex pages、extent/backend reads、decoded pages、CRC/codec backend、
P50/P95/P99、RSS 与压缩率；`/tmp` 或 tmpfs 结果不能作为 HDD 验收证据。

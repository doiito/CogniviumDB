# ADR-0192：图分析 v2 页封套、压缩与流式发布格式

- 状态：Accepted（实现进行中）
- 日期：2026-09-16
- 关联：ADR-0042、0066、0078、0187、0191

## 决策范围

本文冻结 `vertices.bin`、`topology.bin`、`scores.bin`、`memberships.bin` 共用的 format 2.0
物理封套。逻辑 record、目录 key 和各文件 root schema 由后续模块分别定义，但不能绕开本封套的长度、校验、压缩、
范围读取和内存合同。

设计目标是纯 HDD 上的小页随机读取与连续 extent 扫描并存；损坏必须定位到页并 fail closed；构建不能为了获得 root
offset 而在内存保留整个文件；x86_64 与 ARM64 必须产生逐字节相同的持久格式。

## 固定文件头

文件头固定 128 bytes，所有整数使用 little-endian，所有未使用字节必须为零：

| Offset | Bytes | 字段 |
|---:|---:|---|
| 0 | 8 | magic `CGAPGV2\0` |
| 8 | 2 | format major = 2 |
| 10 | 2 | format minor = 0 |
| 12 | 1 | endian identity = 1（little-endian） |
| 13 | 1 | file kind：vertices/topology/scores/memberships |
| 14 | 2 | flags；2.0 必须为零 |
| 16 | 4 | 最大 decoded page payload bytes |
| 20 | 2 | 配置的默认 codec id |
| 22 | 2 | 配置的默认 codec version |
| 24 | 2 | CRC identity = CRC-32/ISO-HDLC |
| 26 | 2 | header bytes = 128 |
| 28 | 4 | root page count |
| 32 | 8 | root first page offset |
| 40 | 8 | root encoded span bytes |
| 48 | 8 | root decoded bytes |
| 56 | 8 | logical record count |
| 64 | 8 | total page count（含 root 页） |
| 72 | 8 | total decoded page bytes |
| 80 | 8 | authority snapshot commit sequence |
| 88 | 32 | canonical config BLAKE3 digest bytes |
| 120 | 4 | reserved zero |
| 124 | 4 | header CRC；计算时本字段视为零 |

`root offset/span/count` 在写第一字节前必须已知。emitter 因此执行无副作用规划遍，再执行确定性写入遍；两遍的页数、
codec、encoded length、fence、root 和总量任一不一致都失败。禁止先写占位头再依赖 seek 回填，因为 store 只承诺顺序
`Write`。

## 固定页头

每页头固定 128 bytes，随后紧接 encoded payload：

| Offset | Bytes | 字段 |
|---:|---:|---|
| 0 | 8 | page magic `CGAPAGE2` |
| 8 | 1 | page envelope version = 1 |
| 9 | 1 | page kind：data/directory/root |
| 10 | 2 | flags；2.0 必须为零 |
| 12 | 4 | page header bytes = 128 |
| 16 | 8 | 从零连续递增的 page id |
| 24 | 8 | 下一物理页 offset；末页为零 |
| 32 | 4 | decoded payload bytes |
| 36 | 4 | encoded payload bytes |
| 40 | 4 | logical record count |
| 44 | 2 | 实际 codec id |
| 46 | 2 | 实际 codec version |
| 48 | 32 | first 可排序 logical fence token；无 fence 时为零 |
| 80 | 32 | last 可排序 logical fence token；无 fence 时为零 |
| 112 | 4 | decoded payload CRC |
| 116 | 4 | encoded payload CRC |
| 120 | 4 | reserved zero |
| 124 | 4 | page header CRC；计算时本字段视为零 |

encoded bytes；最后一页必须恰好抵达 footer，不能留洞、重叠或隐藏尾部字节。
页 payload 必须大于零且不超过文件头 page bound。record count 为零仅允许目录结构页。fence token 是各逻辑文件从
canonical memcomparable key 导出的固定 32-byte 可排序前缀，不是哈希；截断 key 的完整值保存在目录记录中并用于最终
判等。first fence 不得大于 last fence；逻辑模块还要验证相邻页 fence 单调且 tenant fence 不交叉。`next offset`
必须精确等于当前 offset + 128 + encoded bytes；最后一页必须恰好抵达 footer，不能留洞、重叠或隐藏尾部字节。
encoded bytes；最后一页必须恰好抵达 footer，不能留洞、重叠或隐藏尾部字节。

## 固定 footer

footer 固定 192 bytes：

| Offset | Bytes | 字段 |
|---:|---:|---|
| 0 | 8 | footer magic `CGAPEND2` |
| 8 | 2 | format major |
| 10 | 2 | format minor |
| 12 | 1 | file kind |
| 13 | 3 | reserved zero |
| 16 | 8 | file bytes（含 footer） |
| 24 | 8 | root first page offset |
| 32 | 8 | root encoded span bytes |
| 40 | 8 | root decoded bytes |
| 48 | 8 | logical record count |
| 56 | 8 | total page count |
| 64 | 8 | total decoded page bytes |
| 72 | 8 | snapshot commit sequence |
| 80 | 32 | canonical config digest |
| 112 | 32 | root decoded BLAKE3 digest |
| 144 | 32 | header + page headers + encoded payload 的 BLAKE3 digest |
| 176 | 12 | reserved zero |
| 188 | 4 | footer CRC；计算时本字段视为零 |

header/footer 重复字段必须完全一致。文件长度、最后页结束位置和 footer offset 必须相等。完整 readback 还要重算 content
digest 与 root decoded digest；range open 在 store 已验证全文件强摘要的前提下读取 header/footer/root，各数据页仍逐页验证。

## Codec 与 CRC

页 codec 只能来自运行时 page-codec registry。configured codec 不可用时在构建前失败；2.0 的确定性阈值为 compressed
payload 至少比 raw 少 32 bytes，即 `compressed_bytes + 32 <= decoded_bytes`，否则写 raw，并在页头记录实际 codec。
该阈值是格式行为，修改必须提升 format minor。不得把扩展 codec 的字节冒充内置 codec identity。

解码顺序固定为：页头 CRC → encoded length/bomb bound → encoded CRC → codec lookup → 有界分配/解压 → decoded length
→ decoded CRC → 逻辑解析。CRC 复用统一的 CRC-32/ISO-HDLC runtime；portable、x86 硬件和 ARM 硬件 backend 必须产生
相同值。CRC 用于快速局部损坏检测，BLAKE3 用于强身份和发布绑定，两者不能互相替代。

2.0 同时施加绝对 `decoded_bytes <= page_payload_bytes <= 64 KiB` 和相对 `decoded/encoded <= 65,536`
膨胀上限；绝对上限是主要内存门禁，相对上限拒绝零长或异常 codec 输出，同时允许高度可压缩但仍只有一个小页的数据。

页规划保存 codec identity 与确切 encoded length，但不保存 encoded payload。写入遍重新编码并验证规划结果，内存只保留
一个 decoded 页、一个最大 encoded 页、codec session 与有界 root。压缩膨胀、allocator 失败、长度转换或算术溢出均以稳定
资源错误失败。

## HDD extent 与范围读取

逻辑校验单位永远是页。物理 reader 可将同一 file/generation 内相邻页合并为 256 KiB 起、最多 4 MiB 的 extent；不得跨
footer、文件、generation 或 tenant 安全 fence。点查不固定读取 4 MiB。顺扫可以按命中率与 deadline 从 configured
extent 自适应增长，但所有缓存字节必须计入 query/build memory plan。

异步、`io_uring`、Direct I/O 和 SIMD codec/CRC 仅是可替换 capability。启用条件是：语义和持久字节一致、取消与短读
fail closed、对齐缓冲计入预算，并在相同物理介质与缓存条件下证明 P95/P99 或吞吐改善且无不可接受的 CPU/RSS 回归。

## 发布与恢复门禁

1. capacity plan 在任何 scratch/final 写入前冻结 file/page/root/codec/scratch/workspace 上界。
2. 规划遍完整消费已验证 run；写入遍重新打开同一 digest 的 run，不接受来源漂移。
3. emitter 写满且不超过 `maximum_bytes`；workspace 对 staging final 做完整 digest 验证。
4. provider 通过 range source 语义 readback：header/footer、全页链、CRC、codec、fence、root 和业务计数全部通过。
5. 四个二进制文件与 meta/checksums 六文件集合完整后才允许 store 原子发布；任何失败保留旧 generation 可读。
6. 恢复、备份和跨架构 producer-consumer 测试使用相同 golden bytes；未知 major、kind、CRC/codec identity 或非零 reserved
   字段一律拒绝。

## 测试要求

格式单测覆盖空逻辑文件、每种 file/page kind、每种内置 codec、恰好一页/跨页、最大页、root 多页、截断、尾随、每层
CRC、digest、next offset、fence、codec bomb 与所有 checked arithmetic。集成门禁覆盖规划/写入两遍来源漂移、final
readback 损坏、失败不发布和 restart。

非功能测试只能在持久 `${PERSISTENT_DIR}` 或明确记录的真实 HDD 上运行；`/tmp`、tmpfs 和热缓存结果不得标为 HDD 证据。报告同时
记录 backend read 次数、页数、extent 数/字节、压缩率、CRC/codec backend、wall/CPU/RSS 和尾延迟。x86_64、ARM64
原生 runner 都必须执行 portable/auto CRC、三 codec golden、全文件 scrub 和范围读取。

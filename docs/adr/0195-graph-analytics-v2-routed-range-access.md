# ADR-0195：图分析 v2 路由范围读取与磁盘访问原语

- 状态：Accepted（实现进行中）
- 日期：2026-09-16
- 关联：ADR-0127、0129、0191～0194

## 决策目标

v2 root 已能把逻辑 ordinal 范围映射到不可变 data page 的 `(page_id, offset, span)`。磁盘算法、单顶点邻接和结果分页
必须复用同一范围读取原语：只读取调用方已从已验证 root 选出的页，合并相邻物理读取，同时仍逐页校验 envelope、CRC、codec
上界和 decoded payload。禁止每种算法自行解析页头、实现压缩或绕过文件身份检查。

该原语不接收外部 ResourceID，不执行 tenant 授权，也不猜测 route；调用方必须先用已验证的小根完成逻辑路由。它只负责把
有界、物理有序的 route 转换成经验证的 decoded page 流，并返回可审计 I/O 收据。

## 输入合同与预算

共通 `PageReadRoute` 固定包含 `page_id:u64`、`offset:u64`、`span_bytes:u32`。一次读取还必须给出：

- `maximum_pages:u64`：本次允许校验的页数；
- `maximum_decoded_bytes:u64`：交给 visitor 的 decoded 总字节上限；
- `extent_bytes`：256 KiB～4 MiB，且是文件 page payload 的整数倍；
- codec runtime 与一个同步、逐页消费的 visitor。

route 必须非空、page id 严格连续、offset 严格物理连续、span 大于 128-byte page header，且全部结束于 root offset 之前。
route 数在第一次 backend read 前不得超过 `maximum_pages`；所有加法、转换和预算使用 checked arithmetic。页头解析后还要验证
声明的 `page_id/offset/next_offset`、`header + encoded_bytes == span_bytes`、kind=data、fence 非零、decoded 累计不超预算。

页 header 的 encoded/decoded CRC、codec 最大输出和膨胀比继续由 page codec 共通层验证。route/root 只能缩小读取集合，不能替代
页完整性；最终文件强摘要由打开或 scrub 门禁负责，窄范围查询不为未读取页伪造“全文件已验证”。

## 流式与内存所有权

读取器只保留一个 HDD extent、一个 encoded payload、一个 decoded payload和 codec session。每页验证成功后立即以借用 slice 交给
visitor；visitor 返回后缓存可复用，基础层不收集 `Vec<Vec<u8>>`。调用方若要保留邻接或结果，必须在自己的显式预算中计费。

visitor 同时获得不可变页元数据：page id、record count、首末 fence和 decoded bytes。visitor 错误原样 fail-closed；读取器不会
跳过损坏页、重排页或退回全文件扫描。空 route 是合法零读取，由上层表达“ordinal 无结果”，不触发 backend I/O。

## HDD extent 与收据

同一次调用的 route 连续时，共享一个 `ExtentReader`。第一次 miss 从当前 page offset 顺序预读至 `extent_bytes` 或 data/root 边界，
后续 header/payload 命中同一 extent；跨 extent 才再次调用 positioned read。extent 不跨 root，不跨文件，也不因 route 较短而读取
footer。默认 buffered positioned I/O 保留内核 readahead 和页缓存语义。

`RoutedReadReceipt` 至少记录 logical reads、backend reads/backend bytes、checked pages、encoded/decoded page bytes和 records。
算法/查询层把它与 root 读取、顶点 ID 读取及自身 scratch 收据组合；不得只报告逻辑行数。

## 拓扑适配

`TopologyRangeReader` 持有已打开文件、已解码 `TopologyRoot`、integer-codec registry和 page/extent/root 预算。构造时验证文件 kind、
root 的 vertex/edge总量与文件 record count（`2 × edges`）一致。单顶点读取先通过 `route_range(direction, primary)` 取得所有可能
route，再交给共通范围读取器；visitor 对每页执行 topology data decode，并再次核对：

- direction、edge/group/source-run count 与 route 完全一致；
- first/last primary 与 route 完全一致；
- continuation flags 与 route 完全一致；
- 只返回 `primary` 精确相等的邻接，保留多重边和 Claim 顺序。

极端度数可以跨任意页，但一次请求仍受 page/decoded/result 边数预算。批量顺扫按方向提交连续 route slice，避免每个顶点一次
随机 I/O；租户边界由 ordinal 到 tenant 的已验证 vertex root 映射负责，上层不得把另一个 tenant 的 ordinal 注入请求。

## 可扩展 backend 与发布门禁

范围读取接口不暴露同步文件句柄，因此将来可由 artifact source 增加 `io_uring`、Direct I/O 或远端 range backend，而格式、
visitor 和收据不变。CRC、page codec、integer codec 的 SIMD/portable 选择仍由各自 registry/runtime 管理，磁盘访问层不复制 CPU
特性探测。持久字节与 backend 选择无关，x86_64 和 ARM64 必须可互读。

默认不启用 `io_uring`、Direct I/O、mmap 或强制 SIMD。候选 backend 只有在相同文件、查询集合、冷/暖缓存、队列深度、durability、
CRC/codec 结果和内存预算下，对真实目标设备的吞吐或 P95/P99 有统计显著收益且无正确性回归时才能成为 auto capability；同步
buffered 路径始终保留。

功能门禁覆盖空 route、单页/多页、跨 extent、超高出度 continuation、方向边界、route 缝隙/重叠/错 page id/span、root 越界、
页头/encoded/decoded CRC、未知 codec、预算逐字节边界以及 visitor 中止。性能报告必须写入持久非 tmpfs 路径，并记录
mount→leaf、ROTA/model、缓存协议、logical/backend reads、backend bytes、CPU/RSS和跨架构 runtime backend；虚拟盘结果不能
替代物理 HDD 与 ARM64 原生门禁。

# ADR-0196：Backend-neutral GraphAccess 与逐租户磁盘算法边界

- 状态：Accepted（实现进行中）
- 日期：2026-09-16
- 关联：ADR-0191、0193～0195

## 目标

图算法不能直接依赖 v2 文件、页 codec、artifact source 或内存 `GraphProjection`。公共 API 增加只读、object-safe 的
`GraphAccess` SPI；内存图作为 portable oracle，HDD topology 作为生产实现。算法只接收 ordinal、方向、邻接 slice、显式预算
和收据，因此后续 remote range、异步预取或不同图布局可以增加适配器而不复制算法。

## 类型与语义

- `GraphDirection` 只有 outgoing 与 incoming，稳定值不绑定物理 CSR/CSC 编码。
- `GraphOrdinalRange` 是非空闭区间；构造时验证 `first <= last`，执行时验证 `last < vertex_count`。逐租户算法必须传入由
  已验证 `(tenant, ResourceID)` 顺序恢复的连续 range，不能把多个 tenant 合并成一次语义运行。
- `GraphReadBudget` 固定包含 `maximum_io_units`、`maximum_decoded_bytes` 与 `maximum_edges`，三者均非零。I/O unit 对页式
  backend 是经验证 data page，对内存 oracle 为零；decoded bytes 是 backend 为本次邻接访问实际物化的逻辑字节。
- `AdjacencySlice` 包含 primary ordinal、借用的有序 neighbor slice，以及当前 primary 是否从前一 slice 续接/向下一 slice
  续接。多重边保留重复 neighbor；空度数不产生 slice，算法须将 range 内未出现的 ordinal 视为零度。
- `AdjacencyVisitor` 同步消费 slice。borrow 在回调返回后失效；要保留数据的算法必须在自己的已治理 scratch 中复制。

`GraphAccess::scan(direction, range, budget, visitor)` 依 primary 顺序访问整个 range。`neighbors` 是显式受限的随机访问便利方法，
返回一个 ordinal 的完整有序邻接；不得在全图算法中逐顶点调用它代替顺扫。

`scan_neighbors(direction, range, ordinals, budget, visitor)` 是稀疏批量边界：`ordinals` 必须在 tenant range
内严格递增且去重，空集合允许零 I/O 返回。它只回调非空邻接，空度数由调用方从请求集合推知；同一
primary 跨页时仍以 continuation slice 交付。HDD 实现将命中 route 去重并分成连续物理 run，每个 run 只建立一个
extent reader，因此相邻请求共享页与合并后端 read，同时不会为跨度很大的稀疏请求解码中间所有页。收据的 decoded
工作包含命中页内未请求的 group，matched 只包含请求
ordinal。该方法使用借用 slice，不在 SPI 内构造无上限的 `Vec<Vec<u32>>`。

## 收据与错误

`GraphReadReceipt` 记录 adjacency slices、matched edges、checked I/O units、decoded bytes、backend reads 与 backend bytes，并提供
checked 聚合。内存实现 backend 字段为零，但仍报告 edge/decoded 工作；HDD 实现从 route/page/extent 收据映射，不能用 logical
slice 数伪造物理读取数。

预算在产生超限输出或继续 backend read 前拒绝。ordinal 越界、顺序回退、continuation 不闭合、neighbor 越出同一 tenant range、
计数溢出和 visitor 错误都 fail-closed。跨租户 edge 是构建损坏：HDD 算法适配器在 slice 交付前验证每个 neighbor 也位于传入
tenant range；内存 oracle 使用同一检查。

## 两个首批实现

`GraphProjection` 直接实现 SPI：按既有 outgoing/incoming offsets 借用邻接，不复制；每个非空 ordinal 产生一个无 continuation
slice。它保留现有 `verify()`，并作为所有磁盘算法逐结果 oracle。

`TopologyRangeReader` 适配器把 outgoing/incoming 映射为 forward/reverse route，选择与 ordinal range 相交的连续页，使用
ADR-0195 的 extent reader 和 Claim-free integer-column decoder。首尾共享页可以解码 range 外 group，但只交付 range 内 slice；
收据区分 decoded page edges 与 matched edges，预算覆盖实际 decoded 工作。

## 性能与门禁

全图或逐租户迭代算法只能使用 `scan`，从而每个方向每轮形成少量连续 HDD extent；`neighbors` 只用于单点
frontier 或诊断，多 similarity pair 必须先分组去重再使用 `scan_neighbors`。接口不承诺并行顺序，算法必须通过
显式调度器决定并发，防止多个顺扫在单块 HDD 上互相打散。

合同测试用同一自环、多重边、孤点和双租户图对比内存/HDD 两个实现的 slice 展平结果、degree 和收据；覆盖首尾 range、空度数、
跨页 continuation、跨 tenant edge 拒绝、三个预算的精确边界和 visitor 中止。x86_64/ARM64 执行相同 API suite；持久磁盘报告
记录每轮 route/page/extent/backend reads 与 bytes。SIMD、CRC、压缩和 `io_uring` 继续位于各自 capability/runtime，
`GraphAccess` 不探测硬件，也不改变持久结果。

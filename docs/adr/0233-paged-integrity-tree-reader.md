# ADR-0233：有界分页完整性树读取器

- 状态：Implemented；物理HDD与双原生性能认证开放
- 日期：2026-09-17
- 关联：ADR-0059、0060、0124、0227、0228、0231

## 1. 问题

`TreeIndex`当前把完整sidecar读入内存。它适合小树，但内存与payload规模线性增长；渐进scrub虽然限制每批payload叶，打开大sidecar仍可能触发内存拒绝。简单提高内存上限会把HDD容量问题转化为进程RSS问题，也会破坏父资源硬边界。

本决策在不改变Merkle格式、digest或证明类型的前提下增加分页sidecar后端。目标是让打开后的常驻内存由完整sidecar变成`header + leaf_buffer + cache_page_bytes × slots + ceil(sidecar/cache_page_bytes) × 32`，并让同一文件的连续scrub批次复用缓存与已完成的完整sidecar验证。最后一项是打开时生成的内存态逐页强摘要目录，用于认证后续cache miss，不能省略。

## 2. 模块边界

```text
integrity-tree::reader
  NodeStore = Resident | Paged
  统一range/full/difference/树结构证明
  分页缓存、checked offset、动态deadline

replication-local::generation_store::integrity
  打开受治理sidecar句柄、选择显式读取模式、持有父内存reservation

replication-local::generation_store::scrub
  复用同一TreeIndex，按批传入当前deadline，不理解页布局
```

复制层不得复制sidecar格式、节点offset或缓存淘汰算法。通用树crate不得知道generation路径、设备身份、服务健康或cursor格式。

## 3. API与配置

新增严格的`TreePageCacheConfig`：

- `page_bytes`为不小于4 KiB、且不大于1 MiB的二次幂，并且是32-byte digest宽度的整数倍；
- `slots`至少为2且有固定上限。两槽可同时保持当前level的child页和parent页，避免结构验证逐节点来回读盘；
- 分页打开要求拥有`Read + Seek + Send`的sidecar source；resident打开继续接受借用的`Read`；
- `TreeIndex`内部统一分派，不向证明调用方暴露两套语义。

`TreeBuildPlan`继续只用于resident builder，不能用分页读取的较小内存估算冒充builder内存。分页打开使用独立checked read plan：规范shape仍由`TreeShapePlan`产生，resident bound包括header、算法session、leaf buffer、缓存页、逐页摘要目录、level目录与固定结构开销，并在任何sidecar读取前核对父内存上限。

## 4. 打开与证明顺序

分页打开必须：

1. 严格验证envelope和规范shape；
2. 在读取前计算并验证分页resident bound；
3. 用受限buffer顺序读取精确`sidecar_bytes`，计算完整BLAKE3、捕获header，并为每个规范页生成绑定ordinal/长度/内容的内存态BLAKE3；
4. 拒绝截断、尾随字节、header CRC、保留位、level目录或完整sidecar摘要差异；
5. 使用相同分页节点访问器逐层重算所有parent及root；
6. 只有全部成功后返回可用于payload证明的`TreeIndex`。

因此分页不是“只读header后按需相信节点”。首次打开仍证明完整sidecar；它优化的是常驻内存和同一session后续叶访问，而不是省略认证。

## 5. 页缓存与I/O

缓存按sidecar绝对offset对齐，固定slot数、确定性LRU替换。一次miss只读取一个不超过`page_bytes`的连续extent；页尾按sidecar真实长度缩短。读取完成后必须先与打开时父内存计费的对应页摘要比较，成功才可暴露节点。这样sidecar在session期间发生同长度位腐也不能绕过首次验证；仅依赖inode/mtime或“generation应当不可变”不构成内容证明。节点宽度和页对齐保证单个digest不跨页。所有offset、end、epoch和内存计算checked；锁中毒、短读、零进展、seek失败及deadline到期返回稳定错误，不panic、不返回部分证明。

resident和paged后端共用同一`node()`边界以及range/full/difference/结构验证实现。动态deadline由每次证明调用传入，并在每个分页seek/read前检查；不能把首次打开deadline保存在长寿命session中，否则下一scrub批次会被过期deadline永久污染。

## 6. 资源、并发与安全

- 分页source由`TreeIndex`独占并置于无毒恢复的互斥状态中，允许现有`&self`证明API保持兼容；
- parent memory reservation必须比`TreeIndex`后释放；任何打开错误立即释放；
- sidecar文件类型、长度、inode与设备治理仍由provider层证明，分页内核不以路径重新打开文件；
- 相同root只证明声明内容一致，不证明当前介质未损坏；payload叶仍必须实际读取；
- 本决策不改变默认leaf、codec、CRC、SIMD、Direct I/O或`io_uring`策略。

## 7. 验收

自动化测试至少覆盖：

1. resident与paged在空、单叶、奇数叶、多页树上的range/full/difference证明完全一致；
2. resident上限少1失败而同一树在足够分页预算下成功，分页预算少1在sidecar I/O前失败；
3. page边界、两槽替换、短读、Interrupted、零进展、seek错误和deadline；cache页逐出后的底层同长度损坏必须由页摘要拒绝；
4. header、任意node、尾随、截断及重签摘要后的结构损坏失败关闭；
5. 渐进scrub连续批次只在首次打开读取完整sidecar，后续批次按缓存miss计量且cursor语义不变；
6. workspace全测试、strict Clippy、production build、正式文档与架构门禁。

持久虚拟盘只能验证I/O账本和功能。是否调整默认缓存页、放宽sidecar上限或启用该路径为production默认，仍需独占物理HDD的cold/warm、前台干扰、至少30对及原生x86-64/ARM64证据。

## 8. 后续边界

本决策只定义reader的线性常驻sidecar消除。builder的逐层顺序外排、容量和故障合同已由[ADR-0234](0234-bounded-external-integrity-tree-builder.md)独立实现；两者使用不同plan，不能用reader内存公式冒充builder准入。

## 9. 实现结果

通用crate已经交付`TreeReadPlan`、`TreePageCacheConfig`、resident/paged统一`TreeIndex`、两槽起可配置LRU、打开时完整sidecar/结构证明、受父内存计费的页摘要目录以及动态deadline API。generation scrub持有受治理的paged sidecar source，CLI可独立设置4 KiB～1 MiB页和2～64槽；相邻批次复用已认证页，重新载入的页先复核打开时摘要。

自动测试证明resident/paged的range/full结果一致、paged内存精确少1在I/O前拒绝、短读与Interrupted可恢复、重签结构损坏失败、相邻叶零新增sidecar读取、页逐出后的底层位腐失败关闭，以及既有cursor Error/panic/真实Exit恢复矩阵不回归。builder外排已经由ADR-0234关闭；物理HDD参数裁决和原生ARM64证据仍保持开放。

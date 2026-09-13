# ADR-0125：索引 Range Artifact 进程级 I/O 总账本

- 状态：Implemented；物理 HDD 与后端选择认证仍开放
- 日期：2026-09-13
- 关联：ADR-0059、0080、0082、0084、0101、0124

## 问题

ADR-0124 已让 Storage 与 Index artifact 文件 source 共享 positioned-read 内核，也为每个
`ArtifactByteSource` 提供 logical/backend usage；但 artifact source 的计数随 generation handle
释放而消失。分页全文、分页向量及以后注册的 range provider 可以在自身指标中统计格式级目录、页和
CRC 工作，却不能从 Engine 进程指标回答“所有 LocalArtifactStore range source 实际发起多少 backend
尝试”。这会使 generation 切换、fallback、启动 digest verify 或 provider 生命周期掩盖 HDD 成本，
也无法用统一证据裁决后续批量 I/O backend。

## 决策

### Store 级单调总账本

在 `index-artifact-local` 新增独立 `range_metrics` 模块。每个 `LocalArtifactStore` 拥有一个共享、
低基数、进程生命周期内单调的计数 capability；该 store 创建的每个
`GovernedArtifactSource` clone 此 capability。source 被 provider、旧 reader 或 quarantine lease
释放后，累计值仍由 store 保留。重开进程从零开始，不能冒充持久数据库历史。

公开一个可序列化 `ArtifactRangeReadSnapshot`，字段固定为：

- `logical_calls/logical_bytes/logical_errors`：range source API 的调用、backend 已完成字节和最终错误；
- `backend_calls/backend_interrupts/backend_short_progress`：共通内核收据；
- `backend_failures`：已至少进入一次 backend attempt、但完整读取失败的次数。

边界预检和 governor 拒绝增加 logical error，但 backend calls/failures 保持零；EOF、零进展或实际
backend error 在已有 attempt 后增加一次 backend failure。一次 source logical call 即使被 governor
分块，也只计一次 logical error。所有原子累加 saturating，不记录 tenant、路径、generation、offset、
文件名或查询 ID。

### Engine 与 Provider 边界

Engine `MetricsSnapshot` 以一个嵌套 `index_artifact_range_read` 快照公开总账本，避免继续向单体
`engine.rs` 平铺字段。Engine 只向 LocalArtifactStore 取快照，不遍历 provider handle，不依赖分页
全文/向量实现，也不扩展 `IndexProvider` SPI。格式级 source/page/CRC/候选指标仍由各 provider
维护；Store 总账本只提供共通文件 I/O 分母。

buffered/eager artifact 的完整文件读取不经过 `ArtifactByteSource`，本账本明确只覆盖 verified-range
source。metadata open、Manifest、目录同步和 publish I/O 继续由 device governor 指标归因，不混入
range data 指标。自定义远端 `ArtifactByteSource` 不属于 LocalArtifactStore，也不伪造为本地 backend。

### HDD 与后端裁决

性能报告必须同时保存：格式级页/extent，Store range 总账本，device governor，进程 I/O 和可用时
的 leaf block delta。backend calls 可能命中 page cache，仍不等于 HDD seek。只有显式 batch/range
backend 能在相同结果、缓存预算与 durability 下减少或更好调度 backend/leaf I/O，且通过独占物理
HDD cold/warm/mixed P95/P99 与原生 x86-64/ARM64 门禁，才可替换当前 buffered positioned read。

CRC、强摘要和 codec 工作量不归入此总账本，也不得为减少 backend 数关闭。SIMD CRC/codec 继续由
各自共通 kernel、runtime capability、自检和 portable fallback 管理。

## 故障与兼容

- 不改变 artifact 文件、Manifest、provider descriptor、codec 或 WAL 格式，无迁移；
- digest verify 失败前已经发生的 bytes/backend 尝试必须保留，不能因 source 未发布而丢失；
- source 最终错误、governor permit 和 store 计数即使在 provider fallback 后仍守恒；
- 新 Engine JSON 字段为兼容追加；旧消费者必须容忍未知字段；
- 计数溢出饱和为 `u64::MAX`，不会回绕为低负载。

## 验证门禁

1. 完整读、governor 分块、截断/EOF、越界、source drop 与 snapshot drop 后总账本精确；
2. logical error 与 backend failure 对 governor/边界/backend 三类失败正确分类；
3. range digest verify、paged query、generation 切换、fallback 和 restart 不丢失进程内累计；
4. Engine HTTP metrics 包含嵌套快照，active memtable-only 操作不改变它；
5. all-features、生产 E2E、strict Clippy、正式文档、架构、3,000 行上限和双架构编译/golden 门禁不变。

## 不采用

- 不让 Engine 遍历或 downcast 可扩展 provider 来拼计数；
- 不在 source drop 时才汇总，以免进程退出或泄漏 handle 丢证据；
- 不把 format logical read、backend call、governor request 和 block I/O 合成一个计数；
- 不按 tenant/path/generation 建高基数 metrics；
- 不因为有了 syscall 总账本就声称通过物理 HDD 性能认证。

## 实现结果

`index-artifact-local::range_metrics` 已实现共享、饱和的七字段总账本；verified-range 与 External
scratch 的所有 `GovernedArtifactSource` 均接入，Engine 以嵌套 `index_artifact_range_read` 导出。
定向测试证明 1 KiB governor 分块、边界拒绝、准入超时、截断 EOF、backend failure 分类、source
释放后累计和 `u64::MAX` 饱和；production HTTP E2E 证明分页索引产生非零 backend/byte 计数，纯
memtable 当前/历史/closure 读取不改变它。

workspace all-feature 测试、production E2E、strict Clippy、正式文档和架构门禁通过。该结果只关闭
进程内软件计量缺口；未新增 I/O backend，物理 HDD、leaf block、低频计量 CPU 消融和原生双架构
性能仍开放。总账本的成功热路径开销已由 ADR-0126 的持久 warm 30 对消融通过预设门禁，详见
[验证记录](../ARTIFACT_RANGE_IO_VERIFICATION.md)。

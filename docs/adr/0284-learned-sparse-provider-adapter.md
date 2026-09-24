# ADR 0284：learned-sparse 分页 Provider 适配与生命周期边界

- 状态：Partial；buffered/range adapter已实现，完整语义scrub按ADR-0285冻结设计，External/Engine仍开放
- 日期：2026-09-24
- 关联：ADR-0279、ADR-0282、ADR-0283、IndexProvider、IndexMemoryRuntime

## 决策目标

把已验证的四文件分页格式和 base+delta 语义层接入通用索引 SPI，同时保持模型推理、索引构建、查询和生命周期相互独立。首个 adapter 必须支持 typed buffered build、verified-range open、typed query、连续 typed apply、统计、结构校验和受预算 scrub；generic `IndexQuery`/`IndexDelta` 不得成为稀疏 ordinal 与权重的旁路。

实现拆为 `config.rs`、`memory.rs`、`provider.rs` 和 `provider_tests.rs`。格式 codec、目录、查询与 overlay 文件不感知 descriptor/catalog；provider 文件不重新实现 posting 或评分算法。任何源文件保持 3000 行以内。

## 配置和身份

规范 JSON 配置绑定一个完整 `SparseModelIdentity`，以及 build/query/delta/scrub 的全部硬上限。解析必须拒绝未知字段、非规范 JSON、相互矛盾的 page/root/count/byte 限制和模型词表不一致。descriptor 必须精确匹配 provider id、format `1.0`、`LearnedSparse` capability、`DeltaAware`、delete=true、pre-filter=false 和规范配置摘要。

manifest seed 还必须匹配 index id、generation、provider、format、descriptor digest、config digest，并要求 base/delta 水位相等。artifact 文件集合只能是 meta、term directory、postings 和document directory四项；文件长度、摘要与 sparse meta 再做第二层绑定。

## 构建与打开

`ingest_sparse` 接受任意批次数量，但同一 `(tenant, ResourceId)` 只能出现一次；builder 在内存中以全序 map 保存文档，base watermark 取最大 source commit。空 generation 的 watermark 为零。generic `ingest` 对非空输入稳定拒绝。

buffered finish 调用唯一 canonical projector 生成四文件。为了让 build 结果在发布前可查询，生成物以只读内存 range source 重开同一分页读取路径；发布会先释放该临时 index。内存公式必须在 provider 分配前覆盖输入 map、转置 posting、四文件构建、用于重开的第二份只读字节和输出 artifact map，不能以实测后补记代替预准入。

range open 只读取 bounded meta 和两个小根，不预读 posting/document 叶。open-memory 以配置硬上限覆盖根、meta、空 overlay 和 adapter 固定所有权。打开时使用独立的 provider I/O 上限和 deadline；底层 source 的设备调度仍由通用 I/O governor 负责。

## 内存所有权

查询 transient 内存使用 `PagedSparseQueryMemory` 的共享父池。provider adapter 的 retained/peak 所有权由 `IndexMemoryRuntime` 统一预留；`PagedSparseIndex` 内部的 overlay budget 在 adapter 中只作为局部形状上限，不能再次连接同一个全局父池而造成双重收费。直接使用语义层时仍可显式传入共享父池。

typed apply 的计划覆盖旧 overlay 与完整 staged upper bound 同时存活；成功后的 retained 上限使用 staged upper bound，失败后必须验证 resident bytes 没有增长。查询持有旧 `Arc` 时，其内存仍由通用 runtime 的 apply peak 覆盖。

## 查询、权限和降级

`search_sparse` 将内部稳定 top-k 转成 `CandidateSet`，只声明 tenant 过滤 provenance，`authoritative_acl_checked=false`；Engine 仍必须执行权威 ACL、状态、时间与 Evidence 复核。snapshot 必须等于当前 delta watermark。generic `search` 一律返回 `UNSUPPORTED_CAPABILITY`。

overlay 容量达到上限返回可识别的 rebuild 信号，adapter 不清空状态、不回退到 base-only。`flush` 在没有持久 delta generation 前只是返回当前 watermark，不得宣称 overlay 已落盘；Engine 激活前必须据此继续保留 WAL/catch-up 责任。

## 校验和 scrub

`verify` 检查 descriptor、model/config、水位、base目录计数和overlay统计不变量，不扫描全部payload。`scrub` 先从共享查询内存预留固定 buffer，再在 caller I/O/deadline 预算内重算 manifest 中四文件强摘要。只有继续完成 term/document/posting 全语义对应关系时才可返回 `FullArtifact`；首版 adapter 若只完成全字节摘要必须如实返回 `Structural`，不能提高证据等级。

## 验收门禁

- typed build→publish→range open→query 与 resident oracle score bits一致；
- update/delete/insert/noop、snapshot、tenant、重复key、模型漂移、内存/I/O/deadline失败均保持旧水位；
- descriptor、manifest、文件集合、meta和任一payload损坏均fail-closed；
- build/open/apply一字节不足在provider工作前拒绝，drop后父池归零；
- canonical配置、artifact和查询结果在x86-64/ARM64使用固定宽度字段；
- 全工作区测试、strict Clippy、production build、架构和正式文档门禁通过。

External builder、Engine generation激活/恢复、完整语义scrub、真实模型质量与物理HDD/双原生证据仍是后续独立门禁，不因本adapter存在而自动完成。

截至 2026-09-24，已交付规范配置、descriptor/manifest/四文件双重绑定、typed buffered build、同路径内存重开、verified-range open、typed query/apply、统计/verify、全文件强摘要但保持`Structural`等级的scrub，以及通用runtime build/apply内存门禁。构建器跨批次/批内重复key和总entry上限均在live map改变前校验；manifest摘要、total bytes或range metadata漂移在payload打开前拒绝。其余开放项保持上述边界。

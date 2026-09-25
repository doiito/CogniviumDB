# ADR 0282：learned-sparse 分页制品、预算查询与发布恢复

- 状态：Partial；四文件分页、External generation 与 Engine 生命周期已实现，硬件/故障认证仍开放
- 日期：2026-09-24
- 关联：ADR-0279、ArtifactStore、ExternalBuild、HDD、x86-64/ARM64

## 问题与边界

resident weighted-posting oracle 已冻结模型身份、tenant、base+delta 遮蔽、连续水位和 dot-product 语义，但不能支撑超内存数据。分页实现必须复用通用 artifact、page codec、设备容量、外排构建和发布恢复能力，同时保持 learned-sparse 的 record kind 与 BM25 position posting 完全分离。

本 ADR 只规定本地不可变 base generation 及其有界 delta overlay。模型推理仍由 `SparseEmbeddingProducer` 提供，hybrid 仍由 `ranking` 提供；分页索引不得下载模型、执行远程推理或拥有 Engine 权威事务。

## 制品集合与身份

一个 generation 固定包含四个文件：

```text
sparse.meta.json       canonical model/config/shape/watermark binding
sparse.terms.bin       paged B+tree: (tenant, term_id) -> posting extent
sparse.postings.bin    contiguous weighted posting pages
sparse.documents.bin   paged document directory for build/apply/scrub proof
```

四个文件名、record kind、format major 和 magic 都与 lexical 制品不同。`meta`绑定完整 `SparseModelIdentity`、配置摘要、base watermark、document/term/posting/page 数量、三个二进制文件的长度和BLAKE3。外层 Artifact manifest 再绑定相同 descriptor/config/watermark 与逐文件长度/摘要；两层不一致即失败。

所有整数为小端固定宽度。浮点权重保存 canonical finite positive FP32 bit pattern，首版不做 FP16 或定点压缩。任一解码后的 NaN、Inf、非正权重、非递增 term/document、tenant 越界、重复 document、extent 重叠/空洞、计数不守恒或尾随字节都视为损坏。

## 页面与目录

`sparse.postings.bin` 按 `(tenant UTF-8 bytes, term_id, ResourceId bytes)` 全序。一个 term 的 posting extent 连续，由一到多个 continuation page 组成；单条 posting 不跨页。posting 保存 ResourceId、source commit 和 document weight。page header绑定版本、kind、page ordinal、term key、continuation、record count、decoded/encoded长度、codec key、前页CRC链；header CRC、decoded CRC和encoded CRC相互独立。

`sparse.terms.bin` 使用小根、分页叶的B+tree目录，叶项保存term key、posting offset/length/count及首末ResourceId fence。打开只驻留固定上界的小根；查询按query中严格递增的term ordinal下降到必要叶页，只读取命中的posting extent。相邻命中extent仅在物理连续且总长不超过配置的HDD读取窗口时合并，不跨未请求term gap投机读取。

`sparse.documents.bin` 按 `(tenant, ResourceId)` 排序，保存source commit、entry count和document sparse digest。它用于检测重复文档、apply时判断base成员、full scrub计数守恒和备份恢复语义复核，不在普通查询中全量载入。

## 查询与资源合同

查询先验证模型身份、snapshot=current watermark、query `nnz`、result limit 和所有配置上限，再进行任何artifact I/O。每个query term的目录页和posting extent都从调用方 `ResourceBudget` 与provider-local I/O上限同时扣减；deadline在目录下降、每个extent和每批posting边界检查。

候选集合按tenant隔离。base posting若对应document出现在overlay change map中则被遮蔽，overlay posting随后参与同一term；每个唯一ResourceId只扣一次候选预算。预算预检在score map增长前失败，dot-product按term ID固定顺序以f64累加并检查有限性，最终转换为有限正f32，排序为score降序、ResourceId升序。

query memory必须从调用方注入的父池在首个目录/数据读取前预留，覆盖目录页、合并extent buffer、解码页、唯一候选集合、f64 score map、结果和codec session同时峰值。provider open只保留小根、meta、文件句柄和真实owner reservation，不按整个artifact长度收费或载入全部posting。

## 构建、delta与发布

buffered build只用于明确小于硬上限的输入。生产规模走 `ExternalIndexBuilder`：authority projection输出规范document记录；固定内存chunk按document和posting两种tag生成run，经固定fan-in归并后顺序发射documents/postings/term目录/meta。计划在source消费和workspace创建前冻结输入上界、run/fan-in/pass、内存峰值、scratch与final同时占盘、文件数和codec session。

delta commit必须逐序连续。批次先在影子overlay验证模型身份、重复key、upsert/delete/noop、entry总量、posting总量和resident bytes，再一次替换overlay与水位。overlay达到任一硬上限后索引明确降级并请求shadow rebuild，不丢弃base、不返回base-only伪完整结果。

generation遵守building→ready→active状态机。所有文件写入私有namespace，逐文件sync，回读header/页/摘要/full semantic scrub，写meta与manifest，directory sync后才可标记ready；激活使用Catalog CAS。失败、panic、进程退出、磁盘满、旧reader pin和重启reconcile必须保持旧active generation可读，且只删除已证明归属的私有staging。

## 完整性与scrub

open执行文件集合、长度、摘要身份、meta、root和配置上限验证，但不扫描全部posting。按需读取的每页先验证header/encoded CRC，解码后验证decoded CRC、前页链、key fence和record全序，再暴露记录。渐进scrub使用持久游标覆盖所有目录、documents和posting页；full scrub还复算三个文件强摘要、计数守恒、每个term连续性、每个posting对应document及document sparse digest。

CRC使用共通可选硬件加速adapter，强身份使用BLAKE3；CRC不是认证摘要。SIMD、`io_uring`、Direct I/O或更大预读只在独立A/B证明目标介质的P95/P99收益、CPU/RSS/I/O不回退且双原生一致后启用。不能以tmpfs、page-cache热命中或理论压缩比代替物理HDD结论。

## 验收门禁

- 格式：跨架构golden；空/单页/多页/continuation；每个header、CRC、摘要、fence、计数、顺序、截断与尾随损坏失败关闭。
- 语义：resident与paged逐分数bit、排序和tenant oracle一致；base+delta update/delete/noop、连续水位、snapshot和模型身份一致。
- 资源：open/query/build/apply的内存、I/O、候选、deadline及算术少一测试；分配和I/O发生前准入，错误/unwind额度归零。
- 生命周期：external multi-run/multi-pass、发布每个耐久边界的Error/panic/独立进程退出、重开、回滚、reader pin、backup/restore、scrub和损坏隔离。
- 平台：Rust 1.98.1；原生x86-64/ARM64互产互读；物理HDD cold/warm/mixed 30对，报告P50/P95/P99、吞吐、RSS及逻辑/物理I/O。

## 当前完成判定

本 ADR 已先于实现冻结。当前已有resident语义oracle，以及独立`index-sparse-paged`的raw weighted-posting page codec、小根/分页叶term目录、连续posting extent reader、`(tenant, ResourceId)`小根/分页叶document目录、canonical meta、有界四文件builder、分页查询、resident delta组合层与buffered/range Provider adapter：专属magic/version、tenant/term/page/前页链身份、严格ResourceId顺序、canonical有限正FP32、空稀疏文档保留、文档稀疏序列BLAKE3、完整模型/配置/水位/shape/文件长度及BLAKE3绑定、descriptor/manifest双重绑定、根/计数守恒、查询与overlay父级内存准入、连续原子apply、base遮蔽、唯一候选预算、稳定f64点积、双I/O预算、CRC和跨架构golden已自动化验证；ADR-0285再交付完整交叉语义scrub。ADR-0291已实现typed authority stream、受限run/merge和四文件流式final的生产External路径，并由Engine generation使用。压缩页、完整发布故障矩阵、真实模型E2E和双原生物理介质证据仍未完成，状态保持`Partial`；delta、provider、scrub与External细节见[ADR-0283](0283-paged-sparse-delta-provider.md)、[ADR-0284](0284-learned-sparse-provider-adapter.md)、[ADR-0285](0285-learned-sparse-full-semantic-scrub.md)和[ADR-0291](0291-learned-sparse-external-generation.md)。

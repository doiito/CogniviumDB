# ADR-0277：有界语义安全 Profile 导出

- 状态：Implemented；完整标准profile、独立共享内存owner、物理HDD与原生ARM64性能认证开放
- 日期：2026-09-24
- 关联：语义设计、Ontology/Projection 设计、ADR-0180

## 1. 问题

当前语义事务持久化原始输入、固定 Context 证明、expanded canonical JSON 和 dataset digest，但读取面只能返回
内部记录。需求矩阵仍明确缺少 compacted JSON-LD 与 N-Quads 导出；现有设计文档中的 compact 声明没有实现证据。
直接返回原始输入不能证明它与当前读取的历史版本、Context generation 和 canonical dataset 一致，也不能作为确定性
RDF 交换格式。

导出是面向不可信输入的只读操作。它不得加载远程 Context、借用当前 active Context 替换历史固定 Context、在持有
Engine 状态锁时做格式转换，或以“支持 N-Quads”暗示 blank-node canonicalization 和完整 JSON-LD 1.1 一致性。

## 2. API 与证明

新增 `GET /v1/semantic/documents/{id}/export`，复用 `semantic.read` 授权。查询参数为：

- `format=compacted_json_ld|n_quads`，缺省 `compacted_json_ld`；
- `snapshot_seq`，语义与现有 document read 相同；
- `maximum_bytes`，缺省 4 MiB、范围 1..64 MiB；
- `deadline_ms`，缺省 1,000、范围 1..30,000。

Engine 返回版本化 `SemanticDocumentExport` 收据，绑定 document ID/version、实际读取 snapshot、Context hash/generation、
原 dataset digest、输出格式/media type、精确 UTF-8 字节数与 BLAKE3 content digest。HTTP body 是实际交换内容，
`Content-Type` 分别为 `application/ld+json; charset=utf-8` 和 `application/n-quads; charset=utf-8`；确定性证明通过
响应 header 暴露，响应固定 `private, no-store`。跨 tenant 和不存在对象统一为 NotFound。

## 3. Compacted JSON-LD 合同

`semantic` crate 增加 Engine 无关的确定性 compactor：

1. 先重算 expanded canonical JSON、dataset digest、processing profile 和 Context digest，任何持久证明漂移均失败关闭；
2. inverse Context 只来自该文档固定 hash/generation 对应的本地已注册 Context；term、`@vocab`、`@base`和 prefix
   候选只有在用同一 Context 重新展开后逐值等于原 IRI 时才可采用，按最短再字节序稳定选择；
3. singleton、`@id`/`@vocab` typed value、datatype 和 language scalar 只在重新展开不改变 expanded 值时折叠；
4. compact 完成后立即用同一 Context 重新执行安全 profile processor，canonical bytes 与 dataset digest 必须完全相等；
5. HTTP 输出嵌入注册 Context 的本地 `@context` 值。数组根用无名 `@graph` 包装；该内联 Context 仅用于导出，
   不放宽摄取端“必须引用注册 hash、禁止 inline/remote Context”的规则。

最终 JSON 使用既有 canonical JSON encoder，因而 key 顺序和内容摘要不依赖 HashMap 或平台顺序。

## 4. N-Quads 合同

N-Quads writer只处理当前 safe profile 可无损映射的 named-node dataset：

- subject、predicate、IRI object 和 named graph 均必须是 absolute IRI；blank node 始终拒绝；
- `@type`映射为 RDF type；IRI引用、字符串、language、显式datatype、boolean、integer和JSON number使用确定性词法；
- nested named node递归发射，`@graph`使用包含对象的 `@id`作为graph name；重复quad去重后按完整 UTF-8 行排序；
- IRI和literal按N-Triples转义规则编码，不允许换行或控制字符逃逸记录边界；
- property-bearing anonymous node、null literal、非法language tag、复合datatype或未知keyword失败关闭，不静默丢事实。

无 blank node 时，上述排序是本 profile 的确定性数据集序列化；它不是通用 RDF dataset canonicalization。Ontology 派生
记录不混入 canonical truth 导出，未来若需要必须用独立显式选项和 provenance graph 合同。

## 5. 资源、锁与失败语义

Engine只在短持锁区复制目标历史版本和其固定 Context record，编译、compact、round-trip 和 N-Quads 发射均在锁外。
kernel在递归与每个quad处检查同一个绝对 deadline。N-Quads在插入唯一行及最终拼接前检查 checked byte 累计；
JSON-LD在最终 canonical encode 后检查精确 UTF-8 长度。超过调用上限返回可重试 `SEMANTIC_EXPORT_LIMIT`，不返回
部分 body；格式/证明漂移是 non-retryable。该上限约束本次输出，不冒充 socket/TLS、客户端复制或完整进程 RSS 治理。

## 6. 验证门禁

1. kernel golden覆盖term/vocab/base/prefix、typed IRI、datatype、language、数组、nested named node和named graph；
2. compact→expand的canonical bytes/digest逐字节一致，输入key顺序不改变两种输出；
3. N-Quads覆盖转义、datatype、graph、排序/去重，以及anonymous/null/language/上限/deadline失败；
4. Engine覆盖历史snapshot固定旧Context、损坏proof失败、跨tenant隐藏及状态锁外执行边界；
5. HTTP覆盖授权、media type、proof headers、精确body、1-byte-short无部分输出和重启一致性；
6. production semantic benchmark逐轮校验两种输出的byte length和BLAKE3稳定性，并分别报告P50/P95/P99；
7. OpenAPI、正式文档、全workspace测试、strict Clippy、production build和现有E2E保持通过。

该基准只计量内存中的safe-profile转换，不含Engine锁、WAL/fsync、HTTP/TLS或物理介质I/O；它不能替代持久盘、
冷缓存或原生ARM64容量认证。

完整JSON-LD标准用例、blank-node canonicalization、全库流式导出、derived provenance graph、Arrow/Cypher导出、
独立共享内存owner及物理HDD/原生ARM64性能证据继续保持开放，不能由本ADR的safe-profile实现代替。

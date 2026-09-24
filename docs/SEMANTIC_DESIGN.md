# JSON-LD、Shape、Ontology 与类型化投影设计

状态：Safe profile、ShapeSet v1、Ontology/Projection kernel、durable catalog、shadow build、canonical document transaction及有界compacted JSON-LD/N-Quads导出已实现；完整标准 profile 继续按需求矩阵推进

## 目标与边界

语义层把外部 JSON-LD 转换为确定、可验证、可版本化的 canonical truth，再由 generation 化投影产生热属性。它不在事务路径访问网络，不执行脚本或任意规则。Context、Shape、Ontology 和 Projection 均按 tenant 隔离，内容寻址且只增不改；激活是带 expected generation 的 durable 事务。

首个安全 profile 支持本地 Context、term/compact IRI、`@id`、`@type`、`@value`、`@language`、`@vocab`、`@base`、数组、named graph 和类型映射。远程 Context、`@import`、递归定义、blank node、reverse/list/set/index 容器以及未知关键字 fail-closed。拒绝 blank node 后，canonical dataset 可用排序后的 expanded named-node JSON 表示；这不是 blank-node dataset canonicalization 的替代，后续只有通过标准一致性测试后才能扩大 profile。

## 模块边界

```text
semantic-api crate
├── canonical_json      确定性 JSON 编码与 typed digest
├── context_compiler    安全本地 Context → immutable ActiveContext
├── jsonld_processor    expand / compact / flatten safe profile
├── shape_compiler      Shape document → bounded validation program
├── shape_validator     focus node / property constraint report
├── ontology            subclass/subproperty/domain/range 有界闭包
└── projection          canonical node → typed field mutation

engine
├── durable semantic catalog and activation
├── tenant/policy/commit coordination
└── ingestion gate + canonical truth persistence
```

`semantic-api` 不依赖 Engine、HTTP、WAL、存储或具体索引。它只接收不可变输入和显式 `SemanticBudget`，输出稳定 DTO/错误码。Engine 是唯一持有事务状态和 active generation 的组合根。

## Canonical JSON 与 Context

Canonical encoder 递归按 UTF-8 key 排序、使用无额外空白的 JSON 字符串转义和稳定数字编码。注册 Context 时执行：

1. 检查 1 MiB、64 层、100,000 节点和 term 数上限；
2. 禁止远程引用、`@import` 和安全字段重定义；
3. 编译 term definition，检测重复 IRI、alias 冲突和递归；
4. 保存 canonical document、compiled digest 和 content digest；
5. 同一 `context_id` 的新内容产生新 generation，不覆盖历史。

摄取文档必须显式引用已注册 hash。processor 不读取 document 内远程 URL，不把任意 `@context` 当作授权来源。输出包含 `expanded_document`、`canonical_bytes`、`dataset_digest`、Context generation 和处理 profile。

## Shape Core Profile

Shape 文档使用稳定 JSON DTO 表达 node shape 与直接 property path。首批约束：`minCount`、`maxCount`、`datatype`、`nodeKind`、`minLength`、`maxLength`、`minInclusive`、`maxInclusive`、`in`、`hasValue`、`closed`。所有约束对同一 focus node 合取；报告逐项包含 shape、path、constraint、severity 和安全消息。

复杂 property path、递归 shape、规则脚本和外部查询在 profile v1 拒绝。Shape 编译限制 property 数、枚举大小和字符串长度；验证限制 focus node、访问 value 数、内存与 deadline。ill-formed shape 是注册失败；预算耗尽是 validation failure，不能当作 conform。

Active ShapeSet 用 target kind 选择 Resource/Entity/Artifact/Chunk 或 Observation。写事务在 WAL append 前验证；Violation severity 导致拒绝，Warning/Info 进入审计和响应。Shape generation/digest 写入对象语义元数据，保证回放可复现。

## Ontology 与推理

Ontology profile 只允许 named IRI 上的 `subClassOf`、`subPropertyOf`、`domain`、`range` 和显式 alias。注册时检测循环、限制边数和闭包大小，生成确定性传递闭包及 digest。推理结果记录 derivation rule、premise IDs、ontology generation 和 commit sequence；它是可重建派生数据，不能覆盖原始 Claim。

详细数据契约、generation 状态机、semantic document 事务和验收门禁见 [Ontology 与类型化投影设计](ONTOLOGY_PROJECTION_DESIGN.md)。

## 类型化投影

ProjectionRule 将 canonical IRI 映射到目标 kind/field/datatype/cardinality。新规则先对固定 snapshot shadow build，验证失败不修改 canonical truth；activate/rollback 复用 generation catalog 模式。原始 canonical node、Context/Shape/Ontology/Projection generations 和 dataset digest 始终可回读。

## API

- `POST /v1/schema/contexts`：注册并编译 Context。
- `POST /v1/schema/shapes`、`GET /v1/schema/shapes`：注册/list ShapeSet。
- `POST /v1/schema/shapes/{id}/activate`：CAS 激活。
- `POST /v1/semantic/process`：按已注册 context hash expand/flatten/canonicalize，不持久化。
- `POST /v1/semantic/documents`：验证后持久化 canonical truth、派生证明和 projection 状态。
- `GET /v1/semantic/documents/{id}`：返回 canonical 表示与 generation proof。
- `GET /v1/semantic/documents/{id}/export`：按固定历史snapshot和Context证明导出compacted JSON-LD或排序N-Quads；具有明确deadline与输出字节硬上限。
- `GET /v1/semantic/documents/{id}/derived`：返回 snapshot 可见的本体派生。
- `POST /v1/schema/projections/{id}/build` 与 `/activate`：固定快照 shadow build 和 CAS 切换。
- `GET /v1/projections/{id}/rows`：读取 active 或显式 A/B generation 的 typed rows。

目标权限模型要求独立 schema capability。当前 bearer 模型只能证明 tenant，因此 v1 允许 tenant 管理自己的 Context/ShapeSet，不能管理其他 tenant；细粒度 schema-admin capability 在安全追踪矩阵中仍是发布门禁，未实现前不得把 tenant key 当作职责分离证明。

## 恢复与升级

WAL 保存原始 canonical schema document、compiled digest、generation 和 activation fact，不保存进程内 program。恢复重新编译并比对 digest，不一致即 fail-closed。旧 profile version 保留对应 compiler；未知 major 拒绝打开。Checkpoint/backup 必须覆盖 schema catalog 与 canonical truth。

## 验收门禁

- canonical JSON property/fuzz：key 顺序、Unicode、数字、深度、节点和大小边界；
- Context：term/IRI/type/language、数组、未知关键字、远程/递归/安全字段拒绝；
- expand/compact/flatten round-trip 与公开标准用例的声明子集对拍；
- Shape：每个约束、closed、多 violation、ill-formed、预算/递归、跨租户；
- durable catalog：幂等、CAS 冲突、恢复、checkpoint、backup、损坏 compiled digest；
- 摄取：验证发生在 WAL 前，拒绝不提高 commit sequence；
- E2E：注册→激活→process→写入→导出→重启一致；导出同时验证media type、proof headers和1-byte-short无部分body；
- 性能：canonicalization、shape validation和两种导出的文档大小/属性数分层P95/P99；导出基准逐轮核对长度与摘要。

## 未完成即不得宣称

只有完整标准测试套件通过后才能宣称完整 JSON-LD 或 Shape Core 一致性；只有 blank-node canonicalization 与相应测试完成后才能宣称通用 RDF dataset canonicalization。当前N-Quads只接受可无损映射的named-node canonical truth，anonymous/null/非法language失败关闭，Ontology派生不静默混入。导出proof headers和处理结果中的profile字段防止调用方把受限能力误认为完整标准实现；详细合同见[ADR-0277](adr/0277-bounded-semantic-safe-profile-export.md)和[语义导出验证记录](SEMANTIC_EXPORT_VERIFICATION.md)。

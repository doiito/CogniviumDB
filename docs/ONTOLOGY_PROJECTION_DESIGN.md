# Ontology 与类型化投影设计

状态：Implemented for the documented bounded profile；完整标准 profile 与长期规模认证仍按需求矩阵推进

## 目标与非目标

本模块在 canonical semantic document 之上提供受控本体闭包、可解释派生和面向查询的类型化行。Canonical document 是唯一权威输入；Ontology inference 和 typed projection 都是可重建派生状态，不能覆盖、删除或改变 canonical truth。

首个 profile 支持 named IRI 上的 `subClassOf`、`subPropertyOf`、`domain`、`range`、定向 alias 和对称 same-as 对齐，以及直接属性到类型化字段的映射。它不执行任意规则语言，不实现开放复杂度推理，不进行不可逆实体合并，也不把投影结果当作事实来源。

## 模块边界

```text
cognivium-semantic
├── ontology_compiler     document -> bounded immutable closure
├── ontology_inference    canonical named nodes -> derived statements
├── projection_compiler   rule document -> bounded mapping program
└── projection_executor   canonical named nodes -> typed rows / diagnostics

engine
├── tenant schema catalogs and active generations
├── durable registration and CAS activation
├── canonical semantic document transaction
├── derived-row generation ownership
└── recovery proof verification
```

纯 semantic crate 不依赖 HTTP、Engine、WAL、Storage 或具体 IndexProvider。所有算法只接收不可变 DTO、显式 limit 和 deadline。Engine 是 durable generation 与 commit sequence 的唯一所有者。

## Ontology 文档与闭包

Ontology document 的稳定 DTO 为：

```json
{
  "axioms": [
    {"kind":"subclass", "subject":"urn:type:Employee", "object":"urn:type:Person"},
    {"kind":"subproperty", "subject":"urn:worksFor", "object":"urn:memberOf"},
    {"kind":"domain", "subject":"urn:worksFor", "object":"urn:type:Person"},
    {"kind":"range", "subject":"urn:worksFor", "object":"urn:type:Organization"},
    {"kind":"alias", "subject":"urn:legacy:name", "object":"urn:name"},
    {"kind":"same_as", "subject":"urn:id:a", "object":"urn:id:b"}
  ]
}
```

编译器验证绝对 named IRI、唯一 axiom、边数、闭包边数、深度和 deadline。Subclass、subproperty 和 alias 图拒绝环；same-as 使用确定性等价类并选择 UTF-8 字节序最小 IRI 作为计算代表，但只返回映射证明，不删除来源身份。编译结果按 axiom 排序计算 digest，并预计算：

- class 与 property 的自反传递闭包；
- 继承后的 domain/range；
- alias 终点；
- same-as 等价类代表。

推理只对 canonical named nodes 执行。显式 type 可推出 superclass；predicate 可推出 subject domain；IRI object 可推出 range type；subproperty 可推出上位 predicate。每条派生结果包含稳定 statement ID、rule、premise、ontology digest/generation。显式陈述与重复派生去重，达到派生数或 deadline 上限时整次推理 fail-closed，不返回不完整结果。

## Projection Rule 与 typed row

Projection document 的稳定 DTO 为：

```json
{
  "rules": [{
    "rule_id": "person-v1",
    "target_type": "urn:type:Person",
    "target_kind": "entity",
    "fields": [
      {"source":"@id", "target":"canonical_id", "datatype":"iri", "cardinality":"one", "required":true},
      {"source":"urn:name", "target":"name", "datatype":"string", "cardinality":"one", "required":true},
      {"source":"urn:tag", "target":"tags", "datatype":"string", "cardinality":"many", "required":false}
    ]
  }]
}
```

Compiler 要求 rule ID 和 target field 唯一，source 为 `@id`、`@type` 或绝对 IRI，target 是受限标识符；支持 `string`、`integer`、`number`、`boolean`、`iri`、`json` 及 `one|many` cardinality。规则和 field 排序后计算 digest，因此输入数组顺序不影响 generation identity。

Executor 用显式 type 与 Ontology 推导 type 匹配规则，生成：

- tenant、semantic document ID/version；
- canonical node ID、rule ID、target kind；
- typed fields；
- canonical dataset、Context、Ontology、Projection digest/generation；
- generation watermark 与稳定 row ID。

缺少 required 字段、`one` 收到多个值或 datatype 转换失败会令该 projection generation 对该文档失败。失败诊断保留在 canonical document 元数据中，canonical truth 仍可提交；不得发布部分 typed rows。

## Durable catalog 与状态机

Ontology 和 ProjectionSet 都使用 `(tenant, schema_id, generation)` 不可变键：

```text
registered -> active -> retired
     |          ^          |
     +----------+----------+
          CAS activate / rollback
```

同一 ID 的同内容注册幂等返回原 generation；不同内容递增 generation。激活请求必须携带 `expected_active_generation`，不匹配时不写 WAL。恢复时从原始 document 重新编译并核对 compiled digest；未知 profile、digest 不一致、generation 非单调或 activation 前不存在 registration 都令数据库 fail-closed。

Projection generation 在激活前对固定 semantic snapshot 完成 shadow build；build report 保存 snapshot、输入文档数、输出行数、失败数和 result digest。存在失败时状态为 `failed`，不得激活。`ready` generation 激活后，新 canonical document 在同一提交中携带该 generation 的 typed rows 或明确失败诊断。旧 generation 保留供 A/B 读取与回滚。

## Semantic document 事务

写请求显式携带已注册 Context hash，以及可选 Ontology ID 和 ProjectionSet ID；未指定时使用 tenant 对应 ID 的 active generation。处理次序固定：

1. 鉴权、租户、幂等键、版本与输入上限；
2. Context proof 复编译与 expand/canonicalize；
3. active Shape gate；
4. Ontology inference；
5. Projection execution；
6. 构造 canonical record、derived statements、typed rows 和 outbox；
7. 单条 WAL append + sync；
8. 发布内存状态与 active index delta。

Shape 或推理失败拒绝整个写事务且不占 commit sequence。Projection 失败仍提交 canonical record，但记录 `projection_status=failed` 且 typed rows 为空，以保持 canonical truth 与派生可用性的隔离。

更新使用 `expected_version`，关闭旧 system interval 并产生新版本；历史 snapshot 可回读。删除同样生成 tombstone，派生行按 system interval 隐藏，不物理抹除审计历史。

## API

- `POST/GET /v1/schema/ontologies`
- `POST /v1/schema/ontologies/{id}/activate`
- `POST/GET /v1/schema/projections`
- `POST /v1/schema/projections/{id}/build`
- `POST /v1/schema/projections/{id}/activate`
- `POST /v1/semantic/documents`
- `GET /v1/semantic/documents/{id}`
- `GET /v1/semantic/documents/{id}/derived`
- `GET /v1/projections/{projection_set_id}/rows`

Catalog、document 和 row API 都从 bearer 映射 tenant，不接受请求体 tenant。Schema 管理在当前版本仍是 tenant capability；独立 schema-admin/RBAC 仍是发布门禁。

## 资源与安全上限

- Ontology：最多 10,000 axioms、100,000 closure edges、1,024 inference depth、100,000 derived statements；
- Projection：最多 1,024 rules、每规则 256 fields、每文档及单次 shadow generation 最多 10,000 rows、100,000 extracted values，durable build payload 小于 WAL frame 上限；
- schema document 与 semantic document 沿用 1 MiB、64 层和 deadline 上限；
- 所有 checked arithmetic 溢出、预算耗尽和未知字段均 fail-closed；
- 错误不回显完整用户 payload，日志与 metrics 不包含 canonical 文本。

## 验收门禁

- compiler：排序稳定 digest、重复/环/非法 IRI、closure 爆炸与 deadline；
- inference：subclass/subproperty/domain/range、same-as/alias、证明、去重、确定性；
- projection：每种 datatype/cardinality、required、类型继承匹配、无部分发布；
- catalog：幂等注册、generation 单调、CAS 冲突、failed generation 禁止激活、回滚；
- transaction：Shape/推理失败在 WAL 前，Projection 失败不破坏 canonical truth；
- isolation：跨 tenant 的 Context/Ontology/Projection/document/row 均不可见；
- recovery：WAL、checkpoint、backup/reopen 后 proof、active generation、历史与 rows 一致；
- E2E：register -> build -> activate -> semantic ingest -> derived/row read -> restart；
- 非功能：闭包和 projection 分层 P50/P95/P99、峰值输入、恶意膨胀拒绝、容器构建。

# Claim 图索引详细设计

状态：Implemented；实现决策与验收范围见 [ADR-0026](adr/0026-persistent-csr-csc-graph-provider.md)

## 目标与边界

首个图存储纵向切片为 verified/contested current Claim 提供持久、双向、有界的关系展开。Claim ledger、MVCC、tenant、状态、双时态和 Evidence 仍由 Engine 权威状态判定；graph index 是可删除、可隔离、可重建的候选 provider。

本切片不改变查询语言关系语义，不把 ANN 邻接作为知识关系，不实现无界路径，也不在 graph artifact 保存原始 Claim 文本、Evidence 或 ACL 内容。

## 模块与依赖方向

```text
types/common ────────┬──> graph-topology   generic dense ordinal + CSR/CSC invariants
                     └──> index-api        GraphEdgeDelta / GraphExpand envelope
                              │                       │
                              └──────────┬────────────┘
                                         v
                                    index-graph       artifact + overlay + traversal + provider
                                         │
                                         v
                                  engine/retrieval    lifecycle composition + authority verification
```

`graph-topology` 不依赖 Index SPI。`index-graph` 不依赖 Engine model。Engine 只通过 `IndexProvider`、`MutableIndex` 和 `CandidateSet` 装配 provider。每一职责使用独立源文件，CI 继续强制单文件不超过 3,000 行。

## 逻辑映射

一条 Claim 映射为：

```text
edge_id           = claim.id
tenant            = claim.tenant_id
source            = claim.subject
destination       = claim.object.resource_id() or none
relationship_type = claim.predicate
valid interval    = [claim.valid_from, claim.valid_to)
source_commit     = claim.system_from or fixed shadow snapshot
```

source/destination 使用 tenant-qualified vertex key，防止相同 canonical identity 跨 tenant 连边。相同 source、destination 和 predicate 的多个 Claim 由不同 edge ID 独立保存。destination 缺失的文字值 Claim 仍进入 source CSR，使同 subject Claim 可互相发现。

## 物理格式

### Edge rows

edge row 按 `(tenant, edge_id)` 严格升序：source vertex ordinal、可选 destination ordinal、relationship type、valid interval、source commit。row count 必须与 topology edge count 相同，row 的 edge/source/destination 必须逐项匹配 topology。

### CSR/CSC

vertex dictionary 按 tenant 和 ID 排序。CSR offsets 给出每个 source vertex 的 edge ordinal slice；CSC offsets 给出每个 destination vertex 的 edge ordinal slice。slice 内按 edge key 排序。source-only edge 只进入 CSR；self-loop 分别在 CSR 和 CSC 出现一次；多重边保持各自 edge ordinal。

所有 count/offset 使用固定宽度 little-endian 整数。decoder 的配置上限是安全边界，不是预分配提示；长度乘加全部 checked，未知版本、非规范顺序、尾随数据和不完整文件 fail-closed。

## Delta overlay

overlay 只保存 base watermark 之后的最终 edge override：

```text
changes[(tenant, edge_id)] = Some(EdgeDocument) | tombstone
out_delta[(tenant, source)] = ordered edge IDs
in_delta[(tenant, destination)] = ordered edge IDs
```

更新先移除该 edge 的旧 overlay posting，再插入新 posting；查询 base slice 时跳过 `changes` 中存在的 edge，随后合并 delta slice。这样同一 edge 不会同时从 base 和 overlay 返回。delete 保留 tombstone 直到下一个 base generation，保证 base edge 不复活。

整批 apply 的 preflight 计算唯一受影响 key、最终 live edge 数和最终 overlay key 数，验证所有 graph payload 后才原地提交。watermark 允许同 sequence 的批内多 edge，但不允许跨批倒退。noop 只推进 watermark。

## 遍历算法

查询输入先去重并排序 seed edge。每一 hop：

1. 读取 frontier edge 的 current overlay-or-base row，得到 endpoint 集合；
2. 对 endpoint 按序读取 base CSR、base CSC、out delta、in delta；
3. 应用 override/tombstone、tenant、relationship type、有效区间和 visited 过滤；
4. 形成稳定的下一层 edge ID；
5. 以 `(hop, edge ID)` 顺序输出，达到 limit 后不进入更深层。

seed 仅作为 frontier，不进入返回集合。环通过 visited edge 集终止。每 256 次 row/ordinal 访问检查 absolute deadline；读取 artifact 邻接按固定字节模型消耗 I/O budget。若 limit 大于剩余 candidate budget，仅当实际唯一输出超过预算时失败；成功时由 provider 出口一次性消费实际候选数。

`CandidateSet.authoritative_acl_checked=false`。Engine 根据请求 snapshot/valid time 再验证 Claim tenant、状态、system/valid interval 和删除状态；GraphRAG 最终 EvidenceBundle 仍执行 Evidence ownership 与 snapshot 检查。

## 生命周期与故障处理

shadow build 固定 durable head，将所有 current verified/contested Claim 转成 graph delta，构造并验证 base，发布 artifact 后重开再验证。catch-up 从 artifact delta watermark 应用后续 Claim 版本，activation 以 catalog CAS 切换新 reader；旧 reader 由 `Arc` lease 保活。

以下任一情况禁止使用候选并触发权威 fallback：

- query snapshot 超过 runtime watermark；
- active descriptor 未声明 `GraphExpand`；
- artifact、CSR/CSC、edge row 或 overlay verify 失败；
- delta overlay 超 admission；
- deadline、candidate 或 I/O budget 不足；
- provider 返回 domain/snapshot/ID/score 不合法。

持续写入使 overlay 超限时，通用 self-healing queue 从新的固定 snapshot 重建，而不是无限放大 delta 内存。

## 可观测性

健康与查询 trace 至少公开：logical index、runtime/catalog generation、base/delta watermark、artifact bytes、edge/vertex/adjacency/overlay counts、requested/actual hops、visited adjacency、候选数、权威过滤数、actual backend 和 degradation reason。内容字段、跨租户存在性和 endpoint 原文不进入日志或 Explain。

## 测试与性能方法

正确性以独立 `BTreeMap<endpoint, edges>` oracle 为准，覆盖固定 fixtures 与确定 seed 随机操作序列。每个 provider 结果在 Engine 再与现有权威 GraphRAG 遍历结果对拍。持久性测试必须在 build 后追加 upsert/delete/noop，重开 artifact、catch-up 后再次对拍。

首个已落盘基准使用 100k Claim 低度链和追加 delta，每轮以独立全量 adjacency oracle 对拍，并报告 build、artifact size、reopen、2-hop P50/P95/P99、访问 ordinal、candidate 和 delta apply。偏斜高出度、并发读写、冷缓存、超内存分段与后台重建干扰仍须独立认证。单线程热缓存数字不外推为并发或持久介质 SLA；具体结果见 [性能验证报告](PERFORMANCE.md)。

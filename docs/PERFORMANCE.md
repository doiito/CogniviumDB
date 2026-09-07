# 性能验证报告

## 精确 provider 基线

日期：2026-09-07。构建：`production`（thin LTO、单 codegen unit、overflow checks）。硬件：Intel Core i9-14900KF，32 个逻辑 CPU，WSL2 Linux 6.18。数据目录：`/tmp` tmpfs。负载：1,000 条串行 strict ingest，每条包含 Evidence、短文本和 3 维向量；随后 200 次选择性全文词项 `42` + 向量 + 2-hop 查询，每次最多 100 个候选和 30 条 Evidence。

```json
{
  "records": 1000,
  "persistent_indexes": false,
  "write_seconds": 0.0141111,
  "writes_per_second": 70866.20,
  "index_build_millis": null,
  "artifact_bytes": 0,
  "query_iterations": 200,
  "query_p50_micros": 655,
  "query_p95_micros": 968,
  "query_p99_micros": 1160,
  "database_bytes": 2151376,
  "commit_seq": 1000,
  "text_index_generation": 1,
  "vector_index_generation": 1
}
```

## 持久 BM25/ANN 集成基线

同一构建、机器、数据与查询口径。在摄取后构建并激活 BM25 和确定性分层向量图；构建时间同时包含两个 generation 的制品编码、原子发布、hash 重开、结构校验和激活提交。

```json
{
  "records": 1000,
  "persistent_indexes": true,
  "write_seconds": 0.0141862,
  "writes_per_second": 70491.04,
  "index_build_millis": 155,
  "artifact_bytes": 1621870,
  "query_iterations": 200,
  "query_p50_micros": 2970,
  "query_p95_micros": 3275,
  "query_p99_micros": 3793,
  "database_bytes": 3777947,
  "commit_seq": 1004,
  "text_index_generation": 2,
  "vector_index_generation": 2
}
```

在 1,000 条数据上，持久 provider 的固定图搜索、exact rerank 和双通道合并开销高于内存精确路径，因此它不是小数据默认值。本结果的意义是固定正确性、构建/制品体积和延迟回归口径，不是证明加速；是否切换默认值必须由 10k/100k/1m 分层基准和目标工作负载的交叉点决定。

正确性检查要求每次查询至少返回一个事实，最终提交序列必须等于写入数。该结果验证 CPU 路径和回归阈值，不代表持久介质性能：tmpfs 的 `sync_data` 不等价于 NVMe/HDD 断电耐久。发布性能声明前必须在目标介质上分别进行冷/热缓存、并发、后台备份、故障恢复和 30 天混合负载测试。

精确 provider 最坏复杂度随索引条目数线性增长；持久 provider 已可显式启用，但尚未完成 10k/100k/1m、冷缓存、并发写入和超内存数据认证。在这些门禁完成前，两组基线都只用于发现版本回退，不作为容量承诺。

## Semantic kernel 基线

同日、同一 production 构建执行 10,000 次 663-byte named-node document。每次包含 64 个多值 tag；Ontology 产生 5 条 subclass/subproperty/domain/range 派生，Projection 产生 1 行并检查 IRI/string/many cardinality。单位为纳秒：

| 阶段 | P50 | P95 | P99 |
|---|---:|---:|---:|
| Context expansion + canonicalization | 19,700 | 23,700 | 32,400 |
| Ontology inference | 14,300 | 18,800 | 28,000 |
| Typed projection | 8,000 | 9,700 | 14,500 |

命令：`target/production/cognivium-semantic-bench --iterations 10000`。基准包含每轮 deadline 检查和确定性 digest，不包含 WAL/fsync、HTTP、shadow snapshot 扫描或大型 Ontology 编译；后者必须在目标数据分布与持久介质上另行容量认证。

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

## 10k 成本规划与稳定排序基线

日期：2026-09-08。使用同一台主机、`production` 构建和 `/tmp` tmpfs；串行写入 10,000 条记录后执行 100 次 `Claim` 全集扫描、snapshot/tenant 统计、物理规划、`subject DESC` 稳定 Top-100。每次均校验恰好返回 100 行，且计划必须实际选择 `AuthorityClaimScan + StableTopWindow`。

```json
{
  "records": 10000,
  "persistent_indexes": false,
  "write_seconds": 0.1554343,
  "writes_per_second": 64335.86,
  "query_iterations": 100,
  "planner_query_p50_micros": 4441,
  "planner_query_p95_micros": 6119,
  "planner_query_p99_micros": 7327,
  "planner_physical_operators": [
    "AuthorityClaimScan",
    "StableTopWindow"
  ],
  "database_bytes": 21641814,
  "commit_seq": 10000
}
```

此基线覆盖 10k 单表计划与排序窗口，不等同于 10k 多关系 join 容量认证，也不构成持久介质或并发 SLA。后续仍需补齐高/低选择性 join、100k、冷缓存和并发混合负载矩阵。

## 10k provider-neutral access path 基线

日期：2026-09-08。同一主机、`production` 构建和 `/tmp` 数据目录。写入 10,000 个 current Resource，构造单行 exact/prefix/string-range/valid-time 命中和两个高边际、单行交集的偏斜属性；分别执行 100 次查询，并以命中全集的 authority scan 作对照。基准每轮强制校验结果数、planned/actual operator、无降级、候选数和权威复核行数。

| 路径 | P50 | P95 | P99 | Candidate | 权威复核/扫描 |
|---|---:|---:|---:|---:|---:|
| ExactIndexLookup + incremental statistics | 790 µs | 871 µs | 1,046 µs | 1 | 1 |
| PrefixIndexLookup + incremental statistics | 1,613 µs | 2,044 µs | 3,062 µs | 1 | 1 |
| RangeIndexLookup + incremental statistics | 1,621 µs | 1,932 µs | 2,445 µs | 1 | 1 |
| TemporalIndexLookup + incremental statistics | 5,201 µs | 6,704 µs | 7,634 µs | 1 | 1 |
| CandidateIntersect (2 paths) + incremental statistics | 2,142 µs | 2,532 µs | 2,853 µs | 1 after intersection | 1 |
| AuthorityResourceScan + incremental statistics | 9,007 µs | 10,329 µs | 16,082 µs | — | 10,000 |

本轮写入耗时 11.920537556 秒（838.89 writes/s），数据库 10,424,432 bytes，最终 commit sequence 为 10,000。命令：`target/production/cognivium-query-access-bench --data-dir <empty-dir> --records 10000 --query-iterations 100`。写入结果受宿主文件同步行为影响，不与此前独立进程的 tmpfs 数字直接比较；查询分位来自同一进程、同一数据集，适合比较本轮六种访问路径。

该结果证明访问路径与增量统计目录被真实执行且在此分布上降低端到端延迟，不是一般化 SLA。100k、并发、冷缓存、valid-time 分桶和目标持久介质认证完成前，不外推该比值。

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

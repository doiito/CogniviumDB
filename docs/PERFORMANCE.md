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

日期：2026-09-08。同一主机、`production` 构建和 `/tmp` 数据目录。写入 10,000 个 current Resource，构造单行 exact/prefix/string-range/numeric-range/同字段 bounded string-range/同字段 bounded numeric-range/valid-time 命中和两个高边际、单行交集的偏斜属性；分别执行 100 次查询，并以命中全集的 authority scan 作对照。数值字段有 10,000 个 distinct integer，用于同时覆盖有序 posting 与数值统计解析。基准每轮强制校验结果数、planned/actual operator、无降级、候选数和权威复核行数。

| 路径 | P50 | P95 | P99 | Candidate | 权威复核/扫描 |
|---|---:|---:|---:|---:|---:|
| ExactIndexLookup + incremental statistics | 4 µs | 6 µs | 53 µs | 1 | 1 |
| PrefixIndexLookup + incremental statistics | 435 µs | 599 µs | 1,736 µs | 1 | 1 |
| String RangeIndexLookup + incremental statistics | 4 µs | 6 µs | 26 µs | 1 | 1 |
| Numeric RangeIndexLookup + incremental statistics | 1,848 µs | 2,194 µs | 4,966 µs | 1 | 1 |
| Bounded String RangeIndexLookup + incremental statistics | 5 µs | 6 µs | 23 µs | 1 | 1 |
| Bounded Numeric RangeIndexLookup + incremental statistics | 1,923 µs | 2,197 µs | 2,899 µs | 1 | 1 |
| TemporalIndexLookup + incremental statistics | 2,748 µs | 3,895 µs | 4,243 µs | 1 | 1 |
| CandidateIntersect (2 paths) + incremental statistics | 1,079 µs | 1,249 µs | 1,596 µs | 1 after intersection | 1 |
| AuthorityResourceScan + incremental statistics | 8,869 µs | 10,074 µs | 10,404 µs | — | 10,000 |

本轮写入耗时 0.326035702 秒（30,671.49 writes/s），数据库 10,424,430 bytes，最终 commit sequence 为 10,000。命令：`target/production/cognivium-query-access-bench --data-dir <empty-dir> --records 10000 --query-iterations 100`。两条 bounded 路径都只发起一次 provider 查询、只产生 1 个候选并只权威复核 1 行；同字段上下界不再形成两次 lookup 或较宽的单侧候选。数值范围端到端时间包含统计目录对目标字段 10,000 个 distinct JSON number 的精确解码，因此高于只有两个 distinct value 的 string range。首次 bounded numeric 运行的 P50 为 2,877 µs；让 filtered-row 估算复用同一规范化区间、消除两个单侧统计解析后降至 1,923 µs。后续若把数值统计升级为独立有序聚合，必须先设计其持久恢复与原子 delta 契约，不能以浮点直方图改变语义。

该结果证明访问路径与增量统计目录被真实执行且在此分布上降低端到端延迟，不是一般化 SLA。并发、冷缓存和目标持久介质认证完成前，不外推该比值。

## 100k valid-time 有序聚合统计基线

日期：2026-09-08。同一主机、`production` 构建和 `/tmp` 数据目录。写入 100,000 个互不重叠 Resource 区间，形成 200,000 个 distinct start/end endpoint；目标 valid-time 只命中中间一个区间。先执行 100 次不访问权威行的 `EXPLAIN`，每轮要求统计来源为 `IncrementalCatalog` 且计划选择 `TemporalIndexLookup`；再执行一次 `EXPLAIN ANALYZE` 校验结果、实际算子、候选和权威复核，最后关闭并重开数据库验证 durable replay。

| 测量 | P50 | P95 | P99 |
|---|---:|---:|---:|
| 100k/200k-endpoint 统计与物理规划 | 2 µs | 2 µs | 32 µs |

串行写入耗时 2.886520789 秒（34,643.78 writes/s）；数据库 100,722,734 bytes，commit sequence 为 100,000。单次实际 temporal 查询耗时 43,552 µs，只产生 1 个候选并只权威复核 1 行；重启打开、重放 100k durable records 并完成首次规划共 4,326,420 µs，统计来源仍为增量目录。命令：`target/production/cognivium-valid-time-statistics-bench --data-dir <empty-dir> --records 100000 --plan-iterations 100`。

该结果把规划统计和 provider 执行分开：typed endpoint 的累计估算已经从随 NDV 线性解析变成 `O(log NDV)`，但当前 temporal provider 仍线性检查其文档表，所以 43.552 ms 执行时间是下一项区间树优化的基线，不能宣称 temporal access 已达到对数复杂度。重启数字包含数据库打开和完整派生状态重建，不是稳态查询延迟；本结果仍是单租户、热缓存、单线程、tmpfs 基线，不代表持久介质 SLA。

## 10k 双向关系端点 access path 基线

日期：2026-09-08。同一主机、`production` 构建和 `/tmp` 数据目录。先写入 10,000 个 Resource，再写入 10,000 个一一对应且 `subject == object ResourceID` 的 verified Claim；分别执行 100 次选择性 `SUBJECT` Claim-driven 和 `OBJECT` Resource-driven 查询。每个 current 查询都必须实际选择 `ExactIndexLookup + RelationshipEndpointLookup`，每路候选为 `[1,1]`、最终候选为 1、权威复核为 2 行。相同目标再以 `current snapshot - 1` 执行 historical authority 查询，每轮都要求结果 JSON 与 current 索引结果完全相同。

| 路径 | P50 | P95 | P99 | Candidate | 权威复核/扫描 | Join build/probe |
|---|---:|---:|---:|---:|---:|---:|
| SUBJECT Claim-driven endpoint seek | 6 µs | 9 µs | 53 µs | `[1,1]` → 1 | 2 | 1 / 1 |
| SUBJECT historical authority oracle | 6,966 µs | 8,900 µs | 9,976 µs | — | 20,000 | 10,000 / 1 |
| OBJECT Resource-driven endpoint seek | 6 µs | 10 µs | 47 µs | `[1,1]` → 1 | 2 | 1 / 1 |
| OBJECT historical authority oracle | 6,949 µs | 8,929 µs | 10,046 µs | — | 20,000 | 9,999 / 1 |

命令：`target/production/cognivium-relationship-access-bench --data-dir <empty-dir> --records 10000 --query-iterations 100`。最终数据库为 35,087,992 bytes，commit sequence 为 20,000。Resource 写入耗时 0.154556401 秒，Claim 写入耗时 0.424621804 秒，总吞吐为 34,531.69 writes/s。

首次运行该基准同时发现增量统计每次写入克隆全 tenant 映射，Claim 阶段耗时 294.2030102 秒。ADR-0017 的 checked preflight + 原地 delta 将相同阶段降至约 0.4 秒；随后 ADR-0018 的 Claim exact posting 和 ADR-0019 的统计字段范围/degree 聚合把两种索引查询的 P50 从毫秒级降至 6 µs。优化前后的基准都执行相同结果、算子、候选与 authority oracle 门禁，避免以跳过正确性工作换取数字。

该数据集是单租户、热缓存、单线程和单行高选择性关系，不代表混合负载 SLA。100k/1m、高 degree、热点 identity、并发读写、冷缓存与后台 generation build 的交叉测试仍是容量认证门禁。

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

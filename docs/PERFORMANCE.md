# 性能验证报告

## 基线

日期：2026-09-07。构建：`production`（thin LTO、单 codegen unit、overflow checks）。硬件：Intel Core i9-14900KF，32 个逻辑 CPU，WSL2 Linux 6.18。数据目录：`/tmp` tmpfs。负载：1,000 条串行 strict ingest，每条包含 Evidence、短文本和 3 维向量；随后 200 次全文+精确向量+2-hop 查询，每次最多 100 个候选和 30 条 Evidence。

```json
{
  "records": 1000,
  "write_seconds": 0.0138045,
  "writes_per_second": 72440.14,
  "query_iterations": 200,
  "query_p50_micros": 1072,
  "query_p95_micros": 1161,
  "database_bytes": 2151378,
  "commit_seq": 1000
}
```

正确性检查要求每次查询至少返回一个事实，最终提交序列必须等于写入数。该结果验证 CPU 路径和回归阈值，不代表持久介质性能：tmpfs 的 `sync_data` 不等价于 NVMe/HDD 断电耐久。发布性能声明前必须在目标介质上分别进行冷/热缓存、并发、后台备份、故障恢复和 30 天混合负载测试。

当前内存索引 provider 执行精确检索，最坏复杂度随索引条目数线性增长。百万级以上生产数据必须通过现有 IndexProvider/IndexRegistry SPI 启用 generation-aware 持久化倒排与近似向量索引；在此之前，本基线只用于发现版本回退，不作为容量承诺。

## Semantic kernel 基线

同日、同一 production 构建执行 10,000 次 663-byte named-node document。每次包含 64 个多值 tag；Ontology 产生 5 条 subclass/subproperty/domain/range 派生，Projection 产生 1 行并检查 IRI/string/many cardinality。单位为纳秒：

| 阶段 | P50 | P95 | P99 |
|---|---:|---:|---:|
| Context expansion + canonicalization | 19,700 | 23,700 | 32,400 |
| Ontology inference | 14,300 | 18,800 | 28,000 |
| Typed projection | 8,000 | 9,700 | 14,500 |

命令：`target/production/cognivium-semantic-bench --iterations 10000`。基准包含每轮 deadline 检查和确定性 digest，不包含 WAL/fsync、HTTP、shadow snapshot 扫描或大型 Ontology 编译；后者必须在目标数据分布与持久介质上另行容量认证。

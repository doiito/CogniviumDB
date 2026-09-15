# Engine 查询结果内存验证记录

## 结论

ADR-0179 定义的 Engine result tree 所有权已实现：所有成功的执行路径都必须返回一枚不可复制的
`QueryResultSession`，最终由 `QueryResponse` 持有对应 lease，直到 direct caller 或 HTTP response
序列化生命周期结束。该结论不包含 HTTP encoder buffer、socket buffer、调用方复制以及查询中间集合。

当前发布状态仍为 Partial。x86-64 本地功能门禁与持久非 tmpfs 30 对性能报告已执行；原生 ARM64 仍是
阻断门禁，不能以交叉编译、模拟器、`/tmp` 或普通单元测试替代。

## 实现覆盖

| 执行路径 | collector 合同 | 关键边界 |
|---|---|---|
| typed HDD Resource/Claim | `push_source` | 固定快照分页、authority 复核后投影 |
| 内存 authority fallback | `push_source` | Claim/Resource 全扫描与降级路径 |
| provider index | `push_source` | 候选复核后才计入结果 |
| relationship join | `push_pair` | claim/resource 双源上界 |
| relationship endpoint seek | `push_pair` | claim-driven/resource-driven 双向路径 |
| Evidence relationship | `push_pair` | claim/evidence 双源上界 |
| `RELATED` path | `push_pair` | start/end claim 双源上界 |
| `COUNT(*)` | `increment_count` | 扫描期间零 JSON row，完成时单行准入 |
| `EXPLAIN` | 空 session + response reconcile | 无业务 row，plan tree 仍持有额度 |

`ProjectionUpperBound` 在 projection closure 前按逻辑 ID、输出 shape 和一个或两个可序列化源对象计算
checked 上界；物化后用递归 owned-JSON policy 缩账。默认逻辑顺序的丢弃行不执行 projection；Top-N
替换先准入并构造新行，再释放旧行。显式排序在达到 `max_sort_rows` 时先拒绝，拒绝行不投影。

## 自动化证据

以下测试属于阻断集合：

- `engine::query::result_memory::tests`：父/子池竞争、exact/1-byte-short、嵌套 JSON、长字符串、
  Unicode、投影错误回滚、Top-N 替换原子性、丢弃行不投影、COUNT 零投影和排序前置门禁；
- `engine::query_tests`：Database 配置、响应持有、两个并发响应争用同一 child、drop 后同请求重试，
  以及 typed/index/relationship fallback 等价；
- `scripts/check-architecture.sh`：Rust 单文件不超过 3,000 行，并拒绝 Engine 查询目录出现新的
  `let mut rows = Vec::new()` 结果旁路；
- strict Clippy、workspace/all-targets/all-features test、production build、正式文档、原生架构和 HTTP E2E。

本地验证命令：

```bash
cargo test --locked --offline --workspace --all-targets --all-features -- --test-threads=1
cargo clippy --locked --offline --workspace --all-targets --all-features -- -D warnings
cargo build --locked --offline --profile production --workspace --all-targets --all-features
./scripts/check-architecture.sh
./scripts/check-formal-docs.sh
COGNIVIUM_EXPECTED_NATIVE_ARCH=x86-64 ./scripts/check-native-architecture.sh
./scripts/test-e2e.sh
```

## 开放门禁

1. 在原生 ARM64 runner 执行相同结构布局 golden、完整测试、production build 和 E2E；本地 x86-64
   结果不能替代该项。
2. HTTP encoder buffer 必须先形成独立设计，再实现 wire-size 硬上限与生命周期账本。
3. join build、path frontier、access candidate 等中间集合仍按各自资源域继续治理。

性能入口要求 `COGNIVIUM_QUERY_RESULT_MEMORY_ROOT` 与
`COGNIVIUM_QUERY_RESULT_MEMORY_REPORT` 位于同一持久目录，后者必须尚不存在；精确命令见
[测试策略](TESTING.md)。报告必须绑定已提交实现 SHA，提交前脏工作树结果只能用于调试，不能作为
验收证据。

## x86-64 持久路径性能结果

正式报告位于
[`performance-reports/2026-09-15-query-result-memory/x86-64-persistent-ext4.json`](performance-reports/2026-09-15-query-result-memory/x86-64-persistent-ext4.json)。
它使用 `/dev/sdd1` 上的 ext4 报告目录、production profile、4,096个CPU驻留源行和两臂各30个交替样本。
优化先按逻辑ID判定是否进入全局Top-N，只有接受/替换行才计算源上界；projection shape每请求只计算一次。
报告必须同时满足 P95 比值不超过2.0、P95绝对增量不超过每源行250 ns、digest一致及逐样本释放归零。

绑定实现 `4a9efc0a9480789c9e53cf458206623e2bd70169` 的结果为：oracle P50/P95/P99 分别为
702,700/769,100/930,800 ns，governed 为1,139,900/1,325,200/1,502,300 ns；P95比值1.7231，
绝对增量136 ns/源行，两项均通过。配对均值相对变化为+63.24%，95% bootstrap区间下/上界为
+58.51%与+68.08%，完整保留安全治理相对无治理oracle的成本。每轮retained为878,272 B，child与process
peak均为999,584 B，结果digest一致且drop后两级used归零。

该环境当前线程schedstat以约4 ms量子出现大量零值，所以wall是本次细粒度成本的主要指标，原始CPU样本
仍完整保留而不作插值。报告不含storage I/O且声明`physical_hdd_certified=false`，不能用于声称HDD冷读收益。

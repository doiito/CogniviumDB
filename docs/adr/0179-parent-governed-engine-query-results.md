# ADR 0179：父池治理的 Engine Query Result 所有权

- 状态：Implemented，待原生 ARM64 验收
- 日期：2026-09-15
- 前置：[ADR-0059](0059-process-resource-governor-and-device-io-admission.md)、
  [ADR-0177](0177-engine-typed-paged-authority-ordering.md)、
  [ADR-0178](0178-schema-bound-authority-key-admission.md)

## 问题

查询已有 `max_rows`、`max_sort_rows` 和 typed 页内预算，但最终 `(logical_id, JSON row)` 集合直接增长
普通 `Vec`。大 `SKIP+LIMIT`、返回完整实体和显式排序可在单个请求中保留大量 String、JSON container
与 vector capacity；多个并发请求也不与 WAL、memtable、codec、索引和存储读取竞争同一 process retained
memory 父池。`try_reserve` 只处理 allocator 失败，不是可观测、可重试的资源策略。

只按行数、序列化后的 JSON 字节或最终 `Vec<Value>` 大小补账都不成立：行大小高度可变，JSON 树的
owned allocation 大于 wire bytes，而且 `Database::query` 返回后 response 仍拥有这些分配。reservation
若在函数返回前释放，就会把仍存活的结果伪装成零占用；允许 `QueryResponse::clone` 也会复制数据而不
复制独占额度。

## 决策

### 独立子池与请求硬上限

`ResourceGovernorConfig` 新增 `query_result_memory_hard_bytes`，默认 256 MiB，必须为正且不超过
`retained_memory_hard_bytes`。服务配置提供
`--query-result-memory-bytes` / `COGNIVIUM_QUERY_RESULT_MEMORY_BYTES`。Database 在创建数据目录前验证，
打开时从 process retained memory 建立独立 child；所有 Engine 查询共享该 child，因此局部限额可借用，
并发总量仍受父池裁决。

每个请求从该 child 派生同上限的 request scope；客户端不能提高服务端上限。请求现有的 `max_rows`、
`max_sort_rows` 与实际字节 reservation 共同限制单次查询。预算不足返回稳定、可重试的
`QUERY_RESULT_MEMORY`，不降级到另一条同样不受治理的执行路径。独立的 wire `max_result_bytes` 将与
HTTP encoder buffer 治理一并设计，避免先暴露一个只覆盖 Engine tree、容易被误解的参数。

### 模块化所有权

新增 `engine/query/result_memory.rs`，仅负责以下通用能力：

- `QueryResultMemory`：child pool、admission/rejection计数和 snapshot；
- `GovernedRows`：唯一拥有 row vector、logical ID、JSON tree及一枚可增长 reservation；
- `QueryResultLease`：完成执行后随最终 rows 转移，直到 direct caller 或 HTTP response 被释放；
- `ProjectionUpperBound` 与 `owned_json_upper_bytes`：分别提供物化前上界和物化后保守实际账本。

执行、关系、索引和 typed adapter 不直接操作 memory atomics，也不各自发明估算公式。它们通过
`GovernedRows::push_with_bound`、`replace_with_bound` 和 `finish` 使用同一合同。COUNT 与 EXPLAIN 保持
零 row allocation；默认逻辑 Top-N 只保留 `skip+limit`，显式排序仍不超过 `max_sort_rows`。

### 先准入、后物化

每次可能增长或替换行时按以下顺序执行：

1. checked 计算 vector slot、logical ID、projection key 和源对象 canonical JSON 的保守上界；
2. 在 child/request 双边界上增长唯一 reservation；失败时不调用 projection closure；
3. `try_reserve_exact` 后才构造 JSON，构造或插入失败自动回滚本次增量；
4. 用统一递归合同计算 retained JSON 上界；若超过 pre-admission，失败关闭；若更小则精确 shrink；
5. Top-N 替换在新行完整成功后才释放旧行额度，任何错误保持原集合可析构且不泄漏 permit。

JSON 账本是“owned allocation policy”，不是 RSS 估计。它包含外层 row slot、String capacity、每个
`serde_json::Value` slot、Array capacity、Object entry/key/value和固定容器开销；整数运算全部 checked。
支持的 JSON map backend 与结构布局由编译测试锁定。任何依赖升级使结构上界不再成立时必须先更新
合同和 golden，而不能静默低估。源对象上界必须不小于最终投影账本；无法证明的投影类型在物化前拒绝。

### Response 生命周期与复制语义

`QueryExecution` 在 `finish` 时把 `GovernedRows` 拆为 rows 与不可复制 lease；`QueryResponse` 以
`serde(skip)` 的 crate-private 字段拥有该 lease。取消 `QueryResponse: Clone`，防止深复制 rows 却共享
一份额度；序列化 wire 不包含内部 token，反序列化的 client response 没有 server lease。Axum `Json`
持有 response 至序列化结束，因此 row charge 不会在构造 HTTP body 前释放。

本 ADR 只关闭 Engine result tree 的保留所有权。HTTP encoder 新建的 wire buffer、内核 socket buffer、
调用方对公开 `Value` 的后续复制，以及 join/frontier/access-path 自身中间集合分别属于独立内存域；它们
必须继续列为开放门禁，不能因 result lease 而宣称完整 RSS 上限。

### 可观测性

Database metrics 增加 query-result child 的 `used/peak/limit`、admissions、rejections；Query trace 增加
本请求 `result_admitted_bytes` 与 `result_retained_bytes`，不包含 tenant、query 文本或 ID。成功返回时
child used 至少覆盖 response lease，response drop 后回到并发基线；拒绝、projection错误、fallback、
panic unwind 和 Top-N 替换均必须守恒。

## 模块边界

- `resource-governor`：只定义/验证 child limit，不理解 Query 或 JSON；
- `engine/query/result_memory.rs`：统一估算、准入、容器增长、lease和计数；
- `engine/query/*`：提供源对象上界并使用 collector，不持有裸结果 `Vec`；
- `model::QueryResponse`：只承接不可复制、不可序列化的 lease；
- `api`：本阶段复用 response 生命周期，不把 Engine lease 冒充 wire-buffer 治理。

## 验证门禁

1. 配置 0、超过 process parent 均在数据库目录前失败；request scope 不能超过 child。
2. Claim/Resource/full entity/字段投影、relationship pair、Evidence、索引、typed、fallback、COUNT、
   EXPLAIN、默认 Top-N 和显式排序全部走同一 collector；禁止生产源码出现新的裸结果增长旁路。
3. 1-byte-short 边界拒绝且 projection closure 未执行；exact boundary 成功；嵌套 array/object、长字符串、
   Unicode、转义、数字、null和最大输入的 pre-bound不低估实际账本。
4. 两个并发查询各自可落在 child limit 内但总量超过 parent 时只能一个成功；释放 response 后另一请求
   可重试成功。失败、取消与 unwind 后 child/process used 回到基线。
5. HTTP/E2E 保持 JSON wire 与错误映射兼容；跨重启无 durable 格式变化。
6. 全 workspace test/strict Clippy/production全目标、正式文档与3,000行架构门禁通过；x86-64与ARM64
   原生门禁均必须编译并执行相同 accounting golden。
7. 持久非tmpfs目录执行至少30对 governed/旧逻辑 oracle：结果digest相同，记录准入开销、P50/P95/P99、
   child/process峰值与释放守恒。该CPU内存门禁不冒充HDD或HTTP wire-buffer性能认证。

## 非目标

- 不在本决策中改变查询语义、排序、分页或磁盘格式；
- 不用序列化长度等同实际内存，也不依赖 allocator OOM 作为限流；
- 不把局部 child limit 相加当作父池容量证明；
- 不因本实现直接启用新索引、SIMD、`io_uring`、Direct I/O或压缩默认。

## 实施状态

当前第一纵向切片已经完成服务端 child 配置、启动前验证、父池共享、稳定背压错误、metrics/trace，以及
由 `QueryResponse` 持有至 direct/HTTP 序列化结束的不可复制 lease。返回边界使用不分配输出 buffer 的
编码计数器执行保守准入；它只用于在完整 collector 上线前关闭 response 返回后的“零账本”窗口。

第二纵向切片已把 HDD typed 分页路径迁入通用 `GovernedRows`：容器上限预先占用父池额度，源对象和
投影形状生成 `ProjectionUpperBound` 后才允许运行 projection closure，成功结果按递归 owned-JSON
policy缩账；逻辑 Top-N 替换先完成新行再释放旧行，最终 reservation 随 response 转移。相同合同覆盖
Claim/Resource、字段/整实体、COUNT、默认逻辑顺序和显式排序的 typed 路径。

第三纵向切片以 `QueryRowCollector` 统一了 typed、内存 authority fallback、index、普通 relationship、
双向 relationship endpoint seek、Evidence 和 `RELATED` path 的最终结果物化。`QueryExecution` 不再允许
缺少 `QueryResultSession`，源码架构门禁禁止查询执行目录重新出现裸结果 `Vec` 增长。COUNT 在扫描阶段
不执行 projection；默认顺序只保留全局逻辑 ID 最小的 `skip+limit`；显式排序在 projection 前执行
`max_sort_rows` 门禁。父池竞争、精确边界、失败回滚、替换原子性和 response drop 后重试均有自动化测试。

因此本 ADR 的 Engine result tree 范围已经实现。x86-64 持久非 tmpfs 30 对 collector 消融已经形成，
结果 digest、父子峰值及逐样本释放守恒；当前提交尚无原生 ARM64 accounting golden 结果。HTTP encoder buffer、
join/frontier/access-path 中间集合及调用方复制属于已明确排除的其他内存域，必须分别设计和验收。
在这些开放项关闭前，不得将本实现描述为完整进程 RSS 上限或完整 HTTP response 内存上限。

# ADR-0198：图结果事务 Sink 与磁盘算法边界

- 状态：Accepted（实现进行中）
- 日期：2026-09-16
- 关联：ADR-0191、0196、0197

## 决策

`graph-analytics-api` 提供 backend-neutral `ResultSink`。算法只能看到 `GraphAccess`、tenant ordinal range、job identity、资源预算和
该 sink，不能看到文件、page、codec、workspace 或具体 I/O backend。每个输出流先用 `ResultStreamDeclaration` 声明
`(job,tenant,kind,tenant_range,expected_rows)`，然后只调用对应的强类型 emit，最后显式结束；全部流结束后取得守恒收据。

vertex score 与 membership 的首行 ordinal 必须等于 tenant range 起点；similarity pair ordinal 从 0 开始。每类行严格递增且无缺口，
score 必须 finite 并把负零规范化为正零；membership community 以及 similarity 两端必须位于声明 tenant range。job/tenant 必须与
当前流一致。结束时实际行数必须精确等于声明值，最终 `rows = scores + similarities + memberships`。

## 事务和失败语义

生产实现把 emit 直接送入受治理、带 record/page CRC 与强摘要的顺序 staging run，不保留全量 `AnalyticsOutput`。任何调用顺序、
预算、边界、编码或 I/O 错误都会 poison sink；poison 后所有 emit/end/finish 都返回原稳定失败，不能跳过坏行继续。未完成流、重复
finish、来源两遍漂移或收据不守恒均禁止 finalizer 和六文件发布。

内存 oracle 可以实现同一 SPI，但仅用于语义对拍；磁盘 builder 不得因 staging 失败回退为全量内存结果。多个 job/tenant 按
length-first canonical key 调度，以便 staging run 与最终 route 都能顺序写出。跨 tenant 的全图算法必须分 tenant 独立执行，不能在
算法结束后再过滤结果。

## 算法边界

磁盘 PageRank/PPR 使用 incoming scan 与有界双缓冲向量；WCC 使用分块 parent/rank；Louvain/Leiden 使用分块 community/degree 与
外排 aggregation；centrality 的 exact 模式必须在计划阶段证明 frontier/scratch 上界；similarity 只处理显式 pair。所有实现通过
`GraphAccess` 获取邻接并累计其 I/O 收据，通过 `ResultSink` 顺序发射，不复制存储访问或序列化逻辑。

degree centrality 是首个公共执行骨架：为 tenant range 申请一个经 `maximum_scratch_bytes` 预检的 `u64` degree vector；in/out 各至多
顺扫相应方向一次，total 顺扫两个方向并在第二遍前按第一遍实际收据扣减剩余 I/O/decoded/edge 预算。continuation slice 累加到同一
primary，多重边按行计数，未出现在 topology 页的孤点保持 0。完成全部 scan 后才按 global ordinal 顺序开始结果流并逐行发射，
因此图读取失败不会留下语义上完成的结果流。结果行数必须精确等于 tenant vertex 数。

WCC 为 tenant range 预检并分配一个 `u32` parent vector，单次顺扫 outgoing adjacency；每次 union 都把较大 root 指向较小 root，
最后做路径压缩，因此 community 是连通分量内最小 global ordinal，并与内存 oracle/跨架构结果稳定一致。多重边和自环不改变结果，
但仍计入读取预算。完整 scan 与 continuation 校验成功后才打开 membership 结果流。

PageRank/PPR 使用 restart/rank/next 三个 `f64` vector 和一个 `u64` outdegree vector，scratch 精确按每 tenant vertex 32 bytes 准入。
先顺扫 outgoing 一次得到 degree；每轮按 destination ordinal 顺扫 incoming，并按 source ordinal 累加 contribution。该顺序与内存
oracle 的 source-major push 对每个 destination 的到达顺序一致，不能为了并行归约改变持久结果。dangling mass、restart mass 和 L1
residual 均按 ordinal 顺序计算；每轮实际 GraphAccess 收据从同一总预算扣减。未在 `max_iterations` 内收敛、数值非 finite 或任一预算
耗尽都不打开结果流。PPR seed 必须位于 tenant range，按请求顺序累加重复 seed，再规范化。

Similarity 只接受显式 pair，不产生笛卡尔积。执行前为每个 pair 保留原始 ordinal，将对称无向端点规范化为
`(min,max)` 并按 `(min,max,pair_ordinal)` 排序；实际读取按可配置且有硬上限的 pair batch 进行。每批端点去重后各执行
一次 sparse outgoing 与 incoming 扫描，将两个方向合并、排序和去重，因而反向边、自环和多重边都与内存 oracle
具有同一集合语义。Jaccard/Cosine 用有序双指针交集；Adamic–Adar 先保留本批按 pair 分段的共同邻居，再对去重后的
共同邻居执行 sparse 双向批读以得到无向度数，最后依共同邻居 ordinal 顺序累加。score、调度 ordinal、batch row
元数据、邻接 capacity、共同邻居与 offset 全部纳入 scratch 峰值；所有读取、continuation、数值和预算验证完成后才打开
similarity 结果流，输出恢复原请求的 pair 顺序和端点方向。

稀疏邻接物化、continuation/顺序验证、GraphAccess 收据聚合与 capacity 级 scratch 算术是共用算法模块，
similarity 与后续 frontier/Brandes 不允许各自复制实现。调用方显式选择方向列表以及是否把多重邻接规范化为集合；
因此 similarity 去重，而 BFS/Brandes 保留多重边。

Harmonic closeness 和 Brandes betweenness 使用分层有向 BFS。每层保留 frontier 的发现顺序，同时构造一份排序
ordinal 交给 sparse outgoing 批读；页解码后再按发现顺序消费邻接，既保持 oracle 的队列、path 累加和 tie 顺序，
又不把 HDD 读取退化为逐顶点随机 I/O。Harmonic 按 ordinal 累加可达距离的倒数。Brandes 保留多重边，依 BFS 遇到顺序
记录 predecessor，再按 reverse discovery stack 回传 dependency；Sampled 使用固定 splitmix64 无放回 source 顺序和
`tenant_vertices / sampled_sources` 缩放。Exact 启动前以 tenant vertex arrays、最坏 frontier 邻接、Brandes predecessor 与
Vec capacity 增长上界证明 scratch；上界超限时不进行任何图读取或结果输出。

## 门禁

单测覆盖零行流、类型错配、序号缺口、非有限数、负零、tenant 越界、少发/多发、未结束 finish、poison 后重试和计数溢出。
集成测试让内存与 HDD `GraphAccess` 对同一 fixture 写入独立 sink，比较 staging/final/query 的规范结果。x86_64 与 ARM64 必须互读
同一结果 golden；SIMD 只允许改变计算 kernel，不能改变 sink 顺序、浮点持久位或收据。

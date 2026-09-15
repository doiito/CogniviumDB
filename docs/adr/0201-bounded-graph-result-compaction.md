# ADR-0201：图分析结果的有界在线分层 Compaction

- 状态：Accepted（实现进行中）
- 日期：2026-09-16
- 关联：ADR-0191、0197～0200

## 问题

磁盘图算法按 `(job, tenant)` 产生结果。PageRank、WCC、中心性和相似度只读取图文件，可在结果 emitter 中直接执行；
Louvain/Leiden 的层次聚合会同时创建和删除 weighted scratch artifact，不能在 `workspace.write_scratch(emitter)` 已借用
workspace 时从 emitter 内重入同一个 workspace。

把所有社区结果留在内存违反超内存目标；每 tenant 永久保留一个 run 又会在“每个 tenant 只有一个顶点”时产生与顶点数
线性相关的活跃文件数，并突破文件句柄、scratch entry 和恢复上界。

## 决策

结果按 score 与 membership 两条独立、最终合并的 run chain 处理：

1. job 按 length-first UTF-8 canonical ID 排序，同一 job 内 tenant 按 vertex stream 顺序处理。
2. 非社区算法可直接流入单个 tenant/job staging run。社区算法先完成一个 tenant 的 hierarchy，释放其 weighted level，再把
   已受 scratch memory 计量的 membership vector 写入 staging run；算法 workspace 与 run emitter 不发生重入。
3. 新 run 进入 base-`fan_in` 在线分层 compactor。某层达到 `fan_in` 个 run 时立即固定 fan-in 合并并提升一层；finish 时从低到高
   合并非空层。任一时刻每层至多 `fan_in - 1` 个 run，结果与一次全局稳定归并完全相同。
4. 每条记录最多参与 `ceil(log_fan_in(maximum_streams))` 轮归并。maximum stream 保守取 `max_result_rows`（每 stream 一行），
   不需要 profile 阶段保存 distinct tenant 集合。
5. score 与 membership compactor 顺序完成；已完成类别的最终 staging run可与另一类别及 community 临时 level 共存，均计入
   workspace 生命周期峰值。final result emitter 读 staging run 两遍后立即删除它。

`ExternalBuildReceipt.spill_runs` 继续只表示 source Claim 初始 runs，保持公共合同；结果初始 runs、compaction rounds 和写放大记录在
graph metadata/job receipts。公共 `merge_passes` 计入 source/join/result 的实际总轮数，不能只报告最快链。

## 精确容量合同

结果 run record 的最大 wire bytes 为 4,352：job ID 128 bytes、tenant 4,096 bytes、kind/ordinal/span/pair/value、field framing、
record header 和 CRC 全部计入。计划器使用：

`result_charge = 2 × max_result_rows × 4,352 + max_result_rows × 128`

其中两倍 payload 覆盖 compaction 输入/输出共存，128 bytes 覆盖记录所有权、heap 和 run directory。不能用 final page 中 8/12/20
bytes 的紧凑行宽替代 scratch wire 上界。

活跃 entry 上界至少为：

`source_entries + 2 × fan_in × (result_depth + 1) + fixed_stage_entries`

两条结果链可以顺序执行，但 final staging、当前链和 community level 有共存窗口，因此 byte 和 entry 计划都按生命周期而不是单阶段
最大值计算。任何 checked arithmetic、policy cap 或 page-record bound 失败都发生在读取 source 前。

## 正确性与恢复

- run key 已包含 `(kind, job, tenant, row_kind, ordinal)`；合并拒绝重复 identity、payload 冲突和顺序回退。
- compactor 只在输出 run 完整写入并重新打开验证后删除输入。进程退出留下的 staging namespace 由 store 事务清理，旧 generation
  不受影响。
- 每个 ResultSink stream 在写 run 前精确声明 tenant span/rows；最终 result root 再核对 stream continuation、总行数和 vertex fence。
- community 计算失败、non-convergence、结果写失败或 compaction 失败均不生成部分 final 文件。

## HDD 与性能门禁

合并 reader 使用既有连续 extent 和页 CRC；同一轮按固定 fan-in 顺序读、单输出顺序写，避免 tenant 随机写。性能报告必须单独记录
结果初始 run 数、层数、读写字节、写放大、backend read、P50/P95/P99、CPU 和 RSS。只有物理 HDD 证明更优时才调整 fan-in；
`io_uring`、Direct I/O、SIMD CRC/codec 均保持 backend/runtime 可替换能力，不进入 compactor 语义。

门禁覆盖单顶点百万 tenant、高度倾斜 tenant、空类别、两类交错 job、每层恰好 `fan_in-1/fan_in/fan_in+1`、中轮损坏/短写/
重启清理、x86_64/ARM64 producer-consumer golden 和与内存 oracle 的逐行一致性。

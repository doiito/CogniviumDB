# ADR-0191：磁盘可扩展图分析 v2、External Build 与 Range Open

- 状态：Accepted（实现进行中）
- 日期：2026-09-16
- 关联：ADR-0042、0048、0066、0067、0078、0096、0113～0122、0190

## 问题与目标

ADR-0190 已交付算法、持久代际、失效重建和 HTTP 生命周期，但 artifact v1 使用 JSON 分页后 eager decode；
100,000 边 clean 门禁的受治理峰值为 2,580,528,640 bytes。它是兼容 reader，不是超内存图或纯 HDD 的最终路径。
继续放大会同时增加 Engine State、builder 有序容器、完整 CSR/CSC、结果、encoded 和 decoded artifact 驻留。

新 format major 2 必须从固定磁盘 authority snapshot 经有界外排构建；打开只驻留小根目录；查询只读一个 tenant/job
的必要结果页和 ID 页；scrub 顺序覆盖全部页；所有算法与 v1 portable oracle 保持相同语义。

## 不可变合同

1. v1 descriptor 继续只读可打开；新构建使用 v2，不能把旧字节静默改义。
2. 稳定身份是 `(tenant, ResourceID/ClaimID)`；ordinal 只在一个 source generation/snapshot 内有效。
3. 每个 Claim edge 在正反邻接中恰好各出现一次；多重边以 ClaimID 区分；发布前交叉证明计数与摘要。
4. 非 Noop 可见边变化只设置 `stale_since`，不原地修补结果，也不生成 Claim。
5. source、scratch、final、open、query、scrub 都先经 checked plan/admission；失败不发布且旧 generation 可读。
6. 数据页 32～64 KiB；HDD 连续 extent 256 KiB 起、最多 4 MiB；两种粒度独立配置和计量。
7. 复用统一 CRC-32/ISO-HDLC runtime 与 page-codec registry；算法内不得复制硬件探测、CRC 表或压缩器。

## 模块边界

`index-graph-analytics` 增加以下单向模块，每个文件保持低于 3,000 行：

- `external/plan`：source/profile 到 run、scratch、final、passes 和 memory 的上界；
- `external/record`：版本化 endpoint/edge/run record 编解码与严格全序；
- `external/run`、`chunk`、`merge`：页校验 run、固定 fan-in 归并和重复语义；
- `external/ordinal`：endpoint unique、稳定 ordinal 及 source/destination 双路 sort-merge join；
- `external/algorithm`：顺序邻接页与受治理 scratch vector 上的磁盘算法调度；
- `external/finalize`：流式写六个 final 文件、verified readback 和发布前证明；
- `format_v2/{bytes,page,directory,vertices,topology,results,scrub}`：二进制格式与 range reader；
- `range/{open,query,overlay,metrics}`：小根打开、结果分页、stale overlay 和 I/O 收据。

`graph-analytics-api` 增加只读 `GraphAccess`/`ResultSink` SPI，只表达有界顺序访问、单顶点邻接和结果发射，不暴露
文件或 Engine。`GraphProjection` 实现同一 SPI 并继续作为 oracle。若某算法无法满足 frozen plan，构建必须以稳定资源
错误失败，不能退回全量 eager。

## External Build 数据流

### 固定输入和 profile

Engine 通过既有磁盘 authority external source 在锁外读取固定 snapshot。constant-space profiler 统计接纳/删除/Noop、
最大 tenant/ID/relationship 字节、endpoint 与编码上界，并绑定 provider、config digest、snapshot 和 source digest。
distinct vertex 只能保守取 `2 × eligible_edges + isolated_sources`，不能在 profile 阶段建立无界集合。

共通 `ExternalBuildReceipt.output_records` 记录接纳的 source Claim 数，始终不大于 source records。内部 endpoint、正反
adjacency 和 join records 写入 provider run-chain/final metadata 与阶段指标，不得破坏共通 receipt 合同。

### 外排、join 和拓扑

1. source 单遍验证，将 endpoint 与 edge records 写入受 `run_memory_bytes` 限制的初始 runs；固定 snapshot source 已消解
   Delete/Noop winner，二者不进入最终图。
2. endpoint runs 按 `(tenant, ResourceID)` 归并去重，流式分配稳定 ordinal 并写顶点页。
3. edge source-key/destination-key 两个分支分别与 vertex stream 做 sort-merge join；缺失 endpoint、跨 tenant、重复
   Claim identity、溢出或顺序回退均失败。
4. ordinal edge 分别按 `(tenant, src, dst, ClaimID)` 与 `(tenant, dst, src, ClaimID)` 归并，顺序生成 CSR/CSC 页。
5. 顶点数、边数、degree sum 和正反多重边摘要交叉一致后才执行算法。

每个 run 绑定 format/config/snapshot、记录数、首末 key、decoded/encoded CRC 与 BLAKE3 chain；每轮输入不超过 `fan_in`。
scratch 峰值按“当前输入 run set + 输出 run + final 共存窗口”计算，验证后才由 workspace 删除。

## 磁盘算法合同

`DiskGraphAccess` 顺序扫描 tenant 邻接页，并在 I/O 上限内读取一个顶点的连续邻接范围。结果必须与
`GraphProjection` oracle 在规定容差和稳定 tie-break 上一致：

- PageRank/PPR 使用 pull scan；rank 双缓冲为 fixed-width scratch，按 CSC extent 累计；dangling mass 单独顺扫。
- WCC 使用 disk-backed parent/rank 数组和分块 union/compression，顺扫边直到无变化或迭代上限。
- Louvain/Leiden 的 degree/community/weight arrays 分块；aggregation 重走外排 edge pipeline；Leiden 输出社区必须连通。
- degree 单遍写出；harmonic/Brandes 使用受治理 frontier/spill；Exact 估算超限须构建前拒绝。
- similarity 只执行显式 pair，按邻接页分组、合并读取后做有界交集；禁止全图笛卡尔积。

每个 job 保存算法版本、source identity、config digest、seed、iterations、convergence、approximate、读写/scratch/CRC/codec
计数。中途 checkpoint 只属于 staging，不可查询。
加权层 SPI、临时 level run、外排 aggregation 和 Leiden 连通 refinement 的精确合同见
[ADR-0199](0199-disk-weighted-community-levels.md)。

## Artifact v2 与 Range Open

最终保持六个逻辑文件，避免无界文件数：

| 文件 | v2 内容 |
|---|---|
| `analytics.meta.json` | descriptor/source/filter/job identity、文件统计、root digest、算法/校验身份 |
| `vertices.bin` | tenant 路由、前缀压缩 ID 页、restart points、ordinal fence |
| `topology.bin` | tenant 路由、CSR/CSC degree/offset/邻接页；ordinal delta/bitpacking |
| `scores.bin` | `(job, tenant, ordinal)` score/similarity 页与路由 |
| `memberships.bin` | `(job, tenant, ordinal)` membership 页与社区映射 |
| `checksums.bin` | 文件长度/强摘要、root identity、正反拓扑证明 |

四个大文件使用固定 128-byte header：magic、major/minor、endianness、page/codec/CRC identity、root offset/bytes、记录数和
header CRC。数据页包含 decoded/encoded bytes、记录数、首末 fence、next offset 和双 CRC；页目录是不可变 B+tree，root
范围和大小受硬限制。footer 重复 file bytes/root digest，防止截断与错绑。

打开只读取 manifest 已验证 source 的 meta/checksums、四个 header/footer 和根目录；resident 上界由实际 root、job/tenant
数和 decoder session 决定。查询先定位连续结果页，再批量读取 vertex ID；相邻范围只按同 file/generation/offset 合并为
256 KiB～4 MiB extent，且不跨 tenant fence。每页仍独立校验，extent 不能替代页完整性。

## 兼容和失败语义

现有 SPI 的 `artifact_open_mode()` 不能按 descriptor 动态变化，因此迁移使用两个 provider identity：
`builtin.graph.analytics` 兼容 v1 eager reader，`builtin.graph.analytics.paged` 生产 v2 verified-range；逻辑 ID 均为
`claim-graph-analytics`。Engine 按 provider/format 白名单验证 generation，不能绕过 runtime open 合同。

稳定错误区分 source/profile mismatch、plan limit、run corruption、ordinal join、topology proof、algorithm budget/
non-convergence、format incompatible、page corruption、stale 与 deadline。v2 完整性失败 quarantine 当前 generation、进入
rebuild queue 并 fail closed；图分析没有权威在线 exact fallback，不能返回旧分析值。

## 实现和验证顺序

顺序严格为：格式 golden/oracle → external plan/故障矩阵 → runs/join → CSR/CSC readback → disk algorithms逐项 oracle →
range open/query/scrub → Engine 生命周期 → 规模/介质/双架构。未全部通过前 ADR 保持 Accepted。

功能门禁覆盖空图、孤点、自环、多重边、跨 tenant、长 ID、极端度数、删除 winner、过滤、run 边界、每个 merge pass、
join 缺失、CRC/摘要损坏、每一字节预算、deadline、unwind/process exit、旧 generation 可读和失败不发布。

非功能门禁在 `${PERSISTENT_DIR}` 执行 100k/1m/超内存三档、三 codec、30 轮换样本，记录 wall/CPU/RSS、source/scratch/final、
runs/passes、页/extent/backend、CRC/codec、write amplification、P50/P95/P99和95%区间。物理 HDD 另记录型号、转速、
CMR/SMR、文件系统、队列、缓存和独占性；虚拟盘只关闭软件门禁。

x86_64/ARM64 原生 runner 均执行 portable/auto CRC、格式双向 producer-consumer、算法 oracle、external build、range query、
restart/backup E2E。SIMD residual/dot/popcount、`io_uring`、Direct I/O、mmap 默认关闭；只有相同结果、预算、durability、
cache 和设备条件下证明 P95/P99 或吞吐收益且没有 CPU/RSS 回归，才以可替换 capability 启用。

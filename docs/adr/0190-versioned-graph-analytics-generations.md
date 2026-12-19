# ADR-0190：可扩展、版本化图分析派生代际

- 状态：Accepted（实现与认证进行中）
- 日期：2026-09-16
- 关联：ADR-0030、0032、0069、0080、0081、0096、0175

## 问题与目标

当前 Claim 图代际提供可验证 CSR/CSC、正反方向展开、有效时间与关系类型过滤，但图遍历不等于图分析。
需求还要求 PageRank、PPR、WCC、Louvain、Leiden、centrality 和 similarity，并要求每份结果绑定输入
snapshot、过滤条件、算法版本、配置和随机种子，能够失效、重建、回滚，且不得自动晋升为事实 Claim。

本设计同时采用 HDD profile 的约束：稳定逻辑 ID 不依赖文件偏移；构建顺序读、结果按 tenant/ordinal 连续写；
小校验/压缩页与大顺序 extent 分离；目录、数据与临时空间均受预算；CRC、压缩与 I/O 后端只复用统一能力，
不在算法内复制硬件探测或文件系统逻辑。

## 决策

### 模块边界

新增三个边界，依赖保持单向：

- `graph-analytics-api`：稳定数据契约和 object-safe SPI。定义输入图、算法/版本、规范化配置、过滤条件、
  seed、资源限制、派生结果、统计与验证报告。它不依赖 Engine、WAL、文件系统或具体算法。
- `graph-analytics-native`：安全 Rust 默认内核，按文件拆分 PageRank/PPR、WCC、Louvain、Leiden、
  centrality、similarity、图验证和共通迭代工具。替代内核只能经同一 SPI 注册，不能持有事务状态。
- `index-graph-analytics`：持久派生 provider。它将固定快照的 Claim edge delta 构造成稠密 ordinal 图，调用
  注册的算法内核，将 metadata、顶点字典和结果列写入统一索引制品，并实现 open/scrub/query/stale 协议。

Engine 仅负责 provider 装配、代际管理、权限、权威复核和响应。算法不得依赖 Engine 私有状态；Engine 不根据
算法输出创建或晋升 Claim。每个源文件保持在 3,000 行以内，算法、格式、内存、provider、查询和校验分别成文件。

### 图快照与过滤身份

一个分析 generation 的输入身份是：

```text
tenant set + source index ID + source generation + source snapshot
+ valid_at + relationship type allow-list + direction + status set
+ canonical algorithm suite config + seed
```

构建只接纳同 tenant 的 Verified/Contested 当前 Claim 边。literal object 不是第二个顶点；source-only Claim 可按配置
保留为 isolated source 或忽略。`valid_from <= valid_at < valid_to` 与关系 allow-list 在 ordinal 化之前执行。
顶点按 `(tenant, ResourceID)` 字节序建立稳定 ordinal，重复边按 ClaimID 保留；算法默认把多重边视为权重累加，
是否折叠必须写入配置摘要。

构建 target 是固定 authority snapshot。当前 Engine 的 shadow-build 输入将在锁内固定，但大规模实现必须通过有界
external source 扫描磁盘 authority；不得以全量 State payload 常驻作为最终规模路径。制品 metadata 保存 source
generation/snapshot/filter digest 和完整 provider descriptor binding。

### 算法语义

- PageRank：有向、加权，dangling mass 每轮回灌；默认 damping 0.85，以 L1 tolerance 和 max iterations
  双重终止，结果归一且用 `(score desc, ResourceID asc)` 稳定排序。
- PPR：查询 seed 顶点和归一化 seed 权重属于结果 identity；使用相同迭代核心，restart mass 只回到 seed。
  generation 保存可查询拓扑，不预生成无限 seed 组合。
- WCC：把入边和出边视为无向连通，确定性小根 union-find；component ID 是最小 ResourceID 的稳定摘要，
  不能暴露易随布局变化的 ordinal。
- Louvain：确定性 local-moving 和 aggregation，模块度增益相等时按最小稳定 ID 打破平局；每一层和终止原因
  写入统计。
- Leiden：从 Louvain partition 开始，执行社区内连通 refinement 后再聚合；不得把未 refinement 的 Louvain
  输出仅改名为 Leiden。
- centrality：精确 in/out/total degree；harmonic closeness 使用有界批量 BFS；betweenness 使用 Brandes，
  `Exact` 要求覆盖全部源，`Sampled` 使用保存的 seed 和无放回稳定样本，并明确 `sample_count`。
- similarity：支持邻居集合 Jaccard、cosine 和 Adamic-Adar。请求必须指定顶点对或一对多 top-k，不能默认
  枚举全图笛卡尔积；零度数和自环语义固定并做 oracle 对拍。

浮点计算使用有限值检查和确定性累计顺序。跨架构正确性门禁比较稳定排序与容差，不要求所有浮点位完全相等；
格式中的浮点均为 little-endian IEEE-754，并拒绝 NaN/Infinity。

### 派生代际、过期与查询

逻辑索引固定为 `claim-graph-analytics`，provider 固定为内置图分析 provider。沿用统一 generation catalog、
ArtifactStore、manifest 强摘要、Ready/Active/Retired/Reclaimed、CAS 激活、reader lease、隔离与备份恢复。

分析 index 的 `apply` 不做增量近似修补。任何影响可见 Claim edge 的非 Noop delta 都原子设置 `stale_since` 并仅
推进观察到的 head；查询返回稳定 `GRAPH_ANALYTICS_STALE`，Engine 将其归入 rebuild queue。后台维护从新固定快照
构建并 CAS 激活，旧 generation 可在显式历史/审计读取中按其输入 snapshot 使用，但不得回答 current 请求。
Noop 只推进观察 head，不改变 result snapshot。

查询响应必须返回：result generation、source snapshot/generation、filter、algorithm ID/version、canonical config digest、
seed、convergence/approximation 元数据和 degraded/truncated 标志。输出 domain 是 Node；Engine 按当前 tenant、权限、
撤权 fence 和权威实体存在性复核。结果只进入派生 API；若未来生成社区摘要，必须走独立 staging、Evidence 与审核路径。

### HDD 制品格式

格式 v1 使用不可变分层制品：

- `analytics.meta.json`：格式、descriptor/source/filter/algorithm identity、行数、页目录摘要和统计；
- `vertices.bin`：按 tenant/ID 排序的前缀压缩字典与 restart points；
- `topology.bin`：CSR/CSC offsets，邻接 ordinal 采用 delta/bitpacking；
- `scores.bin`：按算法列分组的 f64 或受证明量化值；
- `memberships.bin`：WCC/Louvain/Leiden 的稳定 membership；
- `checksums.bin`：页目录及 encoded/decoded CRC 身份。

数据页从 32--64 KiB 起测，连续构建/扫描按 256 KiB--4 MiB extent 合并。每页保存 codec、压缩前后长度、
encoded CRC 与 decoded CRC，并记录校验算法身份；v1 使用统一的 CRC-32/ISO-HDLC kernel，manifest 再保存 BLAKE3。
打开前验证长度和解压膨胀上限，scrub 必须覆盖全部页。Raw/LZ4/低等级 Zstandard 通过既有 page-codec
registry 和 CPU capability/self-test 选择；不重复实现 CRC 表或压缩器。未来 CRC32C 只能以新格式/算法身份加入，
不得把现有 CRC-32 字节静默改义。
算法迭代的顺序数组保持 cache-friendly；SIMD 仅用于经 profile 证明占主导的向量归一、残差与 dot/popcount 批次，
必须保留 portable oracle、runtime dispatch、自测和 x86_64/ARM64 对拍。`io_uring`、Direct I/O、mmap 均不是默认：
只有相同持久数据、结果、缓存预算和 durability 下的 HDD A/B 证明 P95/P99 或吞吐改善，才可作为可替换 I/O backend 启用。

### 资源、安全与失败语义

配置硬限制 vertices、edges、adjacency entries、tenants、iterations、community levels、BFS sources、similarity pairs、
result rows、resident/transient bytes、scratch bytes、read/write bytes 和 deadline。所有乘加使用 checked arithmetic，分配前
先 admission；大构建通过 external sort/顺序 run 和固定 fan-in 归并，不要求全量 ID hash 常驻。超预算、取消、损坏、
不收敛、stale 和 unsupported algorithm 使用不同稳定错误码，失败 generation 不发布。

provider 注册、algorithm ID/version 与 config 均进入摘要。重复/未知算法、未知 required feature、版本回退、tenant
越界、非有限浮点、ordinal 越界、目录重叠、CRC/摘要不符全部 fail closed。API 只允许 `knowledge.read` 查询和
`index.admin` 构建/激活；日志、审计和错误不得泄露跨 tenant 顶点。

## 验证门禁

功能门禁包括每个算法的小图手算、property/oracle 差分、断开图、孤点、自环、多重边、source-only、方向、有效时间、
关系过滤、空图、幂律高度数、确定性、seed 差异、无收敛、预算中止和错误注入。集成门禁覆盖 build/activate/query、
写入后 stale、维护重建、并发 CAS、回滚、restart、backup/restore、artifact corruption、权限和“零自动 Claim 晋升”。

非功能门禁在 `${PERSISTENT_DIR}` 持久文件系统执行，不在 tmpfs 冒充磁盘；保存构建 wall/CPU、峰值受治理内存/RSS、输入/输出/
scratch bytes、压缩比、CRC/codec 工作量、页/extent/source、P50/P95/P99、stale lag 和 write amplification。物理 HDD
必须记录型号、转速/CMR-SMR、文件系统、队列和 cold/warm 条件；虚拟 `ROTA=1` 只能作为持久软件门禁。

x86_64 与 ARM64 都必须通过 format、strict Clippy、workspace all-target/all-feature test、production build、算法 oracle、
artifact 双向 producer/consumer、restart/backup E2E 和性能回归。SIMD build 必须同时执行强制 portable fallback；缺少
原生 runner 时只能标记未认证，不能以 cross-check 冒充原生通过。

## 实现顺序

实现顺序是技术依赖，不是人员或日历阶段：先冻结 API/格式与 oracle，随后实现稠密图和算法内核，再实现持久 provider，
最后接入 Engine/API/SDK、代际失效、备份恢复及性能工具。每一步都必须保持 workspace 可构建；未达到上述门禁前，
traceability 保持 Partial。

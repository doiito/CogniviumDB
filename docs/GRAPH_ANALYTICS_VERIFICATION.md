# 图分析派生代际验证记录

- 日期：2026-09-16
- 设计：[ADR-0190](adr/0190-versioned-graph-analytics-generations.md)、[ADR-0191](adr/0191-disk-scalable-graph-analytics-v2.md)、[ADR-0200](adr/0200-graph-v2-finalization-control-plane.md)、[ADR-0202](adr/0202-bounded-graph-job-execution.md)、[ADR-0203](adr/0203-graph-v2-full-semantic-scrub.md)、[ADR-0205](adr/0205-graph-v2-native-cross-architecture-artifact-gate.md)、[ADR-0206](adr/0206-engine-graph-v2-lifecycle-integration.md)
- 状态：持久软件门禁实现；规模性能、物理HDD和当前提交原生ARM64认证开放

## 已实现范围

`graph-analytics-api`提供不依赖Engine或文件系统的可验证CSR/CSC输入、object-safe kernel SPI、注册表、七类请求、
执行元数据和稳定分页响应。`graph-analytics-native`按算法模块实现PageRank/PPR、WCC、Louvain、带社区内连通
refinement的Leiden、in/out/total degree、harmonic closeness、exact/sampled Brandes betweenness，以及
Jaccard/Cosine/Adamic-Adar。默认内核不含unsafe，浮点非有限值、非法配置、越界ordinal、deadline和候选预算均
fail closed。

`index-graph-analytics`把Verified/Contested Claim边在固定authority snapshot按tenant投影，避免不同tenant共享
PageRank teleport mass。构建配置以稳定ResourceID表达PPR seed和similarity pair，构建时才解析ordinal；每个命名job
保存source snapshot/generation、算法版本、config digest、seed、实际iterations、converged和approximate。结果是派生
Node行，不进入Claim写路径。

持久artifact包含metadata、顶点、拓扑、score/similarity、membership和checksum inventory六个文件。四个数据文件按
16 KiB--1 MiB有界页编码，支持Raw、LZ4和Zstandard level 1；每页先校验encoded CRC，解压后再校验decoded CRC，
文件另有CRC与BLAKE3，统一manifest再绑定descriptor/config/watermark。解压前检查声明长度、页数、页上限和1,024倍
膨胀界。分页读取只保留请求页，不复制tenant全部结果；verify只检查resident root交叉绑定，FullArtifact scrub则先验证Manifest与六个
完整文件摘要，再以查询同源decoder顺序解码四个数据文件的全部data route，不复制全文件或全图。

任一非Noop Claim edge delta设置`stale_since`；Engine把它合并进既有rebuild queue。stale current查询返回稳定错误，
maintenance从新固定snapshot构建并CAS激活。generation build/activate/rollback/reclaim、restart、backup/restore和完整
artifact scrub复用通用生命周期。HTTP `/v1/graph/analytics`需要tenant的`knowledge.read`，构建管理仍需要system
`index.manage`。

## 当前测试证据

格式 v2 的 paged provider 已接通生产 external build：source 以固定内存 run spill 和固定 fan-in merge 处理，endpoint 在 chunk 与
merge 两级保持集合语义；vertex ordinal、source/destination join、CSR/CSC 对称证明和四个数据文件均以受治理 scratch 流水线
生成。PageRank/PPR、WCC、Louvain/Leiden、五类 centrality 与三类 similarity 直接读取重开的 topology range pages；全局作业逐
tenant span 流式执行，scoped 作业只保留目标 tenant 的命名 ordinal。score/membership staging runs 使用有界在线分层 compaction，
六个最终文件全部写后重开、逐页校验、语义 root 解码，再由 metadata 与 checksum control 交叉封印；成功返回前 scratch 必须为零。

持久 E2E 的根目录由 `tempdir_in(CARGO_MANIFEST_DIR)` 建在仓库所在 `/dev-data` 文件系统，不使用 `/tmp`/tmpfs。测试实际经过
LocalArtifactStore 外部 workspace、文件同步与原子 generation 发布、Manifest range reopen，再查询两个 tenant 的 PageRank/PPR、WCC、
Louvain/Leiden、degree 与 similarity。独立空图 E2E 证明零 source/run/merge 仍发布并重开六文件完整代际；缺失 scoped tenant E2E
证明在 staging 已开始后仍失败关闭且 generation 不可见。该组测试曾捕获并修复单 spill-run 绕过 merge 时的重复 endpoint 缺陷。
结果总行数在算法输出前由 vertex root、target tenant span 与 similarity pair 数精确预检；source 每条输入和每次算法 GraphAccess
均检查同一个 build deadline。持久非空 E2E 还执行六文件 FullArtifact scrub，覆盖 vertex identity、CSR/CSC、score/similarity 与
membership 全页语义解码；无 I/O 的 extent 预演与实际 backend-byte 收据精确守恒，exact-minus-one 在首个 scrub read 前拒绝。
图级容量 E2E 使用不可读取的 source 证明冻结 workspace plan 在设备容量不足时先于 staging 和首条 authority 记录拒绝，generation
不可见且 store/runtime 预留归零。通用 LocalArtifactStore 外部 workspace 套件另覆盖 scratch write/open/remove、file/directory sync、
rename 与 parent sync 各阶段注入失败，均不暴露部分代际。共通 writer 套件还覆盖scratch/final已写入非空前缀后的ENOSPC与任意
short progress；图run/page/control、governor和Store统一保留可重试`DEVICE_CAPACITY_IO`，partial staging被清理且设备预留归零。

双原生 CI 现由 x86-64/ARM64 quality job 各自通过正式 External/LocalArtifactStore 路径生成固定的Graph V2六文件fixture；
对端consumer先要求两个独立producer的Manifest digest完全相同，再从来源制品执行verified range-open、七类job查询与六文件
FullArtifact scrub。locator只提供descriptor/config/key/digest，不能绕过Store和Provider校验。当前本机x86 producer及模拟标签的
consumer控制流已通过，但模拟不是ARM64生成证据；远端两个native producer/consumer尚未实际成功，状态保持Partial。
提交`3cbc93577a6a5a8eea0af8900966f584b17ce780`对应的远端run `35044294917`在runner分配前被账户付款/额度
阻断，x86-64、ARM64和audit均为`steps=[]`，consumer被跳过；因此不能从该run取得独立ARM64 fixture或互认证据。

Engine现同时注册V1 eager与V2 paged provider，并按provider identity在正确配置层覆盖当前Claim图`source_generation`。
V2通过正式管理API执行authority profile、External build、六文件发布、activate和range query；新写入触发stale后由统一maintenance
构建并激活下一代，restart与backup restore均重新走Manifest绑定和verified range-open。查询新增默认2 GiB、最大256 GiB的显式
`maximum_io_bytes`，在首个读取前预演；预演按`min(limit, remaining rows)`计算，避免3行结果因100行请求上限被误拒绝。1-byte预算
失败后同一代际仍可查询。`Database::verify`对active V2返回六文件FullArtifact及全data-page计数，backup按Catalog复制并强校验
未回收代际。V1完整生命周期回归保留，HTTP E2E改为实际构建V2而非组件旁路。

以下门禁在本提交树执行：

```text
cargo test -p cognivium-graph-analytics-api -p cognivium-graph-analytics-native
cargo test -p cognivium-index-graph-analytics
cargo test --lib graph_analytics
cargo clippy --workspace --all-targets --all-features -- -D warnings
```

算法单元用例覆盖三节点环的PageRank质量守恒、含dangling节点的PPR、稳定最小根WCC、双致密社区、三节点有向路径
degree/harmonic/Brandes手算、Jaccard手算、非法参数和deadline。provider用例一次配置全部需求算法，覆盖双tenant、
分页、source identity、Raw/LZ4/Zstandard多页往返、单字节损坏、publish/open和FullArtifact scrub。Engine用例覆盖
build/activate、写入stale、health queue、maintenance重建、restart、backup/restore和构建前后Claim数量；HTTP用例
覆盖system管理身份与tenant读取身份的真实路由。

专项HDD工具`performance::persistent_graph_analytics_codec_profile`默认ignored，只接受显式
`COGNIVIUM_GRAPH_ANALYTICS_HDD_ROOT`和create-new报告路径，拒绝`/tmp`、`/dev/shm`、tmpfs与ramfs。它以轮换顺序对
Raw/LZ4/Zstandard分别执行30次受治理build、持久publish后的30次verified eager open、FullArtifact scrub、PageRank页和
WCC页，记录P50/P95/P99、配对95%区间、artifact字节、runtime peak、进程I/O和结果摘要。1,000边持久工作盘smoke仅证明
工具可运行且三codec结果摘要相同，不是规模性能证据，也不进入仓库报告。

首次100,000边release执行在verified eager open阶段被`INDEX_MEMORY_CONTRACT`正确阻断：v1估算没有覆盖短ID图的
decoded string/vector与job BTree容器开销。修复把v1 open准入提高为artifact ownership、固定余量及4倍decoded bytes的
保守上界，并增加100,000条短ID的默认回归测试，证明build/publish/open实际ownership不超过受治理合同。失败运行不作为
性能样本。

随后在包含修复的clean revision `b323c22a27231c2f07a7bd2277d6649148320e42`完成
[100,000边×三codec×30样本报告](performance-reports/2026-09-16-graph-analytics-hdd.json)，报告SHA-256为
`b20e8a5250d6f8b3b518bab0ec82bd81cde6083e6b749475eea6fab8914ed768`。Raw/LZ4/Zstandard制品分别为
18,218,150/3,936,694/1,421,943 bytes；verified eager-open P95分别为57.500/45.017/43.464 ms，三路结果摘要完全相同，
CRC auto实际选择`x86_pclmulqdq`。但进程physical read bytes为4,096/0/0，说明open主要命中页缓存；host不独占且并行任务
造成build长尾，LZ4和Zstandard相对Raw的build均值95%区间上界分别为+13.08%和+16.93%。因此该报告只关闭100k规模、
受治理ownership、持久发布、warm open、完整scrub和结果一致的软件门禁，不证明物理HDD收益，也不据此改变默认codec。

## 未关闭门禁

旧格式 builder 仍使用 Engine 固定 State 投影与 eager artifact open；新格式 v2 已完成磁盘 authority external build、分层 root、
连续 extent range-open、结果在线 compaction、完整 control plane和Engine代际生命周期，但尚未以十亿边、超 page-cache working set或受限cgroup证明
低内存规模。空图完整代际、scoped 作业成功、scoped tenant 缺失不发布、容量预拒绝、软件mid-write ENOSPC/short-write和通用
workspace I/O 阶段故障均已进入门禁；下一门禁是受控真实near-full/延迟分配写回、query+rebuild干扰和长稳，并在cold/warm下记录
CPU/RSS、输入/输出/scratch、页/extent/backend、P50/P95/P99和写放大。

本机设备即使报告`ROTA=1`仍是Virtual Disk，不能作为物理HDD认证。物理门禁必须记录实际型号、转速、CMR/SMR、
文件系统、缓存与cold/warm条件。x86_64与ARM64需在同一提交分别完成原生quality、算法oracle、三codec artifact双向
producer/consumer、restart/backup E2E；cross-check只能证明可编译。SIMD残差/dot/popcount、`io_uring`和Direct I/O
保持关闭，直到相同结果、缓存、durability和介质条件的A/B证明P95/P99或吞吐收益。

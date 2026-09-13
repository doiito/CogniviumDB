# ADR-0129：分页向量候选重排的物理 HDD 认证

- 状态：Implemented（认证工具）；物理 HDD 与双原生认证开放
- 日期：2026-09-13
- 关联：ADR-0031、0048、0122、0124～0128

## 问题

format 1.1 已把精确候选重排从全 tenant 扫描拆成 tenant 目录、候选页路由、去重数据页和稳定
exact Top-k，并可将相邻页合成 256 KiB～4 MiB extent。已有分页向量持久基准却固定构建 format
1.0，只测全 tenant `VectorKnn`；它不能证明四文件制品、route 节点复用、候选物理分布、extent
合并或 route/data I/O 放大。单看 wall time、`pread` 次数、`/proc/self/io` 或 `ROTA=1` 也不能证明
真实 HDD 收益。

本 ADR 只规定可复现认证工具和发布判据，不把测试拓扑探测放入生产查询热路径，也不把小候选
重排冒充全局 exact KNN 剪枝。

## 决策

### 1. 固定输入、查询臂与正确性

每个 case 构建同一个 format 1.1 generation，输入按完整 ResourceID 全序，至少 100,000 条、64 维，
分别覆盖可压缩和确定性高熵向量；Raw、LZ4-fast、Zstandard level 1 使用相同记录和查询。

每个 codec 执行以下查询臂，各至少 30 个成对样本：

1. `full_scan`：全 tenant exact `VectorKnn`，作为语义不同但 I/O 上界明确的顺序扫描参照；
2. `clustered_64`：64 个连续 ResourceID 的 `VectorRerank`，通常命中一个或少数相邻页；
3. `strided_64`：在整个 tenant 范围等距选择 64 个 ResourceID，覆盖随机寻道不利形状；
4. 可选 mixed arm：前台按固定序列交错 clustered/strided 查询与 rebuild/backup，单独报告，不混入
   单查询分布。

所有臂固定 query vector、limit、snapshot、候选顺序及预算。每次结果序列化后做 BLAKE3；同一输入
在三 codec、重复样本和对应原生架构上必须一致。clustered/strided 另与独立内存 oracle 对比完整
ID、score bits和稳定并列顺序。候选缺失、重复和 overlay 不纳入计时臂，由功能测试覆盖。

### 2. 三层 I/O 与资源证据

报告必须同时包含：

- provider：candidate input/unique/matched、route calls/bytes/nodes verified、distinct pages、data
  extents、data source calls/bytes、page/CRC/codec counters；
- artifact source/backend：logical calls/bytes、backend calls/interrupt/short progress/error；
- Linux leaf block：mount `MAJ:MIN`、递归 leaf names、ROTA、model、logical block size，以及计时窗口前后
  `stat` 的 reads/writes completed、512-byte sectors和I/O milliseconds checked delta；
- process/governor：user/system CPU、fault、high-water memory、`/proc/self/io`、所有 query/codec/device
  reservation归零。

计数用 checked subtraction；设备集合变化、回绕、缺失字段或计数不守恒使认证失败。provider/source
差值按查询臂分别捕获，不能把 open/build I/O 计入查询。leaf block delta覆盖整个 suite并明确可能包含
设备层合并；共享宿主只能生成 smoke 报告。

### 3. 介质、缓存与样本协议

报告与 benchmark root 必须位于同一持久 mount，拒绝 `/tmp`、`/dev/shm`、tmpfs和ramfs。物理认证还
要求：全部 leaf 为有具体非虚拟型号的旋转介质、宿主独占、源码干净、显式 cache protocol、运行
架构与报告声明一致。cache protocol 至少分别描述 cold 与 warm；无权限安全驱逐缓存时不得把 fresh
file handle称为cold。工具不自动执行全局 drop-caches，不影响同机其他工作负载。

报告记录内核、CPU、编译器、CRC runtime kernel、文件系统、mount、设备拓扑、制品大小和 git
revision。Virtual Disk、容器 overlay、物理读取为零、共享宿主或少于30对样本只能标为软件/持久盘
回归，不能关闭物理HDD门禁。

### 4. 预声明性能判据

物理 HDD 的每个 native architecture 报告必须满足：

- 所有结果 digest、CRC/codec、预算归零与计数守恒门禁先通过；失败时不解释性能；
- `clustered_64` 相对 `full_scan` 的 source read bytes 至少降低 80%，P95 wall 至少降低 50%，且 P99
  不高于 full scan；
- clustered 每样本 `data_extents <= distinct_pages`，至少一个 case 严格小于；同一 route node和data
  page每query至多验证一次；
- `strided_64` 主要用于暴露寻道尾延迟，必须报告而不能选择性删除；它不要求胜过顺序 full scan，
  但若用于上层自动策略，必须另有不会恶化 P99 的候选规模/密度阈值；
- codec 选择比较成对 P50/P95/P99、CPU与物理bytes。压缩率收益不足或CPU/P99回归时保持Raw/现有
  adaptive策略，不为基准关闭decoded CRC。

阈值变更必须先修改ADR并独立提交，不能观察结果后放宽。x86-64与ARM64分别在原生机器生成报告；
交叉编译、模拟或一方报告不能替代另一方。

### 5. SIMD、io_uring 与队列深度

CRC继续使用启动自检后的portable/x86-64/ARM64 runtime dispatch；报告记录实际kernel。exact score
仍以固定标量加法顺序为authority，当前基准不得通过改变浮点归约顺序制造收益。若增加SIMD候选
计分，只能bit-for-bit等价，或作为无漏召回预计算并由canonical scalar完成最终排名。

当前 positioned backend 是同步 QD1。route/data range batch为未来backend提供边界，但不能从本基准
直接推导启用`io_uring`或Direct I/O。候选backend必须在同一物理HDD、同一结果和cache协议下完成
QD1/2/4成对实验，报告CPU、P95/P99、完成请求、weighted I/O与混合前台干扰；只有净收益和资源
守恒在双原生架构均成立时才能注册，`auto`仍需单独决策。

## 模块与实施顺序

1. 先把现有分页向量及external-build持久基准改为provider `preferred_format`，断言format 1.1、
   `VectorRerank` capability和四文件制品；旧1.0兼容由golden功能测试承担。
2. 在独立candidate benchmark模块实现三查询臂、oracle/digest、每臂provider/source差值与30对分布；
   不扩大生产`lib.rs`。
3. 复用testkit leaf topology/stat与物理HDD拒绝原因，加入suite级block delta、cache/host声明和
   `certification_rejections`；不复制sysfs解析器。
4. 先在项目持久盘执行smoke验证报告schema与不变量；只有明确的独占物理HDD与两种原生CPU环境
   才运行并签署发布认证。

所有源文件继续低于3,000行，性能工具不使用`/tmp`结果，不修改生产默认backend。

## 验收门禁

1. 非format 1.1、缺少rerank capability、非四文件artifact、样本不足、源码脏或结果digest不一致失败。
2. clustered与strided候选集合精确稳定；provider/source每臂差值非零且无error，query memory归零。
3. 测试证明相邻页确实减少source call而每页独立verified；稀疏页不能跨空洞合并。
4. 报告包含完整环境、三层I/O、wall/CPU/P50/P95/P99、制品/codec及明确limitations。
5. 物理认证必须无rejection并满足预声明阈值；smoke报告永远不能被文档表述为物理HDD通过。
6. workspace tests、all-features strict Clippy、架构/正式文档/E2E和双原生正确性门禁不回归。

## 不采用

- 不在tmpfs、warm cache、Virtual Disk或零leaf读取上宣称HDD收益；
- 不只报告平均值或只保留有利候选分布；
- 不把候选重排的收益外推为全局exact KNN安全剪枝；
- 不用`pread`次数估算物理seek，不把`/proc/self/io`当leaf block完成量；
- 不为压缩/SIMD/backend性能关闭CRC、膨胀上限、预算、deadline或canonical score；
- 不因x86-64单机结果默认启用ARM64路径、`io_uring`、Direct I/O或更高queue depth。

## 实现与当前证据

实现将既有分页向量和external-build持久基准切换到provider声明的format 1.1，并增加独立的
`candidate_rerank_performance`工具。工具实际断言1.1、`VectorRerank`和四文件制品，交错执行三查询
臂，逐臂采集wall、thread schedstat、provider/source差值、query/runtime memory，并复用testkit采集
mount到leaf topology及suite block-stat delta；认证模式集中执行源码、样本、介质、缓存、结果和预设
收益门槛。

在项目持久目录完成的2样本、2,000条、16维、16 KiB页软件smoke中，六个分布/codec case的结果
digest与oracle一致，query memory归零且CRC失败为零。clustered每query跨两个独立校验页并合成一个
data extent；Raw累计source bytes从full scan的377,064降至67,958。该结果不作为性能认证：leaf `sdd`
型号为Virtual Disk、宿主非独占、无受控cold/warm协议、源码处于本次开发状态且样本/规模不足；
整个含构建的suite只观测到3次leaf read completion、24个sector，不能证明cold查询。工具将拒绝
条件逐项写入`certification_rejections`，物理HDD及原生
x86-64/ARM64门禁保持开放。

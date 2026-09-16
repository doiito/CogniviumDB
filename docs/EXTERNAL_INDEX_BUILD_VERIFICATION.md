# External 索引构建验证与性能门禁

日期：2026-09-12。状态：Persistent Smoke Complete；产品状态保持 Partial。设计依据为 [ADR-0083](adr/0083-governed-external-index-build.md)，HDD 总体边界见 [ADR-0048](adr/0048-hdd-profile-and-checksum-codec-kernels.md)。原始30样本矩阵见 [持久盘smoke报告](performance-reports/2026-09-12-external-index-build-smoke.json)。

独立integration harness已实现并纳入`--all-targets`编译门禁。开发期在`/dev-data`持久文件系统以1样本、100条、16维运行六个case，完整build/publish/reopen/query/cleanup与跨codec结果digest均通过；该次源码未提交且输入不超过run pool，报告明确为`smoke-only`，不纳入正式性能证据。

随后在revision `b732fafb7cdfcc47391828eb613a0f174fa64004`、源码clean（只排除用户`.gitignore`）上执行1,000条×64维、64 KiB页、每case 30次，共180次独立durable build。目标是`/dev-data`上的ext4分区，设备报告为ROTA=1 Virtual Disk；未清宿主缓存，进程auto CRC选择`x86_pclmulqdq`。输入owner估计771,000 B，低于16 MiB run pool，因此本报告仍为`smoke-only`，不是超内存或物理HDD证据。

180个样本全部满足：Runtime成功1/拒绝0、容量`reserved_bytes=0`、scratch write/remove守恒、scratch read error为零、三个final文件、reopen/verify/query成功。每个样本为1个initial spill run和1个final merge；scratch写入641,216 B、读取2,564,864 B，六个case完全一致。后者包含每次scratch打开的完整BLAKE3验证及Builder读取，是逻辑读取而非物理盘读取。

Raw的build+publish P95在两种分布分别约150.1/165.3 ms。低熵数据的LZ4/Zstandard artifact分别为Raw的3.22%/1.83%；但LZ4查询均值变化95%区间跨零，Zstandard查询均值约+9.89%且区间约+2.58%～+16.48%，两者build区间均跨零。当前“高熵”生成器下LZ4大小约100.00%且查询区间跨零；Zstandard大小约77.26%，但build均值约+33.40%（区间+11.28%～+57.71%）、查询约+83.18%（+73.59%～+93.77%）。这只表明小规模warm软件路径中高成本压缩不适合作为无条件默认值；不能外推目标HDD、超内存归并或混合负载。

## 目标与边界

本验证回答四个独立问题：External Builder 是否在输入大于构建池时仍受有界内存约束；spill/merge/layout/final 的逻辑 I/O 与空间放大是否可解释；Raw、adaptive LZ4 fast、adaptive Zstandard level 1 在不同数据熵下的构建和查询代价如何；构建完成或失败后内存、容量、scratch、Catalog和查询结果是否守恒。

本报告不把应用层完成字节解释成物理设备字节，不把虚拟持久盘解释成机械 HDD，也不从单一架构结果推导另一架构。scratch v1仍固定Raw；本测试只比较最终data codec，不能用其结果直接批准scratch压缩、io_uring、Direct I/O或新增SIMD内核。

## 可复现入口

忽略测试要求同时设置：

- `COGNIVIUM_EXTERNAL_BUILD_ROOT`：已存在且可canonicalize的持久文件系统目录；路径位于`/tmp`或`/dev/shm`，或文件系统类型为tmpfs/ramfs时硬拒绝；
- `COGNIVIUM_EXTERNAL_BUILD_REPORT`：新报告输出路径，不允许覆盖已有证据；
- 可选`COGNIVIUM_EXTERNAL_BUILD_DOCUMENTS`、`COGNIVIUM_EXTERNAL_BUILD_DIMENSION`、`COGNIVIUM_EXTERNAL_BUILD_PAGE_BYTES`与`COGNIVIUM_EXTERNAL_BUILD_SAMPLES`。

执行入口固定为`cargo test -p cognivium-index-vector-paged persistent_external_build_profile --release -- --ignored --exact --nocapture`。测试工作目录必须由`tempdir_in(EXTERNAL_BUILD_ROOT)`创建，不能借用系统临时目录。报告保存源码revision、dirty状态、体系结构、内核、文件系统、CRC kernel、页大小、数据量、维度、样本数与明确缓存限制。

## 数据与样本

矩阵为两种确定性分布乘三种最终codec：低熵重复向量/高熵伪随机有限浮点，Raw/adaptive LZ4 fast/adaptive Zstandard level 1。每个case至少30次独立build；每次使用全新Store namespace、相同逻辑输入和独立generation identity。source按ordinal即时生成`IndexDelta`，shape先用同一生成器逐条计算，emit再重新生成；禁止先构造完整`Vec`作为External输入。

Production候选档至少100,000条、64维、30样本；更小输入必须标为`smoke-only`。超内存门禁另要求最终输入owner估计大于`run_memory_bytes`且至少产生两个initial runs；若配置或数据未触发spill，不得标为超内存证据。

每个样本覆盖：plan与容量准入、Provider build、Store同步发布、Manifest验证、VerifiedRange reopen、Provider open、一次确定性exact top-k查询及资源释放。计时分别报告build+publish、open和query，不把fixture shape预遍历混入build时间。每个case记录P50/P95/P99/mean/min/max、进程user/system ticks、minor/major fault、`/proc/self/io`逻辑调用和storage bytes（不可用时显式null），以及Runtime、workspace、容量和查询source usage。

## 正确性与资源硬门禁

- 每个case全部样本的query结果digest相同；同数据分布的三codec digest相同；Manifest、watermark、记录数和三个final文件通过现有强校验；
- `successful_builds == samples`、`rejected_builds == 0`，source/output、spill/merge、final和workspace累计量与逐样本收据相加一致；
- scratch累计写入不小于单任务峰值，`scratch_remove_calls == scratch_write_calls`，scratch read error为零，工作目录结束时没有staging或scratch；
- Runtime operation memory、query memory和device capacity `reserved_bytes`在每个样本后均为零；peak不超过冻结plan和配置；
- 每次容量拒绝、Provider/Store错误和unwind的正确性由常规故障测试负责；性能测试不通过吞掉错误继续收集幸存样本。
- 软件故障矩阵已覆盖scratch/final写入非空前缀后的可重试ENOSPC、1-byte short progress、后续失败只计已提交字节、partial staging清理、generation不可见和capacity permit归零；Linux ENOSPC/EDQUOT经过Provider、governor与Store时保持`DEVICE_CAPACITY_IO`。真实near-full、延迟分配写回和断电仍需受控设备验证。

## 性能判定

首份报告建立External Raw基线而不宣称优化收益。codec候选按相同分布配对报告artifact比例、build+publish与query相对变化置信区间。最终codec默认值只有在目标物理HDD上同时满足查询P95/P99、维护deadline、进程内存、scratch/final空间和前台干扰门禁后才可调整。

任何scratch压缩或新I/O后端必须另做同输入、同durability、同缓存预算和同并发的A/B；scratch压缩要求build/publish P95至少改善10%且交互查询P95/P99不越过ADR-0031回归线。自定义SIMD必须保留portable oracle、运行时能力派发、未对齐/tail/损坏差分和固定跨架构字节。io_uring与Direct I/O需证明队列、对齐、取消、回收、页缓存和故障语义，不因减少系统调用的理论推断启用。

## 架构与介质门禁

x86-64和ARM64原生runner必须执行相同source、portable/auto CRC、三codec、收据/usage合同、容量拒绝、reopen/query和固定结果digest。cross compile与QEMU只能诊断构建/格式，不能替代原生性能。

虚拟持久盘smoke报告只关闭基准可复现性、逻辑账本和软件回归问题。物理HDD还必须分别执行query-only和query+build、冷/暖缓存、1/4/16并发、100k/1m与大于build pool输入、64/384/768/1536维、单tenant/多tenant/Zipf、backup与rebuild重叠，以及24小时以上维护债务观察；这些证据齐备前本项保持Partial。

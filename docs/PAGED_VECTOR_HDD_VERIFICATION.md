# 分页向量 HDD 验证记录

## 范围与结论

本记录验证 ADR-0082 的范围制品、流式发布、分页 exact scan、CRC/codec、顺序 extent 与完整page key fence。当前格式实现版本为 `3505749fe1e21e4a5498e8b6337ee4aebc4c5945`；最新原始报告为 [`performance-reports/2026-09-12-paged-vector-hdd-key-fence.json`](performance-reports/2026-09-12-paged-vector-hdd-key-fence.json)，SHA-256 为 `5af19645259f634eebfc54546e17df5d92db580dcddd0c4e26e90f93e00ad46d`。优化前、第一版窗口和minor-0 coalesced报告也独立保留，不能用最新报告覆盖失败或中间证据。

软件路径和当前 x86-64 持久文件系统回归通过；产品整体仍为 Partial。测试盘是 `/dev/sdd1` ext4，设备报告 `ROTA=1 Virtual Disk`，宿主页缓存未清理，六个 case 的进程 physical read bytes 均为0。因此本记录不声称物理 HDD、cold cache 或 ARM64 性能已认证。

## 已验证实现

- 三文件 canonical little-endian generation；tenant 两级目录和连续数据范围；范围打开先以有界缓冲完成 Manifest 绑定的 BLAKE3，再由命中页验证 header、encoded CRC 和 decoded CRC。
- CRC-32/ISO-HDLC 使用共通 runtime adapter。本机 `auto` 选择经 portable authority 自检的 `x86_pclmulqdq`；持久格式不依赖 CPU backend。原生 ARM64 CI 运行同一 workspace、codec、portable/auto CRC 和分页 generation HTTP E2E，但本报告没有复用 CI 正确性结果冒充 ARM64 性能。
- build 输出由单次 producer 逐文件流式写入受管 publisher；实际 byte count/BLAKE3、文件 sync、目录 sync 和不可变发布完成前不释放 build reservation。
- query 在首次数据 I/O 前预留最大页、decoder、256 KiB～4 MiB extent、目录叶、top-k 和 merge scratch。顺序窗口只补读未缓存后缀，不跨 tenant range，不改变逐页损坏失败语义。
- Raw、adaptive LZ4-fast、adaptive Zstandard level 1 对同一分布返回相同 canonical top-k digest。不可压缩输入的 LZ4 probe 回退 Raw，文件大小和读取字节与 Raw 一致。
- Engine 从权威 Claim 版本区间生成 `prior_vector_presence`；分页 overlay 用它以 O(log overlay) 精确区分新增、替换、删除已有和删除不存在。缺失提示在水位/overlay修改前失败；重启 catch-up 以 base snapshot 计算，不扫描磁盘 tenant。
- Provider 级 `paged_vector_io` 使用共享原子计数器跨 generation 汇总 directory leaf calls/bytes、合并后 data source calls/bytes、读取/成功验证页、encoded/decoded/checksum bytes、Raw/压缩页、tenant/overlay records、checksum failures及 budget/deadline abort。Engine metrics 直接读取非阻塞快照；query-memory 预准入失败测试证明目录和 data 指标保持为零，CRC 损坏测试证明失败被累计且不返回部分结果。
- 超过固定4 MiB direct-root target 的目录由 canonical writer 写为 minor-1 top→branch→leaf；minor-0 byte writer保持不变。强制多branch fixture验证 top resident 与 leaf count 解耦、direct差分、首/中/尾/缺失tenant、碰撞边界、整页/嵌套/leaf CRC、header count与coverage伪造，以及branch/leaf两阶段预算。默认64 KiB branch时常驻top约为旧root的1/743，非碰撞查询读取一个branch和一个leaf；尚无物理HDD大目录报告，因此只关闭软件功能门禁。
- data minor-1 使用可变页头保存原始首末ResourceID、双摘要和覆盖完整页头的CRC；minor-0真实fixture保持可读。最大4096-byte ID、单记录/多页、末键重绑定、next-offset伪造、精确producer上界和无额外source call均有组件测试。revision `3505749` 的[完整fence报告](performance-reports/2026-09-12-paged-vector-hdd-key-fence.json)在相同100k×64六组矩阵中每组精确增加7,630 data bytes，30次查询source call保持870/60/60/870/870/690；独立运行P95存在-4.01%～+4.14%抖动，因此只关闭字节与调用软件门禁。

## 方法与环境

production profile；100,000 个单租户向量，64 维，decoded page 256 KiB，top-k 25。可压缩和伪随机不可压缩分布各运行 Raw/LZ4/Zstandard；每个 case 构建和流式发布一次，随后轮换30次“全文件强摘要 range-open + provider-open”，再执行30次 warm exact scan。报告包含 P50/P95/P99、全部原始样本、95%配对 bootstrap 区间、source calls/bytes/errors、进程 syscall/storage bytes、CPU ticks、fault、VmHWM、runtime peak、文件系统、块设备、虚拟化边界和 cache 声明。

测试根和报告都位于 `/dev-data` 持久 ext4，不使用 `/tmp`、tmpfs 或 ramfs。`source_dirty=false`；用户已有的 `.gitignore` 修改明确排除且未提交。source backend 为 `governed_file_positioned`。

## 顺序 extent A/B

| 数据/codec | 优化前→最终 calls/scan | 最终 bytes/scan | 最终放大 | P95 前→后 | P99 前→后 |
|---|---:|---:|---:|---:|---:|
| 可压缩 Raw | 219→29 | 28,514,068 | 1.000001 | 23.794→23.064 ms | 23.896→23.109 ms |
| 可压缩 LZ4 | 219→2 | 745,858 | 1.000027 | 22.103→20.382 ms | 22.304→20.536 ms |
| 可压缩 Zstandard | 219→2 | 311,035 | 1.000064 | 22.972→22.063 ms | 25.551→23.189 ms |
| 不可压缩 Raw | 219→29 | 28,514,068 | 1.000001 | 20.543→20.745 ms | 23.982→21.120 ms |
| 不可压缩 LZ4 | 219→29 | 28,514,068 | 1.000001 | 20.648→20.267 ms | 20.705→21.156 ms |
| 不可压缩 Zstandard | 219→23 | 21,994,960 | 1.000001 | 33.469→33.821 ms | 33.562→34.588 ms |

第一版窗口已减少调用，但窗口边界会重复读取少量 payload；该版本报告保留后被拒绝。最终 refill 保留未消费尾部，只从旧窗口末端补读，六个 case 的 bytes/scan 与优化前完全一致。Raw 调用下降86.8%，强压缩页下降99.1%。warm cache 下延迟不是所有case单调改善，但没有以额外逻辑字节换取调用下降。

## codec 与加速决策

可压缩输入中 LZ4 制品为 Raw 的2.62%，查询配对均值下降9.71%，95%区间为 -10.39%～-9.06%；Zstandard 制品为1.09%，查询均值下降6.21%。不可压缩输入中 LZ4 大小与 Raw 相同，查询均值为 -0.19%，区间 -1.42%～+0.99%，证明 probe 的 Raw 回退没有显著CPU回归。该伪随机浮点输入仍让 Zstandard 缩至77.14%，但查询均值回退66.31%，区间 +64.47%～+68.18%，因此不作为交互默认。

当前结果支持保留 adaptive LZ4-fast 作为分页冷层默认候选，并保留 Raw 和离线容量优先 Zstandard 的显式选择；它不授权改变其他存储格式的 Raw 默认。CRC 已安全使用两架构可分派硬件后端；向量 exact score继续使用 scalar canonical 归约，避免SIMD改变浮点加法顺序。物理读取为0且没有候选阶段 profile，不能证明自有SIMD、`io_uring` 或 Direct I/O 有收益，三者均不启用。

## 开放硬门禁

- 物理 CMR/SMR HDD 上的 cold/warm、超过 RAM 的数据、64/384/768/1536 维、单大租户/多租户/Zipf、1/4/16并发及 query+rebuild/backup；记录设备队列、物理读取和维护债务。
- 原生 x86-64/ARM64 分架构30样本性能和双向 generation golden artifact；QEMU/cross compile 仅作诊断。
- 外部归并构建及tenant内点查页路由。
- ENOSPC、short write、延迟写回、断电、文件替换/截断并发、24h/7d/30d soak 和明确 SLO。上述完成前不得把本记录解释为全产品生产认证。

# 性能验证报告

## Extended RaBitQ 4-bit/7-bit（ADR-0294）

[验证记录](EXTENDED_RABITQ_VERIFICATION.md)与[原始 JSON](performance-reports/rabitq-extended-x86_64.json)保存 x86-64 release、256×128 Cosine 合成语料、8 query、30轮的1/4/7-bit对照。4/7-bit的artifact/raw为0.1539/0.2477，Recall@10为0.975/1.000，平均绝对距离误差为0.005725/0.000644；1-bit分别为0.0601、0.925和0.044935。质量/空间折中得到实证，但portable 4/7-bit全扫描P50为1,098.9/801.1 µs，明显慢于exact FP32的134.6 µs，因此保持显式opt-in并把查询位平面点积列为SIMD首要候选。

[查询内核验证](RABITQ_QUERY_KERNEL_VERIFICATION.md)与[成对原始JSON](performance-reports/rabitq-query-kernels-x86_64.json)进一步以production profile的100对样本在同一artifact/query上交替比较portable与Auto。x86-64 Auto选择AVX2：4-bit P50/P95由431.9/531.3降至98.4/184.9 µs，加速4.39×/2.87×；7-bit由772.6/1,407.0降至127.2/322.6 µs，加速6.07×/4.36×。逐轮结果checksum、Recall、误差与artifact摘要相同，且两分位加速均成立，因此生产Engine启用Auto；ANN算法仍保持显式opt-in。

两份报告均写入持久`/dev-data`而非tmpfs，但计时路径本身是内存CPU profile，不包含物理设备读取。它们不关闭领域金标、百万规模、物理HDD/NVMe cold/warm、并发重建、原生ARM64 NEON或AVX-512门禁，也不授权直接近似top-k或默认算法切换。

ADR-0296 已形成分页向量1.2的持久候选路径：共享模型、码目录、码路由和码数据均独立校验，
buffered/external构建生成同一物理合同，查询顺序扫描码extent后复用FP32 routed rerank。
ADR-0297的[完整验证记录](SEGMENTED_VECTOR_QUANTIZATION_VERIFICATION.md)与
[原始JSON](performance-reports/2026-09-27-paged-vector-quantization-100k-x86-64-persistent-ext4.json)
新增100k×64、64 query质量集和三臂各30样本：4/7-bit合成Recall@25与NDCG@25均1.000，FP32
authority bytes减少88.57%/88.60%，总source bytes减少63.47%/55.18%；代价是artifact增加
24.80%/33.10%，每查询仍约196.7个离散extent，warm P95相对精确回退4.49×/7.31×。故当前
配置明确不通过默认激活门禁。报告来自持久ext4但physical read为0且设备是共享Virtual Disk，
不构成物理HDD或领域质量证据；下一步优先解决authority语义局部性，而不是用理论bit压缩或
扩大gap冒充端到端收益。

最新范围来源预算对照见[ADR-0051 验证记录](RANGE_SOURCE_VERIFICATION.md)：同完整历史下将重叠 Run 16→4，缺失点查实际读取 17→5；同时报告形成文件的额外维护/写入成本和历史点查回归。旧过滤/路由实验的结论保留各自提交及配置语境，不将新夹具冒充同一组历史基准。

## 索引故障后的 Typed Authority 与小 Pack 合并（ADR-0181～0183）

[完整验证记录](INDEX_FAILURE_TYPED_PACK_VERIFICATION.md)保存两轮 4,096 行、三 codec、七 workload、每臂
30 样本的 Engine production 报告，以及同一 3,220-byte pack 的 30 对同进程因果 A/B。小 pack 合并把
Engine candidate source calls 从 160 降至 96（-40%）；组件 A/B 每 512 次读取从 1,536 calls 降至
512（-66.67%），source bytes 增加 126.76%，paired wall 均值改善 4.657%，95% 区间为
-5.603%～-3.608%。P95 单点因一个长尾样本略升 0.12%，CPU 区间跨零，均如实保留。

报告位于持久 `/dev/sdd1` ext4 而非 tmpfs，CRC auto 选择 `x86_pclmulqdq`；但环境是 warm、非独占
WSL2 Virtual Disk且没有leaf physical I/O，因此只通过软件回归和因果wall门禁，不构成真实物理HDD或
原生双架构认证。默认压缩继续为Raw，也不授权扩大64 KiB阈值、增加手写SIMD、启用Direct I/O或
`io_uring`。

## 父级治理的索引制品加载（ADR-0080）

[验证记录](INDEX_ARTIFACT_MEMORY_VERIFICATION.md)与[原始 JSON](performance-reports/2026-09-11-index-artifact-load-memory.json)保存 x86-64 production、`/dev/sdd1` ext4 持久路径的 1 文件/64 KiB、64 文件/8 MiB、4,096 文件/56 MiB 三组各 30 次完整 warm open。P50/P95/P99 分别为 0.026/0.042/0.105 ms、3.685/4.026/4.525 ms、45.492/47.341/48.222 ms；每次 governor 完成字节严格等于 Manifest+payload，read syscall 计数固定为 8/134/8,198。

三组 snapshot charge 为 70,732/8,454,296/62,640,284 B，最后 owner 释放后子池与进程父池 used 均为零；每组恰好 30 次 Manifest 和 30 次 snapshot 准入、零拒绝。父+子两级 reservation-only 消融每样本 4,096 次，P50 为 55.3～56.4 ns/次，P95 为 57.2～61.9 ns/次，满足本机 100 ns P95 固定成本门禁。全部 `/proc/self/io` physical read bytes 为零且设备是共享 Virtual Disk，因此这里只关闭 warm-cache 软件计量和固定成本门禁，不证明物理 HDD 冷读、原生 ARM64、完整启动 RTO、query+rebuild 干扰或 provider 解码后内存上限。

## Provider 索引内存治理（ADR-0081）

[验证记录](INDEX_PROVIDER_MEMORY_VERIFICATION.md)与[原始 JSON](performance-reports/2026-09-11-index-provider-memory.json)保存 x86-64 production、`/dev/sdd1` ext4 持久路径的五类 Provider 对照。每类使用 256 个多租户文档，build/open 各 30 个交替样本，apply 为 300 个交替的单条已有文档 replacement；不用 batch 隐藏固定成本。

五类 build 的配对均值 95% 区间上界为 1.42%～2.54%，且 P95 回退不超过 5%；BM25/ANN/graph warm open 区间上界为 1.39%/1.73%/1.80%，均通过。estimator 按 256 条输入的 P95 为 5.209～9.575 µs，父子 reservation-only P95 为 59.47～69.38 ns。图格式加入受 decoder 约束的 shape header 后，open estimator 从前一实现的约 18.2 µs 降到 0.6 µs，artifact 增加 144 B。

单条 apply 中，BM25/ANN 的区间上界为 2.01%/2.09%，通过 3% 门禁；memory 的 P95 回退 6.25% 且区间上界 4.47%，scalar/graph 的区间上界为 5.52%/4.44%，因此三者保持未通过。所有 case 零拒绝、零合同违规，最后 owner 释放后 used 归零。该设备为 `ROTA=1 Virtual Disk`，warm page cache 且 physical read bytes 为零，所以不是物理 HDD 或 cold-start 证据；原生 ARM64、超内存、query+rebuild 干扰和长稳仍未关闭。现有 profile 把剩余 apply 差异定位为内存准入固定成本，不支持为本项启用 SIMD、io_uring 或 Direct I/O。

## Manifest-bound v3 延迟打开（ADR-0076）

[完整验证记录](STORAGE_DEFERRED_OPEN_VERIFICATION.md)与[原始 JSON](performance-reports/2026-09-11-storage-deferred-open-ab.json)保存 x86-64 production、`/dev/sdd1` ext4 持久路径上的 Raw/adaptive × 1/16/128 groups × 30 对交替样本。每行 16 KiB、每组 8 行；两臂打开相同不可变 v3 文件并核对 row/range/identity/末行 payload。

16/128-group 的 deferred/full source byte 比率为 Raw 0.94%/0.94%、adaptive 1.25%/1.24%；配对平均耗时分别变化 -93.54%/-93.97% 与 -96.58%/-96.89%，所有 95% 区间上界小于零。代价是 source calls/次从 20/132 增至 100/772；实现已硬断言每个 group 内读取偏移非递减，仍无法用 warm cache 推断机械寻道。所有 case 的 process physical read bytes 为零，设备是 Virtual Disk/ROTA=1，因此只关闭用户态全 payload 重读/解压问题，不证明物理 HDD cold-start、完整 Engine RTO、并发维护、超内存或 ARM64 性能。Run 外层仍顺序读全文件，只复用同一遍 inner digest 以避免第二次 inner 深读。

CRC/压缩继续使用既有跨架构共通内核和版本化 codec session；没有因这组结果增加自有 SIMD、切换默认 adaptive 或启用 `io_uring`/Direct I/O。

## 经验证时序点查：实际文件 A/B（ADR-0049）

2026-09-09，代码 `163671a`，production、x86-64、WSL2、非独占宿主机。数据与报告均位于 `/dev-data` 的 `/dev/sdd1` ext4；设备为 Virtual Disk/ROTA=1。所有构建与本任务其他测试停止后执行 A/B。Oracle 预热 OS cache，全部 case 的 `/proc/self/io` physical read 增量为 0；**不是机械 HDD 冷读认证，也不是完整 HTTP/SLO、ARM64 性能或超内存验收**。

最终原始报告：[Raw/零驻留](performance-reports/2026-09-09-routing-raw-final.json)、[Adaptive/零驻留](performance-reports/2026-09-09-routing-adaptive-final.json)、[Raw/热 cache](performance-reports/2026-09-09-routing-cached-final.json)。每份 18 配置：1/4/16 Run + 一个 Base，latest/old/Base/missing/delta/Delete 六类，每类 30 个交替批次 × 128 点查；4 KiB payload、16 行/group，cache 预算为 1 B 或 64 MiB，均有 256 group 硬上限，后者确实容纳完整工作集而非仅增大字节预算。数据使用偶数 ID，缺失键为每个第一组范围内不存在的奇数 ID，强制负路径最大候选探查。

基线保留改造前 LocalSnapshot 的 Base 二分、run Vec、通用跨来源 merge/重复键检查；新路径为 FileReadView 的时序短路。两臂独立打开同一批已验证文件、独立 cache/counter，使用相同 delta root，逐查询与独立构造的完整行 oracle 对拍并核对结果摘要。两臂共用本次 SegmentReader，因此这是**跨来源优化**的对照，不是把旧版本二进制与新版本全链路比较。样本含单点 P50/P95/P99、批次原始耗时、配对 bootstrap、source/metadata/payload/extent/物化计数。

下表为 16 Run + 单 Base，字节数是每次查询的 ByteSource 请求读取量，不是实际设备读取量：

| 路径 | 旧 / 新 P95 | 旧 / 新 source bytes/point |
|---|---:|---:|
| Raw 最新版本，零驻留 | 22.5 / 4.3 µs | 41,336 / 33,272 |
| Raw 历史版本，零驻留 | 13.3 / 4.1 µs | 36,800 / 33,272 |
| Raw memtable 命中 | 17.5 / 0.2 µs | 8,568 / 0 |
| Raw Delete，零驻留 | 17.3 / 1.6 µs | 8,568 / 504 |
| Raw 最坏缺失，零驻留 | 12.6 / 12.6 µs | 8,568 / 8,568 |
| Adaptive 最新版本，零驻留 | 27.3 / 7.8 µs | 8,638 / 574 |
| Raw 最新版本，热 cache | 6.1 / 0.4 µs | 0 / 0 |
| Raw 最坏缺失，热 cache | 4.2 / 4.6 µs | 0 / 0 |

最新版本的 metadata 从每次 17 组降为 1 组；包含 payload extent 的 source calls 从 18 降为 2，Raw 总读取字节只减少约 19.5%，不能把 metadata 的 94.1% 降幅当作总字节降幅。Adaptive 最新版本总字节减少约 93.4%；这是本夹具可压缩重复数据的结果，压缩默认仍为 Raw。Raw/Adaptive 最新版本配对平均耗时下降的 95% 区间分别为 79.81%～80.44% / 67.77%～68.61%。同文件长版本链从七个可见候选组降为一个的行为由独立测试硬断言，本组数字不计作该项独立性能测量。

### 不利结果与未通过门槛

首轮[目录 gap 夹具](performance-reports/2026-09-09-routing-raw-keygap.json)容易被组目录排除，只作为早期诊断。随后[Raw](performance-reports/2026-09-09-routing-raw.json)、[Adaptive](performance-reports/2026-09-09-routing-adaptive.json)、[热 cache](performance-reports/2026-09-09-routing-cached.json)改用真正的组内缺失键；热 cache 16 Run 缺失查询平均回退 4.76%，95% 区间为 3.22%～6.25%。据此先补充细化设计，再实施栈上累计/每查询合并计数，以及无候选时跳过 cache 状态访问；没有丢弃首轮结果。

细化没有证明消除了所有负路径退化：最终热 cache 的 16 Run 缺失查询平均回退 7.16%（95% 区间 3.96%～11.70%），P95 回退约 9.5%；4 Run 热 cache 缺失 P95 为 0.8→1.1 µs。16 Run 热 cache Base 命中虽 P95 同为 0.8 µs，平均仍回退 5.25%（3.60%～6.78%）。Adaptive 4 Run Base P95 为 4.0→4.5 µs，平均区间跨零；16 Run 缺失为 12.8→13.3 µs。不能挑选有利指标或用调度噪声直接豁免回归，也不能从两次不同时间的运行断言细化导致其变化。

最坏缺失的 metadata 仍为每次 17 组：只有覆盖证明不能证明某个 ID 不存在。后续必须设计并测量有界 filter/目录、每范围 source 限额和局部 checkpoint；同时继续处理热 cache 负路径固定成本。在目标 x64/ARM64、真实 HDD/NVMe、受控冷热缓存、超内存和维护干扰下完成端到端门槛前，本项状态为 Partial，不宣布完整性能硬门禁通过。没有因此自动启用 SIMD 新算法、io_uring、Direct I/O 或默认压缩。

## HDD 校验/压缩内核分项（ADR-0048）

2026-09-09、production、x86-64、WSL2，非独占宿主机。本任务构建停止后单独运行，输入为热内存 bytes，原始报告写入 `/dev-data` ext4（Virtual Disk/ROTA=1）。这不是实际 HDD 冷读、文件系统吞吐或 HTTP 延迟；没有采集硬件 counters/RSS，不作为全进程预算或完整性能认证。

### CRC 收口的真实成本

[crc-kernels.json](performance-reports/2026-09-09-crc-kernels.json) 比较原来直接调用依赖、共通 auto、portable slicing-by-8；0/64/128 B、4/32/64 KiB、1 MiB × 0/1/31 字节偏移，每项 30 个轮换顺序批次，逐结果与独立 bit oracle 对拍。当前 auto 为 `x86_pclmulqdq`；它是已有加速，不是本轮新发明的 SIMD。报告纳秒值是批次合计，下面已按 iterations 换算。

| 输入（偏移 0） | 直接依赖 P95 | 共通 auto P95 | portable P95 |
|---|---:|---:|---:|
| 64 B | 7.42 ns | 8.39 ns | 18.04 ns |
| 128 B | 5.79 ns | 6.18 ns | 31.98 ns |
| 4 KiB | 53.52 ns | 57.71 ns | 1608.40 ns |
| 32 KiB | 435.94 ns | 445.31 ns | 13100.78 ns |
| 64 KiB | 873.44 ns | 823.44 ns | 26009.38 ns |
| 1 MiB | 14.54 µs | 18.18 µs | 426.68 µs |

收口有固定选择开销，不能宣称零成本。128 B 配对平均相对耗时增加 3.82%（95% bootstrap 区间 2.21%～5.53%）；32 KiB 该区间 -2.02%～2.31%，1 MiB -1.35%～6.41%，尾部有明显非独占主机波动。本轮不将微基准视为端到端无回归证明；保持既有依赖作为 auto，加 portable 是兼容/诊断能力而不是默认替换。小块固定成本、受控双架构与真实混合负载仍需追踪。

### 共享页 decoder 与压缩对照

[checked-pages-final.json](performance-reports/2026-09-09-checked-pages-final.json) 包含 16/32/64 KiB × Raw 重复/随机、adaptive 重复/周期251/随机，共 15 配置，每项 30 个交替对照、每批 128 次。基线是改造前实际双 hash 校验顺序及同一尺寸/版本/膨胀比 guard；新路径共用 checked decoder。两侧逐配置校验全部输出，计时包含页分配和前次结果 Drop，最终 Drop/结果对拍在计时外。

| 32 KiB 输入/策略 | encoded 大小 | 旧/新 decode P95 | 配对平均相对耗时的 95% 区间 |
|---|---:|---:|---:|
| 周期64 / Raw | 32768 B | 1.427 / 1.443 µs | -33.76%～-25.25% |
| 随机 / Raw | 32768 B | 1.356 / 1.161 µs | -33.45%～-21.39% |
| 周期64 / adaptive | 84 B | 1.709 / 1.870 µs | -5.20%～6.01% |
| 周期251 / adaptive（Raw 回退） | 32768 B | 1.427 / 0.912 µs | -35.09%～-30.21% |
| 随机 / adaptive（Raw 回退） | 32768 B | 1.439 / 0.891 µs | -36.36%～-32.47% |

Raw 配对平均相对耗时约下降 29%～39%，但 P95 并非每项都改善，不能以平均收益覆盖尾延迟。压缩页仍进行两次 CRC，区间没有证明稳定收益；32 KiB 压缩 P95 本轮上升约 9.4%，需要受控环境复测，不能宣布通过端到端回归阈值。实际 adaptive 页编码（不含 CRC/目录）的 32 KiB 周期64 P95 为 2.593 µs，随机页预筛选/Raw 输出为 0.759 µs；这只是 CPU/压缩率对照，压缩默认仍关闭。

[首轮无效夹具记录](performance-reports/2026-09-09-checked-pages.json) 保留失败原因：测试错误地假定高基数周期251页必然压缩，而当前保守预筛选选择 Raw。最终把周期64压缩和周期251回退分列，没有修改筛选算法来迁就分数。周期251说明预筛选存在可压缩数据的假阴性，是后续可优化项；LZ4/字典/更高等级及新的 SIMD/异步 I/O 都需独立设计和同条件实测。

已增加 auto/portable 独立进程 Raw/adaptive 文件逐字节对拍、eager/lazy/损坏及膨胀限制测试；原生双架构 CI 的四组合 E2E 和跨 kernel 双向备份是功能硬门禁，不替代以上 pending 性能要求。

### 版本化页 codec 注册表与工作量账本

2026-09-10 的[最终原始报告](performance-reports/2026-09-10-codec-registry-final.json)在实现 ADR-0066 后重新运行相同 15 配置。报告路径位于 `/dev-data` 持久 ext4，输入仍为 CPU resident；x86-64 `auto` 实际选择 `x86_pclmulqdq`，宿主为 WSL2 Virtual Disk、非独占且未收集硬件计数。旧臂使用改造前的直接 codec 分派，新臂使用版本注册表、复用 session 和精确工作量计数；两臂的成功压缩页都保留 encoded/decoded 两次 CRC，只有 Raw 新臂把相同字节的两个声明合并为一次 CRC。

| 成功压缩的重复输入 | encoded | 旧/新 decode P50（128次/批） | 配对均值变化的 95% 区间 |
|---|---:|---:|---:|
| 16 KiB | 84 B | 84.7 / 87.8 µs | +2.26%～+9.74% |
| 32 KiB | 84 B | 164.4 / 169.1 µs | +0.85%～+4.81% |
| 64 KiB | 84 B | 325.0 / 328.2 µs | -2.34%～+1.43% |

成功压缩页的均值变化分别为 +5.80%、+2.72%、-0.23%，说明动态分派和账本不是零成本；16 KiB P95 为 98.0→116.7 µs，仍须在独占双架构环境继续追踪。全部实际 Raw 页（包括 adaptive 预筛选拒绝）因少一次扫描，配对均值改善 31.0%～39.8%。结果支持采用共通注册表和 Raw 单 CRC，但不支持把微基准解释为 HDD 收益，也不支持更改默认压缩、增加自有 SIMD 或启用 `io_uring`。

### 受治理 codec session 的最终 CPU 回归

2026-09-11 的[原始报告](performance-reports/2026-09-11-codec-session-memory-final.json)在 ADR-0067 实现后，以相同15配置、30个交替样本和每批128次操作重跑。报告及 `TMPDIR` 都位于 `/dev-data` 的 ext4 持久工作盘；页输入仍驻留内存，设备仍是 WSL2 Virtual Disk，因此只裁决内存准入与每调用 retained 契约检查的 CPU 固定成本。新臂的共享32 MiB Runtime在计时前完成session reservation和factory；每次codec调用后的实际retained上界检查保留在计时内。

| 成功压缩的重复输入 | encoded | 旧/新 decode P50（128次/批） | 配对均值变化 | 95% 区间 | 同时保留的 session reservation |
|---|---:|---:|---:|---:|---:|
| 16 KiB | 84 B | 84.8 / 87.6 µs | +1.73% | -0.32%～+3.29% | 12,681,216 B |
| 32 KiB | 84 B | 165.6 / 168.8 µs | +1.75% | +0.28%～+3.19% | 12,779,520 B |
| 64 KiB | 84 B | 325.7 / 333.7 µs | +1.96% | +0.70%～+3.15% | 12,976,128 B |

三个成功压缩页的区间上界都低于既定10% CPU核心路径门槛；Raw及adaptive预筛选回退页因单CRC扫描，均值改善31.0%～36.8%。压缩case同时保留一个encoder和一个decoder session，两次reservation的used/peak始终相等且小于32 MiB limit，rejection和contract failure均为0。功能门禁另证明多pool并发恰好占满上限不越界、拒绝后可重试、增长只预留差额、谎报与panic/unwind不泄漏，以及Engine checkpoint/reopen静止后used归零。

这证明当前x86-64主机上新增资源治理的CPU固定成本受控，不证明物理HDD、原生ARM64、端到端P99或RSS/cgroup门禁。默认继续为Raw；自有SIMD、`io_uring`和Direct I/O仍等待目标介质的独立设计与数据。

另对代码提交 `762e10b` 执行[100k 实际文件组件诊断](performance-reports/2026-09-09-crc-admission-file-100k.json)：100k × 128 B、Raw、10 次 freeze/2 次 compaction、Run/Base 各 30 次完整 100k 行 scan，覆盖 reopen、checkpoint、pin/reclaim 与后续更新/删除。发布 65.9k/s，Run/Base scan P95 为 30.94/29.65 ms，单次 checkpoint 294.3 ms，最大编码缓冲 2048 行/555264 B，峰值 RSS 35400 KiB。实际 storage write 49,205,248 B、read 0 B，说明读命中 OS cache；不是 HDD 冷读。该样本不能与此前 58.7k/s 非配对运行直接归因比较，也不代替 30 次独立维护或全进程超内存验收。

## WAL 前候选构造与发布成本（ADR-0047）

2026-09-09，x86-64、production、WSL2、非独占宿主机。[原始 JSON](performance-reports/2026-09-09-prepared-publication.json) 位于 `/dev-data` ext4；数据操作在内存中，每配置 30 个样本，持有一个旧 snapshot。完整行对拍，prepare 期间 head 不变、cancel 恢复额度、publish 不增加 retained peak。没有 WAL/fsync/自动 freeze，不称 HDD 或 HTTP 性能。

| 初始行 × payload | prepare P95 | publish P95 | cancel P95 |
|---|---:|---:|---:|
| 1k × 128 B | 0.7 µs | 0.4 µs | 0.5 µs |
| 1k × 4 KiB | 1.0 µs | 0.4 µs | 0.5 µs |
| 10k × 128 B | 0.9 µs | 0.5 µs | 0.6 µs |
| 10k × 4 KiB | 1.8 µs | 0.6 µs | 0.7 µs |

这些短操作仍受时钟分辨率、调度和 allocator 影响；样本逐次记录，不把亚微秒结果外推为生产 SLO。改造把真实节点预留移到 WAL 前，移除发布时重复校验/转换/树 apply，但未消除 AVL 路径分配成本；下节旧/新纯写入代价仍须继续优化与配对测量。原生 ARM64、真实 HDD 混合负载与全进程预算门禁尚未完成。

## 活跃 memtable 共享快照与写入代价（ADR-0046）

2026-09-09，production、x86-64、WSL2。最终样本：[active-memtable-final.json](performance-reports/2026-09-09-active-memtable-final.json)；[首轮诊断](performance-reports/2026-09-09-active-memtable.json)与构建重叠，不能作发布阈值。最终轮在本任务构建/测试结束后单独运行，但宿主机非独占。JSON 位于 `/dev-data` ext4；实验数据结构在内存中，不包含 WAL、fsync、磁盘读写或 HTTP，明确不是 HDD 性能测试。

4 个规模/载荷配置，每项 30 批次、交替旧/新执行次序。旧路径使用实际 `BTreeMap<(ResourceId,CommitSeq),PhysicalRow>` 深 clone；新路径使用生产 DeltaMemTable。每批共享快照重复 128 次摊薄时钟开销，旧全量 clone 每批一次；两侧时间均含临时快照 Drop。全部内容与独立完整 BTree 历史结果对拍；写入期间两侧各保留一个旧快照。

| 活跃行 × payload | 旧/新 snapshot+point P95 | 旧/新纯写入 P95 | 新 root snapshot P50/P95 |
|---|---:|---:|---:|
| 1k × 128 B | 112.3 / 0.048 µs | 0.218 / 1.181 µs | 14 / 14 ns |
| 1k × 4 KiB | 477.2 / 0.089 µs | 0.425 / 2.193 µs | 15 / 21 ns |
| 10k × 128 B | 1353.1 / 0.093 µs | 0.225 / 1.493 µs | 15 / 17 ns |
| 10k × 4 KiB | 9013.6 / 0.100 µs | 0.587 / 2.162 µs | 16 / 64 ns |

不把这些纳秒级容器操作外推为服务延迟。新快照确实只共享 root：测试验证 retained bytes/peak 不变、物理行地址相同、旧版本在后续写入/删除后不变；payload 和所有 entry 不随每次查询复制。10k × 4 KiB 的首 16 行 cursor P95 为 51.2 µs，旧 snapshot+全行收集为 24.2 ms；新 10k × 128 B 的该项 P50/P95 为 6.9/257.3 µs，仍有明显调度/分配波动，不能按 P50 掩盖尾延迟。

成本也明确存在：共享路径的纯写入 P95 为原容器插入的约 3.7～6.6 倍。旧写入基线不含共同 admission 校验，新 Delta apply 包含校验和预算；因此该比值是所列实现路径对照，不是整个 Engine 写入回归率。不可变 AVL 每次分配 O(log N) 节点，必须继续优化并测实际 WAL/维护混合负载，不能仅以 snapshot 收益宣布所有性能门禁通过。

10k × 4 KiB 初始 retained estimate 为 44,900,000 bytes；新增 480 个版本且保留原 root 后为 47,098,232，释放旧 root 后为 47,055,200，峰值 47,098,936。长读者只增加实际被替换的共享路径，不复制已有 payload。预算测试分别证明最后 lazy handle、snapshot、cursor 和旧 writer 的释放边界，及 freeze/checkpoint/迁移后不重置额度。该估计不含 Engine/索引/恢复、prepared batch、输出、文件目录与 allocator 额外保留，不冒充 RSS。

全量 correctness 与 Raw/低 cache adaptive HTTP E2E 纳入双架构硬门禁；100k、顺序全 scan、freeze/checkpoint 的 30 样本回归、维护干扰、原生 ARM64 性能、真实 HDD/NVMe 受控冷读和超内存认证仍待完成。本报告初次采样时的 WAL 后 retained 准入窗口，已由 ADR-0047 的真实候选预留关闭；其他真实 post-WAL 故障仍遵循 not-ready/重放恢复语义，详见运维手册。

另补一次实际文件组件集成诊断：[shared-delta-file-100k.json](performance-reports/2026-09-09-shared-delta-file-100k.json)。`/dev-data`、100k × 128 B、Raw、每 10k freeze，共 10 次 freeze/2 次 compaction；Run/Base 各 30 次完整 scan 校验 100k 行及 digest，并验证 reopen、任意 point、checkpoint、pin/reclaim 和后续 delta。发布 58.7k/s，Run/Base scan P95 为 31.6/29.3 ms，单次 checkpoint 304 ms，最大编码缓冲 2048 行/555,264 bytes，进程峰值 RSS 35,204 KiB。physical write 为 49,205,248 bytes，physical read 为 0；它证明共享实现仍通过文件维护流水线，不是 HDD 冷读或超内存认证。发布吞吐低于此前非配对单样本 72.9k/s，不能宣称无回归；需要在同一负载下分离节点分配、校验、编码与 I/O，做旧/新交替对照。这里的 30 次 scan 不充当 30 次独立维护样本，也不改变前述 pending 门禁。

## 精确 provider 基线

日期：2026-09-07。构建：`production`（thin LTO、单 codegen unit、overflow checks）。硬件：Intel Core i9-14900KF，32 个逻辑 CPU，WSL2 Linux 6.18。数据目录：`/tmp` tmpfs。负载：1,000 条串行 strict ingest，每条包含 Evidence、短文本和 3 维向量；随后 200 次选择性全文词项 `42` + 向量 + 2-hop 查询，每次最多 100 个候选和 30 条 Evidence。

```json
{
  "records": 1000,
  "persistent_indexes": false,
  "write_seconds": 0.0141111,
  "writes_per_second": 70866.20,
  "index_build_millis": null,
  "artifact_bytes": 0,
  "query_iterations": 200,
  "query_p50_micros": 655,
  "query_p95_micros": 968,
  "query_p99_micros": 1160,
  "database_bytes": 2151376,
  "commit_seq": 1000,
  "text_index_generation": 1,
  "vector_index_generation": 1
}
```

## 分页全文1m External容量门禁

[ADR-0092报告](performance-reports/2026-09-12-paged-fulltext-1m-scale.json)在clean-tree提交`c11f36b`、x86-64、`/dev/sdd1`持久ext4上生成1,000,000条确定性短文档。Raw External构建与耐久发布耗时37.161 s，形成83个初始run、3个归并轮次及562.41 MiB三文件；Runtime声明峰值65.03 MiB/2 GiB，query峰值29.77 MiB/256 MiB，结束used均归零。scratch峰值972.02 MiB，累计写1.64 GiB、读5.62 GiB，103次scratch写与删除守恒。

warm Any/All/Phrase/missing单次样本为1.18/1.92/2.04/0.20 ms，四次查询共25次source read、1.41 MiB，零读取与CRC错误。OS storage read仅28 KiB，说明这些时延主要是cache路径；单样本没有P95/P99或95%区间，因此只关闭1m默认配额和资源守恒，不证明物理HDD延迟。Store按保守计划预留46.62 GiB容量，而process实际storage write约2.19 GiB，这个放大不会被当作性能成果，后续需用可信Analyzer输出shape收紧。

ADR-0095实现后的dirty-tree production smoke在相同`/dev-data`持久ext4分别执行10k重复/多样文档以及Raw/LZ4/Zstandard六case。常量空间shape证明使Raw workspace计划分别为81,205,320/94,805,320 B，实际峰值12,172,317/19,257,776 B；三codec查询摘要、三文件CRC、scratch删除、Runtime/query/capacity归零均通过。该smoke只验证数学上界和harness，不是可发布性能证据。

[ADR-0095 clean-tree 1m报告](performance-reports/2026-09-13-paged-fulltext-output-shape-1m.json)绑定提交`9596aba`，SHA-256为`1f3da30e7ed995aef1a86e29973deaafbde01c6b7819d187677769f583ce840c`。新计划与旧基线的589,731,098 B三文件、run-chain digest、四类查询摘要、83个spill runs和3个merge passes逐项相同；workspace上界从50,055,539,840降至7,497,471,360 B，减少85.02%，并覆盖1,216,409,737 B实际峰值6.16倍。容量实际预留7,501,665,664 B且结束归零；构建36.750 s，Runtime峰值68,188,406 B/2 GiB、query峰值31,220,162 B/256 MiB且均归零。process storage write为2,352,832,512 B，read为0；因此本报告关闭1m容量精度、确定性与资源守恒，不用单样本约1.1%的构建差异宣称提速，也不关闭物理HDD、并发干扰、偏斜长文本或原生ARM64门禁。

### 分页全文100k×30 codec裁决

[原始报告](performance-reports/2026-09-12-paged-fulltext-codec-100k.json)在clean-tree提交`5cd5242`、x86-64、`/dev/sdd1`持久ext4上执行重复/多样文本×Raw/LZ4-fast/Zstandard-level1共180次独立External构建、同步发布、VerifiedRange open/verify和四类查询。codec顺序按样本轮换，分布起点交替；同分布的候选ID、顺序及score bits摘要完全相同。进程使用auto CRC并选择`x86_pclmulqdq`，压缩查询真实验证5个压缩页且checksum failure为零。

重复文本中LZ4/Zstandard制品为Raw的71.32%/67.70%，build均值变化为-4.39%/-0.63%，但四查询合计分别回退18.14%/11.81%，配对95%区间下界仍为+6.09%/+0.13%。多样文本中两者制品为Raw的83.23%/80.98%，未达到至少20%节省；Zstandard build回退11.15%，95%区间上界21.01%。因此两候选都未通过全分布默认门槛，Raw保持默认。

所有case的process storage read合计只有0～28 KiB，不能把open/query变化归因于物理HDD。Raw计划workspace为4.72/5.03 GiB，而实际并发峰值均值为116.01/183.58 MiB，揭示28.0～41.7倍的容量计划放大；这推动Analyzer输出shape设计，但不允许用观测均值替换硬上界。本结果也没有显示必须新增自有SIMD或异步I/O后端。

## 持久 BM25/ANN 集成基线

同一构建、机器、数据与查询口径。在摄取后构建并激活 BM25 和确定性分层向量图；构建时间同时包含两个 generation 的制品编码、原子发布、hash 重开、结构校验和激活提交。

```json
{
  "records": 1000,
  "persistent_indexes": true,
  "write_seconds": 0.0141862,
  "writes_per_second": 70491.04,
  "index_build_millis": 155,
  "artifact_bytes": 1621870,
  "query_iterations": 200,
  "query_p50_micros": 2970,
  "query_p95_micros": 3275,
  "query_p99_micros": 3793,
  "database_bytes": 3777947,
  "commit_seq": 1004,
  "text_index_generation": 2,
  "vector_index_generation": 2
}
```

在 1,000 条数据上，持久 provider 的固定图搜索、exact rerank 和双通道合并开销高于内存精确路径，因此它不是小数据默认值。本结果的意义是固定正确性、构建/制品体积和延迟回归口径，不是证明加速；是否切换默认值必须由 10k/100k/1m 分层基准和目标工作负载的交叉点决定。

## 10k 成本规划与稳定排序基线

日期：2026-09-08。使用同一台主机、`production` 构建和 `/tmp` tmpfs；串行写入 10,000 条记录后执行 100 次 `Claim` 全集扫描、snapshot/tenant 统计、物理规划、`subject DESC` 稳定 Top-100。每次均校验恰好返回 100 行，且计划必须实际选择 `AuthorityClaimScan + StableTopWindow`。

```json
{
  "records": 10000,
  "persistent_indexes": false,
  "write_seconds": 0.1554343,
  "writes_per_second": 64335.86,
  "query_iterations": 100,
  "planner_query_p50_micros": 4441,
  "planner_query_p95_micros": 6119,
  "planner_query_p99_micros": 7327,
  "planner_physical_operators": [
    "AuthorityClaimScan",
    "StableTopWindow"
  ],
  "database_bytes": 21641814,
  "commit_seq": 10000
}
```

此基线覆盖 10k 单表计划与排序窗口，不等同于 10k 多关系 join 容量认证，也不构成持久介质或并发 SLA。后续仍需补齐高/低选择性 join、100k、冷缓存和并发混合负载矩阵。

## 10k provider-neutral access path 基线

日期：2026-09-08。同一主机、`production` 构建和 `/tmp` 数据目录。写入 10,000 个 current Resource，构造单行 exact/prefix/string-range/numeric-range/同字段 bounded string-range/同字段 bounded numeric-range/valid-time 命中和两个高边际、单行交集的偏斜属性；分别执行 100 次查询，并以命中全集的 authority scan 作对照。数值字段有 10,000 个 distinct integer，用于覆盖有序 posting 与 typed scalar statistics 的高基数路径。基准每轮强制校验结果数、planned/actual operator、无降级、候选数和权威复核行数。

| 路径 | P50 | P95 | P99 | Candidate | 权威复核/扫描 |
|---|---:|---:|---:|---:|---:|
| ExactIndexLookup + incremental statistics | 4 µs | 5 µs | 42 µs | 1 | 1 |
| PrefixIndexLookup + typed ordered range seek | 4 µs | 6 µs | 12 µs | 1 | 1 |
| String RangeIndexLookup + incremental statistics | 3 µs | 4 µs | 8 µs | 1 | 1 |
| Numeric RangeIndexLookup + typed ordered statistics | 4 µs | 5 µs | 10 µs | 1 | 1 |
| Bounded String RangeIndexLookup + typed ordered statistics | 4 µs | 5 µs | 9 µs | 1 | 1 |
| Bounded Numeric RangeIndexLookup + typed ordered statistics | 5 µs | 7 µs | 17 µs | 1 | 1 |
| TemporalIndexLookup + augmented interval index | 2 µs | 3 µs | 7 µs | 1 | 1 |
| CandidateIntersect (2 paths) + incremental statistics | 1,058 µs | 1,183 µs | 1,556 µs | 1 after intersection | 1 |
| AuthorityResourceScan + incremental statistics | 8,859 µs | 9,752 µs | 11,522 µs | — | 10,000 |

本轮写入耗时 0.436641 秒（22,902.09 writes/s），数据库 10,424,430 bytes，最终 commit sequence 为 10,000。命令：`target/production/cognivium-query-access-bench --data-dir <empty-dir> --records 10000 --query-iterations 100`。两条 bounded 路径都只发起一次 provider 查询、只产生 1 个候选并只权威复核 1 行；同字段上下界不形成两次 lookup 或较宽的单侧候选。typed scalar statistics 以精确 number/string weighted tree 取代查询期 distinct JSON 枚举：single numeric 的旧 P50/P95/P99 为 1,848/2,194/4,966 µs，bounded numeric 为 1,923/2,197/2,899 µs，本轮分别为 4/5/10 µs 和 5/7/17 µs。Prefix provider 使用 tenant/field typed ordered posting `[prefix, successor)` range seek 后，从跨 global exact table 枚举的 459/564/1,597 µs 降至 4/6/12 µs；该路径未新增重复 posting，仍只产生 1 个候选并只权威复核 1 行。

该结果证明访问路径与增量统计目录被真实执行且在此分布上降低端到端延迟，不是一般化 SLA。并发、冷缓存和目标持久介质认证完成前，不外推该比值。

## 100k valid-time 有序统计与增广区间访问基线

日期：2026-09-08。同一主机、`production` 构建和 `/tmp` 数据目录。写入 100,000 个互不重叠 Resource 区间，形成 200,000 个 distinct start/end endpoint；目标 valid-time 只命中中间一个区间。先执行 100 次不访问权威行的 `EXPLAIN`，再执行 100 次完整 `EXPLAIN ANALYZE`；每轮要求统计来源为 `IncrementalCatalog`、计划与实际算子均为 `TemporalIndexLookup`、结果为 1、候选为 1、权威复核为 1。最后关闭并重开数据库验证 durable replay。

| 测量 | P50 | P95 | P99 |
|---|---:|---:|---:|
| 100k/200k-endpoint 统计与物理规划 | 2 µs | 3 µs | 39 µs |
| 增广区间树实际 temporal 查询 | 3 µs | 4 µs | 14 µs |

增广索引版本串行写入耗时 3.883471108 秒（25,750.16 writes/s）；数据库 100,722,734 bytes，commit sequence 为 100,000。重启打开、重放 100k durable records 并完成首次规划共 4,987,236 µs，统计来源仍为增量目录。命令：`target/production/cognivium-valid-time-statistics-bench --data-dir <empty-dir> --records 100000 --plan-iterations 100 --execute-iterations 100`。

前一实现使用相同规模数据时，规划 P50/P95/P99 为 2/2/32 µs，但实际 temporal 查询单次耗时 43,552 µs，因为 provider 线性检查完整 document table；写入为 34,643.78 writes/s，重启重放和首次规划为 4,326,420 µs。新实现保持 typed endpoint 统计的 `O(log NDV)` 精确累计，并以 subtree maximum-end 剪枝把点刺候选访问变为 `O(log N + K)`；本分布的完整查询从毫秒级降到微秒级。代价是每次 Resource upsert/delete 同步维护额外 AVL 节点，因此本轮写入吞吐下降约 25.7%，恢复时间增加约 15.3%。重启数字包含数据库打开和完整派生状态重建，不是稳态查询延迟；结果仍是单租户、热缓存、单线程、tmpfs 基线，不代表持久介质 SLA。

## 10k 双向关系端点 access path 基线

日期：2026-09-08。同一主机、`production` 构建和 `/tmp` 数据目录。先写入 10,000 个 Resource，再写入 10,000 个一一对应且 `subject == object ResourceID` 的 verified Claim；分别执行 100 次选择性 `SUBJECT` Claim-driven 和 `OBJECT` Resource-driven 查询。每个 current 查询都必须实际选择 `ExactIndexLookup + RelationshipEndpointLookup`，每路候选为 `[1,1]`、最终候选为 1、权威复核为 2 行。相同目标再以 `current snapshot - 1` 执行 historical authority 查询，每轮都要求结果 JSON 与 current 索引结果完全相同。

| 路径 | P50 | P95 | P99 | Candidate | 权威复核/扫描 | Join build/probe |
|---|---:|---:|---:|---:|---:|---:|
| SUBJECT Claim-driven endpoint seek | 6 µs | 9 µs | 53 µs | `[1,1]` → 1 | 2 | 1 / 1 |
| SUBJECT historical authority oracle | 6,966 µs | 8,900 µs | 9,976 µs | — | 20,000 | 10,000 / 1 |
| OBJECT Resource-driven endpoint seek | 6 µs | 10 µs | 47 µs | `[1,1]` → 1 | 2 | 1 / 1 |
| OBJECT historical authority oracle | 6,949 µs | 8,929 µs | 10,046 µs | — | 20,000 | 9,999 / 1 |

命令：`target/production/cognivium-relationship-access-bench --data-dir <empty-dir> --records 10000 --query-iterations 100`。最终数据库为 35,087,992 bytes，commit sequence 为 20,000。Resource 写入耗时 0.154556401 秒，Claim 写入耗时 0.424621804 秒，总吞吐为 34,531.69 writes/s。

首次运行该基准同时发现增量统计每次写入克隆全 tenant 映射，Claim 阶段耗时 294.2030102 秒。ADR-0017 的 checked preflight + 原地 delta 将相同阶段降至约 0.4 秒；随后 ADR-0018 的 Claim exact posting 和 ADR-0019 的统计字段范围/degree 聚合把两种索引查询的 P50 从毫秒级降至 6 µs。优化前后的基准都执行相同结果、算子、候选与 authority oracle 门禁，避免以跳过正确性工作换取数字。

该数据集是单租户、热缓存、单线程和单行高选择性关系，不代表混合负载 SLA。100k/1m、高 degree、热点 identity、并发读写、冷缓存与后台 generation build 的交叉测试仍是容量认证门禁。

正确性检查要求每次查询至少返回一个事实，最终提交序列必须等于写入数。该结果验证 CPU 路径和回归阈值，不代表持久介质性能：tmpfs 的 `sync_data` 不等价于 NVMe/HDD 断电耐久。发布性能声明前必须在目标介质上分别进行冷/热缓存、并发、后台备份、故障恢复和 30 天混合负载测试。

精确 provider 最坏复杂度随索引条目数线性增长；持久 provider 已可显式启用，但尚未完成 10k/100k/1m、冷缓存、并发写入和超内存数据认证。在这些门禁完成前，两组基线都只用于发现版本回退，不作为容量承诺。

## 100k Claim 持久 CSR/CSC 图访问基线

日期：2026-09-08。同一主机、`production` 构建和 `/tmp` 数据目录。构造 100,000 条低度链式 Claim 与 100,001 个 tenant-qualified vertex，发布并强校验三文件图 artifact 后重开。执行 100 次持久 provider 2-hop 查询和 10 次每轮重新扫描全部 edge、重建双向 adjacency 的独立 oracle；每轮必须返回相同 4 个候选。随后追加一条 delta edge，验证同步 overlay 后返回 5 个候选。

| 指标 | 结果 |
|---|---:|
| build | 217,263 µs |
| artifact | 18,966,914 bytes |
| reopen + decode + verify | 132,779 µs |
| indexed 2-hop P50/P95/P99 | 4/6/14 µs |
| full-adjacency oracle P50/P95/P99 | 36,943/39,459/39,459 µs |
| indexed candidates / adjacency visits | 4 / 15 |
| delta apply / post-delta candidates | 22 µs / 5 |

命令：`target/production/cognivium-graph-access-bench --data-dir <empty-dir> --records 100000 --query-iterations 100 --oracle-iterations 10`。基准同时验证 artifact publish/open、结果 oracle、访问量和 delta 可见性；不是只计时的微基准。

该数据集是单租户、低度链、热缓存、单线程和 tmpfs 基线。它证明选择性图访问避免每请求构造全量 adjacency，但不代表真实知识图谱的容量 SLA；偏斜高出度、并发读写、冷缓存、持久介质、后台 generation rebuild、1m 和超内存分段仍须独立认证。

## Phase 1：100k Columnar Base v2 与 MVCC delta 基线

日期：2026-09-08。同一主机、`production` 构建和 `/tmp` 数据目录。串行 publish 100,000 个不同 ID、每行 128-byte payload 到有界 delta，显式 checkpoint 为 Columnar Base v2，关闭并重开后执行 1,000 次分散 point get 与 5 次 4,096-row batch 全扫描；每次点查校验 payload，每次扫描校验 row count 和全量 BLAKE3。最后对 base 中间 ID 做 update 和相邻 ID delete，验证旧 snapshot 不变且 current scan 为 99,999 行。

| 指标 | 结果 |
|---|---:|
| delta publish | 0.072731698 s / 1,374,916.34 ops/s |
| checkpoint encode + publish + deep reopen | 229,975 µs |
| Base Manifest + segment | 17,501,414 bytes |
| reopen + full structural verify | 60,873 µs |
| point get P50/P95/P99 | 1/3/356 µs |
| 100k batch scan P50/P95/P99 | 69,321/70,062/70,062 µs |
| two-row delta apply | 9 µs |

point P99 包含 25 个 row group 的首次惰性解码，后续共享 cache 与 group 内二分查找构成 P50/P95；没有用预热排除冷 group 成本。命令：`target/production/cognivium-columnar-storage-bench --data-dir <empty-dir> --records 100000 --point-iterations 1000 --scan-iterations 5 --payload-bytes 128`。

这是 Phase 1 的单线程、单 type、固定 payload、tmpfs、单 base segment 历史基线，不代表持久介质 SLA。其 visible-ID map 扫描已经在 Phase 2 被稳定 k-way streaming batch 替代，原始数字保留用于回归比较。

## Phase 2/3：100k/1m 持久 Delta Run、Compaction 与物理回收

日期：2026-09-08。`production` 构建、单线程、单 type、128-byte payload、10,000-row freeze 和 fan-in 4。本轮按真实持久路径要求在 `/dev-data` ext4 工作盘执行；Linux 将承载块设备报告为 `ROTA=1`，但 WSL 只暴露 `Virtual Disk`，因此记录为旋转介质路径而不推断具体物理 HDD 型号。未执行影响整机的全局 drop-cache，重开读延迟包含 OS/宿主页缓存。

基准先逐条 publish，强制 flush 后关闭并从纯 run Manifest v3 重开，执行分散 point get 与 4,096-row k-way batch 全扫描。随后故意保持该 run snapshot，checkpoint 为单 Columnar Base，验证所有 retired run 因 lease 暂缓；释放 snapshot 后显式回收，再重开并重复 point/scan，最后验证 update/delete 与旧 Base snapshot。所有 point payload、每轮 row count 和全量 BLAKE3 均与独立 oracle 一致。

| 指标 | 100k | 1m |
|---|---:|---:|
| publish | 1.943 s / 51,460 ops/s | 27.811 s / 35,957 ops/s |
| freeze / compaction | 10 / 2 | 100 / 32 |
| 最终活动 run | 4（L0×2, L1×2） | 4（L1×1, L2×2, L3×1） |
| compaction 已 purge 文件/bytes | 8 / 14,000,378 | 128 / 455,448,562 |
| run 活动/受管 bytes / 放大 | 17,504,663 / 17,504,663 / 1.000× | 175,161,165 / 175,161,165 / 1.000× |
| run reopen + deep verify | 48,548 µs | 603,711 µs |
| run point P50/P95/P99 | 1/3/5 µs | 5/7/10 µs |
| run k-way scan P50/P95/P99 | 27,141/28,241/28,241 µs | 261,778/261,778/261,778 µs |
| checkpoint（pinned run 不回收） | 343,008 µs | 3,208,014 µs |
| pinned 后受管 bytes | 35,003,864 | 350,316,629 |
| lease 释放后 reclaim | 43,235 µs / 4 files / 17,502,220 bytes | 41,894 µs / 4 files / 175,158,699 bytes |
| 回收后活动/受管 bytes / 放大 | 17,501,644 / 17,501,644 / 1.000× | 175,157,930 / 175,157,930 / 1.000× |
| Base reopen + deep verify | 58,607 µs | 577,786 µs |
| Base point P50/P95/P99 | 1/3/364 µs | 5/379/411 µs |
| Base scan P50/P95/P99 | 24,649/24,670/24,670 µs | 240,270/240,270/240,270 µs |
| two-row post-checkpoint delta | 9 µs | 10 µs |

1m 结束后的物理目录为 168 MiB，只有活动 `MANIFEST.json` 和一个 Base 文件；纯 run 与回收后 Base 两个稳定点都精确收敛到 1.000×。无物理回收版本在相同逻辑规模曾留下 769 MiB/134 个文件，现只作为回归对照。checkpoint 的约 2× pinned 峰值是明确 reader lease 所需，不是泄漏；空间 admission 会在编码前按最大输出、Manifest reserve 和临时 entry 拒绝无法容纳该峰值的操作。

100k run scan 相比 Phase 1 的约 69 ms visible-map 扫描降至约 27 ms。1m point 的 Base P95/P99 包含惰性 row-group 首次解码，而 4-run key range 将冷访问分散到更小文件。1m checkpoint 仍物化目标行并生成单 Base，因此 3.21 s 和峰值内存需要在 multi-segment streaming writer 阶段继续优化。

命令：`target/production/cognivium-columnar-storage-bench --data-dir <同一持久工作盘上的空目录> --records <100000|1000000> --point-iterations 1000 --scan-iterations <5|3> --payload-bytes 128 --freeze-rows 10000 --compaction-fan-in 4`。这些结果不是并发、冷缓存、裸盘或指定 HDD 型号 SLA；发布容量承诺前仍需在目标机型执行冷/热缓存、并发、备份/compaction 干扰与长稳矩阵。

## Phase 4：multi-Base、选择性点查与流式维护

日期：2026-09-08。与 Phase 2/3 相同的 `/dev-data` ext4、`ROTA=1` WSL Virtual Disk 持久工作路径，production profile、1m 不同 ID、128-byte payload、10k freeze、fan-in 4、5,000 次 point、5 次全扫描。未 drop cache，因此只称 warm/OS-cache-unknown component profile，不称裸 HDD 或 cold SLA。每轮 point payload、1m scan rows/BLAKE3、checkpoint snapshot、post-delta update/delete、Manifest range、reader touch 和 reclaim 都通过 oracle。

按单变量顺序得到以下决策证据：

| 版本 | publish | checkpoint | Base point P50/P95/P99 | 峰值 RSS |
|---|---:|---:|---:|---:|
| multi-Base、无界 decoded row cache | 37.5k/s | 2,730,649 µs | 5/391/419 µs | 1,803,624 KiB |
| 64 group/64 MiB 有界全组解码 | 36.6k/s | 2,751,928 µs | 5/525/611 µs | 1,576,548 KiB |
| 删除双份逻辑发布验证 | 36.8k/s | 3,103,740 µs | 84/98/122 µs | 1,280,908 KiB |
| 流式 compaction | 45.1k/s | 3,290,875 µs | 86/100/109 µs | 1,058,372 KiB |
| 流式 checkpoint + owned cursor | 46.0k/s | 2,690,924 µs | 84/97/112 µs | 1,053,812 KiB |

最终版本的 Run point 为 P50/P95/P99 `78/94/104 µs`，Run scan 为 `318,229/318,499/318,499 µs`；Base scan 为 `327,285/328,633/328,633 µs`。point P95 相对发生 cache thrash 的全组解码版本改善超过 80%；峰值 RSS 相对无界 profile 下降约 41.6%。小 reader 可完整放入 hard limit 时仍保留热 cache：100k/4 Base 的 Run 与 Base point P50/P95 都为 `1/3 µs`，峰值 RSS 132,324 KiB。

1m 最大一次 compaction 输入 640,000 行/112,096,386 bytes，incremental encoder 最大只保留 4,096 行/1,110,272 estimated bytes。checkpoint 输出 4×250k Base，总计 175,158,402 bytes，最大实际 row buffer 同为 4,096/1,110,272，耗时 2,690,924 µs；pinned view 回收后活动/受管 bytes 都为 175,160,950，物理放大 1.000×。64k Base target 虽把 checkpoint 后 RSS 降低，但 checkpoint 回退约 18%，故未采用；250k target 配合流式 encoder 同时保留吞吐和有界 row ownership。

owned uncached cursor 已避免临时 group 的二次深 clone，但 1m 重复 scan 相比无界热 row-object cache 仍有 codec 重解码成本，尚未通过 ≤3% scan 回归门禁。下一优化必须在固定总内存预算下缓存轻量 decoded columns或证明 SIMD kernel收益，不能重新引入无界 `PhysicalRow` cache。当前 `/proc/self/io` 的实际 storage read bytes 接近零，说明该运行受 OS cache 影响；它不能支持启用 `io_uring`。异步 I/O 保持关闭，等待独占目标 HDD/NVMe 的受控 cold/queue-depth 数据。

最终复现实例：`target/production/cognivium-columnar-storage-bench --data-dir <持久工作盘空目录> --records 1000000 --point-iterations 5000 --scan-iterations 5 --payload-bytes 128 --freeze-rows 10000 --compaction-fan-in 4 --base-segment-rows 250000 --base-segment-bytes 268435456`。单次诊断数据用于架构裁决，不替代 ADR-0031 要求的 30 样本置信区间、并发/偏斜/大 payload/超内存、原生 x86-64/ARM64 与指定介质发布认证。

## Phase 5：数据库级 cache 与有序 group seek

日期：2026-09-08。构建、数据生成、校验 oracle、`/dev-data` 持久工作路径和 1m 参数与 Phase 4 最终复现实例相同。该轮将 decoded row-group 预算从每个 reader 收敛为每个数据库唯一 pool；key 使用已强校验 segment 的完整内容摘要和首行 ordinal，相同内容的重复 reader 不重复占用。pool 对当前全部唯一内容做整体准入：工作集超过 64 groups 或 64 MiB 时 point 走 selective decoder，scan 走 owned streaming，避免多个各自可放入、合计不可放入的 segment 相互驱逐。准入结论通过 release/acquire 原子 fast path 发布，resident 仍在同一 accounting 锁下执行双限制。

首个候选版本错误地按“每个 reader 自己可放入”准入。1m 峰值 RSS 虽降为 895,408 KiB，但两个约 43 MiB reader 在 64 MiB pool 内交替驱逐，Run point P50/P95/P99 回退到 `86/496/590 µs`；该版本被性能门禁拒绝。整体准入修正后的第一次样本得到 Run P95 101 µs，仍未满足相对 94 µs 基线不超过 3%的门限。进一步检查发现 point 每次线性检查一个 segment 的所有 group 范围，随后按 ADR-0037 改为在单调 `max_id` 上 lower-bound，并只续扫同 ID 实际跨越的 group，复杂度由 `O(G)` 降为 `O(log G + K)`。

| 指标 | 100k（整体准入） | 1m（整体 bypass） |
|---|---:|---:|
| publish | 1.582 s / 63.21k/s | 22.050 s / 45.35k/s |
| Run point P50/P95/P99 | 3/4/6 µs | 82/95/114 µs |
| Run scan P50/P95/P99 | 25,901/26,092/26,092 µs | 332,842/332,935/332,935 µs |
| checkpoint | 339,241 µs | 2,555,283 µs |
| Base point P50/P95/P99 | 2/4/378 µs | 82/98/115 µs |
| Base scan P50/P95/P99 | 24,657/24,752/24,752 µs | 327,819/330,196/330,196 µs |
| checkpoint registered groups/estimate | 51 / 54,200,000 bytes | 495 / 542,000,000 bytes |
| 最终 resident groups/estimate | 25 / 27,100,000 bytes | 0 / 0 bytes |
| hits/misses/inserts/evictions | 1,100/25/25/0 | 0/0/0/0 |
| 峰值 RSS | 145,544 KiB | 869,072 KiB |

1m 相对 Phase 4 最终基线：Run/Base point P95 从 `94/97` 变为 `95/98 µs`，分别回退 1.1%/1.0%，通过 3% 门限；checkpoint 从 2,690,924 降为 2,555,283 µs，通过 5% 门限；峰值 RSS 从 1,053,812 降到 869,072 KiB，约下降 17.5%。最终活动/受管 bytes 均为 175,160,950，物理放大保持 1.000×。100k 证明可容纳集合会实际复用共享 cache 且零 eviction；1m 证明超预算集合不会产生 resident 或 LRU thrash。

这些是单次架构裁决样本，不是容量 SLA。1m `/proc/self/io` 的 storage read 仅 8,192 bytes，数据路径虽位于持久盘但读阶段主要命中 OS/宿主页缓存；它继续否决据此启用 `io_uring`。scan P95 相对 Phase 4 仍无改善，下一阶段必须在相同数据库级硬预算内设计 decoded-column batch 或 file-backed reader，并执行 30 样本置信区间、并发、冷缓存、指定 HDD/NVMe 和原生 x86-64/ARM64 分架构门禁。

## File-backed random-access source 与 row-group 粒度裁决

日期：2026-09-09。构建、1m数据、oracle与 `/dev-data` ROTA=1持久路径沿用前述Columnar workload；每次使用新空目录，单线程执行1,000次跨全数据集deterministic point与5次full scan。该环境未执行全局drop-cache，因此是热OS页缓存架构裁决，不是冷盘SLA。

`ByteSource`首版保留4,096-row默认时，完整encoded bytes已不驻留heap，峰值由共享memory region相邻样本492,536 KiB降至52,608 KiB；但每个随机point仍需positioned read约700 KiB block，Run/Base P95达到167/172 µs，明确违反3%门禁。随后只改变row-group粒度、保持格式算法和其他参数，对512/1,024/2,048执行相邻样本：

| row-group rows | publish | Run/Base point P95 | Run/Base scan P95 | checkpoint | peak RSS | process read syscalls |
|---:|---:|---:|---:|---:|---:|---:|
| 512 | 44.57k/s | 26/27 µs | 353/346 ms | 2.496 s | 17,212 KiB | 85,927 |
| 1,024 | 44.30k/s | 53/50 µs | 351/344 ms | 2.438 s | 16,728 KiB | 63,733 |
| 2,048 | 48.28k/s | 85/88 µs | 348/345 ms | 2.289 s | 16,680 KiB | 48,903 |

512虽然point最低，但吞吐下降且syscall/目录项最多；2,048在point门禁内取得本组最高publish、最低scan和最低syscall，故成为默认。相对4,096，Base文件仅从175,158,402增至175,206,958 bytes（约+0.028%）。

随后把Manifest完整性与格式深验融合在同一打开句柄：Base parser按header→groups→directory→footer的物理顺序同时生成格式content hash和整文件BLAKE3/CRC，使正常Base open从三遍降为一遍；Run outer pass同时生成整Run binding，inner再深验一遍。最终复跑：

| 指标 | sample 1 | sample 2 |
|---|---:|---:|
| publish | 40.09k/s | 41.69k/s |
| Run point P50/P95/P99 | 76/92/125 µs | 76/92/101 µs |
| Base point P50/P95/P99 | 75/91/106 µs | 75/90/132 µs |
| Run scan P50/P95/P99 | 350/350/350 ms | 348/348/348 ms |
| Base scan P50/P95/P99 | 344/345/345 ms | 343/345/345 ms |
| checkpoint | 2.371 s | 2.372 s |
| Base reopen | 187.865 ms | 187.790 ms |
| Base open source bytes/calls/errors | 175,206,958 / 504 / 0 | 175,206,958 / 504 / 0 |
| peak RSS | 17,112 KiB | 16,800 KiB |

两次Base source bytes都精确等于活动文件总长，证明打开只读一遍。相对共享region相邻样本492,536 KiB，峰值下降约96.5%；Run/Base point相对100/98 µs没有回退；scan相对数据库级cache基线332.935/330.196 ms约回退4.60%/4.49%，低于10%门禁。checkpoint的4个Base、1,000,000 rows、175,206,958 bytes与oracle digest `f8f3d1ac6bf8e674731002d40f21e447d78c37ccd0606d0d3df7ca52424af621` 两轮一致，物理放大1.000×。

process read characters仍包含多层compaction、Run outer/inner、point和5次scan，不能等同物理介质read；`/proc/self/io` physical read为0/4,096 bytes说明本机仍主要命中页缓存。这些证据足以采用同步positioned backend并否决全文件heap source，但不足以启用mmap、direct I/O或`io_uring`；后者继续要求指定HDD/NVMe的冷缓存、queue-depth、并发、取消/错误矩阵和双架构至少10%收益。

复现命令：`target/production/cognivium-columnar-storage-bench --data-dir <持久工作盘空目录> --records 1000000 --point-iterations 1000 --scan-iterations 5 --payload-bytes 128 --row-group-rows 2048 --freeze-rows 10000 --compaction-fan-in 4 --base-segment-rows 250000 --base-segment-bytes 268435456`。

## Semantic kernel 基线

2026-09-24，Rust 1.98.1、production profile、x86-64 WSL2、Intel i9-14900KF，执行10,000次
663-byte named-node document。每次包含64个多值tag；Ontology产生5条subclass/subproperty/domain/range派生，
Projection产生1行并检查IRI/string/many cardinality。两种导出逐轮校验精确长度和BLAKE3一致；compacted
JSON-LD为780 bytes，digest `c04fc8c9e785e603c957bb60210406077266ae3c1f6abd71341f7081eb2fe2f9`；
N-Quads为2,602 bytes，digest `d00b46fed8a054160df9efa6802e955aca75ad549383d032964cfb8b183790a9`。
单位为纳秒：

| 阶段 | P50 | P95 | P99 |
|---|---:|---:|---:|
| Context expansion + canonicalization | 33,100 | 44,000 | 58,100 |
| Ontology inference | 26,300 | 37,500 | 51,800 |
| Typed projection | 15,400 | 20,900 | 30,900 |
| Compacted JSON-LD proof + export + output digest | 63,100 | 83,200 | 108,500 |
| N-Quads proof + export + output digest | 47,900 | 63,500 | 92,400 |

命令：`target/production/cognivium-semantic-bench --iterations 10000`；机器可读结果见
[semantic export report](performance-reports/2026-09-24-semantic-export-x86-64.json)。基准包含每轮deadline检查、
source proof重算、compacted round-trip及确定性digest验证，不包含Engine锁、WAL/fsync、HTTP/TLS、shadow snapshot扫描
或大型Ontology编译。它是CPU/内存路径证据，不是物理HDD、cold-cache或原生ARM64容量认证。

## Columnar v3页、extent、延迟物化与压缩裁决

日期：2026-09-09。production release、`/dev-data` ext4、ROTA=1虚拟持久工作盘、x86-64；未drop cache，`/proc/self/io`显示查询主要命中OS/宿主页缓存，因此只作实现裁决，不称裸HDD/cold SLA。全部运行逐点校验payload、逐轮校验row count与BLAKE3，并验证checkpoint、pinned lease/reclaim和post-delta MVCC。

1m×128 B、2,048-row group对16/32/64 KiB page作单变量比较：

| page | publish | Run/Base point P95 | Run/Base scan P95 | checkpoint | Base bytes |
|---:|---:|---:|---:|---:|---:|
| 16 KiB | 44.29k/s | 71/70 µs | 361.8/358.7 ms | — | 175,751,822 |
| 32 KiB | 46.19k/s | 75/65 µs | 360.1/355.6 ms | 2.262 s | 175,595,502 |
| 64 KiB | — | 74/125 µs | 365.3/356.9 ms | 2.481 s | 约175.8 MB |

32 KiB在point、scan、写入与空间之间最好，成为默认。相对既有v2文件随机访问基线，Base point P95从90降至65 µs，Base scan P95从345增至355.6 ms，回退约3.1%，低于5%门限。

100k×4 KiB、raw、32 KiB page的选择率对照：全选择率Base scan P95为461.102 ms；1%选择率为23.401 ms，改善约94.9%。累计source bytes从2,617,659,609降至730,893,791，下降约72.1%。该结果同时证明metadata先完成MVCC/type判断、只有最终匹配行才物化payload；它不把逻辑byte计数冒充物理盘读取。

adaptive Zstandard level 1与raw的端到端单样本A/B：

| workload | 模式 | publish | checkpoint | Base bytes | Base scan P95 | 查询payload source bytes |
|---|---|---:|---:|---:|---:|---:|
| 100k×4 KiB、可压缩、1% | raw | 9.46k/s | 4.330 s | 414.93 MB | 24.910 ms | 196.608 MB |
| 同上 | adaptive | 44.91k/s | 0.738 s | 6.14 MB | 22.849 ms | 0.389 MB |
| 100k×128 B、可压缩、100% | raw | 72.94k/s | 0.277 s | 17.55 MB | 23.543 ms | full-decode快路 |
| 同上 | adaptive | 85.89k/s | 0.200 s | 4.89 MB | 23.370 ms | full-decode快路 |
| 100k×4 KiB、确定性随机、1% | raw | 10.72k/s | 4.909 s | 414.93 MB | 24.652 ms | 196.608 MB |
| 同上、256-byte预筛选 | adaptive→raw | 10.45k/s | 4.751 s | 414.93 MB | 24.461 ms | 196.608 MB |

每页先用无分配固定采样与重复块探测排除高熵输入；尝试压缩后至少节省12.5%才写压缩页。随机负载文件逐字节采用raw路径且未膨胀，publish单样本回退约2.5%。页目录保存codec/version、encoded/decoded length和两种CRC；读取在解压前校验encoded CRC，解压后校验decoded CRC，并在分配前限制绝对页大小和expansion ratio。压缩流固定摘要进入x86-64/ARM64原生CI。

可压缩负载的I/O、空间和维护收益远高于10%，但当前只有相邻单样本且没有指定物理HDD/NVMe、受控cold cache、30样本95%区间和ARM64性能数据。因此`AdaptiveZstdLevel1`已作为显式生产配置交付，默认仍为`Raw`；完成ADR-0031的全部回归门禁后再评估默认切换。现有CRC32/BLAKE3和Zstandard依赖在各架构内部使用安全的runtime-dispatched优化，canonical摘要由双架构固定向量约束；没有新增自有unsafe SIMD。`io_uring`也保持关闭，因为本轮physical read证据不足以证明收益。

复现参数：`target/release/cognivium-columnar-storage-bench --data-dir <持久工作盘空目录> --records 100000 --payload-bytes <128|4096> --payload-pattern <compressible|deterministic-random> --compression <raw|adaptive-zstd-level1> --match-every <1|100> --payload-page-bytes 32768 --read-extent-bytes 1048576 --point-iterations 1000 --scan-iterations 5`。

## MVCC 点查：跨来源选择后读取 payload

2026-09-09，ADR-0044。`production`、x86-64、WSL2 `6.18.33.2`、`/dev/sdd1` ext4 持久目录；设备为 `ROTA=1 Virtual Disk`。采用生产 `FileByteSource` positioned read 和 v3 writer；每个 source 1,024 个 ID、64-row group、32 KiB page、1 MiB extent。每项 30 组交替 eager/planned 顺序、每组 128 次相同 point；完整返回行与预生成 oracle 逐次比较，保存 source digest 和结果 digest。查询计时不含数据生成、校验断言和结果摘要计算。

最终原始样本、文件/结果摘要、CPU/挂载信息及 2,000 次配对 bootstrap 的 95% 区间见 [final JSON](performance-reports/2026-09-09-point-final.json)。[initial JSON](performance-reports/2026-09-09-point-initial.json) 保留首次诊断：强制 deferred 在小工作集热缓存上发生明显回退；该轮 eager 基线未含 memtable lookup，4 KiB 纯重复数据还会因扩展比限制回退 raw，不能用它证明最终压缩或回归门禁。最终基线已补齐原 point 的 memtable lookup/重复检查，payload 增加确定性 ID/commit 前缀，并以 encoded < decoded 的实测断言确认 adaptive 页确实压缩。

下面是 cache byte budget=1、16 个更新历史 source 的最终结果；累计读取为每个模式 3,840 次查询的应用 source bytes：

| 模式/最终版本 | eager/planned P95 | source bytes | encoded payload bytes |
|---|---|---|---|
| Raw / Put | 133.2 / 51.4 µs | 2,142,658,560 / 255,221,760 | 2,013,265,920 / 125,829,120 |
| Raw / Delete | 125.7 / 43.3 µs | 2,016,829,440 / 129,392,640 | 1,887,436,800 / 0 |
| Adaptive / Put | 138.5 / 47.0 µs | 133,649,790 / 129,656,310 | 4,257,150 / 263,670 |
| Adaptive / Delete | 129.9 / 41.5 µs | 133,386,120 / 129,392,640 | 3,993,480 / 0 |

Raw Put 的 source bytes 减少约 88.1%，payload 物化从每次 16 行变为 1 行。压缩数据的总读取主要是 metadata，因此总 source bytes 只少约 3%，但 decoded payload bytes 从 2,013,265,920 降至 125,829,120，减少重复解压和分配；不能把 payload 减幅冒充总 I/O 减幅。配对批次查询时间改善区间：Raw Put 60.95%～63.88%，Adaptive Put 62.63%～63.70%。Delete 或 memtable winner 不触发任何文件 payload 读取由额外集成测试覆盖。

小工作集策略使用原数据库级硬预算：64 MiB/64 group 下，1/4 source 的 128 B 热缓存 P95 为 eager/planned 0.3/0.3 与 1.6/1.6 µs，查询 source read 都是 0。4 KiB 热缓存为 0.8/0.9 与 3.0/3.1 µs，批次区间跨零且噪声明显，未据此宣称全部百分比回归阈值已认证。16 source 含 256 groups，超过默认 64-group 上限，即使 byte budget=64 MiB 仍正确选择 deferred；不能只检查字节而放大 entry 预算。

所有工作负载的 `/proc/self/io` physical read 增量均为 0，数据主要命中 OS/宿主页缓存。30 组是同一进程的交替批次，不是 30 次独立冷启动，置信区间不能替代独占硬件认证。HTTP E2E 同时确认了服务目前仍恢复全量 Engine 内存状态，storage point 计数为 0；本节仅证明实际文件存储组件行为。超内存 HTTP、原生 ARM64 性能、真实 HDD 冷读、全进程预算、并发/维护干扰和长期 SLA 仍未完成。

## Engine 逻辑对象文件权威读取诊断（ADR-0045）

日期：2026-09-09。按提交独立 coverage 键后的原始报告：[engine-authority-final.json](performance-reports/2026-09-09-engine-authority-final.json)。首轮全局覆盖键报告仍保留为[早期诊断](performance-reports/2026-09-09-engine-authority.json)，其布局已被修正；不使用旧测试总数宣称覆盖了迁移前 tail flush 的崩溃窗口。本次 Resource 点查/搜索与 Claim 列表已接入文件快照，HTTP E2E 增加实际 point 增量与历史关闭区间断言；不改变上一节微基准当时尚未接入服务的证据边界。

环境为 x86-64、WSL2 `/dev/sdd1` ext4 持久工作路径，块设备标记 ROTA=1，但仍是 Virtual Disk。production profile，1000 Resource、每对象两版本、4 KiB 可重复属性；共 2000 次真实 Engine/WAL 提交。每种缓存/压缩配置执行 current 与 historical 各 30 个交替批次，每批 64 次点查，逐对象与旧内存历史查找对拍。读路径在同一进程运行、预热后计时，所有 physical read 增量为 0；环境非独占且有构建进程并发，数字是诊断基线，不是发布延迟门禁。

| 配置 | 当前文件 API P95 | 历史文件 API P95 | 原内存当前/历史 P95 | 1920 次当前/历史 source bytes |
|---|---:|---:|---:|---:|
| Raw，cache 1 byte | 15.6 µs | 41.7 µs | 4.3 / 11.7 µs | 87,458,341 / 142,770,465 |
| Adaptive，cache 1 byte | 14.2 µs | 27.6 µs | 3.9 / 8.0 µs | 16,704,263 / 50,732,924 |
| Raw，cache 64 MiB | 3.0 µs | 4.4 µs | 3.5 / 8.0 µs | 0 / 0 |
| Adaptive，cache 64 MiB | 3.0 µs | 4.4 µs | 3.4 / 7.6 µs | 0 / 0 |

当前点查恰好 1920 个 storage get；历史点查恰好 3840 个 get（对象 + closure）。1-byte 配置驻留 cache 为 0；64-MiB 配置实测驻留 10,061,987 bytes，没有按 reader 放大预算。没有缓存时，引入文件读取、完整性验证和 JSON 解码明显高于旧全内存路径；不能把接入文件权威本身描述成加速。缓存可容纳这批数据时，索引化物理点查优于旧反向线性历史扫描，但不能外推到超内存冷访问。

2000 个事务行 + 2000 个对象版本 + 1000 个 closure + 2000 个独立 coverage 键共 7000 物理行。Raw Base 为 19,202,218 bytes，Adaptive 为 911,604～911,783 bytes（审计 ID/时间会影响压缩结果）。Raw checkpoint 361～387 ms，Adaptive 99～147 ms；重开约 96～174 ms。提交写入 31.6～58.3 s 包含 WAL sync 和现有 Engine/index 维护，没有分离设备服务时间，因此不作 HDD 吞吐承诺。相邻两轮的 Raw 历史 P95、内存 oracle 以及写入时间都出现明显波动；不能从这种共享环境对照推断键布局改变造成的精确延迟回归或收益。

该结果暴露了后续必须解决的成本：仍保留完整事务行与 Engine 历史，逻辑对象是额外派生存储；覆盖标记也有版本维护成本；历史查询增加 closure 点查；无缓存读取存在 metadata/页读放大。接下来须推进其余对象与 Cypher/GraphRAG 的共同权威接口、typed property 列、租户/键范围有界扫描、全局预算与流式恢复，再执行独占 HDD/NVMe 冷缓存、双架构、超内存和维护干扰认证。

复现：在持久目录设置 `COGNIVIUM_POINT_BENCH_ROOT`，另指定尚不存在的 `COGNIVIUM_POINT_BENCH_REPORT`，执行 `cargo test --locked --offline -p cognivium-storage-local --profile production point_bench::persistent_point_history_ab -- --ignored --nocapture`。benchmark 拒绝 `/tmp`、`/dev/shm`、tmpfs/ramfs，按实际 20 配置生成文件并在 case 结束后清理测试目录，保留 JSON 原始报告。

### 父预算列式读缓存复测（ADR-0068）

日期：2026-09-11。原始报告：[parent-governed-read-cache.json](performance-reports/2026-09-11-parent-governed-read-cache.json)，SHA-256 `9e4132135a075ca50fb9639e2b11fd2694c84e769aa7b12d0078ec5dbe87e223`。production profile 在 `/dev/sdd1` ext4 持久路径运行相同 20 个 point 配置，每个配置 30 个交替批次 × 128 查询；x86-64、WSL2、设备报告 `ROTA=1` 且型号为 Virtual Disk。该环境没有 drop-cache，`/proc/self/io` 的物理读取增量为 0，不是物理 HDD 冷读认证。

每个 eager/planned reader 集合各用一个 512 MiB 父预算。64 MiB resident cache 可容纳时，1/4 source 的 128 B footprint 为 259,072/1,036,288 bytes，4 KiB 为 4,322,304/17,289,216 bytes，used 等于 peak 且均不越界；16 source 超过 64-group 门禁时 resident used/peak 都为 0，没有通过扩大 byte quota 绕过 group cap。1-byte cache 的 14 个 case 在计时后各执行 1,024 行完整 cursor；128 B/4 KiB 单 group transient peak 分别为 32,384/540,288 bytes，cursor drop 后 used 全部回到 0，Raw/adaptive 与 Delete 均通过完整结果摘要。

热点可容纳 case 的 point P95 为 0.3～2.9 µs；16-source 工作集不容纳时 planned P95 为 40.0～48.5 µs，Raw/adaptive 4 KiB 的配对改善区间分别为 56.93%～62.07% 和 63.39%～67.29%。1-source 纳秒级 case 的区间跨零，不能据此宣称收益。与两天前报告的独立运行比较存在明显共享环境噪声，不能作为严格的接入前/后回归区间；本轮证明的是治理后的结果正确性、父预算边界及原有选择性策略仍工作。独占目标 HDD、受控 cold-cache、并发维护 P99、cgroup RSS 和原生 ARM64 仍是启用门禁。

### Source buffer 与 lazy extent 父预算复测（ADR-0069）

日期：2026-09-11。原始报告：[governed-source-lazy-memory.json](performance-reports/2026-09-11-governed-source-lazy-memory.json)，SHA-256 `d79702b0746f51eb325c089d1391c74e54f1f169dac6cd3b823619e1cfa9d7ee`。基准保持 production profile、20 个配置、每配置 30 个交替批次 × 128 点查；根目录与 `TMPDIR` 都位于 `/dev/sdd1` ext4 持久卷。设备报告 `ROTA=1`，但它是 WSL2 Virtual Disk；全部 case 的 `/proc/self/io` physical read 增量仍为 0，因此这里只是持久文件/热 OS 缓存验证，不是物理 HDD 冷读认证。

20 个 planned case 的 source-buffer 峰值为 3,689/4,502/11,582/265,870 bytes，lazy decoded extent 峰值为 0/8,192/32,768 bytes，lazy decode scratch 峰值为 0/2,106/8,192/32,768 bytes；差异与压缩后的 metadata/block、payload 页和 Delete 零 payload 语义一致。三个域在每个 case 结束时 used 均为 0，拒绝总数均为 0；父池峰值 4,502～17,554,434 bytes，始终低于 512 MiB。16-source、4 KiB、1-byte cache 的 planned P50/P95/P99 分别为 Raw Put 43.1/52.0/61.4 µs、Raw Delete 40.4/49.7/59.1 µs、Adaptive Put 43.3/48.8/56.9 µs、Adaptive Delete 39.8/46.0/63.5 µs；相对同轮 eager 的配对改善区间分别为 56.32%～57.47%、58.69%～59.72%、62.14%～62.78%、63.40%～64.86%。

这不是内存治理接入前/后的同二进制消融：与 ADR-0068 的独立运行相比，部分 P95 上升，环境噪声与新增计费成本无法分离，不能宣称零性能回归。可以得出的结论只限于选择性算法收益仍显著、内存峰值有界且生命周期归零。若要把该路径升级为发布延迟门禁，仍须在独占目标 HDD 上做相邻 A/B、受控 cold/warm cache、并发维护 P99，并在原生 x86-64/ARM64 分别复测；在这些证据前不改默认页/extent、压缩或 I/O backend。

### 父预算 writer 与 group 发射 A/B（ADR-0070）

日期：2026-09-11。两轮原始报告为被否决的纯 vectored [governed-streaming-writer-ab.json](performance-reports/2026-09-11-governed-streaming-writer-ab.json)（SHA-256 `0f5d2a52b43ea605114528f272260c1bc434d842e3a7badba6631078a485fc7a`）和最终 [governed-streaming-writer-hybrid-ab.json](performance-reports/2026-09-11-governed-streaming-writer-hybrid-ab.json)（SHA-256 `c830ca9cf949e76e7978379ef25aba5e4fda9b8cacbcfc96fbf6c7a137685a5e`）。production profile，根目录与 `TMPDIR` 均为 `/dev/sdd1` ext4；1,024 行 × 4 KiB、filter on，Raw/adaptive × 可压缩/随机各 30 对交替样本。计时包括列/页/filter 编码、CRC、文件发射和 `sync_all`，每个输出与旧完整 block 逐字节同摘要。

纯 vectored 在 65,354-byte 高压缩 group 上配对均值回归 38.2%，95% 区间 +12.7%～+64.9%，所以没有采用。最终策略对 ≤128 KiB group 有界合并，对 4,248,906-byte group 使用 vectored：三个大块 case 配对均值为 -3.5%/+0.3%/-2.4%，95% 区间均跨 0；小块为 -8.0%，区间 -19.1%～+1.8%。每种模式每 case 的 30 次总写调用相同，大块 physical write bytes 均为 127,549,440，小块均为 1,966,080。大块删除 4,248,906-byte 完整副本，小块额外 owner 不超过 128 KiB。

该证据只裁决用户态复制与持久文件路径。主机是 x86-64 WSL2 Virtual Disk，虽报告 `ROTA=1`，但未做 cache drop、设备完成延迟或独占物理机械盘测量；原生 ARM64、真实 HDD cold/warm、并发维护 P99 与长期写债务仍是发布门禁。完整内存生命周期、错误语义和复现命令见 [writer 验证](WRITER_MEMORY_VERIFICATION.md)。

### Storage 不可变发布治理 A/B（ADR-0071）

日期：2026-09-11。原始报告：[storage-publication-governor-ab.json](performance-reports/2026-09-11-storage-publication-governor-ab.json)，SHA-256 `d831ef3e190f7183d65d2fb79486a3c7f9f77cde093d2a4cc3793366d1fdd3e3`，绑定提交 `a269fb1`。production profile，根目录与 `TMPDIR` 均在 `/dev/sdd1` ext4；每个大小 30 对交替 raw/governed 样本。两侧使用相同 bytes，以及相同 preflight/create/write/readback/file sync/no-replace link/unlink/directory sync 顺序。

4 KiB 的 raw/governed P50 为 33.618/33.604 ms，P95 为 51.030/53.438 ms，配对均值 +0.02%，95% CI -7.41%～+10.03%；1 MiB P50 为 56.758/57.907 ms，P95 为 108.494/116.731 ms，配对均值 +12.95%，95% CI -8.11%～+40.60%。两侧每 case 的进程 read/write call 和 physical write bytes 完全一致；两个区间均跨零，未证明稳定收益或回归。1 MiB 区间较宽，必须在独占目标盘继续复测。

该环境是 x86-64 WSL2 Virtual Disk、非独占宿主机；没有 cache drop、设备完成延迟或介质写放大，不能作为物理 HDD 或 ARM64 性能认证。本轮接受的是发布系统调用的有界准入、公平、错误和计数契约，未减少同步强度，也未启用新 backend。完整计数、复现命令和边界见 [Storage 发布验证](STORAGE_PUBLICATION_VERIFICATION.md)。

### Storage 元数据量子 A/B（ADR-0072）

日期：2026-09-11。原始报告：[storage-metadata-governor-ab.json](performance-reports/2026-09-11-storage-metadata-governor-ab.json)，SHA-256 `e205d1e9e82c85ba9e85af11b5a9d4f1b9ea61bbd8bf32f3ae3fe8d0efca3ca8`，绑定实现提交 `e1d6620`。production profile，根目录和 `TMPDIR` 均在 `/dev/sdd1` ext4；0/64/4,096 entries 各 30 对交替 raw/governed warm scan。计时包含目录打开、迭代及 name/path/file-type 捕获，两臂逐次对拍。

| 条目 | raw / governed P50 | raw / governed P95 | 配对均值变化与 95% 区间 |
|---:|---:|---:|---:|
| 0 | 1.5 / 1.8 µs | 1.6 / 1.9 µs | +18.21%，+14.61%～+20.83% |
| 64 | 13.9 / 13.9 µs | 15.5 / 19.1 µs | +1.53%，-0.92%～+4.95% |
| 4,096 | 816.8 / 822.7 µs | 948.0 / 976.4 µs | +0.85%，-1.80%～+3.59% |

空目录稳定回归是 directory-open 与 EOF 两次准入的约 0.3 µs 固定成本，调整 entry quantum 不能消除。64 与 4,096 条目区间跨零，因此保留 64-entry quantum，以长扫描量子间让出额度；没有把整个大目录放进单一 permit。两臂的进程调用总数相同，physical read/write bytes 都为零，说明该结果主要测热缓存用户态固定成本。主机是非独占 x86-64 WSL2 Virtual Disk，不是物理 HDD；真实 HDD cold/warm、并发维护 P99、长期 GC 债务和原生 ARM64 仍未认证。完整操作计数、正确性和复现约束见 [Storage 元数据验证](STORAGE_METADATA_VERIFICATION.md)。

### Storage 流式目录内存 A/B（ADR-0073）

日期：2026-09-11。原始报告：[storage-directory-stream-memory-ab.json](performance-reports/2026-09-11-storage-directory-stream-memory-ab.json)，SHA-256 `6028cbd0fe94e3182aabfa7b392938baa59e636922d8622cf2a0b73d2030f6ba`，绑定实现提交 `af0d8e9`。production profile，持久 `/dev/sdd1` ext4，0/64/4,096 个实际条目各 30 对交替 governed collect/stream warm scan；两臂都使用 100,000-entry limit、64-entry quantum 和相同顺序无关摘要。

| 条目 | collect / stream P50 | collect / stream P95 | stream 配对均值变化与 95% 区间 | collect / stream peak reservation |
|---:|---:|---:|---:|---:|
| 0 | 1.9 / 1.8 µs | 8.0 / 1.9 µs | -9.72%，-17.68%～-4.03% | 31,920,464 / 20,416 B |
| 64 | 20.3 / 19.8 µs | 38.6 / 24.3 µs | -6.71%，-12.12%～-1.91% | 31,920,464 / 20,416 B |
| 4,096 | 685.6 / 695.1 µs | 714.4 / 713.2 µs | +0.93%，-0.005%～+1.71% | 31,920,464 / 20,416 B |

流式峰值不随实际条目数增长，降低 1,563.5 倍；4,096-entry 区间上界小于预定 5% 回归线。0/64 collect 的首轮样本存在预热长尾，未删除。两臂的软件 metadata operation、进程 read/write call 完全一致，physical read/write bytes 都为 0；因此采用结果基于明确的内存数量级收益和受控 CPU 成本，不宣称物理 HDD 提速。真实 HDD cold/warm、并发维护 P99、长周期回收与原生 ARM64 仍未认证；完整资源/错误语义和复现见 [Storage 目录内存验证](STORAGE_DIRECTORY_MEMORY_VERIFICATION.md)。

### Storage 操作级容量清单 A/B（ADR-0074）

日期：2026-09-11。原始报告：[storage-operation-capacity-inventory-ab.json](performance-reports/2026-09-11-storage-operation-capacity-inventory-ab.json)，SHA-256 `eaad5e023dc9d16cd0ddbd68a3932ef663c6293337aea846f6c57e2089c60232`，绑定实现提交 `8c84028`。production profile，持久 `/dev/sdd1` ext4；0/64/4,096 个初始受管文件、1/16/128 次输出准入各 30 对交替 warm 样本。两臂创建相同零字节受管输出并核对最终 entry 数；清理和目录 sync 不在计时范围。

| 初始条目 / 准入 | repeated / inventory P50 | inventory 配对均值变化与 95% 区间 | repeated / inventory scan |
|---:|---:|---:|---:|
| 0 / 1 | 44.0 / 46.9 µs | +6.61%，-1.59%～+15.48% | 30 / 30 |
| 0 / 16 | 251.5 / 87.6 µs | -63.29%，-66.99%～-59.15% | 480 / 30 |
| 0 / 128 | 8.384 / 0.563 ms | -93.12%，-93.64%～-92.52% | 3,840 / 30 |
| 64 / 16 | 1.260 / 0.195 ms | -85.43%，-87.26%～-83.69% | 480 / 30 |
| 64 / 128 | 16.236 / 0.661 ms | -95.52%，-95.89%～-95.10% | 3,840 / 30 |
| 4,096 / 1 | 5.559 / 5.362 ms | -2.92%，-7.36%～+1.77% | 30 / 30 |
| 4,096 / 16 | 69.091 / 5.669 ms | -91.73%，-92.12%～-91.18% | 480 / 30 |
| 4,096 / 128 | 553.847 / 6.247 ms | -98.87%，-98.92%～-98.81% | 3,840 / 30 |

4,096-entry × 16/128 的软件 metadata operation 从 2,001,840/16,231,680 降为相同的 124,890，满足 95% 区间上界小于零的预定门槛。单次准入扫描数和 metadata operation 相同，区间跨零，没有宣称单输出提速。所有 process physical read bytes 为零，宿主非独占，因此只证明持久 ext4 warm-cache 下消除了 `O(outputs × entries)` 重扫，不是物理 HDD cold-cache、维护干扰 P99 或 ARM64 认证。完整语义与复现见 [Storage 容量清单验证](STORAGE_CAPACITY_INVENTORY_VERIFICATION.md)。

### Storage 有界批量点查 A/B（ADR-0075）

日期：2026-09-11。原始报告：[storage-point-batch-ab.json](performance-reports/2026-09-11-storage-point-batch-ab.json)，SHA-256 `540b197500392f8b318d7f8ce73c54b03580b24a97cd44bf97f08592dfc32c71`，绑定完整实现提交 `090ba02110c3642ab58cb126302060912ce79b2d`。production profile、持久 `/dev/sdd1` ext4、4,096 × 512 B、2,048-row group、32 KiB page、1 MiB extent、decoded cache 1 B；每个 case 30 对交替 repeated `get_row` / `get_rows`，逐轮对拍完整结果。

| 分布 / ID | repeated / batch P50 | batch 配对均值变化与 95% 区间 | repeated / batch metadata calls | repeated / batch page calls |
|---:|---:|---:|---:|---:|
| dense / 1 | 44.8 / 49.3 µs | +10.06%，+7.72%～+12.75% | 30 / 30 | 30 / 30 |
| dense / 16 | 731.0 / 56.2 µs | -92.16%，-92.35%～-91.92% | 480 / 30 | 480 / 30 |
| dense / 128 | 5.834 ms / 89.9 µs | -98.41%，-98.44%～-98.37% | 3,840 / 30 | 3,840 / 60 |
| dense / 1,024 | 48.682 ms / 449.4 µs | -99.06%，-99.10%～-99.02% | 30,720 / 30 | 30,720 / 480 |
| sparse / 16 | 769.5 / 156.8 µs | -79.63%，-79.79%～-79.47% | 480 / 60 | 480 / 480 |
| sparse / 128 | 6.246 ms / 395.5 µs | -93.41%，-93.66%～-93.14% | 3,840 / 60 | 3,840 / 1,920 |
| sparse / 1,024 | 49.791 ms / 828.4 µs | -98.40%，-98.47%～-98.33% | 30,720 / 60 | 30,720 / 1,920 |

单 ID batch 有约 10% 固定开销，所以保留独立 `get_row`；16 个以上的本组数据满足预定区间门槛。稀疏 case 没有跨未请求 page gap 合并，page calls 保留实际离散页数量。所有 process physical read bytes 均为零，主机是非独占 x86-64 WSL2 Virtual Disk；结果只证明持久文件 warm-cache 下消除了重复 metadata/source/page decode，不能声称物理 HDD 寻道或 cold-cache SLA。真实 HDD cold/warm、并发 checkpoint/compaction P99、超内存和原生 ARM64 仍是硬门禁；完整语义、测试与复现见 [Storage 批量点查验证](STORAGE_POINT_BATCH_VERIFICATION.md)。

### 可选 LZ4 页 codec 对照（ADR-0078）

日期：2026-09-11。完整原始报告、环境、正确性与复现见 [LZ4 验证记录](LZ4_CODEC_VERIFICATION.md)。production profile 在 `/dev/sdd1` ext4 的 fresh file 上执行 16/32/64 KiB × repeated/mixed/random × Raw/LZ4/Zstandard，每策略 30 个轮换样本；写范围包含完整 group encode/CRC/write/`sync_all`，读范围为立即重开后的权威 decode/CRC。

repeated 的 2.12 MB Raw group 使用 LZ4 后为 46,137/38,329/34,361 B；write+sync 相对 Raw 配对均值改善 49.98%/46.36%/46.69%，warm reopen/decode 改善 40.93%/44.61%/37.72%，全部区间上界小于零。Zstandard 文件更小，64 KiB 的整体写/读也更优；CPU-only 对照显示 LZ4 主要在 16/32 KiB encode 较快，decode 并非更快。mixed/random 被 adaptive prescreen 拒绝并生成逐 byte Raw，LZ4 的时间区间跨零。

设备是 WSL2 `ROTA=1 Virtual Disk`，主机非独占且 read physical bytes 全为零；因此只把 LZ4保留为显式候选，默认仍为 Raw。该证据不关闭物理 HDD cold/warm、超缓存、维护干扰、长稳或原生 ARM64 门禁，也不授权启用 io_uring、Direct I/O 或自定义 SIMD。

### 版本化自适应压缩探测器（ADR-0079）

日期：2026-09-11。完整方法、原始报告、SHA-256、正确性和复现见[探测器验证记录](COMPRESSION_PROBE_VERIFICATION.md)。probe-only production 对照覆盖 16/32/64 KiB × repeated/periodic251/mixed/random，每 case 30 对、每样本 512 次；最终策略对前三类返回 true、对 random 返回 false。随机探测绝对 P50 约 0.50～0.52 µs/页，不能用相对 probe-only 百分比替代完整 writer 裁决。

完整 512 × 4 KiB writer CPU 路径包含 probe、选择的 codec、所有 authority/payload/page/group CRC 和 immutable parts 构造。随机页的 LZ4/Zstandard 六项均保持 Raw 且 codec calls=0，均值变化为 -0.07%～+3.37%，95% 上界最高 +4.92%，通过均值≤5%、上界≤10%的硬门禁。首个 1 KiB anchor-table 原型曾产生约 +23.9% 均值回归，已被相同门禁拒绝并改为无表算法。

持久 `/dev/sdd1` ext4 的 fresh-file/`sync_all`/立即重开对照显示：period=251 的 2.12 MB 旧 Raw group 使用新策略后为 32,409～70,073 B，减少 96.7%～98.5%；mixed 为 1,247,284～1,791,328 B，减少 15.7%～41.2%；random 文件、摘要和写入量逐 byte 相同。结构化页新增真实 codec 工作，且共享虚拟盘计时抖动明显，所以不声称 write latency 全面改善；physical read bytes 全为零，也不构成物理 HDD cold-read 或原生 ARM64 认证。Raw 继续为默认。

### 分页全文Projection偏斜与并发容量门禁（ADR-0096）

日期：2026-09-13。原始报告：[paged-fulltext-projection-adversarial.json](performance-reports/2026-09-13-paged-fulltext-projection-adversarial.json)，SHA-256 `e0450c08cfbd568eaa8a5c21e0a10b46a4396c885f3f8be81544af19d6f6869a`，绑定clean-tree实现提交`b52be9a76d6b625e881fc7d318c6c72f944bf884`。production profile在`/dev-data`持久ext4运行四类各20,000文档，另运行共享设备governor的双10,000文档并发构建。

| 输入 | Projection计划workspace | 实际workspace峰值 | 计划/实际 | artifact | build |
|---|---:|---:|---:|---:|---:|
| hot positions | 5,743,352,736 B | 433,412,480 B | 13.25× | 123,824,091 B | 13.328 s |
| unique terms | 1,566,152,736 B | 701,831,215 B | 2.23× | 431,458,405 B | 18.019 s |
| multilingual long | 14,456,072,736 B | 101,972,736 B | 141.76× | 44,336,595 B | 3.427 s |
| Delete/Noop | 37,455,200 B | 1,341,280 B | 27.92× | 1,236 B | 0.085 s |

hot输入实际产生30个spill run，超过旧输入膨胀式估算的19-run硬帽；这证明即使旧估算的workspace数字更小，也不能在存在有效Projection时选用。四类构建均完成三文件verify、查询摘要、CRC与scratch写删守恒；Runtime、查询池和容量预留结束均为0，查询拒绝为0。双构建所需重叠容量为5,758,034,080 B，观测峰值精确相等，2次准入、0次拒绝、最终预留0；barrier位于Store取得permit之后、首次source读取之前，不依赖计时猜测。

multilingual的141.76倍表明当前以token数代替distinct term数推导目录上界仍偏松；下一步应增加常量/有界空间的可证明目录基数shape，不能用本样本比例缩放硬帽。环境为x86-64 WSL2 Virtual Disk、非独占、未执行特权页缓存清理且每类单样本；本结果是持久文件容量与确定性并发合同证据，不是物理HDD延迟、原生ARM64、codec、SIMD、Direct I/O或`io_uring`启用证据。

### 分页全文有界Distinct-Term容量复测（ADR-0097）

日期：2026-09-13。原始报告：[paged-fulltext-distinct-projection-adversarial.json](performance-reports/2026-09-13-paged-fulltext-distinct-projection-adversarial.json)，SHA-256 `0170a2c723973be3d40ed5fa5a1b18a4349281645d47de7cd8fcf8dc7f8cd623`，绑定clean-tree实现提交`96fa778`。规模、输入、production profile和持久路径与ADR-0096完全相同，shape/projection pass仍排除在build计时之外。

| 输入 | 原计划 | Distinct计划 | 降幅 | 实际峰值 | 新计划/实际 |
|---|---:|---:|---:|---:|---:|
| hot positions | 5,743,352,736 B | 2,967,132,736 B | 48.34% | 433,412,480 B | 6.85× |
| unique terms | 1,566,152,736 B | 1,566,152,736 B | 0% | 701,831,215 B | 2.23× |
| multilingual long | 14,456,072,736 B | 681,372,736 B | 95.29% | 101,972,736 B | 6.68× |
| Delete/Noop | 37,455,200 B | 37,455,200 B | 0% | 1,341,280 B | 27.92× |

新旧报告的四类artifact bytes、run-chain digest、查询digest以及双并发artifact/receipt逐项相同；所有计划继续覆盖实际workspace，资源和容量结束归零。共享设备的双10k容量重叠由5,758,034,080降至2,981,814,080 B（-48.22%），观测峰值与所需值精确相同。

优化来自每文档最多4,096个term/256 KiB payload的完整字符串exact set；越界输入整组回退token上界，不使用概率基数或样本比例。shape扫描临时峰值在标准配置为2,105,344 B、retained为0，并由Engine共享Index父池在扫描source前准入。Delete/Noop的27.92倍主要来自通用32 MiB run-memory最小生命周期，后续可单独设计空/低输出计划；本轮不以此改动run格式。介质限制与ADR-0096相同，仍不构成物理HDD、ARM64或新I/O/硬件路径的启用证据。

### 分页全文Projection Run内存整形复测（ADR-0098）

日期：2026-09-13。原始报告：[paged-fulltext-run-memory-adversarial.json](performance-reports/2026-09-13-paged-fulltext-run-memory-adversarial.json)，SHA-256 `aa9c7567c6d596e31745b8c4795662819532d12cdba4c669ff4ebb44d1641690`，绑定clean-tree实现提交`259d712`。规模、输入、production profile和持久路径与ADR-0097相同。

| 输入 | 原run内存 | 新run内存 | 原workspace计划 | 新workspace计划 | 变化 | 新计划/实际 |
|---|---:|---:|---:|---:|---:|---:|
| hot positions | 33,554,432 B | 33,554,432 B | 2,967,132,736 B | 2,967,132,736 B | 0% | 6.85× |
| unique terms | 33,554,432 B | 33,554,432 B | 1,566,152,736 B | 1,566,152,736 B | 0% | 2.23× |
| multilingual long | 33,554,432 B | 33,554,432 B | 681,372,736 B | 681,372,736 B | 0% | 6.68× |
| Delete/Noop | 33,554,432 B | 13,000,000 B | 37,455,200 B | 16,900,512 B | -54.88% | 12.60× |

前三类超过整段容纳阈值，保持HDD归并友好的32 MiB；Delete/Noop所选buffer等于已证明的主阶段总charge，实际仍为1 run/1 pass。四类artifact bytes、run-chain、查询摘要以及双并发artifact/receipt与ADR-0097逐项相同，容量峰值等于声明重叠且结束归零。build内存峰值仍由Analyzer等更大合同主导，因此本轮只声明workspace/容量改善，不声明进程峰值下降。当前仍是未清OS缓存的持久虚拟ext4单样本，不构成物理HDD延迟、原生ARM64、压缩、SIMD、Direct I/O或`io_uring`裁决。

### 分页全文External构建阶段账本（ADR-0100）

Provider现公开总构建及plan复核、source spill、source merge、目录布局、目录merge、final发射/复核/回收六个墙钟账本。计量只发生在阶段边界，明确排除Runtime准入、Store容量/Manifest/fsync/rename及Engine Catalog提交；因此不得把Provider总时间解释为端到端发布延迟。真实多run健康和故障矩阵已关闭计数、阶段归因、unwind语义与Engine透传功能门禁。

首轮clean-tree报告在`/dev/sdd1`上的持久虚拟ext4执行1,000文档真实多run构建30对，绑定`d084131`。60次的watermark、verification、receipt、workspace读写调用/字节和三文件摘要完全相同。CPU ticks的enabled相对disabled均值为-0.026%、95%区间[-0.948%, 0.897%]，P95同为49 ticks；wall P50分别为615.97/622.54 ms，但enabled一次6.306 s非CPU长尾把P95推至777.56 ms，对disabled的698.06 ms回归11.39%，配对wall区间上界95.12%。因此1%组合门禁明确失败，不删除长尾、不把CPU通过冒充总体通过。

原始证据见[阶段指标消融报告](performance-reports/2026-09-13-paged-fulltext-build-metrics-ablation.json)，SHA-256为`c058e66bbf1624c722d2916b9b1e40d72571e14770c3167a709fbd514517bd5d`。下一轮先让报告保留每个enabled样本的六阶段分布，再在独占runner/指定物理介质用相同门槛复测；当前结果不声明计量wall开销达标，也不据此启用压缩、自定义SIMD、Direct I/O或`io_uring`，原生x86-64/ARM64验证仍需分别完成。

第二轮逐样本阶段报告绑定`786a03d`。CPU均值回归0.153%、95%区间[-0.553%, 0.850%]且P95同为49 ticks，再次通过CPU单项；wall P50 enabled/disabled为613.90/617.82 ms，但P95为721.60/651.57 ms（+10.75%），配对区间上界4.28%，组合门禁仍失败。最大806.30 ms样本中Provider total为765.26 ms，`final_emit_verify_retire`为366.54 ms；721.60 ms样本中Provider total仅602.18 ms，分别定位到final耐久写区间和Provider外Store/Manifest发布区间，CPU没有相应增长。原始证据见[逐阶段指标消融报告](performance-reports/2026-09-13-paged-fulltext-build-metrics-stage-ablation.json)，SHA-256为`2d085177b6e669781473baec9f4fd60fed50da29dff4203285e3c305f2ebc344`。

两轮都不得删除I/O长尾或放宽1%阈值。当前裁决是保留阶段指标用于诊断，wall开销在该非独占虚拟盘上未获认证；下一次有效复测必须使用独占runner及指定物理介质，仍采用相同30对、相同durability和完整制品/I/O身份门禁。

### External构建耐久I/O长尾归因（ADR-0101）

第三轮clean-tree紧凑报告绑定`69f0586`，直接复用生产`DeviceIoGovernor`账本而未增加生产计时器。enabled/disabled的每次构建均为1,941个data请求、35个metadata请求和105,558,123 admitted/completed bytes，制品、receipt、workspace也逐项相同；全部governor wait、失败、取消、拒绝、inflight及capacity残留为零。

CPU区间上界0.654%通过，但100 Hz经验P95从47变为48 ticks（+2.13%），粗粒度CPU组合项失败。wall P50 enabled/disabled为606.74/577.73 ms，P95为655.48/654.18 ms（+0.20%）通过，但配对区间上界5.05%失败。enabled device-service P50/P95为158.40/212.73 ms，disabled为140.37/213.29 ms；最大enabled wall 658.84 ms样本的service为212.73 ms。本轮没有极端I/O长尾，说明共享虚拟盘多轮尾部分布不稳定，不能挑选某一轮替计量实现背书。

原始证据见[耐久I/O归因报告](performance-reports/2026-09-13-paged-fulltext-build-io-attribution.json)，SHA-256为`0d99f6ca8b43fa41a02bbba8961a9891239c7254ecf192ed1898a5aca726ce8b`。虚拟盘不能解释设备/宿主抖动，故不据此调整codec、添加SIMD、Direct I/O或`io_uring`；CPU复测应改用安全schedstat纳秒，wall则必须在独占runner的指定物理HDD/NVMe分别执行相同门禁，并保持同步fallback与双原生架构格式一致。

### Linux构建线程CPU纳秒复测（ADR-0102）

v2基准用`/proc/thread-self/schedstat` execution纳秒替代100 Hz进程ticks参与CPU门禁，严格解析、单调差和当前线程CPU增长测试均通过；粗ticks仍保留为非裁决诊断。clean-tree 30对报告绑定`efb3e32`，CPU均值回归0.573%、95%区间[-0.082%, 1.347%]，P95由484.74 ms升至499.00 ms（+2.942%），因此精确CPU门禁仍失败。

wall P50 enabled/disabled为619.09/605.71 ms，P95为841.13/702.42 ms（+19.75%），区间上界45.49%。最大3.564 s enabled样本的device service为3.125 s、final为3.132 s；同期schedstat execution为476.29 ms、run delay仅4.30 ms且governor wait为0。所有制品、receipt、workspace及1,941 data/35 metadata/105,558,123 bytes I/O身份仍逐次相同，故该长尾属于permit内耐久I/O service，不是CPU执行或排队等待。

原始证据见[schedstat阶段指标消融报告](performance-reports/2026-09-13-paged-fulltext-build-metrics-schedstat-ablation.json)，SHA-256为`39fc0d77255a7f1f19a29a6f0f3e133acabeeb3e6ff3bcdcd3e364466fb082bc`。当前共享虚拟盘既未通过CPU也未通过wall 1%门禁；不筛除样本、不放宽阈值，后续只在独占指定物理介质和固定电源/频率策略下复测。

### 连续复制Raw本地spool持久盘烟测（ADR-0210）

日期：2026-09-16。原始报告：[replication-local-raw-spool.json](performance-reports/2026-09-16-replication-local-raw-spool.json)，
SHA-256 `90a0ece4fcb0ceea043662176cdae57252354879eb837e9bbc5565a0972cd9c6`，绑定实现提交
`ace9c652325b5b4bbfc928000569e49564fa744d`。production profile在持久`/dev/sdd1` ext4执行3个64 MiB包，
每包1,024×64 KiB页。耐久发布样本为667.42/584.14/570.82 ms，中位109.56 MiB/s；紧接的完整校验为
19.06/18.99/18.68 ms，中位3,371.05 MiB/s。

发布计时包含Raw frame生成、共通自动CRC内核、接收复验、受治理顺序写、BLAKE3、payload/manifest sync、原子no-replace
rename和父目录sync。校验读取发生在刚写后的warm cache；设备是共享WSL2、`ROTA=1 Virtual Disk`，所以3.37 GiB/s不解释为
物理盘读带宽。本轮不是页尺寸、压缩或I/O后端A/B，且只有x86-64三次烟测；它不授权默认压缩、自定义SIMD、Direct I/O或
`io_uring`，也不关闭物理HDD cold/warm、前台干扰、P99、长稳和原生ARM64门禁。

## Format 1.3 六文件规模门禁 smoke

日期：2026-09-28。原始报告：[format-1.3 scale smoke](performance-reports/2026-09-28-format-1-3-scale-smoke.json)，
SHA-256 `4e76d1972f5b1da314ef270daad92bbd550900073ee161d421da860e0a6b1cfe`，绑定clean-tree提交`473911d`。
2,000×64、4 partitions、256训练样本、2 iterations的构建耗时2.466 s，生成815,053 B六文件；build/query独立
子进程RSS增长分别为2.43/2.44 MiB，FullArtifact打开36.59 ms，5次自命中查询P50/P95为18.91/18.98 ms。
scratch/workspace峰值为2.10/2.66 MiB，查询内存峰值8.85 MiB，结束时资源全部归零。

该结果的价值是证明新来源投影、冻结计划、真实发布/重开、RSS采样和报告裁决链能工作。它是`smoke-only`：共享WSL2
Virtual Disk、cache未控制、物理读sector为0、主机非独占，且规模远低于正式百万形状。不得用上述延迟推断HDD性能，
不得关闭百万RSS、物理HDD cold/warm、原生ARM64或领域召回门禁；完整边界见[验证记录](VECTOR_FORMAT_1_3_SCALE_VERIFICATION.md)。

## MCP production进程 RSS 与 stdio曲线

日期：2026-09-30。原始报告：[mcp-process-rss-stdio.json](performance-reports/2026-09-30-mcp-process-rss-stdio.json)，
SHA-256 `5240bb0ec7555faec04bca07f13725b1e73e4005d653c8af757d42741bb731bc`，绑定干净实现提交
`2dc853dcba3ffa638ad245bd89d42ac16e8aae2d`。production profile分别启动30个全新进程；每次负载前采样独立idle
`VmRSS/VmHWM`，运行中轮询RSS、fault、CPU tick和process I/O，stdout/stderr写入持久`/dev/sdd1` ext4后完整解析。

| 场景 | 每进程请求 | 输入 | wall P50/P95 | 中位吞吐 | RSS增长P50/P95/Max | 最大VmHWM |
|---|---:|---:|---:|---:|---:|---:|
| stateless discover | 2,048 | 548.9 KiB | 192.49/224.69 ms | 10,519.4 req/s | 8.37/8.78/8.79 MiB | 15.15 MiB |
| saturated query | 4,096 | 17.38 MiB | 376.52/447.61 ms | 10,662.4 responses/s | 11.36/12.39/12.64 MiB | 19.00 MiB |

饱和场景共122,880个响应，其中1,328个成功、121,552个为可重试`SERVER_BUSY`；所有ID恰好一次，每个样本的进程外
40 ms延迟HTTP oracle peak均为8且calls等于成功数。60个进程均无major fault、physical read或secret泄漏；约
103.18 MiB physical write来自持久stdout/audit证据文件，不是数据库数据路径。

主机是非独占WSL2，MCP走stdio pipe，上游是loopback HTTP/1.1 oracle；吞吐只能作为当前提交本机特征曲线，不是
远程transport、数据库端到端或独占主机SLA。测试未读取CogniviumDB存储，因而也不是HDD结果；长稳、coverage-guided
fuzz和原生ARM64仍单列为发布门禁。

## Retention可重算中间run的软件边界

日期：2026-10-11。ADR-0480实现提交`ac667381`增加计划绑定的显式
Recomputable模式。组件证据证明实际run同步由`runs+1`降为仅owner的1次，
skip数与runs精确相等，最终八文件字节不变；这只是执行与记账正确性，
不是wall、吞吐、RSS或HDD性能结果。0479的高压strace累计时间不能从未来
样本中直接相减，0478的Batched外排数值失败也不因本项关闭。

共享Virtual Disk高压时，未修改的四表30秒测试曾在一次并发和一次隔离运行
中超时；保持原deadline/shape/fan-in/帽后，`/proc/pressure/io full avg10`
由约72%降至约1.3%，同一测试原样隔离为1.02秒。该差异只证明共享宿主
压力足以污染单次wall，不构成筛样、性能加速或提高期限的理由。新的正式
裁决必须先冻结普通production 30对Durable Immediate对Recomputable
Immediate，保存逐样本RSS/process-I/O、source/artifact/receipt及skip身份，
并在目标物理HDD和原生x86-64/ARM64复验；通过前默认保持Durable。

ADR-0481实现了上述严格裁决基础设施。持久ext4 smoke的6个独立debug actor
全部通过；external单对Durable/Recomputable wall为1.891194898/0.592211199
秒，实际物理收据证明四表created/verified=68、Durable/Recomputable run
file sync为72/4、skip为0/68，受治理metadata operation为1555/1487，差值
精确68。最终八文件、Manifest、查询、replay、FullArtifact与其余数据I/O
账本相同，策略绑定publication digest按设计不同。

后续冻结提交`f281ffea`的普通production程序完成三类各30对、180个独立
actor。external P50/P95由1.864888102/2.174704003秒降至
0.609942603/0.765585199秒，配对均值相对变化95%区间为
[-69.33%, -64.96%]；30次都精确减少68个run file sync及68个metadata
operation，且正确性、数据I/O和VmHWM门槛通过。empty控制的区间上界+34.26%、
P95回退18.80%，resident控制的区间上界+28.72%、P95回退5.90%，均未通过
冻结的无run门槛。

该formal仍不是性能通过：启动前`I/O PSI full avg60=0.00%`，运行中最高
30.60%，主机非独占且设备为Virtual Disk。离线工具以退出码2明确输出
`io_pressure_eligible=false`、`numeric_candidate_pass=false`和
`default_eligible=false`，没有挑样或自动重跑。结果强烈支持外排同步是有效
优化点，但不能隔离共享宿主噪声，也没有目标物理HDD和原生双架构复验，不能
作为发布SLO或默认依据；逐样本见
[固定证据](evidence/retention-recomputable-paired-0481.json)。

## 长稳Authority双槽加速消融

日期：2026-10-01。原始报告：
[soak authority accelerator](performance-reports/2026-10-01-soak-authority-accelerator-x86-64-persistent-ext4.json)，
SHA-256 `9d2808898a9c39acfbf8c058373cbf0723d979d58d8d9ea5b8064131998e3ffd`，绑定实现提交`dfc56c4`。
production profile在`/dev-data`持久ext4创建128个13,312字节event并执行30对交替样本；每次加速与全扫输出完全相同。

快速重开P50/P95为65.2/112.0 µs，完整inspect为3.534/6.042 ms；运行期aggregate为1.4/1.8 µs，完整扫描
oracle为3.489/3.536 ms。P50分别加速约54.2×和2,492×，中位read syscall分别从266降至16、从260降至4。
设备是`ROTA=1 Virtual Disk`且所有样本物理读取为0，因此结果只证明热缓存下的软件复杂度和syscall缩减；物理HDD
cold/warm、独占主机、原生双架构与长期SLO仍开放。完整边界见[专项验证](SOAK_AUTHORITY_ACCELERATOR_VERIFICATION.md)。

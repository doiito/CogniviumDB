# 范围局部 checkpoint：实现与验证

日期：2026-09-10。先行设计提交 `83d20e5`，规格见 [ADR-0052](adr/0052-range-local-checkpoints-and-spatial-coverage.md)。本文件不构成整库生产认证；实际测试和性能结果在完成后追加，未完成项不视为通过。

## 模块与语义

`common/range_watermark` 提供独立泛型半开范围和不可变规范化水位图。点定位 O(log P)，相交定位 O(log P+K)；范围更新单调且受条目限额约束，旧 reader 共享旧根。`storage-delta/selection` 通过行头选择物理输入，被排除 payload 不物化；无选择的现有 merge 快路不变。

`storage-local/range_checkpoint` 分为准入/计划、Base 与 residual writer、提交发布；`manifest/coverage` 验证 wire，`read_view/ownership` 验证唯一物理归属，`source_policy/spatial` 负责分区 source 预算。水位图不能单独证明数据已搬迁：实际行头、文件身份、CRC/摘要、Base 不重叠与独立连续 Run coverage 全部要求一致。复用证明包含 reader 的闭区间最大键，不能用半开范围遗漏它。

局部操作复用不相交的 Base 与未搬迁的 Run；相交 Base 的范围外历史保持原样。残余 Run 仍保留原时间覆盖和层级；搬空也写空覆盖，不容忍重复版本。局部目标 C 超过完整前沿 D 时先尝试全局 freeze；受 source 压力阻止时可先提交一次本范围 D 的合法物化，再重试一次。后续失败不会回滚已成功的前缀维护，receipt/维护指标区分这些成本。全局 head、WAL 字节、业务提交与幂等序号不由局部物化修改。

## 管理接口与限额

Storage SPI 与 `Database::checkpoint_range` 返回独立 `RangeCheckpoint`，包含实际范围水位、全局锚点/完整前沿、generation/digest、输入/输出与复用计数、前缀维护及总耗时。它不是全局 `Checkpoint`，不授权 WAL 删除。未实现的 provider 返回 unsupported。

停止服务后，持有正常数据库独占锁运行管理 CLI；省略 start/end 分别表示无界，省略 through 使用当前 head：

```bash
target/production/cogniviumd checkpoint-range --data-dir /path/to/database \
  --start 'system:object:1:' --end 'system:object:2:'
```

此例是当前格式全部 object projection 的完整物理键区间，并非 tenant 或外部 ID 过滤。内部身份包括 domain 与 tenant/ID 摘要；不要直接把 REST resource ID 作为上述参数。没有新增绕过鉴权的 HTTP 维护接口。

| CLI / 环境变量后缀（统一前缀 `COGNIVIUM_`） | 默认 |
| --- | --- |
| `--range-watermark-bands` / `RANGE_WATERMARK_BANDS` | 1024 |
| `--range-checkpoint-input-files` / `RANGE_CHECKPOINT_INPUT_FILES` | 16 |
| `--range-checkpoint-input-bytes` / `RANGE_CHECKPOINT_INPUT_BYTES` | 4 GiB |
| `--range-checkpoint-input-rows` / `RANGE_CHECKPOINT_INPUT_ROWS` | 10,000,000 |

这些参数同时适用于 serve、verify、backup 和两种 checkpoint。配置不能为零；收紧已有库的水位图限额可能使 open fail-closed。候选 Run 的完整文件 bytes/rows 也计入限额，未发现搬迁行不意味着扫描没有成本。旧 Base 分段、writer、Manifest、输出空间与缓存限额继续生效，不用输入条目数替代进程 RSS 限额。

指标增加范围分区数、最大范围水位、局部发布次数、最后一次输入/搬迁/复用/重写/输出/缓冲与耗时，点查另记旧水位已覆盖 Run 的短路数。encoded bytes 是逻辑文件计量，不等于设备传输；残余文件、边界放大、重复 metadata 扫描、校验/解压、fsync 均不能遗漏。

## 自动化验证范围

共通图含无界/Unicode/回退/规范化/预算与 2048 轮离散 oracle；选择性游标验证 Raw/adaptive × Off/On、完整版本、双向选择恰好覆盖原输入与被排除 payload 零物化。空间 source 扫描另与 2048 组独立逐点 oracle 对拍。

存储测试覆盖全物理历史守恒、Delete/重建/type/schema、冷 Base 文件及 reader identity、较新范围外 Base 行、全搬空 Run 与空提交、重复/无数据范围、局部再 freeze/compaction/全局 checkpoint/历史增补、旧 pin/备份/重开、并发 reader、输入和输出限额、pending permit、成功及失败的前缀 freeze 重试、Manifest rename 失败、伪造覆盖与闭最大端点归属、旧 JSON Base 复用。HTTP E2E 生成真正非均匀 v5 备份、核对 WAL 字节不变，并保留全局 checkpoint/restart 查询；双向原生 x86-64/ARM64 consumer 必须读取同一备份。

## 性能实验与剩余硬门禁

独立 opt-in `range_checkpoint::bench::persistent_local_checkpoint_ab` 要求干净提交、持久 root 与不存在的 report 路径，拒绝 `/tmp`、tmpfs 和 ramfs。Raw/adaptive 各有热点小范围、单大 Base 边界、稠密全范围三组工作负载，每组 30 对独立相同历史；交替全局/局部顺序，输入均已 durable，计时包含选择、残余重写、校验、解压/压缩、同步、发布与回收。形成与 oracle 在计时外；全部旧快照和 256 个键对拍，物理版本数包含 tombstone。采集原始耗时、P50/P95/P99、配对区间、逻辑文件计量与进程 read/write bytes；不是全设备 WA。

独立列组推进、历史 GC/冷段、热度/债务自动调度、超内存和全进程 governor、逐物理设备 QoS、完整故障点/断电/磁盘满、真实机械 HDD 冷热/并发/长期债务、受控 ARM64 性能仍未完成。默认 Raw、过滤 off、positioned I/O 与 CRC auto/portable/hardware 策略不变；未以本小规模暖缓存实验启用新 SIMD、io_uring 或压缩默认值。

## 2026-09-10 实测证据

实现提交 `025a040`，残余 Run 历史快照短路提交及基准绑定 SHA 为 `e18147fc30d68c59e64e2a5a51278a6dcde84cb2`。[Raw 原始报告](performance-reports/2026-09-10-range-checkpoint-raw.json)和[adaptive 原始报告](performance-reports/2026-09-10-range-checkpoint-adaptive.json)各 1123 行；每种压缩均完成 3 组 × 30 对，逐键/逐快照 oracle 全部通过。测试进程总耗时分别为 239.26 s 和 221.80 s，含未计入维护窗口的 fixture 与 oracle，不等同于维护时长。

数据及报告位于 `/dev-data` 的 ext4 `/dev/sdd1`，设备标识为 Virtual Disk/ROTA=1，x86-64、非独占宿主。fixture 刚形成，OS cache 暖；Raw 稠密组每臂累计仅 8192 physical read bytes，其余所有测量窗口为零。**这不是机械 HDD 冷读、超缓存、HTTP SLA 或双架构性能认证。** 本组输入已经完整 durable；memtable→preparation freeze、受压前缀重试的全路径性能需单独对照，功能正确性不能代替其性能证据。

下表为全局 → 局部，耗时为 P50，单位 ms；文件输出包含 residual，未包含 Manifest/文件系统元数据：

| 工作负载 | Raw P50 | adaptive P50 | Raw 输出 bytes | adaptive 输出 bytes |
| --- | --- | --- | --- | --- |
| 热点小范围，初始 8 个 Base | 616.0 → 215.8 | 575.8 → 194.5 | 302629 → 56689 | 22462 → 5648 |
| 单大 Base 的边界小范围 | 189.9 → 250.2 | 151.7 → 204.5 | 301649 → 302627 | 21482 → 22476 |
| 稠密全范围更新 | 1468.9 → 1389.8 | 1437.3 → 1499.8 | 856640 → 856904 | 73344 → 73608 |

热点组：256 个初始 ID，三次更新各含 8 个热 ID 和 1 个范围外冷 ID；含 Delete/重建。局部输入为 1 个 Base + 1 个 Run，共 59 个物理版本；搬迁 24 个版本，复用原 8 个 Base 中的 7 个，另写出含 3 个冷版本的 residual。全局处理全部 283 个版本。Raw 配对平均相对变化 -64.34%，95% 区间 [-67.99%, -60.09%]；adaptive -61.98%，区间 [-67.51%, -55.80%]。每对均核对相同完整逻辑历史，不用丢弃版本换取收益。

边界组：只改变初始 Base 维护粒度，其他历史相同。局部必须读/写整个边界 Base，冷 Base 复用为零。Raw 配对平均 **+42.96%**，区间 [+21.36%, +65.20%]；adaptive **+53.45%**，区间 [+30.44%, +80.48%]。Raw P95 恰由 902.4 降到 523.9 ms，但 P50/配对均值回退，因此不能挑单一分位数宣称总体提升。

稠密组：三次提交更新全部 256 个 ID，两臂均保留 1024 个版本；局部搬迁 768 个版本、复用零 Base，并额外保留空 Run 时间覆盖。Raw 平均 +9.53%，区间 [-4.16%, +24.24%]，不足以确证均值变化；P95 2327.9 → 3149.9 ms。adaptive 平均 **+12.36%**，区间 [+2.38%, +23.65%]；P95 4213.2 → 4889.7 ms。不默认用全范围局部操作替代全局 checkpoint。

进程存储层 write bytes（每臂 30 样本累计），同时保留同步与维护成本：

| 工作负载 | Raw 全局 → 局部 | adaptive 全局 → 局部 |
| --- | --- | --- |
| 热点小范围 | 9830400 → 2088960 | 1351680 → 614400 |
| 单大 Base 边界 | 9338880 → 9338880 | 860160 → 983040 |
| 稠密全范围 | 28139520 → 28262400 | 4546560 → 4669440 |

这些是 `/proc/self/io` 的进程计量，不是设备/RAID 介质总写放大。`maximum_buffered_*` 仅为 encoder 行组最大估计，排除 merge 输入、解压页、目录和进程 RSS，不能作为整个维护的内存峰值。报告耗时由外部操作 timer 采集，包含最终回收；后续仅将 receipt 的总耗时采集点移到最终回收之后，不改变这两份报告的算法、文件与计时口径。

本地 `range-local-verify-r2.log` 保存 334 项成功、0 失败、11 个 opt-in 默认忽略，fmt/clippy/production build/架构与正式文档门禁，以及六组 HTTP E2E 全部通过；路径为持久目录 `CogniviumDB-verify-tmp`。最初 r1 的 E2E 因沙箱禁止绑定端口失败，获准后完整重跑；没有把环境失败算成通过。最后的历史 Run 短路和 receipt 计时细化另有定向回归，最终原生 CI 按精确提交运行所有门禁。

基准代码 `e18147f` 的[原生 CI](https://github.com/doiito/CogniviumDB/actions/runs/34417528251)五项全部成功：quality-x86-64、quality-arm64、audit、portable-arm64-to-x86-64、portable-x86-64-to-arm64。双向 consumer 实际验证非均匀三分区 v5、范围水位 56 与历史/当前对象及索引查询；不是仿真或仅交叉编译。后续 receipt 计时/报告提交另触发相同阻断矩阵，不用此链接冒充其他 SHA 的结果。

复现命令（另一轮使用 adaptive 和全新报告路径；先构建再测，避免本地并行构建污染对照）：

```bash
cargo test --offline --profile production -p cognivium-storage-local persistent_local_checkpoint_ab --no-run
TMPDIR=/dev-data/ai-test/project_report/td_agent/CogniviumDB-verify-tmp \
COGNIVIUM_LOCAL_CHECKPOINT_ROOT=/dev-data/ai-test/project_report/td_agent/CogniviumDB-verify-tmp \
COGNIVIUM_LOCAL_CHECKPOINT_REPORT=/dev-data/ai-test/project_report/td_agent/CogniviumDB-verify-tmp/new-local-raw.json \
COGNIVIUM_LOCAL_CHECKPOINT_COMPRESSION=raw \
cargo test --offline --profile production -p cognivium-storage-local \
  range_checkpoint::bench::persistent_local_checkpoint_ab -- --exact --ignored --nocapture
```

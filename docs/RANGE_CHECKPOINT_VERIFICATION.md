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

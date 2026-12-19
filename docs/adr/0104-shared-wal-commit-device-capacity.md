# ADR-0104：WAL/Outbox 提交前共享设备容量门禁

- 状态：Implemented；物理 HDD、native ARM64 与完整设备账本门禁开放
- 日期：2026-09-13
- 关联：ADR-0047、ADR-0055、ADR-0058、ADR-0059、ADR-0063、ADR-0074、ADR-0093

## 问题

数据库根目录的 WAL、Storage 和索引制品使用同一个按物理设备身份注册的 `DeviceIoGovernor`，但设备容量 RAII 预留目前只覆盖 External 索引构建。普通知识、语义、资源、Memory 和维护提交会在 Storage 候选准备完成后把包含 audit、幂等结果和 Outbox 的 `DurableRecord` 写入 WAL；该写入仅检查帧、Manifest、目录条目和地址空间上限，没有在第一字节写入前检查文件系统可用空间，也没有与同设备已接纳的 External 任务竞争。

这会留下两个生产风险：并发索引任务已预留大块空间时，WAL 仍可能进入内核写路径后才收到空间错误；接近满盘时，系统可能耗尽修复、恢复和 Manifest 发布所需余量。WAL 失败会正确 fence 数据库，但本可在零副作用阶段返回可重试背压。Outbox 已内嵌同一 `DurableRecord`，不能被遗漏或按事件平均大小估算。

## 决策

### 1. 一个设备、一个并发容量账本

把文件系统可用字节观测提升到 `resource-governor` 共通模块。它对一个已经存在的真实目录调用 `statvfs`，使用非特权调用者可用的 `f_bavail × f_frsize`，全部乘法 checked；观测失败或溢出在任何 WAL 写入前失败关闭。

WAL 继续持有由 `DatabaseRuntime` 按设备身份取得的共享 `DeviceIoGovernor`。每次 append 在同一个 WAL 可变锁内完成一次可用空间观测并取得 `DeviceCapacityPermit`；因此它会与同设备 External 构建和后续接入的 Storage、备份任务共享 `reserved_bytes`，不会为 WAL 建第二个孤立账本。permit 覆盖 rotation、frame append、data sync 和内存安装，成功、错误及 unwind 均由 RAII 释放。

### 2. WAL 自己产生容量计划

Engine 不复制 WAL header、marker、segment 或 Manifest 格式常数。`SegmentedWal` 在验证目标 commit sequence 和生成已校验帧头后，按当前内部状态计算不可由调用方缩小的计划：

```text
frame_bytes = checksummed_header + exact_serialized_DurableRecord + commit_marker

normal_append_peak = frame_bytes

rotation_peak = frame_bytes
              + max_manifest_bytes
              + rotation_metadata_envelope
```

`max_manifest_bytes` 是 rotation 临时 Manifest 与旧 Manifest 短时共存的保守上界；不能用历史平均编码长度替代。`rotation_metadata_envelope` 覆盖新 segment、目录项和文件系统分配粒度的保守固定余量，使用版本化常数并纳入 checked 加法。旧 segment 已占用字节已由 `f_bavail` 反映，不重复预留；读取旧 segment 计算摘要不产生新占盘。实际 frame 若因 sparse allocation、文件系统元数据或并发非受管进程仍遇到空间错误，保持既有 WAL fence 和恢复语义，容量门禁不被描述为内核空间配额。

WAL 配置新增非零 `capacity_emergency_reserve_bytes`，默认保留 1 GiB；它不属于任务 permit，而是每次判断都必须仍然空闲的修复余量。配置、环境变量、启动日志和 metrics 使用明确名称，不能与索引制品的 generation/workspace 上限混用。极小专用设备可显式调低，但 0 被拒绝，避免生产无意关闭门禁。

### 3. 统一提交语义

Engine 仍先构造完整 `DurableRecord` 并准备 Storage 候选，再调用 WAL append。序列化后的 payload 已经包含同步主状态、audit、幂等和 Outbox，所以 exact payload length 自动覆盖所有事件形状。容量拒绝必须发生在 WAL rotation、frame 写入和 sync 之前；prepared Storage owner 随错误释放，Storage head、WAL head/bytes、Engine state、幂等、audit、Outbox和 index watermarks 都保持不变，同一 idempotency key 可在空间恢复后重试。

一旦 WAL data sync 成功，后续失败继续遵循既有“不确定提交/重开恢复”合同，不能伪装成明确未提交。容量 permit 不延伸为已提交 WAL 的永久重复计费：文件实际占用已经降低后续 `f_bavail`。WAL retention、checkpoint 输出、同设备备份和 pinned generation 的未来峰值仍必须分别进入同一个账本；本 ADR 不把一个 append permit 冒充完整设备容量模型。

### 4. 指标与错误

复用设备容量快照：`reserved_bytes`、`peak_reserved_bytes`、`admissions`、`rejections`、`observations`、最后可用/请求/紧急余量。WAL 新增低基数计划计数：append 容量 admissions/rejections、rotation admissions、最后和最大 requested bytes。不得使用 tenant、对象 ID、event type 或 payload 内容作为标签。

可用空间不足返回既有可重试 `DEVICE_CAPACITY`，观测/算术/配置错误使用稳定的非重试错误；Engine 映射为 HTTP 503 或明确输入/配置失败。容量拒绝不得把 WAL health 或 Database ready 标为不健康；实际写入、sync 或 publication I/O 失败仍按原规则 fence。

## 模块边界

```text
crates/resource-governor/src/filesystem.rs   共通可用空间观测
crates/resource-governor/src/capacity.rs     同设备 RAII 账本与快照
crates/wal/src/capacity.rs                   WAL 私有、不可缩小的 append 计划
crates/wal/src/writer.rs                     计划→观测→reserve→rotation/write/sync
crates/wal/src/config.rs                     紧急余量配置和验证
crates/index-artifact-local                  复用共通观测，删除私有重复实现
src/bin/cogniviumd.rs                        环境配置与启动可观测性
```

所有文件保持少于 3,000 行。容量算法不放入 `engine.rs`，格式知识不泄漏到 Engine 或服务层。

## 正确性与生产门禁

- normal append 与 rotation 的 exact boundary、少 1 byte、checked overflow；0/最大 payload、legacy 首次强制 rotation、v2/v3、Manifest 上限和目录上限。
- 在容量拒绝前后逐字节比较 WAL 目录，断言 WAL/storage/Engine head、ready、幂等、audit、Outbox、索引水位不变；释放空间后同 key 重试成功。
- 两个共享 governor owner 并发预留，证明 External 与 WAL 相互可见；成功、可用空间观测错误、rotation/frame/sync fault 和 unwind 后 `reserved_bytes == 0`。
- WAL 已 sync 后故障保持 recovery-required，重开只恢复一个完整 commit；部分 frame 仍由 CRC/marker 截断合同处理。
- 所有六类 Engine 提交入口以及 TTL reaper 走同一 append 路径；大 Outbox/Unicode/最大合法正文的 payload 字节进入计划，不能用逻辑对象大小代替 serialized bytes。
- metrics、启动日志、环境变量、运维文档、需求矩阵、architecture/formal-doc、strict Clippy、workspace all-target、production build、进程 E2E 和 publication fault suite 全部通过。
- x86-64 与 ARM64 使用同一显式整数公式和磁盘字节；交叉编译只是静态门禁，原生双架构故障/格式互换才关闭架构认证。
- `${PERSISTENT_DIR}` 持久盘执行至少 30 对 normal/rotation append 容量门禁开关基准，分别报告 plan/observation/reservation CPU、wall、device wait、fsync 和 process I/O；Virtual Disk 不算物理 HDD。
- 指定物理 HDD 上再执行 cold/warm、接近 emergency boundary、前台提交与 External build/checkpoint/backup 干扰的 P95/P99 和吞吐测试。没有该证据不改变压缩、Direct I/O、`io_uring` 或 CRC backend 策略。

## 实施顺序

1. 独立提交本 ADR，冻结公式、失败语义、配置、指标和开放边界。
2. 实现共通文件系统观测、WAL 计划/RAII、配置与指标；让索引 Store 复用共通实现。
3. 增加 WAL 单元/故障/共享账本测试，再验证所有 Engine 提交入口、恢复和 HTTP 映射。
4. 同步 CLI、README、Operations、测试和需求矩阵，执行完整生产门禁。
5. 在 clean production revision 上生成 `${PERSISTENT_DIR}` 30 对报告；物理 HDD 与原生 ARM64 无法在当前环境执行时保持硬门禁开放。
6. 后续独立 ADR 把 checkpoint/compaction、备份和 pinned generation 峰值纳入同一账本，并定义长期未 checkpoint WAL/Outbox 债务告警与限额。

## 不采用

- 不在 Engine 估算 JSON 或复制 WAL 私有格式常数。
- 不等 `write` 返回 ENOSPC 后才反压，也不把容量拒绝标记为介质损坏。
- 不按 Outbox 平均事件大小、压缩率或历史 P99 缩小硬上界。
- 不把 `f_bfree` 当成普通服务进程可用量，不绕过文件系统保留块。
- 不让每个组件各建一个互不可见的容量 governor。
- 不用预分配成功替代 WAL data sync，也不因预留 permit 声称抵抗同设备非受管写入。
- 不在没有物理 HDD、双原生架构和故障证据时启用新压缩、自有 SIMD、Direct I/O 或 `io_uring`。

## 实施记录

- 设计提交`e2a48ab`独立冻结公式、失败语义、指标与开放门禁；功能及基准源码提交`46c99da`完成共通`f_bavail × f_frsize`观测、WAL append私有计划、同device identity RAII、1 GiB默认紧急余量、CLI与Engine metrics。External Store删除私有观测并复用共通实现。
- normal/rotation边界、共享owner拒绝与健康重试、全部WAL Error/unwind释放、六类Engine提交零副作用及External+WAL统一计数测试通过。全workspace、strict Clippy、architecture/formal-doc及production全target构建通过。
- fault-injection并行门禁曾暴露测试在共享临时文件系统两次观测间受其他测试释放空间影响；`12949bb`改用governor内确定性逻辑满盘owner，保留WAL真实文件系统观测。修正后完整publication fault与真实服务E2E通过。
- clean `46c99da`的x86-64持久ext4报告执行30对×2,048次；governed P95 wall/CPU为2,352/2,228 ns，相对raw P95为0.962×/1.295×，61,440次permit结束全部释放。报告物理read/write均为0，设备型号为Virtual Disk，因此只关闭warm metadata/锁开销门禁。
- 物理HDD的near-full/cold/warm/干扰、native ARM64、真实ENOSPC/断电，以及checkpoint/backup/pinned generation容量仍开放。本结果不授权改变CRC、压缩或I/O backend。完整记录见[WAL设备容量验证](../WAL_DEVICE_CAPACITY_VERIFICATION.md)。

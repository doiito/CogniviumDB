# WAL/Outbox 共享设备容量验证记录

日期：2026-09-13  
设计：[ADR-0104](adr/0104-shared-wal-commit-device-capacity.md)  
功能与基准源码：`46c99da6972f6d538e9e31fd336bdd71c8c020ae`

## 结论

普通知识、晋升、Claim 状态、Context/Schema 管理、Resource/Memory 及 TTL 维护提交都通过同一个 WAL append 容量入口。入口在任何 rotation 或 frame 字节写入前，使用完整序列化 `DurableRecord` 计算 frame 上界；该 payload 已包含 audit、幂等结果和 Outbox。normal append 预留 exact frame bytes，rotation 再保守加入配置的 Manifest 最大字节和 64 KiB 文件系统元数据 envelope。

WAL 与 External 索引构建复用由设备 identity 注册的同一个 `DeviceIoGovernor`。可用空间观测统一为共通 `filesystem_available_bytes`，按普通服务身份使用 `f_bavail × f_frsize`；组件私有的重复实现已删除。permit 覆盖容量观测后的 rotation、append、sync 和安装，并在成功、错误或 unwind 时由 RAII 释放。

这关闭的是“新 WAL/Outbox 提交没有与同设备任务竞争容量”的缺口，不是完整设备容量认证。checkpoint/compaction、同设备备份、未回收 generation/pin 和外部非受管写入的峰值仍需继续治理。

## 正确性和故障证据

- normal 与 rotation 计划分别验证 exact frame、Manifest hard limit、64 KiB envelope、0 与 checked overflow；默认紧急余量 1 GiB，0 配置在建库前拒绝。
- 测试先用共享 governor 持有几乎全部可用容量，再 append。结果返回可重试 `DEVICE_CAPACITY`，WAL 目录逐字节不变、head 为 0、health 保持 healthy；释放 owner 后相同 sequence 成功，shared `reserved_bytes` 回到 0。
- 六类 Engine 提交入口分别在完成真实前置状态后承受相同容量拒绝。每例的 WAL/Storage/Engine head、ready、幂等 key、audit、Outbox 和索引水位均不变；释放空间后原 key 提交一次，再调用得到幂等重放。
- 既有 WAL append/rotation 的 Error 与 panic 故障矩阵现在额外断言 capacity permit 为 0。实际 I/O 不确定性继续触发 sticky recovery fence，容量拒绝本身不会误触发 fence。
- 分页向量 External 构建测试证明同一容量快照中的总 admissions 等于两次 WAL admission 加一次 External admission，静止后归零；这防止两个组件退回各自孤立账本。
- 全 workspace all-target 回归通过；主库默认 feature 为 131 passed、6 个显式 opt-in benchmark ignored。相关 crate 全部测试、全部 feature strict Clippy、architecture/formal-doc 和 production-profile 全 target build 通过。独立 publication fault 门禁覆盖 WAL、Storage、backup、recovery pack、HTTP 与进程退出矩阵，真实服务 E2E 也通过。
- 并行 fault-injection 首轮暴露出测试用 `/tmp` 空闲量会在两次观测间增长的非确定性。提交 `12949bb` 将共享 owner 改为 governor 内的确定性逻辑满盘边界；WAL 仍执行真实文件系统观测，因此测试继续覆盖生产入口而不依赖进程全局临时盘瞬时状态。修正后的高并发定向测试和完整 publication fault 门禁均通过。

## 性能门禁

原始报告：[2026-09-13-wal-capacity-admission-ab.json](performance-reports/2026-09-13-wal-capacity-admission-ab.json)  
SHA-256：`457f732e98efd11694bc1dc736e706a7544a4090be2f211df93bfc430ebc3647`

报告在 clean `46c99da` 上由 production profile 生成，`source_dirty_excluding_user_gitignore=false`。测试执行 30 个交替配对，每个 arm 2,048 次；raw arm 只调用共通 `statvfs` 观测，governed arm再执行设备 metadata admission、4,096-byte 共享容量预留和立即 RAII 释放。所有结果是每次操作归一化纳秒：

| 路径 | Wall P50 | Wall P95 | CPU P50 | CPU P95 |
|---|---:|---:|---:|---:|
| raw 文件系统观测 | 1,213 ns | 2,446 ns | 1,217 ns | 1,720 ns |
| governed 观测与预留 | 1,466 ns | 2,352 ns | 1,473 ns | 2,228 ns |

governed/raw 的 P95 wall 比例为 0.962，P95 CPU 比例为 1.295；两者均低于 4× 比例门槛，governed P95 均远低于 50 µs 绝对门槛。配对均值相对变化为 wall +28.04%（95% bootstrap 区间 +14.50%～+45.59%）、CPU +26.86%（+19.98%～+34.20%）。P95 比例与配对均值回答不同问题，二者均保留，不用单个较有利数字替代原始样本。

共完成 61,440 次 capacity admissions，拒绝 0，峰值/最后预留 4,096 bytes，结束 `reserved_bytes=0`。计时矩阵的 Linux process physical read/write bytes 都为 0，说明本报告测量 warm filesystem metadata 与锁/计数开销，不测 WAL data sync 或物理介质吞吐。

运行环境为 x86-64、`/dev/sdd1` ext4；设备报告 `ROTA=1` 但型号为 `Virtual Disk`。因此该结果不是物理 HDD 认证，也不能替代 native ARM64。

复现命令：

```bash
mkdir -p /dev-data/.../wal-capacity
COGNIVIUM_WAL_CAPACITY_ROOT=/dev-data/.../wal-capacity \
COGNIVIUM_WAL_CAPACITY_REPORT=/dev-data/.../new-report.json \
cargo test --locked --offline --profile production -p cognivium-wal \
  --test performance wal_capacity_admission_cost -- --ignored --nocapture
```

两个路径必须位于持久文件系统，报告文件必须不存在；harness 明确拒绝 `/tmp`、`/dev/shm`、tmpfs 和 ramfs。正式报告应保存 source revision、dirty 状态、CPU、内核、mount、设备模型、全部原始样本、线程 schedstat、process I/O 与完整 capacity snapshot。

## 仍开放的硬门禁

- 在指定物理 HDD 上执行 normal/rotation、接近 emergency boundary、cold/warm 和前台提交与 External build/checkpoint/backup 干扰的 P95/P99、吞吐及设备队列测试。
- native x86-64 与 native ARM64 的相同故障、性能和跨架构格式互换；当前本地结果只覆盖 x86-64。
- checkpoint/compaction、导入、同设备备份和 pinned generation 峰值接入相同 `required_free` 账本；长期未 checkpoint WAL/Outbox 债务的显式限额与告警。
- 处理活动任务已物化部分字节时 `f_bavail` 与剩余 permit 的保守重复计量，必须先建立可验证的 consume/shrink 合同，不能用历史平均值放松安全上界。
- 真实 ENOSPC、配额、保留块、RAID/LVM/网络卷 identity、非受管写入和断电证据。

现有 CRC-32/IEEE 继续由共通 runtime 在 capability 与 self-test 通过后选择 x86-64 或 ARM64 硬件 backend，并保持 portable slicing-by-8 回退和相同磁盘字节。本结果不涉及 payload 编解码，不能据此启用 WAL 压缩、自有 SIMD、Direct I/O 或 `io_uring`。

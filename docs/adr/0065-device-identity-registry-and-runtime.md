# ADR-0065：设备身份注册表与可共享数据库 Runtime

- 状态：Implemented；production 性能与复杂拓扑认证未完成
- 日期：2026-09-10
- 前置：ADR-0059～0064

## 问题

每个 `Database::open` 目前建立独立 device governor，且 Engine 对备份目标保守复用源 governor。前者使同一进程中的多个数据库若落在同一 HDD，可各自占满 operation/byte queue，合计突破设备硬边界；后者又会让真实跨盘备份无谓串行。路径字符串、配置 label、mount 前缀都不能可靠证明底层设备相同或不同。

隐式进程全局表也不合适：嵌入式调用方无法界定生命周期，独立测试互相污染计数，配置冲突的归属不清晰，并且动态设备可形成无界状态。需要同时具备显式所有权、默认易用、自动本地识别、拓扑可扩展和有界可观测性。

## 决策

### 通用注册表

`resource-governor` 增加与文件系统无关的 `DeviceIdentity` 和 `DeviceIoRegistry`：

- identity 是有长度/控制字符门禁的不透明稳定键；foundation crate 不读取路径、不解释 mount；
- registry 以 identity 为键持有 `DeviceIoGovernor`，最大 device 数是构造时硬限制，默认 64；没有无界全局 singleton；
- 同一 identity 与完全相同 `IoGovernorConfig` 返回同一个 governor，operation/byte/queue/fairness 和计数真实共享；
- 同一 identity 的 limit、weight、deadline 或 label 不同，返回稳定 `DEVICE_IO_CONFIG_CONFLICT`，不能静默使用 first-writer 配置；
- 不同 identity 返回独立 governor；registry snapshot 按 identity 稳定排序，包含每个设备的完整 snapshot 和容量上限。

registry 在自身生命周期内保留已见设备与计数，确保备份结束后仍可观测；硬容量阻止动态目标导致无界增长。更换设备集合或配置通过创建新 runtime/进程完成，不提供可与在途 I/O 竞争的隐式删除。

`ResourceGovernor::with_device_io` 接受注册表返回的 governor，验证其配置与资源配置完全一致后再绑定；原 `new` 保持隔离兼容行为。

### DatabaseRuntime 与 resolver SPI

根 crate 增加可 clone、显式共享的 `DatabaseRuntime`，聚合 registry 与 `DeviceIdentityResolver`。`Database::open_with_runtime(config, runtime)` 供多数据库宿主使用；`Database::open` 为兼容调用创建独立默认 runtime，因此单库服务无行为负担，多库生产宿主必须显式共享同一个 runtime。

resolver 是可扩展 SPI，输入必须是已存在的目录，输出 `DeviceIdentity`。默认 Unix 实现读取已验证真实目录的 `st_dev`，不持久化路径或 inode；x86-64 与 ARM64 使用同一 checked `u64` 表示。自定义实现可把多个文件系统映射到同一物理 HDD/RAID 队列，或按受控存储拓扑拆分逻辑域，但必须承担稳定性和冲突测试。默认实现不根据 label 或字符串前缀猜测。

新数据根尚不存在时，runtime 先识别最近的已存在目录，以该设备 governor 管理 `create_dir_all`；创建后重新识别实际根并绑定最终 governor，可处理 mount/automount 边界。resource/storage/recovery 全部配置仍在任何目录变更前预检。根创建后的身份解析或最终 registry 冲突失败时只可能留下无格式空目录，不初始化 WAL/FORMAT。

### 备份设备角色与指标

Database 保存 runtime。backup 在获取已有输出父目录的 identity 后：

- source 使用数据库绑定 governor；
- destination 从同一 registry 获取 governor；同 identity 自动共享，异 identity 自动分离；
- 目标 copy/write/readback/Manifest/目录屏障及目标 pack+WAL validation 一律使用 destination governor；
- resolver/registry 失败发生在创建 backup output 前，源目录不变。

`MetricsSnapshot` 增加 registry snapshot。原 `resource_governor.device_io` 继续表示数据库源设备以保持兼容；registry 字段用于查看同 runtime 的源/目标及其他数据库共享总量。identity 不包含绝对路径，label 仍只用于运维显示和配置冲突判定。

## 模块与依赖

- `resource-governor/src/registry.rs`：identity、容量、配置一致性、共享与 snapshot；不依赖本地文件系统。
- `src/device_io.rs`：resolver SPI、Unix 默认实现、最近存在目录解析和 `DatabaseRuntime`。
- Engine 仅持有 runtime 并注入 governor；storage/WAL/backup/index SPI 不感知 registry。

各文件继续受 3,000 行硬门禁；registry 与平台解析不能堆回 `engine.rs`。

## 验证与硬门禁

1. registry 单测覆盖 identity/config/capacity、同键共享计数、异键隔离、并发 acquire 单实例和锁损坏 fail closed。
2. runtime 用可控 resolver 验证两库同设备共享限额、不同设备隔离、冲突在 WAL/FORMAT 前失败；默认 Unix resolver 验证同文件系统 identity 稳定且 symlink/non-directory 拒绝。
3. backup 在同 identity 时 source/destination 指向同一计数域，在异 identity 时严格分开；目标 validation 只增加 destination bulk，output 创建前失败不修改源或目标。
4. registry snapshot 确定排序、静止零 in-flight，现有单库 metrics JSON 字段保持兼容。
5. fmt/clippy/architecture/formal、全库/进程/E2E 在 `${TEST_BLOCK_DEVICE}` 持久临时路径通过；x86-64/ARM64 均须编译默认 resolver。
6. production HDD 门禁需要同盘双库、跨盘 backup、队列深度 1/2/4、query+maintenance、集中重启及 24h/7d/30d，报告 P50/P95/P99、registry/software bytes、进程与块设备 I/O。Virtual Disk/ROTA=1 只能做功能与初步 A/B。

本设计不声称 `st_dev` 等于物理 spindle；复杂拓扑必须由部署 resolver 显式建模。它也不授权 io_uring、Direct I/O、mmap 或改变 CRC/压缩策略；backend 选择仍由相同双架构真实设备证据决定。

## 实现结果

设计提交为 `75e9697`，实现提交为 `b764373`。`resource-governor::registry` 已提供有界 identity、默认 64/最大 4,096 设备容量、相同配置共享、冲突拒绝、确定排序 snapshot 与锁中毒 fail-closed；注册表持有 governor 直至 runtime 释放，使一次性备份完成后的目标计数仍可观测。`ResourceGovernor::with_device_io` 只接受完全匹配的注入 policy。

根 crate 已提供公开 `DeviceIdentityResolver` SPI、默认 Unix `st_dev` resolver 和可 clone `DatabaseRuntime`。新根先用最近存在目录的设备额度治理创建，再以实际根重新绑定；全部 resource/storage/recovery 配置及 memtable 子池边界先于目录变更验证。`Database::open_with_runtime` 支持多库显式共享，兼容 `Database::open` 保持单库隔离 runtime。

backup 现在解析已存在的输出父目录：同 identity 自动共享 source/destination governor，不同 identity 自动分离，目标 copy/write/readback/Manifest/目录屏障与 pack+WAL validation 全部使用 destination 域。`MetricsSnapshot.device_io_registry` 报告 runtime 内每个 identity 的累计 snapshot，原 source `resource_governor.device_io` 保持兼容。

resource-governor 18/18、runtime resolver 3/3、Engine 95/95 非性能用例通过；共享两库测试证明跨实例累计量可见且 policy conflict 在根目录/FORMAT/WAL 前拒绝，双设备测试证明 source/destination bulk 分离且静止零 in-flight。备份完整性 2/2、独立进程错误/退出 2/2、workspace clippy `-D warnings`、架构/3000 行、正式引用和完整 HTTP E2E 均通过。测试临时文件位于 `${TEST_BLOCK_DEVICE}` ext4；Virtual Disk/ROTA=1 不能替代真实 HDD、复杂 RAID/LVM 或 ARM64 性能认证。

# ADR-0127：可复用叶块设备证据与物理 HDD 认证边界

- 状态：Implemented；物理 HDD 与完整双原生认证仍开放
- 日期：2026-09-13
- 关联：ADR-0031、0048、0122、0124～0126

## 问题

生产逻辑 I/O 收据、`/proc/self/io` 与 Linux 块设备完成量是三层不同证据。现有外排序 HDD
工具在单个测试文件内实现了 mount 到 sysfs leaf 的解析和 `/sys/class/block/*/stat` 差分，
而 positioned/range 工具只能报告进程计数。复制私有解析器会造成 RAID/LVM/slave 拓扑、计数器
回退、Virtual Disk 拒绝和 512-byte sector 语义逐工具漂移，也无法形成统一的物理 HDD 硬门禁。

本 ADR 只建立 testkit 中的可复用证据层，不把 sysfs 读取放进生产热路径，也不改变 buffered
positioned read、页格式、CRC、codec 或默认压缩策略。

## 模块与接口

在 `cognivium-testkit::benchmark::block_device` 独立模块提供：

- `LeafBlockTopology::discover(path)`：以 `findmnt -T <path> -o MAJ:MIN` 绑定实际 mount，解析
  `/sys/dev/block/<maj:min>` 后递归遍历 `/sys/class/block/<name>/slaves`，返回稳定排序、去重的叶
  设备集合；环、非 UTF-8 名、空拓扑、悬空映射或读取失败均返回错误，不猜测设备；
- `LeafBlockDevice`：记录 name、`queue/rotational`、model 与 logical block size。缺失字段用
  `Option` 表示，不能写成零或把 `ROTA=1` 单独解释为物理 HDD；
- `BlockStatSnapshot::capture(topology)` 与 `checked_delta`：按设备名绑定读写完成数、sector、
  read/write/io/weighted-io milliseconds。字段回退、设备集合变化或计数器回绕失败关闭；
- `PhysicalHddRequirements::rejections(topology)`：集中校验 leaf 非空、全部 rotational、model
  可用且不含 virtual/qemu/loop/ram/nvme 标记，并要求显式 exclusive-host 与包含 warm/cold 的
  cache protocol。它返回全部稳定拒绝原因，由具体工具叠加 clean-tree、候选算法和性能门槛。

Linux block stat 的 sector 按内核 ABI 固定为 512 bytes；报告同时保留原始 sector，不用设备
logical block size换算。接口不估算 seek：完成请求会被内核/控制器合并，且共享设备 delta 可能含
其他进程工作。非 Linux 和缺失 sysfs 环境明确返回 unavailable/error，由非认证 smoke 记录；
认证模式不得降级为 `/proc/self/io`。

## 接入顺序

1. 先为纯 parser、checked delta、虚拟/缺失/非旋转拒绝、递归/去重/环检测建立无需真实设备的
   临时 sysfs fixture 测试；模块保持 safe Rust、无额外依赖和无架构专属代码。
2. 外排序 HDD codec 工具改用共通 topology/device/stat/认证拒绝逻辑，保留现有环境变量、报告
   schema、候选算法和性能阈值；声明设备仍必须与 mount 自动发现的 leaf 集合精确相等。
3. Index artifact range-ledger 持久 A/B 在计时区间外捕获整个 suite 的 leaf block delta，并把
   topology、delta、共享宿主限制写入报告。该消融仍不是物理 HDD 认证，不增加每次读取开销。

共通模块不得依赖 storage/index/page-codec 等生产 crate。组件基准只依赖 testkit，避免把测试
拓扑反向注入生产层；生产运行时继续以自身 logical/backend/governor 指标观测。

## 正确性与发布门禁

1. 同一设备图不论目录枚举顺序均得到相同排序 leaf 集合；共享 leaf 只出现一次；环必失败。
2. stat 必须恰有至少 11 个十进制字段，所有纳入报告的 delta 使用 checked subtraction；缺字段、
   非数字、集合变化和回退失败，不输出伪零。
3. 物理认证必须同时通过 mount/声明集合、全部物理旋转介质、独占宿主、显式 cache protocol、
   具体工具 clean-tree 与性能门槛；任一失败都保留拒绝原因。
4. 外排序已有输出 digest、资源归零和 codec/CRC 门禁不变；range A/B checksum、backend receipt、
   Store ledger 与阈值不变。
5. workspace all-features、strict Clippy、production E2E、正式文档、架构、x86-64/ARM64 safe
   编译边界和 3,000 行门禁不得回归。

## 性能与 SIMD/异步 I/O 裁决

sysfs 观测位于计时边界外，不进入查询、CRC 或 codec 热路径。拓扑规模通常很小，排序/集合操作
不是 SIMD 目标；不使用 unsafe 或架构 intrinsic。CRC 继续由共通运行时在 x86-64/ARM64 选择
已经自检的硬件后端，压缩继续由版本化 PageCodec 与探测器决定。

本证据层只让后续比较能够看到真实叶设备工作，不能据此启用 `io_uring`、Direct I/O、预取或
某个 codec。后端/算法切换仍要求在指定物理 HDD 的 cold/warm/mixed、P95/P99、CPU、逻辑字节、
叶设备计数、前台干扰和原生双架构上分别证明净收益。

## 不采用

- 不用 `lsblk ROTA`、设备名、mount source 字符串或 Virtual Disk 自称来认证物理 HDD；
- 不把 `/proc/self/io` 字节或 positioned syscall 数冒充 block request/seek；
- 不自动 drop 系统 page cache，不在共享宿主执行破坏性 cache 操作；
- 不在 production metrics 请求时遍历 sysfs，不引入业务标签或设备高基数热路径；
- 不因测试基础设施共通化改变现有格式、CRC 多项式、压缩默认或 I/O backend。

## 实现与当前证据

实现提交 `9219beb` 增加 550 行独立 safe-Rust 模块，并从外排序私有测试中移除 260 余行重复
拓扑/stat 逻辑。临时 sysfs fixture 覆盖递归、共享 leaf 去重、枚举排序、环、严格名称、stat 解析、
回退和物理介质拒绝；外排序另以 512 条、四分布、三 codec、每臂 30 样本完成持久 smoke，输出、
完整性、资源与清理合同均保持。

绑定该提交的 Range A/B 报告自动将 mount `8:49` 分区解析为父 leaf `sdd`，记录 model、rotation、
logical block size 与 suite stat delta；物理认证因宿主非独占和 model 为 Virtual Disk 被明确拒绝。
32 KiB/1 MiB wall 95% 上界为 +1.887%/+1.837%，仍通过 ADR-0126 的 +5%/+3% 门槛；进程与
leaf physical read bytes 均为零。完整证据见
[Index Artifact Range I/O 验证记录](../ARTIFACT_RANGE_IO_VERIFICATION.md)。

本模块全部 target 以 `aarch64-unknown-linux-musl` 完成交叉检查（依赖的 C NEON 路径因本机缺少
AArch64 musl sysroot 而显式关闭）；全 workspace 原生 ARM64、物理 HDD、cold/mixed 和完整 Engine
门禁未因此关闭。

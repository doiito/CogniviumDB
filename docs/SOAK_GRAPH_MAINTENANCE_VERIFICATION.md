# 周期图分析维护验证

日期：2026-10-06。状态：Partial，纯调度、共通lifecycle及失败原子的共享计时已实现，周期worker尚未实现。
先行设计ADR-0373（`470b62fb`）、实施前细化`6d387ab6`，纯规划实现`5e3b2953`。
独立分支`feat/soak-graph-maintenance`继承已专项验证的八槽源码；尚未合入主线。

## 已实现边界

- `crates/soak-certification/src/maintenance_schedule.rs`提供Engine-neutral纯函数调度器；133行，测试另文件。
  私有字段的验证布局最多64槽，source必须先于analytics；无I/O、不扫描历史，正常路径O(1)且无堆分配。
- `AnalyticsMaintenance`显式区分NotDue、Separate、ReuseRotation；首次维护早于原source轮转时只bootstrap一次。
  提交数最大9、额外最多6；zero index period、非法布局、u64窗口或head溢出在副作用前拒绝。
- 产品八槽注册表从typed oracle导出依赖布局，原普通选择复用调度器的disabled-refresh路径，保留原次序和所有head。
  这里的disabled-refresh只用于行为保持的选择迁移；Production Complete仍要求非零graph period，execution_ready仍为false。
- 此提交没有把新增周期动作写入WindowProgram，也没有执行刷新、增加成功操作计数或更改延迟收据。
  规划能力不能计为周期graph操作已执行，更不能计为完整profile或生产验收完成。

## 当前证据

日志根`target/verification/adr-0373/`，TMPDIR在同根持久目录；固定Rust 1.98.1、native GCC
`/usr/local/gcc-14.2.0`，共享编译缓存`CogniviumDB-sparse-runtime-config/target`，主线使用独立target。

- `schedule-components.log`：完整控制crate/all-features 72通过/0失败/2忽略（10.61秒），文档测试0项。
  新增4项覆盖默认两轮、首次源早于/等于/晚于维护、禁用、非法布局、u32最大周期及u64边界。
  小布局/周期的独立逐窗口countdown/state oracle与规划器对拍超过500,000窗口；不使用同一除法公式反算期望。
- 产品注册表新增typed dependency和三个完整轮转×四种周期（含u32::MAX）的选择不变测试，随完整soak执行。
- `schedule-clippy.log`：完整workspace/all-target/all-feature严格Clippy通过（1分09秒）。
  格式、架构/工具链、正式文档检查通过；`schedule-arm64-cross.log`固定GCC ARM64交叉通过（59.68秒），不是原生执行。
- `schedule-soak-unit.log`完整soak/all-features 50通过/0失败/2忽略（258.21秒）；新注册表测试及原七槽21前缀通过。
- `schedule-real-rotation.log`固定真实模型33窗口1项通过（188.60秒），保留4 GiB父预算、固定八槽清单、
  head 728/748、查询/GraphRAG摘要、重开/backup restore和三个提交前缀，证明本次选择迁移未改变这些结果。
  测试后新出现51字节`:memory:.ses`；后续核对发现依赖默认遥测启用，作为独立隐私阻断项由主线ADR-0374处理。
  文件保留，未证明实际网络外传；这里的功能通过不是隐私认证，不继续用旧适配器执行真实模型验收。

## 后续实施与开放门禁

### 行为保持的共通lifecycle拆分

合并主线隐私/TTL/会话池修复`afd5bdf0`后，按细化设计`63c2354e`拆分原801行executor：
普通协调器104行、共通lifecycle 346行、独立测试362行。原三提交、配置/前任、幂等、scrub与精确水位函数体
仅移动位置；逐段比较与先行提交完全一致（忽略空白及两个所需pub(super)可见性修饰）。
查询预算、oracle域、head、顺序及计时边界不变，不在本次拆分启用周期动作。

日志`target/verification/adr-0373/lifecycle/`：序位连续性负例1项通过；完整workspace/all-target/all-feature
严格Clippy通过（21.18秒）、固定GCC ARM64交叉通过（51.57秒），格式/架构/正式文档通过。
实现`859c015a`的完整soak/all-features已通过：51项通过/0失败/2忽略（401.88秒），含原七槽21提交前缀、
Memory两类轮转及新增supervisor环境合同。随后同源码真实模型33窗口1项通过（253.91秒），
head仍为728/748、八槽独立清单、三个提交前缀、base/delta、重开及backup/restore均通过；之前`5e3b2953`结果不移记。
本分支已包含隐私修复，后续真实模型进程显式设置`ORT_DISABLE_TELEMETRY=1`。

### 失败原子的共享计时

按先行设计`5733c9c9`及API细化`fe172c9d`新增`OperationLatencySet::record_pair_ns`：
不同类别的两个sample先用私有栈上prepared值完成全部计数/桶/和预检，再无失败地应用。
单样本复用同一内核；成功路径O(1)、不clone直方图、无新增堆分配，既有wire布局不变。
`OperationLatencyRecorder::measure_followed`仅执行一次shared及follow-up并移交owned结果；
两个都成功后才发布样本，同类在闭包执行前拒绝，任意错误/panic/溢出不留下单边成功统计。
普通measure通过None复用，不增加时钟读取。两个样本可重叠，不能相加为CPU或窗口墙钟耗用；
统计原子性不意味着闭包内数据库副作用被回滚，后者仍由计划幂等/恢复合同处理。

本步日志`target/verification/adr-0373/latency/`：控制crate/all-features 77通过/0失败/2性能忽略（41.89秒），
新增5项覆盖六种有序异类组合、累计端点、桶地址不变、同类拒绝、两侧四种溢出、wire逐字节等价及重叠计数映射。
第二侧失败另对比顺序record的部分成功反例。Recorder定向7通过/0失败/1性能忽略；新增6项覆盖owned值、
None路径、两闭包错误/panic、前置拒绝和第一/第二histogram溢出，无sleep或精确时长断言。
实现`3f8ea487`与主线文档合并后，以`18293c49`固定受测源码；后续`9519917e`只增加下一步设计，不改变受测软件。
格式/架构/正式文档、全workspace/all-target/all-feature严格Clippy（1分16秒）及固定GCC ARM64交叉（1分47秒）通过。
完整soak正在运行，真实模型33窗口及原30×100,000调用的production开销门禁后续执行；阶段状态见`stages.log`。
`dirty.txt`仅有保留的`:memory:.ses`，不是干净树性能认证；交叉检查也不是原生ARM64执行。
不得将之前lifecycle源码的通过移记本实现。原profile名称保留，但实际统计Instant墙钟差值，非独占线程CPU或HDD性能。

### 尚未完成

先结束本源码回归，随后将schedule纳入WindowProgram的mutation/head账本，
实现计划前缀安全的源bootstrap、周期刷新、同窗共享及已实现计时API的接入。fresh→stale→fresh、所有新增提交前缀、
两轮八槽、重开/备份恢复、真实模型组合和持久I/O/前台干扰须独立验证。
旧`5881d204`八槽专项与持久投影的通过不是本源码的完整组合结果；主线`75d95455`验收也不能移记此分支。
完整workspace/production/SDK/ABI/E2E、原生双架构、物理HDD、质量/RSS/长期性能分布、安全与长稳均未关闭。

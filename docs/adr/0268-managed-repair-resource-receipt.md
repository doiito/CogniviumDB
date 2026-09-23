# ADR-0268：受管副本完整修复的请求级资源回执

- 状态：Implemented；本地功能、资源负例与真实socket E2E通过，原生ARM64外部门禁待取得
- 日期：2026-09-23
- 关联：ADR-0236、0243、0245、0246、0263、0267

## 1. 问题与边界

`repair_managed_replica`已经以一个绝对deadline串联远端Manifest发现、Merkle规划、耐久workspace执行、
真实Engine语义证明和发布，也在execution plan中保存容量、设备读写及metadata上界。但当前公开回执只保存
规划/执行/语义/发布的业务证据，没有封印本次调用实际发生的本地I/O和operation父内存峰值；来源传输仅能从
计划和执行步数间接推断，无法区分恢复调用中已经完成的前缀与本次真正取得的extent。

本决策为单次离线受管副本修复增加请求级资源回执。它不把transport-neutral SPI无法观察的socket/TLS开销、
Manifest真实wire header/body、普通堆/RSS、内核page cache、设备identity resolver或leaf-device物理I/O冒充
已计量资源。完整wire计量必须由后续传输层SPI提供经过认证的收据。

## 2. 模块化设计

新增独立`engine::replication::repair_resource`模块，并把既有终态回执移入
`engine::replication::repair_receipt`，避免编排模块继续同时承担协议、计数与状态机职责：

1. `repair_receipt`定义`ManagedReplicaRepairReceipt`、published回执及执行步计数，保持纯数据合同；
2. `repair_resource`定义版本化`ManagedReplicaRepairResourceReceipt`，不继续扩大编排文件中的资源细节；
3. 以固定大小、无按请求增长容器的`ObservedRepairSource`包装`GenerationRepairSource`，记录成功的Manifest调用数、
   extent调用数、响应header字节和声明body字节，并以checked运算拒绝溢出；
4. 在最终成功前封印本地`DeviceIoOperationObserver`，验证数据方向守恒、无unclassified、失败、取消或未结算操作；
5. 合并本地observer、来源extent、语义收据和operation父内存limit/peak，所有跨阶段求和均使用checked运算；
6. 两个模块只暴露构造/封印所需的最小`pub(super)`接口，编排模块仍只负责状态机顺序。

`ManagedReplicaRepairReceipt::AlreadyCurrent`与`Published`都携带资源回执。前者必须证明只执行Manifest发现和本地
CURRENT认证且没有本地写；后者允许已分类写，并保留local、source extent与semantic三个阶段的独立身份。

## 3. 资源所有权与准入

配置新增显式`operation_io_limits`，在设备resolver之后、打开generation store之前创建可读写operation observer：

```text
operation retained-memory root
├── local repair I/O observer
├── generation integrity child
├── planning child
└── execution child
    └── semantic prepaid child及其独立只读observer
```

同一个observed设备handle必须贯穿CURRENT读取、规划的本地sidecar、workspace恢复/执行以及journal/audit/CURRENT发布。
语义验证仍使用ADR-0260的独立只读observer，避免把只读证明和发布写混成不可审计的总数。成功返回前依次释放
workspace、store、阶段内存池、generation runtime及observer；operation父池当前使用量必须为零。

默认本地I/O硬上限从既有逻辑、sidecar和发布策略以checked算术保守派生，CLI允许显式收紧但不允许0。execution
plan的设备总上界若已超过请求剩余上限，应在创建新workspace前拒绝；外层observer继续覆盖plan之外的规划、恢复和
发布I/O，达到硬上限时在设备准入前失败。

## 4. 回执合同

资源回执至少包含：

- 独立格式版本、配置的本地data/metadata硬上限；
- 完整本地`DeviceIoOperationReceipt`；
- 本次来源Manifest调用数、extent调用数、extent响应header/body字节；
- 语义阶段logical/backend read与metadata的checked总量，以及本地读写和来源body的分项；
- operation父内存limit/peak；
- `transport_wire_complete = false`，明确Manifest wire与socket/TLS开销尚未进入回执。

来源计数只在`open_extent`成功返回结构化响应后增加。最终成功又要求所有extent被完整消费并通过既有长度、摘要和
EOF验证，因此成功回执中的body字节等于本次调用实际接受的规范extent body；失败调用不签发终态回执。

## 5. 失败语义与测试门禁

- 本地data或metadata上限少1必须在对应设备准入前失败，不得签发成功回执；
- operation父内存少一个observer固定额度必须在root内容I/O前失败；
- `AlreadyCurrent`回执必须为零本地写、零extent，父内存返回零；
- Flat与稀疏Merkle真实socket发布必须断言来源extent计数/字节、本地读写、语义分项和父内存峰值；
- workspace恢复回执只记录本次调用重新取得的extent，不把耐久前缀重复计入；
- 任一计数溢出、unclassified、失败/取消I/O、未结算permit或内存未释放均失败关闭；
- 全工作区测试、strict Clippy、release全目标构建、文件不超过3,000行、正式文档中立性及x86-64/ARM64原生门禁
  继续为硬条件；外部runner未启动不得记录为架构通过。

## 6. 仍然开放

- source Manifest真实wire header/body、DNS/TCP/TLS、socket buffer和远端服务端资源；
- resolver bootstrap、普通堆/RSS、内核缓存与leaf-device物理I/O；
- 物理HDD 30对、长稳、断电及当前提交的ARM64真机证据。

## 7. 实现与验证证据

- `repair_receipt`拥有终态协议与执行步计数，`repair_resource`拥有来源账本、预算预检、observer封印和checked汇总；
- generation store使用同一observed设备handle覆盖本地规划、恢复、执行及发布，成功回执拒绝unclassified、失败、
  取消、未结算或方向不守恒；
- 幂等路径先用共享verification reader比较Manifest，仅相同时执行完整内容认证并零写返回；Manifest不同时释放读租约、
  取得独占store并重新核对basis，防止租约切换窗口的CURRENT漂移；
- 真实socket测试覆盖中断extent后的CLI恢复发布、非零本地读写、来源extent header/body、独立semantic分项、父内存
  peak，以及重复调用零写/零extent；
- 将幂等调用实测data或metadata计数减1分别得到`IO_OPERATION_LIMIT`，父内存少一个observer额度在root内容I/O前
  拒绝，所有负例前后目标目录逐字节相同；CLI拒绝显式0上限；
- 全workspace/all-targets/all-features测试、strict Clippy、默认特性检查、完整release构建、架构/文件规模、
  正式文档及Rust 1.98.1统一门禁均通过；GitHub runner若因账户付款/额度未启动，不得记录为x86-64或ARM64通过。

## 8. 后续细化

ADR-0269已在不改变本决策本地I/O和父内存边界的前提下，将来源回执升级为Manifest与extent统一的HTTP应用层请求body、
响应header/body分项及非密钥配置摘要。因此本决策中“Manifest真实wire尚未计量”现应精确理解为：Manifest应用层响应
header/body已经计量，但完整请求header、DNS、TCP/TLS、重传、socket buffer及物理网络字节仍未计量，
`transport_wire_complete`继续为false。

# ADR-0270：设备身份解析 bootstrap 资源账本

- 状态：Implemented；本地功能、负例、真实持久路径与loopback E2E通过，物理HDD和原生ARM64外部门禁仍开放
- 日期：2026-09-24
- 关联：ADR-0243、0245、0260、0267、0268、0269

## 1. 问题与不变量

一次 repair 必须先从受管根目录解析稳定设备身份，才能取得该设备的共享调度与容量域；现有默认解析器通过
`symlink_metadata`读取目录设备号。这次 metadata 系统调用发生在设备 governor 和 operation observer 建立之前，
因此 ADR-0268/0269 的终态资源回执没有包含它。repair 语义验证器还会先解析候选根，再为只读 Engine 打开解析
候选数据库目录；若解析器直接调用文件系统，这些调用同样可能绕过 operation-local 账本。

必须同时满足以下不变量：

1. 不把首次解析声明为已经过尚不存在的设备调度队列；
2. 首次解析在文件系统调用前受绝对 deadline 和非零 metadata 次数硬上限约束；
3. 设备域建立后，所有同一 operation 内的再次解析都必须先取得该 operation observer 的 metadata permit；
4. bootstrap 次数与设备治理次数分别可审计，二者之和严格等于 operation 总 metadata 次数；
5. repair 顶层和嵌套语义证明各自只有一个 owner，失败、少一预算、跨设备和重复绑定均失败关闭；
6. resolver SPI 不得返回自报计数；实际计数只能由不可伪造的调用 capability 在执行前推进；
7. 不把 metadata 调用数冒充物理 HDD seek、leaf I/O 或完整 syscall 字节。

## 2. 模块化设计

设备身份解析从`device_io.rs`拆出独立`device_io/resolution.rs`模块，包含：

- `DeviceIdentityResolver`：解析算法 SPI；
- `DeviceIdentityResolutionContext`：唯一允许解析器执行外部 metadata 操作的 capability；
- `DeviceIdentityResolutionReceipt`：固定大小、版本化、可序列化的 bootstrap 收据；
- `FilesystemDeviceIdentityResolver`：生产默认实现；
- `ResolvedOperationDevice`：一次成功解析后携带 identity、共享 governor 和 bootstrap 收据的线性准备结果。

`DatabaseRuntime`只负责 registry、解析流程编排和 operation binding，不保存逐调用动态集合。该拆分避免继续扩大
运行时组合文件，并允许未来增加 Linux mount/partition/leaf 拓扑解析算法而不改变 repair 编排器。

## 3. 两段式 capability

### 3.1 Bootstrap 阶段

`DatabaseRuntime::resolve_operation_device`接收路径、I/O策略、完整operation I/O上限和绝对deadline；完整上限必须在
resolver执行前验证，不能在data字节配置非法时先产生bootstrap I/O：

1. 创建栈上 bootstrap context；
2. resolver 每次执行 metadata 操作前，由 context checked 增加计数并检查 deadline/上限；
3. 默认解析器只通过 context 执行一次`symlink_metadata`，拒绝符号链接和非目录，再读取平台设备号；
4. runtime 用解析出的 identity 获取 registry governor；
5. 返回 identity、governor和不可变 bootstrap 收据。

成功收据要求格式版本、`complete=true`和零失败。默认文件系统解析器固定执行恰好一次 metadata 操作；纯配置、
路径映射等不访问外部 metadata 的受信扩展解析器允许计数为零，不能为了满足非零启发式制造虚假系统调用。
完整性由显式完成位证明，而不是由计数是否非零推断。任一溢出、deadline、预算、I/O失败或不完整状态都不能建立
operation observer。该阶段有累计准入，但明确没有设备队列调度。

### 3.2 Governed 阶段

`DeviceIoGovernor`增加带 bootstrap metadata 初始化 operation observer 的入口。observer 构造时原子验证
bootstrap 次数不超过 operation 总上限，并同时初始化：

- `metadata_operations`：bootstrap与后续设备治理 metadata 的总数；
- `bootstrap_metadata_operations`：未经过设备队列的首次解析数；
- `governed_metadata_operations`可由两者 checked 相减得到并在终态验证。

operation-bound runtime 的后续 resolver context 使用 observed governor：先获取 metadata permit，再执行调用，最后按
成功或失败结算。resolver 不能直接修改 observer 计数，也不能把失败调用回滚成未发生。

## 4. 绑定与嵌套语义证明

现有`with_operation_device`会为绑定再次解析同一路径。新流程改为消费首次解析得到的 identity进行绑定，避免重复
bootstrap I/O；绑定同时验证 registry domain、I/O策略和 observed governor 均一致。

repair 顶层使用一个 bootstrap 收据初始化本地 operation observer。Engine 语义验证是独立的只读子操作，使用自己的
bootstrap收据初始化语义 observer；打开候选`database`子目录时，operation-bound runtime 通过该语义 observer再做
受治理解析。因此顶层资源回执的总 metadata 继续为：

`local operation total + semantic operation total`

而两个 operation receipt 各自满足：

`metadata_operations = bootstrap_metadata_operations + governed_metadata_operations`

不嵌套或替换 observer，避免一个 permit 同时被两个上限所有者计费。

## 5. 公开回执与兼容性

`DeviceIoOperationReceipt`新增`bootstrap_metadata_operations`。原字段`metadata_operations`保持总量语义，不改名；
默认不带 bootstrap 的既有调用仍得到零 bootstrap。repair资源回执版本从2升至3，并增加：

- `resolver_bootstrap_complete`；
- 本地与语义子收据继续保留各自明确的 bootstrap 分项；
- 终态封印时检查 bootstrap不大于总metadata、所有已完成数据方向守恒、零失败/取消及内存完全释放。

该格式升级只增加字段。它不声称覆盖完整网络wire、普通堆/RSS、物理块I/O或任意未使用此capability的普通数据库
入口。

## 6. 失败原子性与安全

- bootstrap预算少一必须在下一次metadata调用之前拒绝，不能执行未计费调用；
- deadline在每次调用前检查，调用完成后再检查会由上层全局deadline继续封印；
- operation observer构造失败不注册不完整收据，registry中已存在的共享governor不产生业务写入；
- resolver I/O失败计入局部失败状态并阻止签发成功bootstrap收据；
- identity、策略或domain不一致在任何 Engine/repair文件打开前失败关闭；
- 自定义resolver属于受信SPI，但只有通过context执行的metadata操作可被认证；正式生产认证只接受声明
  `complete=true`的实现，默认实现由源码和负例门禁固定。

## 7. 测试与硬门禁

自动化测试必须覆盖：

1. 默认resolver成功恰好一次bootstrap metadata，符号链接/非目录失败；
2. 纯配置resolver成功为零bootstrap metadata且仍有显式complete证明；
3. data或metadata上限非法、bootstrap少一、过期deadline均在相应文件系统调用前拒绝；
4. operation observer原子采纳bootstrap次数，少一总预算拒绝，既有无bootstrap入口保持零；
5. operation-bound后续解析进入governed metadata而非bootstrap字段；
6. repair发布和AlreadyCurrent真实持久路径都满足分项与总量守恒；
7. 语义证明的候选根解析属于bootstrap，候选数据库目录解析属于governed分项；
8. HTTP E2E JSON资源回执版本、resolver complete、零写与逻辑读取守恒继续成立；
9. 全workspace测试、strict Clippy、release构建、正式文档检查、Rust文件小于3,000行以及原生x86-64/ARM64硬门禁。

持久路径测试必须位于项目工作盘；`/tmp`只允许与介质性能无关的短生命周期单元测试。当前环境不能取得的物理HDD
30对和原生ARM64证据继续保持开放，不使用虚拟盘或交叉编译替代。

## 8. 仍然开放

- 非repair普通入口的完整resolver与直接metadata认证；
- resolver内部普通堆、DNS、网络namespace及Linux leaf-device拓扑成本；
- 完整HTTP请求header、DNS、socket/TLS/TCP和重传；
- 物理HDD cold/warm/mixed、长稳、断电与当前提交原生ARM64认证。

## 9. 实现与验证证据

- resolver及其context/receipt已从运行时组合文件拆入独立`device_io::resolution`模块；默认实现的
  `symlink_metadata`只能通过context执行；
- resource-governor支持在observer创建时原子采纳bootstrap metadata，并在公开receipt中保持总量和bootstrap分项；
  超过总上限时在父内存reservation和后续I/O前拒绝；
- repair顶层、独立语义认证和候选Engine证明都使用有deadline的首次解析；语义Engine打开的后续目录解析通过
  operation-bound observed governor取得metadata permit；
- semantic receipt升级到v3并绑定bootstrap分项，同时保留v2缺失字段的读取和原canonical digest验证；repair资源
  receipt升级到v3，绑定完整resolver receipt、local/semantic bootstrap总量及complete状态；
- 单元测试证明默认resolver恰好一次、纯配置resolver零次且complete、data/metadata零上限、过期deadline、两调用/一额度、
  observer采纳、总额度少一和bootstrap/governed分层；真实
  backup→seed认证与六组HTTP E2E证明发布、恢复、幂等零写、resolver及总metadata守恒；
- 2026-09-24本机持久工作盘完成`cargo test --workspace --all-targets --all-features`，主库382项、
  replication-local 177项及全部启用的故障注入/进程恢复矩阵通过；strict Clippy和全目标release构建通过；
- 架构、正式文档、Rust 1.98.1固定和源码行数门禁通过，最大生产Rust文件2,971行；外部性能/物理盘、ptrace及
  双原生互换测试继续按条件显式跳过，未冒充通过；
- 本轮验证只使用本机及项目持久工作目录。它不提供物理HDD、完整syscall字节、普通堆/RSS或原生ARM64结论。

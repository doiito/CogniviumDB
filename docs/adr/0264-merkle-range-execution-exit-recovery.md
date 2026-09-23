# ADR-0264：Merkle 范围执行的进程退出恢复

## 状态

已接受，按本文实现。

## 问题

远端 Merkle 规划能够只选择差异叶范围，修复执行器也会逐范围覆盖、同步、证明并推进双槽
ledger。但是 payload 的 `fsync` 与 ledger 的耐久提交不是同一个原子操作。进程可能在范围部分写入、
payload 已同步、范围证明完成或 ledger 任一槽发布边界退出。若恢复只接受严格等于 ledger 前缀的
payload，已同步但尚未记账的下一范围会使本来可恢复的 workspace 永久失败；若直接采纳 payload
领先状态，又会把撕裂写或未经证明的字节冒充完成事实。

本问题必须在真实文件、真实进程退出和持久工作目录上证明，不能由内存 mock 或仅检查规划结果替代。

## 决策

### 1. ledger 是完成下界，不是 payload 的精确镜像

双槽 ledger 中的 `completed_ranges` 仍是唯一可发布的耐久完成前缀。payload 允许最多在当前文件的
下一个 canonical range 内领先该前缀；不得允许任意后续范围、文件或 namespace 领先。

恢复当前 Merkle 文件时执行以下验证：

1. 已记账范围逐个以 source tree 做范围证明并重建 coverage digest；
2. 所有差异范围之外的叶区间必须仍通过 source tree，因为两代在这些区间的叶摘要相同；
3. 紧邻 ledger 的下一个差异范围允许是 basis、完整 source 或撕裂状态，不从中恢复任何完成事实；
4. 再后续的差异范围必须通过 basis tree，拒绝超过一个范围的写前；
5. 下一范围必须从绑定同一 source/execution 身份的 extent 完整重拉、整段覆盖、`fsync`、source
   range proof 成功后，才允许推进 ledger。

最后一个范围完成后仍需完整 payload scrub、source sidecar 身份冻结和 file-level ledger checkpoint；
范围证明不能替代最终文件证明。

### 2. 执行故障点

新增只在测试或显式故障构建中生效的范围执行故障点：

- basis payload 已复制、读回并同步；
- source sidecar 已下载、读回并同步；
- 下一范围 body 已完整写入但尚未 `fsync`；
- 下一范围 payload 已 `fsync`；
- 下一范围 source proof 已完成；
- 全文件 source proof 已完成。

这些点与既有 ledger 槽删除、创建、写入、文件同步和目录同步故障点组合。生产构建不读取环境变量，
不携带可远程触发的控制面；控制器仍通过显式测试 API 注入。

### 3. 独立进程恢复矩阵

测试模板在仓库 `target-test-data` 持久目录上生成多叶 basis/source 代际，至少包含两个不相邻差异
range。每个 case 复制同一耐久模板，子进程在指定故障点以固定退出码终止；父进程重新打开 store，
恢复相同 execution digest，并循环执行到完整文件、语义证明和 CURRENT 发布。

矩阵至少覆盖：

- 首范围初始化的 basis、sidecar 和范围写入边界；
- 第二范围的写前、同步、证明及其 ledger 每个发布边界；
- 最后范围完成后的全文件证明与 file-level ledger 发布边界；
- 恢复后 source extent 调用只从未记账范围继续，不重新下载已记账范围；
- 最终 CURRENT 精确等于 source，旧 CURRENT 在完成发布前保持可读且不变。

### 4. 资源与兼容性

本设计不增加持久格式、不增加正常路径的第二份 payload，也不扩大网络传输。恢复读取继续计入既有
execution 设备 I/O、metadata、内存和 deadline 合同；重新执行的下一范围计入新一次请求的运行时
观测，但不能越过 workspace 固定的计划上限。

所有新增源码继续受单文件 3000 行门禁。规范 digest、ledger 和 Manifest 不含本机字节序字段；
x86-64 与 ARM64 必须分别通过原生生产/退出/恢复并互换规范字节后，才能关闭双架构生产门禁。

## 验证门禁

- Error、panic 和独立进程 exit 三类故障在全部新增执行点均可恢复；
- ledger 双槽边界按首范围、第二范围和 file checkpoint 的 occurrence 覆盖；
- 撕裂的下一范围可由完整重拉修复，两个未来范围同时领先必须失败关闭；
- extent 身份、长度、摘要、source generation 或 execution digest 漂移均不得推进 ledger；
- 完成后执行完整语义验证并发布，重开只观察到旧代或完整新代；
- 功能矩阵使用持久工作目录，不把 `/tmp` 或 tmpfs 结果当作 HDD 证据；
- 物理 HDD 参数、跨主机 TLS 运维和双原生架构性能证据仍是独立开放门禁。

## 非目标

本 ADR 不引入跨多个 source 代的自动追赶，不把单范围写入改为昂贵的全文件 copy-on-write，也不以
故障矩阵替代物理 HDD 的 30 对基准和长时间耐久测试。

## 当前实现证据

范围执行现有6个显式故障点，正常生产构建中的hook为空操作。持久测试以3个不相邻差异range覆盖
Error/panic各6点，并以36个独立子进程case覆盖执行点及range 1/2/3、file checkpoint的双槽发布边界；
每次恢复均完成语义验证和CURRENT发布。额外负例证明只有紧邻ledger的一个range可以处于未知写前状态，
两个未来range同时领先会失败关闭。真实loopback HTTP测试从远端sidecar规划出2个稀疏range，实际传输、
执行、完整文件证明、语义证明并发布source Manifest；规划完成而执行开始前的目标目录逐字节不变。

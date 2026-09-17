# ADR-0235：分层Merkle差异定位与不可变修复协议

- 状态：Partial implementation；分层差异内核、generation动作计划与物理执行准入已实现，远端修复状态机未完成
- 日期：2026-09-18
- 关联：ADR-0223、ADR-0227、ADR-0231、ADR-0233、ADR-0234

## 1. 问题

现有`TreeIndex::differing_leaf_ranges`能返回连续差异叶区间，但实现逐个读取两棵树的全部叶digest。即使只有一个叶变化，仍执行`O(N)`节点比较；这没有利用已经持久化的父层Merkle摘要，也不能为网络差异同步提供有界、可审计的比较收据。

差异定位本身也不是修复。generation是不可变、摘要寻址并由CURRENT原子切换的发布单元。对已发布文件原地覆盖会破坏读lease、Manifest链、备份可重复性和崩溃恢复，因此任何修复都必须生成一个新的私有generation，完成写后回读、完整payload proof和数据库语义verify后再发布。

## 2. 决策

### 2.1 分层差异内核

通用`cognivium-integrity-tree`提供：

- `TreeDifferenceLimits { maximum_ranges, maximum_compared_nodes }`；
- `TreeDifferenceReport`，绑定算法、配置摘要、左右root/sidecar摘要、payload shape、比较节点数、差异叶数、规范连续区间和报告摘要；
- 普通与动态deadline入口；旧`differing_leaf_ranges`保留为兼容包装器。

两棵树必须具有完全相同的算法、配置、payload字节、leaf大小和leaf数量。root相同直接返回空报告；root不同从根向下深度优先：相同子树立即剪枝，只有不同的内部节点继续展开，叶按ordinal升序合并成连续区间。遍历栈最多保存每层一个待处理右兄弟，常驻量为`O(levels + maximum_ranges)`。

对稀疏`D`个差异叶，比较量目标为`O(D log N)`；全差异最坏仍为`O(nodes)`。每次节点对比较前检查`maximum_compared_nodes`和deadline，任何限制耗尽都不返回partial report。`compared_nodes`是一对同坐标节点的逻辑比较次数，实际backend/leaf-device读取仍由I/O governor分别报告。

### 2.2 generation修复计划

修复计划严格绑定：

- source与basis generation digest、lineage/source/term和receiver head；
- 规范排序的完整文件集合；
- 每文件操作：`ReuseWhole`、`ReplaceWhole`或`PatchMerkleRanges`；
- source/target文件摘要、tree root、sidecar摘要、leaf shape及每个范围；
- 最大文件/范围/叶/payload/sidecar/网络字节、父内存、设备I/O、容量和deadline；
- 规范plan digest。

规划层拆为不执行I/O的独立模块，输入两个已经完成Manifest验证的相邻generation以及按文件路径排序的`TreeDifferenceReport`。第一个版本只接受相同seed、lineage、source和term内的严格前进；跨term修复必须先提供并验证现有term-transition授权，不能由文件差异计划隐式放行。source的`parent_generation_digest`必须精确等于basis generation digest，receiver head与revision必须严格增加，格式禁止V2降级V1。

计划类型冻结为：

- `GenerationRepairPlanLimits`：文件、删除文件、范围、差异叶、payload传输、sidecar传输、总网络、basis复制和输出逻辑字节的独立硬上限；
- `GenerationRepairGenerationIdentity`：generation、receiver state、seed、lineage、source、term、head和revision；
- `GenerationRepairFileIdentity`：长度、完整文件摘要及可选Merkle算法、配置摘要、leaf shape、root和sidecar身份；
- `GenerationRepairFilePlan`：source ordinal、路径、可选basis身份、source身份和`ReuseWhole`、`ReplaceWhole`或`PatchMerkleRanges`动作；
- `GenerationRepairPlan`：完整source文件动作、basis中被删除的规范路径、全部传输/复制/输出合计、冻结limits与plan digest。

规划器以两个有序Manifest做线性merge，不以目录扫描补全输入。完全相同的文件和sidecar才允许`ReuseWhole`；新增文件、Flat变化、算法/配置/长度/leaf shape不兼容均为`ReplaceWhole`。只有报告精确绑定basis为left、source为right的root与sidecar，范围规范且差异payload严格小于整文件时才选择`PatchMerkleRanges`；否则使用整文件替换。任何多余、重复、错路径或错方向报告均失败关闭，不能被静默忽略。

本阶段的`basis_copy_bytes`包含复用文件及其sidecar、范围补丁前的完整basis payload；`payload_transfer_bytes`与`sidecar_transfer_bytes`组成精确逻辑网络字节，`output_bytes`是source payload与sidecar总量。文件系统allocation rounding、双槽ledger、Manifest/CURRENT余量、最终full proof和数据库语义verify属于执行准入计划，必须在创建staging前另行加入，不能把这里的逻辑字节冒充物理容量或设备I/O上界。

#### 2.2.1 物理执行准入计划

物理计划是逻辑计划之上的独立、版本化能力，不改变文件动作。输入必须包括已验证的basis/source Manifest、逻辑plan、目标文件系统allocation unit、Manifest/CURRENT控制文件上限、设备单请求上限、分页树cache参数及执行硬上限。输出必须绑定逻辑plan digest与source generation digest，并以独立规范digest覆盖以下量：

- source payload与sidecar分别按allocation unit取整的输出allocation；
- 私有目录、规范plan文档、两个耐久ledger槽、最终Manifest、CURRENT.next及目录发布余量；
- 一次执行尝试的basis顺序读取、差异extent写后回读、最终payload/sidecar full proof、数据写入、ledger checkpoint和控制文件读写上界；
- 文件、范围和固定阶段推导出的ledger checkpoint数，以及文件/目录/ledger/发布协议推导出的metadata操作上界；
- plan与source Manifest常驻编码量，加上传输buffer、分页树reader和ledger编码中最大临时对象形成的父内存上界；
- 覆盖整个能力生命周期的单调时钟deadline。

容量计划保守地允许repair控制文件与完整目标generation同时存在；ledger采用两个交替槽，任何时刻只需一个已提交槽和一个候选槽，不依赖原地覆盖。设备I/O字节是单次执行尝试的上界，不把任意次数进程重启伪装成有限总量；每次恢复形成新尝试并重新准入。执行能力必须在创建任何workspace或读取basis/source payload之前，先验证CURRENT仍指向所绑定basis，再从调用方提供的父内存预算和generation store共享容量域取得不可复制permit。transfer buffer不得超过共享设备调度器的单请求上限；后续每个实际I/O仍以maintenance类别和同一deadline逐请求调度，不允许用一个长生命周期I/O permit饿死查询或checkpoint。

路径新增、删除、类型/长度/算法/配置不兼容、Flat内容变化都走整文件替换。只有shape兼容且两端sidecar都已完整认证的Merkle文件才能使用分层差异；root相同只代表声明内容相同，仍需完成namespace、身份和basis文件健康证明。

### 2.3 远端source合同

远端接口分离控制与数据：

1. 获取严格有界的目标generation Manifest和每个Merkle sidecar；
2. 对指定文件ordinal和叶区间读取精确payload extent；
3. 响应头绑定generation digest、文件ordinal、root、范围、offset、长度和内容摘要；
4. client禁止重定向、重复身份头、超声明body、范围变化或跨generation混用。

服务端只从持有generation读lease的不可变文件读取。请求先验证最大范围、字节和deadline，再执行合并顺序extent；不会为每叶建立独立HTTP请求或HDD seek。

### 2.4 耐久不可变修复状态机

receiver状态机执行：

1. 在任何staging或source payload I/O前冻结plan，取得父内存、目标容量和设备I/O准入；
2. 创建私有repair workspace和绑定plan digest的双槽耐久ledger；
3. 从已经完整验证且仍被lease固定的basis generation顺序复制文件；
4. `ReplaceWhole`文件从source顺序写新文件；`PatchMerkleRanges`按规范范围写入私有目标的固定offset，绝不修改basis；
5. 每个范围先验证传输摘要，再按source sidecar执行叶proof，写后从目标回读并再次验证；ledger只有在文件数据和checkpoint均耐久后推进；
6. 完成文件后复制并认证source sidecar；所有文件完成后重新打开完整generation，执行Manifest/namespace、全payload proof及数据库语义verify；
7. 通过现有no-replace generation发布和CURRENT替换协议切换；旧generation由现有lease安全回收。

重开必须验证全部已声明完成的范围；未入账尾部截断或重写，最多重传一个修复extent。计划、source generation、basis generation或CURRENT发生变化时失败关闭并保留旧代可读，不把旧计划继续应用到新身份。

## 3. 资源与HDD策略

- 差异树比较复用ADR-0233的分页sidecar和固定槽LRU，不重新常驻整棵树；
- DFS优先处理左子树，产生升序叶区间，邻接范围合并后以有上限的大extent传输；
- basis复制、整文件替换、修复extent和最终full proof分别计量，不把page cache命中冒充介质收益；
- 容量同时覆盖完整私有generation、sidecar、ledger双槽、Manifest/CURRENT发布余量；
- repair与query/checkpoint共享设备调度，默认maintenance类别且有独立并发和deadline上限；
- SIMD、Direct I/O、`io_uring`和压缩仍需各自物理HDD A/B，不随协议实现自动启用。

## 4. 失败与安全边界

- source不可信：所有Manifest、sidecar、range和最终payload均由目标端独立验证；
- basis必须是完整验证且被lease固定的已发布generation，损坏basis不能降级为局部复用；
- 差异报告不是健康证明，也不能代替未读取范围的介质scrub；
- Error、panic、进程exit、磁盘满、短读写、连接中断、重复/乱序范围和写后损坏均不得改变CURRENT；
- 修复成功只表示目标generation完整且语义可打开，不表示远端旧主已隔离或自动failover安全。

## 5. 验证阶段

1. 分层差异内核：oracle等价、稀疏剪枝、全差异、奇数层、精确节点/range少1、deadline、resident/paged一致和固定report digest；
2. generation计划：新增/删除/Flat/shape不兼容/相同root/稀疏Merkle及全部身份篡改；
3. 本地状态机：每个ledger、extent写入、回读、sidecar、Manifest和CURRENT耐久边界的Error/panic/真实exit；
4. HTTP：短body、超body、重复头、redirect、timeout、range漂移、source代际切换和断点恢复；
5. E2E：真实服务到独立receiver，0/1/10/100%差异，重启、旧代lease、readiness和备份恢复；
6. 物理HDD：1/4/16 MiB leaf，cold/warm及query/checkpoint干扰至少30对，同时保存logical/backend/process/leaf-device证据；
7. 原生x86-64/ARM64双向生成、消费、恢复和逐字节报告互换。

## 6. 当前阶段边界

本ADR先实现第1阶段分层差异内核、第2A阶段纯generation动作计划与第2B阶段物理执行准入。它们关闭现有逐叶`O(N)`稀疏比较、非规范动作选择和workspace前资源欠账，但在私有workspace、远端range协议和耐久修复状态机完成前，不得描述为“差异修复已交付”，也不改变默认V1或生产功能开关。

## 7. 第1阶段实现证据

`cognivium-integrity-tree`现提供`TreeDifferenceLimits`、可序列化并自摘要的`TreeDifferenceReport`、普通与动态deadline入口；兼容入口已改为同一分层内核。实现以显式DFS栈从root子节点开始，右子节点先入栈以保证左侧优先输出；相同摘要立即剪枝，差异叶直接合并为严格升序且不相邻的规范范围。任何节点或范围预算耗尽均只返回稳定错误，不返回partial report。

自动测试覆盖65叶奇数树的稀疏差异、相邻范围合并、固定报告摘要、resident/paged逐字段一致、节点与范围精确少1、过期deadline、shape不兼容、相同root零节点读取、序列化往返，以及攻击者重新计算报告摘要后仍拒绝相邻未合并区间。本节证据只关闭本地已认证sidecar之间的差异定位；后续第2A/2B证据见下节，第3～4阶段仍为开放门禁。

## 8. 第2A阶段实现证据

`cognivium-replication-local::generation_repair`现提供版本化limits、generation/file/Merkle身份、完整差异输入、文件动作和规范plan。规划前验证两个Manifest及严格相邻父链，只允许同seed、lineage、source与term内receiver head/revision前进；V2不会降级V1。两个有序文件集合线性merge，所有集合增长均可失败，动作计划绑定完整source ordinal与basis身份，删除只来自basis减source的规范差集。

范围补丁动作携带完整`TreeDifferenceReport`而不只携带可脱离报告的范围；反序列化后会重新验证报告摘要、左右root/sidecar、算法配置摘要、leaf shape、差异叶和精确payload字节。自动测试覆盖复用、Flat替换、稠密Merkle退化整文件、稀疏补丁、新增、删除、缺失报告回退、错路径/重复/错sidecar报告、跨term/错父链、零leaf防panic、结构及摘要篡改、九类上限精确少1、JSON往返和固定plan digest。

本阶段只冻结逻辑动作与字节成本，不声称已经取得文件系统allocation rounding、双槽ledger、Manifest/CURRENT余量、父内存、设备I/O与deadline执行准入，也没有创建staging或发出网络请求。后续执行器仍必须在任何I/O前完成这些物理计划，并在最终发布前执行完整payload proof和数据库语义verify。

## 9. 第2B阶段实现证据

`generation_store::repair_admission`现提供版本化`GenerationRepairExecutionLimits`、目标环境、物理plan及不可复制admission capability。物理plan重新验证两个Manifest和逻辑plan，将payload/sidecar逐文件按真实allocation unit取整，容量同时覆盖私有目录、规范plan文档、两个ledger槽、最终Manifest、CURRENT.next和目录发布余量；设备上界分别计入basis复制、patch写后回读、最终payload/sidecar full proof、输出写入、每文件/范围checkpoint及控制文件读写，metadata操作另有独立上限。plan与source Manifest常驻编码量再加上传输buffer、分页树reader和ledger的最大临时对象，形成父内存上界。

`LocalGenerationStore::admit_generation_repair`只接受持久Manifest仍等于调用方basis且CURRENT仍指向该basis的计划；它先完成全部验证和真实文件系统容量观察，再从调用方父内存及store共享设备容量域取得permit，期间不创建staging、不读取basis/source payload。capability绑定单调deadline，drop同时归还两类资源；后续数据I/O仍必须逐请求进入现有maintenance调度，物理plan不会持有一个长期设备I/O permit。

自动测试覆盖4 KiB allocation精确取整、plan/双槽ledger/Manifest/CURRENT余量、basis/patch/final读与写/metadata公式、固定execution digest、JSON往返、七类物理上限精确值与少1、未知Merkle runtime、超设备单请求、重新摘要后的环境与聚合篡改；真实store测试证明admission持有并释放父内存和共享容量，父内存少1时资源归零且staging目录数不变。本阶段尚未创建可恢复repair workspace或执行任何range，因此不能作为完整差异修复能力启用。

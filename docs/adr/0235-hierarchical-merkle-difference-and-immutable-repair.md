# ADR-0235：分层Merkle差异定位与不可变修复协议

- 状态：核心协议已实现；远端Merkle规划已交付，自动运维编排与平台认证仍为Partial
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
- plan与source Manifest常驻编码量，加上传输buffer、分页树reader、ledger编码和最大PLAN/SOURCE输入buffer中最大临时对象形成的父内存上界；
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

#### 2.4.1 私有workspace与双槽ledger

repair workspace使用确定性名称`staging/repair-<execution-digest>`，初始化过程只在
`staging/repair-init-<uuid>`中写入，完成全部文件与目录同步后才以no-replace rename发布并同步
`staging/`。同一execution digest的重复初始化必须逐字段验证既有workspace并幂等返回；名称相同而
计划、source Manifest、物理计划或ledger身份不同属于损坏，不能覆盖或另建一个随机workspace。

workspace根就是未来generation根，而不是再包一层目标目录。其受管布局为：

```text
repair-<execution-digest>/
  repair-control/
    WORKSPACE.bin
    PLAN.json
    SOURCE.json
    LEDGER-0.json
    LEDGER-1.json        # 初始化时可不存在
  RECEIVER.json          # 后续执行阶段产生
  database/...           # 后续执行阶段产生
  integrity/...          # 仅Merkle成员存在时产生
```

`PLAN.json`保存完整逻辑计划，`SOURCE.json`保存完整source Manifest；物理执行计划嵌入每个ledger槽，
因此进程重启不依赖调用方重新提供易漂移的limits。`SOURCE.json`在最终阶段以同步、同目录rename转成
根目录`GENERATION.json`，避免控制副本与最终Manifest同时占用而突破容量计划。最终完整验证成功后，
ledger先进入ready状态；随后删除并同步`repair-control/`，此时workspace已经是规范generation目录，
可直接复用既有generation no-replace发布与CURRENT替换协议。若在控制目录删除后退出，恢复只能在
完整Manifest、精确namespace和全payload proof再次成功后继续发布，不能把无ledger目录当作普通
orphan删除。

ledger格式绑定basis/source/logical/execution四个digest、单调sequence、状态、下一个文件/范围位置、
已耐久payload/sidecar字节及累计证明摘要，并包含自身规范digest。sequence 1固定写入槽0，此后槽位
为`(sequence - 1) mod 2`。推进协议为：保留当前有效槽；删除并同步目标槽中的过期版本；create-new、
完整写入并同步候选槽；最后同步`repair-control/`。恢复同时有两个有效槽时只接受相邻sequence并选择
较大者；相同sequence内容冲突、跨序号跳跃、槽位与sequence不符或身份漂移均失败关闭。一个有效槽
加另一槽的截断候选可回退到有效槽并清理候选；两个槽都无效时不得猜测进度。

初始化ledger的所有进度计数必须为零。后续checkpoint只有在对应输出文件或extent完成写入、文件同步
和写后回读后才能增加，且每次只允许规范的下一状态；ledger不能授权跳过磁盘证明。重开先有界验证
完整受管目录，再加载两个槽、计划和Manifest，重新计算物理执行计划，复核CURRENT仍为basis，最后
按“计划总容量减去已经持久化且已计入计划的allocation”取得剩余容量许可。任何workspace文件读取、
清理或payload I/O之前都必须先取得控制内存；任何继续写入之前必须同时持有父内存与剩余容量许可。

普通启动恢复只清理完整验证过的`repair-init-*`初始化残留；`repair-*`是耐久任务，不能沿用
`install-*`的无条件删除规则。未知名称、符号链接、特殊文件、超限inventory或repair目录中的未知成员
在首次删除前统一失败关闭，避免攻击者借私有前缀扩大递归删除范围。

#### 2.4.2 有界重开与剩余容量重准入

resume不能先解析任意大小ledger再从ledger中取得自身上限。初始实现为固定512 byte，资源计划v5后升级为
固定768 byte v2的`repair-control/WORKSPACE.bin` bootstrap contract，使用独立版本、固定大端字段和尾部
BLAKE3，绑定basis/logical/source/execution四个digest、完整语义profile、执行limits、resident/capacity与
PLAN/SOURCE精确字节，以及目标
allocation unit、Manifest/control和设备单请求上限。初始化先同步该contract再写任何JSON；workspace目录名
必须等于contract中的execution digest。未知版本、非零保留字节、错误摘要、数值不能转换到当前架构或
当前store/device环境漂移均失败关闭，不尝试猜测旧计划。

resume由调用方提供父内存账户，但不要求重新提供逻辑plan、source Manifest或旧admission。它先取得
精确固定长度reservation并把contract读入固定栈buffer；contract通过后在同一个不可复制reservation上
原子`grow`到物理计划的完整resident上限，内存少1必须发生在读取PLAN、SOURCE或ledger之前。随后有界
加载并验证规范PLAN/SOURCE、当前basis Manifest和双槽ledger，以contract中的limits/environment重新计算
完整物理计划；任何字段或execution digest漂移均拒绝。

Prepared阶段的已持久allocation只包括workspace根、控制目录、固定contract、规范PLAN、SOURCE及实际
存在的一个或两个ledger槽，全部按contract绑定的真实allocation unit逐项取整。新尝试从物理计划总容量
减去该已验证量，仅为尚未持久化的文件、目录、ledger增长与发布余量取得共享容量permit；当前文件系统
可用量已经反映持久部分，不能再次预留完整计划形成双重计费。减法下溢、环境变化、未知成员、文件长度
漂移或零剩余均失败关闭。每次resume建立新的单调deadline和一次尝试I/O上界；已消耗的旧进程时间与I/O
不能伪装成仍被旧capability持有。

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

本ADR已实现第1阶段分层差异内核、第2A阶段纯generation动作计划、第2B阶段物理执行准入、第2C阶段耐久workspace初始化和第2D阶段有界重开。它们关闭现有逐叶`O(N)`稀疏比较、非规范动作选择、workspace前资源欠账、初始化崩溃后误删任务以及重启后完整容量重复预留的问题，但在payload/range执行、远端range协议和最终发布状态机完成前，不得描述为“差异修复已交付”，也不改变默认V1或生产功能开关。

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

## 10. 第2C阶段workspace初始化证据

`generation_store::repair_workspace`现以`repair-<execution-digest>`确定性命名耐久任务，初始化只在
规范`repair-init-<uuid>`目录中执行。固定`WORKSPACE.bin`、逻辑plan、source Manifest和sequence 1 ledger分别create-new、
写入并同步，控制目录和初始化目录同步后才no-replace rename并同步`staging/`；随后另写槽1的
sequence 2，把状态从`Initializing`推进为`Prepared`。两个ledger都嵌入并验证完整物理执行计划，
自摘要绑定basis/source/logical/execution四个身份、阶段和耐久计数；重开只选择槽位正确、身份完整且
相邻sequence中的较新者。另一槽的截断候选只能在至少一个有效槽存在时清理，两个槽均无效则失败关闭。

普通generation store恢复会先验证整个staging顶层，再只删除成员语法完整的`repair-init-*`残留；
`repair-*`任务被保留且验证当前阶段的精确控制清单，不再被普通`install-*`清理路径误删。未知成员、
符号链接、特殊文件、非规范UUID或超限inventory在任何repair初始化残留删除前阻断恢复。workspace能力
继续拥有第2B admission，因此父内存、完整计划容量和总deadline贯穿初始化，drop只释放permit而不删除
耐久任务。

自动测试覆盖首次创建、同execution digest幂等重开、store进程重开后保留任务、父内存/容量释放、
未知初始化成员不删除，以及18个初始化发布边界和4个第二槽发布边界的Error、panic与独立进程
`exit(86)`。全部边界重开后都只恢复为最后有效sequence，并可继续达到sequence 2 `Prepared`。

本阶段仍没有复制basis、下载range、写后回读、最终full proof、数据库语义verify或CURRENT发布；这些仍是
后续第3阶段硬门禁。

## 11. 第2D阶段有界重开证据

`LocalGenerationStore::resume_generation_repair_workspace`只需要execution digest和调用方父内存账户，不要求
调用方重新构造旧逻辑输入或admission。当前实现先在768 byte reservation下用固定栈buffer读取并验证
`WORKSPACE.bin`，随后在同一不可复制reservation上增长到合同声明的完整resident量；只有增长成功后才
枚举控制目录并解析PLAN、SOURCE和ledger；两个原始文档buffer按顺序释放，不在峰值阶段同时保留。
PLAN/SOURCE必须是规范编码，当前CURRENT必须仍为合同basis，
实际allocation unit、Manifest/control上限和设备单请求上限必须逐字段相同；完整物理计划由持久输入重新
计算并与合同全部字段及execution digest比较，合同不能直接授权执行。

重开在清除无效ledger候选后，按真实allocation unit逐项统计workspace根、控制目录、固定合同、规范
PLAN/SOURCE和实际存在的ledger槽，仅为`capacity_bytes - persisted_allocation`申请共享设备容量；下溢、零
剩余和任一长度漂移都失败关闭。成功capability公开实际持有的resident与剩余容量，drop后两类父资源均
归零。自动测试覆盖无旧admission的真实store重开、精确剩余容量、完整resident父预算少1、重新计算后的
执行计划逐字段相同、重新签名的环境漂移和CURRENT basis变化；固定合同还具有跨架构golden并对magic、
版本、保留位、字段区和尾部摘要损坏失败关闭。

## 12. 远端规划实现证据

ADR-0262增加独立`repair_planner.rs`。规划器先固定CURRENT basis与相邻source身份，在任何网络和
文件读取前验证限额并从调用方父预算预留resident能力；Flat、新增及不兼容树仍确定性进入完整替换。
兼容且变化的Merkle文件逐个拉取摘要绑定的完整source sidecar，basis sidecar以受设备治理的固定槽
分页reader打开，分层差异完成后立即释放该source tree。`TreeIndex::open_owned_with_deadline`接管已
有界读取的buffer，避免第二份sidecar尺寸复制，并重新验证长度、摘要、header和全部父节点。

本机持久路径真实socket测试使用65叶代际并只修改第3、61叶：规划产生2个range、比较节点少于65、
payload传输量小于整文件，规划前后目标root逐字节一致；sidecar网络少1和父内存回收也失败关闭。
该证据关闭“远端差异只能全量payload扫描或全文件替换”的缺口，但规划报告仍不是发布证明；执行期
range proof、完整读回、Engine语义验证及journal/CURRENT发布边界保持不变。ADR-0263已增加自动发现到发布的
可恢复Engine/CLI编排；ADR-0264又以真实HTTP执行和36个独立进程exit case关闭range执行恢复矩阵。
物理HDD 30对和双原生认证仍是开放门禁。

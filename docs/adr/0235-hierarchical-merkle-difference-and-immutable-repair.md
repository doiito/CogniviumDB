# ADR-0235：分层Merkle差异定位与不可变修复协议

- 状态：Partial implementation；分层差异内核已实现，远端修复状态机未完成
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

本ADR先实现第1阶段分层差异内核。它关闭现有逐叶`O(N)`稀疏比较缺口，但在generation计划、远端range协议和耐久修复状态机完成前，不得描述为“差异修复已交付”，也不改变默认V1或生产功能开关。

## 7. 第1阶段实现证据

`cognivium-integrity-tree`现提供`TreeDifferenceLimits`、可序列化并自摘要的`TreeDifferenceReport`、普通与动态deadline入口；兼容入口已改为同一分层内核。实现以显式DFS栈从root子节点开始，右子节点先入栈以保证左侧优先输出；相同摘要立即剪枝，差异叶直接合并为严格升序且不相邻的规范范围。任何节点或范围预算耗尽均只返回稳定错误，不返回partial report。

自动测试覆盖65叶奇数树的稀疏差异、相邻范围合并、固定报告摘要、resident/paged逐字段一致、节点与范围精确少1、过期deadline、shape不兼容、相同root零节点读取、序列化往返，以及攻击者重新计算报告摘要后仍拒绝相邻未合并区间。当前证据只关闭本地已认证sidecar之间的差异定位；第2～4阶段仍为开放门禁。

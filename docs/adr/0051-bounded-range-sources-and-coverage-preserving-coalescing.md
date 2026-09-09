# ADR 0051：按键范围限制持久 source 与保留提交覆盖的有界归并

- 状态：Accepted，先设计、再实现与验证
- 日期：2026-09-09
- 关联：ADR-0028/0030/0047/0049/0050、完整需求追踪矩阵

## 目标与实施计划

分区过滤的热缓存负查询收益不能约束冷查询的文件 fan-out。当前仅有全局 Run 数、L0 数和同层 fan-in，多个层的重叠可累积。本次把“每个完整 ResourceID 最多需要探测多少个持久增量 reader”变成已验证读视图的不变量，不改变磁盘比较器、Manifest v4 或全局连续提交覆盖。

依次交付：共通闭区间重叠算法与树首尾定位；独立的纯 source 规划模块；保留全历史的跨层连续窗口归并；发布/冻结/恢复约束；配置与指标；故障、历史、并发、E2E 与持久介质性能验证。过滤命中/零预算开销、局部 checkpoint 和全进程预算仍是必需后续工作，不因本子项完成而消失。

## 不变量与计量定义

1. source 指一个当前 FileReadView 中的非空持久 Delta Run reader，不是行组、过滤页、设备 seek 或历史 generation。对每个 ID，闭区间 `[min_resource_id,max_resource_id]` 覆盖它的 source 数不超过 `range_source_hard_limit`。单个 Base 已有非重叠目录，另最多一个活跃 memtable；二者单独计，不隐藏在持久 delta 指标里。
2. 区间由实际完整验证过的 reader 给出，包含 Delete 和全部历史，不采用当前可见 Put、Bloom negative 或不可信目录提示。稀疏区间中的洞可以保守多计，不能少计。空行但非空时间 coverage 的 Run 不占键范围 source，但仍保留覆盖证明。
3. 默认 soft=4、hard=8，要求 `1 <= soft < hard`。soft 是维护触发目标，hard 是任何新/重开 FileReadView 的上限。旧快照 pin 各自已验证的 view，不随新合并变更；历史保留不会通过丢旧版本“满足”上限。
4. 全局 Run/L0/字节/层级/文件空间限额继续有效。范围限额不是对全局文件数限额的重命名，不同范围可分别具有最多 hard 个来源。
5. 所有文件发布路径最终必须通过 FileReadView 的范围上限校验后才能原子发布 Manifest。普通点查不做全库重叠分析，也不新增每次查询分配。

## 可复用算法与模块

`common::closed_ranges` 提供有数量上限的闭区间峰值扫描：借用键端点，不复制完整 ID；同端点先加入所有 start 再移除 end，故接触边界仍同时计数。长度乘加与非法区间 fail-closed，空间 O(N)、时间 O(N log N)，独立离散点暴力 oracle 验证。返回峰值及借用见证点，见证只用于规划，不写日志或指标。

`persistent-map` 提供无分配 O(log N) 首尾 entry；`DeltaSnapshot::resource_range` 复用它，冻结预检不再为求范围扫描整份 memtable。

`storage-local::source_policy` 是不执行 I/O 的规划层；输入已绑定 reader 的范围、encoded bytes、行数、level 和连续位置，输出明确的窗口及操作类型。执行层负责 lease、stream merge、CRC/摘要、文件同步、空间准入与 Manifest 发布。之后替换评分算法不改事务或 reader API。

## 两种合并操作

保留既有严格同层 compaction：输入同 level、输出下一 level；原公开 API 和其拒绝错误输入的契约不变。新增显式 `coalesce_run_into`：至少两个时间连续 Run，可跨 level，输出 level 为输入最大 level（包括最高层），不伪装成一次层晋升。

两者共用流式归并和全部验证：每对 coverage 必须连续、所有行必须落在合并 coverage 中、按完整 ID/commit 严格排序、重复版本拒绝、输出行数等于输入行数。输出保留所有 Put/Delete/历史/type/schema/payload；覆盖始终为整个连续输入窗口的 first.start 到 last.end，不能只挑两个非相邻热 Run 跳过中间提交。

当峰值超过 soft，规划器在至多 `compaction_fan_in` 个连续输入的窗口中找 bounded coalesce；输入字节和行数受现有限额约束。优先接受降低峰值的窗口；必要的桥接窗口可保持峰值，但必须减少活动文件数，因此每次维护调用最多进行初始文件数减一轮，不会原地无限重试。不得接受提高当前峰值的 pressure coalesce。

窗口评分固定为 `(合并后超过 soft 的剩余峰值, 输入 encoded bytes, 窗口长度, 起点)`，在规划预算内选最小值。已经达到 soft 的候选不因额外降低峰值而获得更高优先级；同等偿债效果优先少读写的连续窗口，避免每次都重写越来越大的最老前缀。字节评分仍是估计，不承诺压缩后的输出恒等于输入和；实际输出与维护耗时必须计量。

普通同层合并也必须预估输出区间 hull 后的峰值不超过 hard。区间 hull 可能填补输入之间的洞，使其他范围 fan-out 上升，不能假定“文件减少就一定降低重叠”。选择与最终实际 reader 校验均保留这一防线。

每次规划最多评估 `max_compaction_plan_candidates` 个窗口，默认 256。达到规划预算而未找到安全窗口返回可重试背压，不通过无界扫描寻找更好的分数；字节/行数/level/空间阻止合并时不放宽硬上限。

## 冻结与事务行为

冻结前用当前 Run 范围及待冻结 memtable 的完整范围预测峰值。若将超过 hard，先对已提交文件执行已有受锁保护的有界维护，再重新捕获并预检；仍超限则在创建输出文件和替换 Manifest 之前返回 `STORAGE_BACKPRESSURE`。不能将一个超限 view 先发布，再指望后续合并修复。

正常成功冻结后，按 soft 触发维护。WAL 后的可选维护失败仍不撤销已确认提交，数据留在受硬预算约束的 memtable；后续候选达到内存上限时，ADR-0047 的 WAL 前准入/维护/重试负责返回背压。持久增量 hard 不计入这个唯一 memtable source，所以读上界必须明确表述为 hard 个持久增量 + 至多一个 Base + 一个 memtable，而不是“所有 I/O 最多 hard 次”。

失败原子性的边界：冻结自身不得发布超限输出或移除 memtable；此前为已提交文件执行的成功归并可以独立推进 Manifest generation。不能要求一次含合法前缀维护的失败冻结把已经成功发布的维护倒退。无法合并、没有前缀维护时，失败冻结的 Manifest 和文件集合应逐字节保持不变。

合并不能因源较少就保证写入永不受限：单个大 Run、空间/bytes 上限、长期 reader pin 和不可合并的稀疏区间都可能需要 checkpoint 或容量调整。必须保留明确错误和债务指标，不自动全库 checkpoint 来掩盖写放大。

## 恢复与运维

已有库可能超过新增默认 hard。默认打开应明确拒绝该配置下的超限 view，不把数据判成损坏，也不删除或隐式重写旧文件。运维可显式提高 source soft/hard 以执行 verify、备份和离线 checkpoint，再恢复目标限额；这些命令都必须接收相同 source 配置，不能出现服务可开而备份工具无法设置相同上限。

启动先验证文件与范围上限，之后才允许 orphan 协调产生可恢复的文件移动。Manifest、WAL 和 Run 格式不迁移；全局 `durable_delta_watermark` 的含义不变。局部 checkpoint 的范围×提交覆盖账本另行设计，绝不使用本范围峰值作为 WAL 截断证明。

配置/指标公开 soft、hard、当前峰值、非空 Run 数、pressure coalesce 次数、规划候选数及规划预算拒绝；不包含见证 ID。收紧配置、长快照和背压的恢复步骤写入运维手册。

为使资源受限部署和真实 HTTP 背压可复现，CLI 同时暴露已有 `freeze_rows`、`memtable_hard_rows`、`max_batch_rows`、`max_compaction_bytes` 配置；仍统一走 `LocalStorageConfig::validate`，不是绕过校验的测试故障开关。

## 验证与验收

### 原生 CI 工具失效保护（2026-09-10 补充设计）

首次远端 ARM64 作业已通过编译、单测和 production build，但 E2E 暴露 runner 缺失 `rg`；原静态门禁的 `if rg ...` 还会把命令缺失/扫描错误当成无匹配，历史绿色不能证明该扫描实际执行。先统一设计共通 gate helper，再修复脚本：开始时校验必需工具；扫描 exit=0 表示违规、exit=1 才是干净，其他错误全部阻断并给出原因。源码枚举也须同步检查退出码，不能藏在忽略错误的 process substitution 里。

原生 quality runner 显式安装扫描依赖；E2E 的 WAL 文件清单用已有系统 `find`，不引入额外扫描依赖。新增独立脚本回归：无匹配、发现违规、I/O 错误、命令不可用，以及缺失依赖，检查架构/文档脚本不能在失败时打印 PASS。该回归与真实扫描都进入本地 verify 和双架构 CI，不用 mock 代替真实门禁。数据库格式、运行路径和本轮性能代码不受此 harness 修复影响。

依赖准备只请求 runner 发行版中所需的扫描包，不无条件刷新无关预装软件源；保留 APT 的签名/包哈希校验，所需依赖不可获取仍失败，不采用忽略错误、允许不受信包或跳过扫描的降级。该约束源于首次准备步骤被无关软件源的索引哈希错误阻断。

- 闭区间：空/单点/相接/重复/嵌套/稀疏/Unicode；随机端点对每个离散点暴力计数；非法顺序、数量与整数溢出拒绝。
- 合并：同层 API 仍严格；跨层/最高层/空 Run 桥接、coverage gap/倒序/重复、Delete/重建/type/schema 与全历史 oracle；编码 Raw/adaptive、过滤 Off/On，公开答案不变。
- 上限：多层重叠超过 L0 数限制的反例；大量不相交范围不按全局文件数误拒；任何候选 hull 不得发布超限 view；freeze 失败不写新文件/Manifest、不丢已提交 memtable；达到候选内存限额时 WAL/head/幂等不变，checkpoint 后恢复。
- 生命周期：旧 view、并发读者、合并/checkpoint/重开、备份和拒绝收紧配置，不误回收仍被引用文件；不同命令的同一配置可互操作。
- 性能：同确定性数据分别采用旧高 source 诊断配置与新范围限制，计全部维护/输出/读取成本；多层热键和稀疏分布、受限字节/规划预算、Raw/adaptive、30 样本点查及维护统计。历史 16 Run 诊断基准显式提高 soft/hard，不偷偷改变旧基准含义。
- 全量 fmt/clippy/test/production/六组 E2E、3000 行/安全/依赖方向、原生 x64/ARM64 与双向备份保持阻断。虚拟工作盘只能证明文件行为；真实 HDD、超缓存和长期债务仍未认证。

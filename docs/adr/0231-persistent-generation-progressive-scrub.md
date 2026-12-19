# ADR-0231：受治理的持久Generation渐进Scrub

- 状态：Accepted；核心实现完成，生产认证门禁开放
- 日期：2026-09-17
- 关联：ADR-0047、0175、0223、0224、0225、0227、0228、0229、0230、0232

## 1. 问题与边界

Generation V2已经能在一次payload顺序读取中同时产生完整文件摘要和Merkle sidecar，也能对任意范围执行认证读取。但是最终候选激活、显式管理verify及当前后台完整校验仍会一次遍历全部payload。大容量HDD若以固定周期重复该动作，会制造长顺序读、污染页缓存并干扰前台尾延迟。

本决策增加崩溃可恢复的渐进scrub：每轮只认证有界连续叶，持久游标在多轮和进程重启后继续，最终覆盖当前generation的全部成员。它不改变以下边界：

- 首次发布读回、CURRENT候选激活和显式管理full verify仍执行一次完整内容证明；
- Merkle root只能认证本轮实际读取的叶，未读取范围不能声明健康；
- 数据库页、WAL、索引结构和领域不变量仍由`Database::verify`证明；
- 回收继续使用Manifest与namespace证明，不因scrub读取待删payload；
- V1或V2 Flat大文件没有叶索引，只能按完整文件作为最小工作单元。

## 2. 模块边界

实现按三层拆分：

```text
integrity-tree::ProgressiveRangeProof
  精确叶区间认证、checked字节范围、coverage链输入

replication-local::generation_store::scrub
  GenerationScrubSession、持久cursor、sidecar resident生命周期
  namespace/身份证明、共享数据库lease、原子cursor发布

engine::replication::scrub
  配置、父资源child、活动generation绑定、批次调度与观测回执
```

通用树crate不知道目录、CURRENT、设备容量或调度策略；本地generation层不知道Engine路由和服务刷新；Engine不复刻sidecar格式、路径、叶算法或cursor wire。新增文件保持低于3,000行，cursor codec、session执行、Engine编排和测试分别拆分。

## 3. 证明等级

新增类型化`ProgressiveRangeProof`，至少绑定：

- 算法与配置摘要；
- root digest和sidecar digest；
- payload长度与leaf总量；
- 本批`first_leaf..end_leaf`；
- 本批实际读取的payload offset/bytes；
- 本批coverage event digest。

每个叶仍与已完整验证并绑定Manifest root的sidecar叶节点比较。本批成功只证明该连续范围。cursor从0严格推进到leaf count且每次转换在payload认证成功后持久化，才能产生`ProgressiveFileCoverageProof`；所有generation成员完成后产生`ProgressiveGenerationCoverageProof`。

渐进覆盖证明与`FullPayloadProof`保持不同Rust类型和JSON字段。后者在一次调用中重算完整文件BLAKE3；渐进证明跨批次不序列化依赖具体库内部布局的Hasher状态，因此不能伪称重算了Manifest的完整文件摘要。Manifest同时绑定树root和首次构建的完整文件摘要，管理full verify仍可独立重算该摘要。

## 4. 持久Cursor格式

受管根新增可选真实目录`maintenance/scrub/`。不可变generation目录仍不允许任何cursor或可写状态。根验证只识别固定`maintenance`目录；目录内只允许：

```text
SCRUB-CURSOR.json
SCRUB-CURSOR.next
```

cursor v1使用严格未知字段拒绝的有界JSON，字段至少包含：

- format version和单调revision；
- generation name、generation digest和receiver state digest；
- 当前Manifest file ordinal、相对路径和文件摘要；
- Flat或Merkle模式；Merkle时绑定算法key、配置摘要、root与sidecar摘要；
- next leaf、已认证payload bytes、已完成文件数；
- 本周期累计payload/sidecar读取量与批次数；
- 顺序coverage accumulator；
- 周期开始时间、最近进度时间和上次完整周期回执；
- cursor canonical digest。

cursor只表达已完成的连续前缀，不使用稀疏bitmap。转换必须满足同generation、同file、同root、`next_leaf`精确连续和计数守恒。随机损坏、截断、回退revision、字段重写或未知成员失败关闭；generation、Manifest、文件模式或sidecar身份改变时，只有在重新证明当前Manifest后才能显式归零开始新周期，不能跨root续用。

cursor不是签名，不能抵抗有权限重写cursor和Manifest的攻击者。跨主机真实性仍由部署身份、TLS和外部签名承担。

## 5. 原子持久化与崩溃恢复

每批状态机为：

1. 取得cursor控制内存和本次tree/leaf父内存准入；
2. 完成generation namespace、Manifest及数据库共享lease证明；
3. 对连续叶或一个完整Flat文件执行受治理读取；
4. 复核文件身份、长度、CURRENT/活动代绑定和deadline；
5. 生成checked successor cursor；
6. 预留allocation-unit容量，create-new写`SCRUB-CURSOR.next`；
7. 文件sync、原子replace、目录sync；
8. 返回批次回执。

失败发生在第6步前不改变耐久cursor；第6步后重开删除或验证`.next`，只接受旧cursor或完整新cursor。已验证但尚未持久化的叶允许重读，未验证叶绝不允许因重试跳过。cursor发布的Error、panic/unwind和真实进程Exit均需要逐边界矩阵。

发布故障注入SPI固定为六个顺序边界：`CursorNextCreated`、`CursorNextWritten`、`CursorNextSynced`、`BeforeCursorReplace`、`CursorReplaced`、`CursorDirectorySynced`。前四个边界失败时，恢复必须删除私有`.next`并继续使用旧revision；后两个边界失败时，命名cursor已经完整替换，恢复必须接受新revision。每个边界分别执行返回Error、panic/unwind和独立子进程`Exit=86`，重开后还必须成功发布再下一个revision。该SPI只存在于测试或显式fault-injection构建，不进入生产配置、wire格式或热路径动态分派。

`maintenance`目录在旧受管根中可缺失。首次显式启用scrub时，在容量准入后创建并同步；普通open、install、serve和reclamation不会仅因目录缺失修改旧根。未知、symlink或特殊maintenance成员失败关闭，但不得影响不可变CURRENT读取；服务将scrub健康与查询ready分别报告。

## 6. Session与I/O性能

`GenerationScrubSession`绑定一个活动generation并持有：

- generation Manifest和数据库共享lease，防止CURRENT切换后被回收；
- 注入的算法注册表与父级内存reservation；
- 当前Merkle文件的有界分页`TreeIndex`；
- 打开的payload句柄及打开前后设备/inode/长度/mtime/ctime身份；
- 已验证cursor和本周期计数器。

同一文件首次打开仍顺序读取并验证完整sidecar及全树结构，随后多个批次复用[ADR-0233](0233-paged-integrity-tree-reader.md)的固定槽节点页缓存，不把完整sidecar常驻内存。session切换文件时先释放旧tree内存再准入新tree；进程重启只重新打开当前文件一次。每批把新的动态deadline传给分页seek/read，不能复用已经过期的首次deadline；全部操作进入metadata/data账本。

批次同时受以下硬上限约束：payload bytes、leaf count、文件数、sidecar open bytes、父内存、I/O governor等待、deadline和cursor control bytes。计划及全部内存准入发生在payload读取前；sidecar与payload的每个受治理分块读取或seek前都检查同一个单调deadline，并在打开、metadata与CPU验证边界后复核。同步内核调用一旦进入不能由该协作式deadline中断，因此底层单次请求还必须受device request bytes上限约束。若剩余预算不足一个Merkle叶，零payload I/O返回稳定backpressure；Flat文件大于批次bytes上限时明确返回`REPLICA_SCRUB_FLAT_UNIT_TOO_LARGE`，不越界也不假装有进展。

## 7. 并发、切换与回收

只有持有受管根独占service lease的在线服务或离线管理进程可以推进cursor，因此同一根没有两个scrub writer。installer使用独立publication lease，可在scrub期间发布新CURRENT：

- 已建立session继续受数据库共享lease保护，但Engine在下一批前比较活动generation；
- 服务refresh成功后取消旧session，并为新活动代读取或重置cursor；
- reclamation取得旧数据库独占lease失败时记录lease skip，绝不删除活跃scrub对象；
- cursor属于maintenance状态，不进入generation parent链、clone、backup seed或generation digest。

Engine不得把“耐久CURRENT已变化”直接当作取消依据；只有服务活动路由完成切换后才更换scrub目标，避免跳过仍被服务使用的generation。

## 8. Engine配置与观测

新增独立`ReplicationScrubConfig`：

- `enabled`默认false；
- `control_memory_hard_bytes`和`maximum_tree_memory_bytes`必须能从进程父资源创建child；
- `maximum_payload_bytes_per_batch`和`maximum_leaves_per_batch`非零；V1批次回执只表达一个文件单元，因此`maximum_files_per_batch`必须精确为1，未来只有在引入受内存治理的多单元回执后才能放宽；
- sidecar页为4 KiB～1 MiB二次幂、cache槽为2～64，二者与header/leaf/session一起计入`maximum_tree_memory_bytes`；
- `batch_deadline_millis`、`interval_millis`和失败退避有明确上下限；
- `maximum_control_bytes`和cursor容量reserve非零且checked。

启用条件不由文件大小或本机能力自动改变。服务健康输出区分query ready与scrub healthy；scrub失败不静默降级为“已验证”，也不自动下线已通过激活full proof的查询代，除非检测到当前payload或sidecar真实损坏，此时服务ready必须失败并发出稳定错误。

批次回执至少报告generation、文件ordinal/path、模式、leaf范围、payload/sidecar逻辑与backend读取、seek、wall/CPU、内存peak、cursor revision及是否完成文件/周期。指标使用有界标签，不把路径或digest作为无界时序标签。

## 9. 验收与性能门禁

正确性测试至少覆盖：

1. 空文件、单叶、边界叶、奇数叶及跨批连续覆盖；
2. cursor每个字段、摘要、revision、路径、root和计数篡改；
3. payload/sidecar在未读、当前批、已读前缀和最终批发生同长度损坏；
4. generation切换、服务refresh、旧查询lease与reclamation竞争；
5. 内存、payload bytes、leaf、文件、control、容量及deadline精确少1；
6. cursor发布每个Error、unwind和独立进程Exit边界；
7. V1、Flat V2、Merkle V2及混合文件；
8. 扩展算法、算法缺失和跨架构固定fixture；
9. 完成周期只在每个成员连续覆盖后出现，显式full verify仍独立发现任何遗漏。

性能测试只在`${PERSISTENT_DIR}`持久文件系统做功能与production-profile账本验证；物理HDD认证必须使用独占设备、冷/暖交替至少30对。比较一次性full scrub、保持session的渐进scrub和故意每批重开sidecar三臂，报告payload/sidecar logical、backend与leaf-device bytes、seek、wall、线程CPU、P50/P95/P99、前台查询尾延迟、内存峰值和cursor写放大。

daemon进程E2E必须使用真实`cogniviumd`、HTTP readiness和持久测试目录：以受支持的64 KiB最小叶和单叶批次先观察V2 Merkle cursor跨多个批次推进，强制结束并重启服务后要求revision继续；再预发布一个已完整验证但尚未被活动路由切换的新CURRENT，破坏旧活动代尚未覆盖的Merkle payload，要求scrub把readiness降为503；最后由正常refresh切换新代、恢复200，并在后续批次把cursor绑定到新generation digest。测试不得以内存内调度器调用、伪造ready变量或`/tmp`目录替代该进程证据。

物理HDD与原生x86-64/ARM64门禁通过前，`enabled`保持false；本决策不授权SIMD、Direct I/O、`io_uring`或sidecar压缩。

## 10. 不采用

- 仅保存“上次成功时间”而没有generation/root/next-leaf绑定；
- 把跨批覆盖命名为一次性`FullPayloadProof`；
- 每批重新读取整个sidecar；
- 将cursor写入不可变generation或纳入generation digest；
- cursor先推进再读取payload；
- 用mtime、页缓存命中或已保存root替代实际叶读取；
- Flat大文件越过批次硬上限；
- CURRENT变化时在服务活动路由切换前丢弃旧代lease；
- 在`/tmp`、tmpfs、单次warm-cache或虚拟盘结果上开启默认策略。

## 11. 当前实现证据

本地generation层已经实现严格连续的叶区间证明、绑定generation/Manifest/tree身份的摘要游标、`next`文件原子替换、数据库共享lease、同一文件跨批驻留的分页sidecar索引与payload句柄，以及受治理的payload/metadata计数。页大小和槽数经严格配置并纳入独立tree父资源准入；完整sidecar只在首次打开认证，后续相邻叶可命中固定页缓存。Engine层实现默认关闭的显式配置、独立control/tree父资源child、活动代读栅栏、健康快照及有界批次；daemon按成功间隔或失败退避调度，内容损坏会拉低查询readiness，而普通资源退避不会误下线。覆盖测试证明进程内多批推进、重开续扫、未来叶损坏不推进耐久游标、Flat/sidecar工作单元超限零payload读取拒绝、cursor篡改失败关闭，以及refresh后旧scrub lease阻止回收、下一批重绑定新代后才允许删除。

cursor发布六个耐久边界的Error、panic/unwind和独立进程Exit矩阵已经自动验证，恢复只接受旧revision或完整新revision，并能继续推进。真实daemon E2E也已证明强杀重启续扫、旧活动代损坏关闭readiness、已完整验证的新CURRENT经正常refresh恢复服务，以及cursor随后重绑定新代。它仍不等于生产门禁已经放行：双原生架构互换及物理HDD至少30对性能与前台尾延迟证据仍是启用前硬门禁；在这些证据完成前默认策略保持关闭。

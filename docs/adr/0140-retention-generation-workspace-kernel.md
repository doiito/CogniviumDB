# ADR-0140：四表保留Generation的Workspace构建内核

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0107、0114～0122、0134～0139

## 问题

单表data/tree格式、locator scratch和范围读取已经存在，但尚无生产编排把schedule、chunk、evidence、claim
四张已排序表写成同一个八文件generation。若直接在Provider里串接这些组件，容易出现以下错误：

- 把测试用有序`Vec`误当成权威`IndexDelta`的external sort实现；
- 容量计划只计算最终文件，遗漏构建中scratch与已写final的共存峰值；
- data成功而tree失败时留下可见半代际，或scratch直到最后才删除导致不必要的HDD占用；
- 只依赖codec session计费，遗漏页records、变长键、tree pending node等格式层分配；
- 用emitter内部复核冒充最终文件readback和跨表`FullArtifact`。

## 决策

### 1. 两层构建边界

构建明确拆成两层：

1. `RetentionSortedGenerationBuilder`只接受四个可重开、规范有序的`RetentionRecordSource`，负责本ADR定义的
   workspace内核；它不能声明已经消费或排序通用`IndexDeltaSource`；
2. 后续`RetentionExternalBuilder`把权威commit批次投影为四类operation，经共通external sort选择snapshot winner，
   生成四个有序scratch source后再调用内核。

这样可独立验证八文件的容量、内存和生命周期，同时保持“完整external build仍未完成”的事实。生产Provider只有第二层
接通并完成source receipt后才能发布；第一层是可复用构建组件，不单独注册为IndexProvider。

### 2. 冻结Generation计划

`RetentionGenerationBuildConfig`包含唯一generation、base/delta watermark、四张表各自的`DataConfig`、
`TreeConfig`、`LocatorScratchConfig`及统一文件名。验证要求：

- 四表种类恰好各一次，generation/base/delta完全一致；
- 固定最终文件名只能是`schedule|chunk|evidence|claim`加`.data|.tree`，不接受调用方路径；
- 每表data/tree/scratch上限、codec、node/page形状均先各自验证；
- `base_seq <= delta_seq`，完整base构建要求二者相等；带delta的影子构建由后续runtime显式声明，不能隐式混用。

计划在任何record source open前以checked arithmetic计算：

~~~text
maximum_final_bytes = Σ(data.maximum_file_bytes + tree.maximum_file_bytes)
maximum_scratch_bytes = max(each locator scratch worst-case bytes)
maximum_workspace_bytes = maximum_final_bytes + maximum_scratch_bytes
maximum_scratch_entries = 1
final_file_count = 8
~~~

每次只允许一个locator scratch存活；前一表scratch删除成功后才开始下一表。尽管实际final逐表增长，容量计划采用
“全部final + 最大scratch”保守峰值，避免顺序变化使准入不足。allocation-unit和namespace metadata继续由共通
ArtifactStore在创建staging及消费source前加入。

### 3. 单表状态机

每张表严格按schedule、chunk、evidence、claim次序执行：

1. 在父内存准入后运行`plan_data`，得到冻结`DataPlan`；
2. 以相同source、config和plan写一个locator scratch；workspace返回的实际bytes不得超过scratch plan；
3. 从workspace重开scratch，构造`LocatorScratchSource`并完整执行`plan_tree`；所有成功pass必须读到footer；
4. 用冻结DataPlan顺序写`<table>.data`，核对workspace实际bytes等于DataPlan file bytes；
5. 用scratch source和冻结TreePlan顺序写`<table>.tree`，核对实际bytes等于TreePlan file bytes；
6. 立即删除scratch并确认删除成功，随后才进入下一表。

任一source drift、writer、scratch reopen、tree pass、final write或remove错误使整个build失败。共通外部发布的staging owner
负责回收已写final和未显式删除的scratch；内核不能把半代际返回为成功。成功返回必须证明8次final write、4次scratch
write/remove且当前scratch为零。

### 4. 父内存合同

格式层现有Vec分配必须被显式阶段reservation覆盖，不能仅凭算法“通常较小”推断。每表计划计算：

- data页：最大decoded、encoded、record目录、单条最大key/value和Vec元素开销；
- tree：三个最大node bytes、两个pending entry目录、完整键容量、每level summary；
- scratch writer：已由`LocatorScratchEmitter`预留block；scratch reader：已预留block加跨块末键；
- root pin和后续readback不与构建阶段重复计算，分别归Provider retained/open reservation。

`RetentionBuildResources`接收一个构建child `SharedMemoryBudget`以及从同一父账户创建的PageCodecRuntime。内核为未由
组件直接持token的data/tree分配取得stage reservation；scratch和codec继续持各自token，因此不重复计费。计划的
peak是同一时刻所有token之和的最大值，不是各阶段简单相加。无法证明codec runtime共享父账户时拒绝进入生产Provider。

### 5. Receipt与验证深度

内核返回`RetentionGenerationBuildReceipt`：每表record/page/node/leaf、data/tree/scratch实际bytes、scratch replay
read calls/bytes、codec，以及generation合计和BLAKE3 run-chain digest。digest按固定表序绑定每表DataPlan、TreePlan、
workspace返回的完整文件摘要和scratch摘要，不能只绑定计数。

内核成功只声明`EmittedStructural`：emitter、scratch完整重放和workspace长度已验证。它不得填写Provider
`FullArtifact`。在最终staging中重开八文件、核对Manifest摘要、执行四个文件对scrub及跨表关系证明后，才可把
`IndexVerificationReport.checked_files`记为8并进入ready/CAS。

当前`ArtifactBuildWorkspace`不暴露final readback；后续集成必须以兼容追加的verified-final SPI或发布前回调补齐，
不能把缺口藏在虚假的verification receipt里。

### 6. HDD和高级后端

单表顺序为scratch write→scratch多遍read→data write→tree write→scratch delete。性能报告必须分别记录四类流量、
fsync/readback、workspace实际峰值及块设备扇区，不能只报告最终八文件bytes。表序固定以保证复现；如果并行表构建，
必须另做HDD seek/queue-depth和容量峰值A/B，默认不并行。

CRC调用共通自检kernel，codec调用版本化runtime，I/O经workspace的`ArtifactByteSource/Emitter`。SIMD、压缩、
Direct I/O和`io_uring`仍由x86-64/ARM64物理HDD证据选择，构建内核不包含平台分支。

## 模块拆分

- `build/generation_plan.rs`：四表identity、容量和内存计划；
- `build/table_kernel.rs`：单表六步状态机与receipt；
- `build/generation_kernel.rs`：固定表序、八文件合计和run-chain digest；
- `build/workspace_tracker.rs`：scratch/final ownership与实际峰值复核；
- 后续`build/external/`：权威投影、外排winner选择和`ExternalIndexBuilder`适配。

每个生产文件目标500～1,500行，3,000行为硬上限。

## 验收

1. 空表、四表混合、多页/多leaf、Raw/LZ4在内存workspace产生八个规范文件，逐表range query与oracle一致；
2. scratch source生成的每个tree与内存locator oracle逐字节相同，成功后scratch计数和bytes为零；
3. generation/table/config/file名任一错配在source open前拒绝；全部加法、乘法、usize/u64转换溢出失败关闭；
4. 每个data plan、scratch write/open/read、data/tree final write和scratch remove故障点均无成功output，staging owner可回收；
5. 父内存从0到精确peak逐字节边界测试，首次不足在对应source/I/O前拒绝，成功/error/unwind后归零；
6. workspace实际scratch/final/共存峰值不超过冻结计划，八文件名唯一且没有scratch进入Manifest；
7. 最终readback和四表`FullArtifact`未执行前，verification深度绝不高报；
8. 原生x86-64/ARM64生成逐字节相同八文件；持久物理HDD记录cold/warm、1/4/16并发、CPU、RSS、P50/P95/P99、
   source/backend/governor和块设备实际I/O。

## 不采用

- 不把已排序测试source冒充完整external sort；
- 不让四个locator scratch同时存活；
- 不用final上限与scratch上限的较大值代替二者共存和；
- 不在缺少final readback时报告完整验证；
- 不因SSD/tmpfs或warm cache结果启用面向HDD的并行、压缩或异步后端。

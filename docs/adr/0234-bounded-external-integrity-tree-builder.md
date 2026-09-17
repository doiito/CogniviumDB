# ADR-0234：有界外排完整性树构建器

- 状态：Implemented；物理HDD与双原生性能认证开放
- 日期：2026-09-18
- 关联：ADR-0227、ADR-0229、ADR-0233

## 1. 问题

当前通用完整性树builder只顺序读取payload一次，但把全部叶和父节点摘要保存在一个`Vec`中，直到root产生后才写sidecar。其常驻内存包含完整sidecar，随payload规模线性增长；超过内存上限的树只能在读取payload前拒绝。这不满足ADR-0227已经冻结的超大树有界构建要求，也使分页reader只能解决读路径而不能解决写路径。

直接在同一个文件中交替读取子层和追加父层会把逻辑顺序算法变成HDD上的反复长距离寻道。先写占位header再就地回填还会改变当前只接受最终规范字节流的provider合同，并使中途文件容易被误认为可发布sidecar。因此本决策采用逐层私有scratch，而不是逐节点seek或未认证的原地发布。

## 2. 决策

### 2.1 模块边界

`cognivium-integrity-tree`增加：

- `TreeExternalBuildPlan`：冻结格式shape、算法session、常驻内存和每层scratch字节；
- `TreeBuildWorkspace`：provider-neutral、按层顺序写/变换/读/删除的workspace SPI；
- `build_tree_external`：只依赖`Read`、`Write`、算法注册表和workspace，不依赖路径或具体文件系统；
- 独立`builder_external.rs`，resident builder保持兼容且不继续膨胀。

generation store提供本地受治理workspace实现，负责私有名称、`NOFOLLOW`常规文件打开、设备I/O记账、精确长度、清理和发布前namespace收敛。通用内核不创建路径，也不持有隐藏的内存或容量账户。

### 2.2 资源计划

外排plan在创建workspace或读取payload前完成全部checked计算：

```text
node_bytes              = node_count × 32
level_scratch_bytes[i]  = level_count[i] × 32
scratch_peak_bytes      = sum(level_scratch_bytes)
resident_bytes          = leaf_bytes
                        + external_read_buffer
                        + external_write_buffer
                        + header_bytes
                        + algorithm_session_bytes
                        + structural_overhead
```

固定读写缓冲均为64 KiB，并且计入父内存预算。`scratch_peak_bytes`只描述逻辑字节；generation容量准入按每一层分别向文件系统allocation unit取整，再取串行文件构建中的最大scratch峰值：

```text
sum(round_up(final_sidecar_i, allocation_unit))
+ max_i(sum(round_up(level_i_j, allocation_unit)))
+ integrity_directory_allocation
+ round_up(maximum_manifest_growth, allocation_unit)
+ publication_margin
```

少1字节的父内存或设备容量都必须在`integrity/`创建和payload I/O前失败。文件严格串行构建，不能把最大单文件scratch误算成全部文件scratch之和，也不能只按逻辑字节忽略每层文件的allocation rounding。

### 2.3 顺序构建状态机

对一个Merkle文件执行：

1. 取得build-wide父内存reservation和涵盖最终sidecar、scratch及Manifest的容量permit；
2. 创建私有完整性目录和最终sidecar create-new目标；
3. 单次顺序读取payload，同时更新完整文件BLAKE3，把叶摘要批量顺序写入level 0 scratch；
4. 对每一父层，顺序读取完整子层并顺序写入新的父层scratch；奇数末节点仍使用规范一元父节点规则；
5. 从最后一层读取唯一root，生成与resident builder相同的最终header；
6. 向最终sidecar顺序写header，再按层序顺序复制全部scratch，同时计算sidecar BLAKE3；
7. flush并删除全部scratch；store随后sync最终sidecar、执行分页重开结构证明和完整payload发布证明；
8. 只有全部文件成功才冻结build receipt和Manifest capability。

每层变换只允许顺序输入与顺序输出，不执行逐节点随机seek。payload仍只读取一次；scratch额外I/O约为节点数据的两次写入和两次读取，节点数据相对大leaf payload很小，但是否默认启用仍由物理HDD门禁裁决。

### 2.4 格式与架构确定性

external与resident builder必须逐字节产生同一个format v1 sidecar、root、文件摘要和sidecar摘要。摘要编码、层顺序、奇数节点规则、header CRC及算法SPI均不变化。固定golden必须在x86-64和ARM64原生环境一致；交叉编译不能代替原生执行证据。

扩展算法仍通过`algorithm_id + version + canonical_config`精确解析。算法声明的session memory进入两种plan；未知、重复或配置不匹配都在payload I/O前失败，禁止回退内置算法或Flat模式。

### 2.5 故障、恢复与清理

scratch始终位于未发布generation的私有`integrity/`目录，名称不属于最终namespace。任何Error、panic或进程退出都不能产生receipt；当前进程尽力删除scratch，重开reconcile只在证明目录仍为私有staging后删除整个未发布目录。成功返回前workspace必须为空，发布namespace校验继续拒绝未知文件、符号链接和特殊文件。

scratch短写、短读、额外字节、缺层、重复层、删除失败、算法错误、payload增长/截断和最终writer失败均失败关闭。清理错误不得覆盖首个稳定错误，但必须阻止成功receipt。

## 3. 验证门禁

自动门禁至少覆盖：

1. 空、单叶、奇数叶、多层和大于resident上限的树；
2. external/resident sidecar、descriptor和所有digest逐字节相同；
3. external内存精确值、少1字节零workspace/零payload I/O拒绝；
4. 每层scratch精确字节、峰值、文件数及容量allocation rounding；
5. payload只顺序读取一次，层变换没有seek接口且只顺序读写；
6. source、scratch和最终writer的短读、短写、`Interrupted`和尾部额外字节；
7. 每个scratch边界的Error、panic和独立进程exit恢复；
8. 构建后的分页重开、完整payload proof、Manifest发布、备份恢复和晋升E2E；
9. workspace/all-targets/all-features测试、strict Clippy、production build和架构门禁。

物理生产门禁继续要求真实HDD上的1/4/16 MiB leaf候选、warm/cold、前台query/checkpoint干扰、至少30个平衡配对样本，并报告payload/scratch/final的backend与leaf-device字节、寻道、CPU、P95/P99和写放大。SIMD、sidecar压缩、Direct I/O与`io_uring`不随本实现自动启用，必须分别证明净收益。

## 4. 非目标与后续

- Merkle root不替代数据库语义verify或最终介质scrub；
- 本决策不实现跨副本差异修复状态机；
- 不把本地持久盘、tmpfs、模拟架构或交叉编译结果记为物理HDD/原生ARM64认证；
- resident builder继续作为小树兼容路径和逐字节oracle，但generation生产构建统一使用external计划，避免规模相关的行为切换。

## 5. 实现结果

通用crate已交付`TreeExternalBuildPlan`、无seek的`TreeBuildWorkspace`和独立`builder_external`模块。计划精确公开常驻量、逐层scratch字节、峰值和文件数；所有leaf、父层及最终复制使用显式可失败分配的固定缓冲。resident API保持兼容并作为格式oracle。

generation store现为每个Merkle成员创建受设备governor计量的私有层workspace，构建前同时冻结external build与默认paged readback峰值；build-wide父reservation取两者最大值。容量permit包含全部最终sidecar、最大单文件各层allocation rounding、目录和Manifest。构建回执与Engine摘要公开`maximum_scratch_bytes`，成功返回时scratch namespace为空；发布和服务的完整proof也统一使用分页reader，不会因树超过resident上限重新失败。

自动测试证明external/resident在六种树形上的sidecar与全部digest逐字节相同，2 GiB shape下external常驻量严格更小且少1字节拒绝，payload/scratch/final三层短I/O与Interrupted可恢复，尾随scratch失败关闭。generation既有阈值、扩展算法、容量、内存、capability和发布测试通过；新增scratch落盘故障点进入八个构建边界的Error、panic和真实子进程Exit矩阵。物理HDD 30对及原生x86-64/ARM64证据未在当前环境取得，因此默认V1和性能功能开关不变。

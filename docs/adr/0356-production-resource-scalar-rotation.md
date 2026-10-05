# ADR 0356：Production Complete Resource Scalar轮转

- 状态：Accepted；software slice implemented
- 日期：2026-10-05
- 关联：ADR-0023～0025、0031、0081、0088、0350、0352～0355

## 背景

Production Complete第五个索引槽是`resource-current`，provider为`builtin.scalar`。现有Scalar Provider已经通过统一
`IndexProvider` SPI提供tenant隔离的Exact、字符串/数值Range、Prefix和Temporal能力，使用增广区间树与有序posting，并在每次
Resource提交后同步追平。它是可从权威存储重建的受治理驻留索引，不发布持久artifact；数据库重开和备份恢复时依据active catalog
generation从权威Resource快照重建。

轮转注册表目前仍把该槽配置为通用`Empty`并拒绝`Resource` oracle，因此第20窗口会在任何写入前失败关闭。仅让生命周期提交成功
也不足以证明生产路径：artifact不存在是本provider的正确合同，而不是可以跳过校验的理由；`search_resources`只返回对象，不能证明
Planner和Executor实际选择了哪一个物理算子。第五槽必须同时证明代际、watermark、四种查询能力、权威结果复核和重启重建。

## 决策

### 1. 显式固定语义的Scalar配置profile

注册表把第五槽从通用`Empty`改为独立`ScalarV1` profile。其规范JSON仍精确为`{}`：当前Scalar算法没有可调参数，Exact/Range/
Prefix/Temporal能力、排序、资源预算与内存shape由provider版本和`IndexProvider`合同固定。显式profile用于区分“有意选择无参数的
Scalar V1”与“尚未设计配置”。未来若增加bitmap、磁盘B-tree、分区或压缩参数，必须新增provider/profile版本，不能向`{}`静默
塞入未验证默认值。

registry测试必须证明该profile只用于`builtin.scalar`、配置为规范空对象，且slot顺序、logical ID、artifact策略保持稳定。Engine仍以
provider config digest和descriptor format 1.0绑定代际。

### 2. 确定性的Resource查询字段

Production业务Resource除既有`soak_identity`与`knowledge_claim_id`外，新增四个由不可变mutation直接推导的typed attribute：

- `soak_window`：`source_sequence`的JSON unsigned number；
- `soak_ordinal`：窗口内ordinal的JSON unsigned number；
- `soak_commit_seq`：该Resource mutation的计划提交序位；它在全库唯一，用于不依赖tenant/window比例的单行数值Range证明；
- `valid_from = source_sequence`、`valid_to = source_sequence + 1`：形成计划驱动的半开窗口区间，使Temporal路径具有真实选择性；
  `u64`到`i64`及加法都必须checked，越界在写入前失败关闭。

这些字段参与原请求和同key重放，不增加提交数，也不从当前时钟或进程状态取值。Resource读回继续逐字段等于请求，从而证明新增shape
已经耐久提交。数值超出JSON精确表示不影响Provider的十进制定序；查询参数直接复用同一`u64`值，解析为统一`OrderedNumber`。

### 3. 四通道typed物理查询oracle

新增独立`resource_oracle.rs`，只调用公开`Database::query`，不访问Scalar私有posting。对当前窗口的一个Resource witness执行：

1. Exact：`attr.knowledge_claim_id = $claim`；
2. bounded numeric Range：`attr.soak_commit_seq >= $commit AND attr.soak_commit_seq <= $commit`；
3. Prefix：`id STARTS WITH $resource_id`，完整稳定Resource ID作为前缀以得到唯一预期行；
4. Temporal：无WHERE条件、`valid_time = source_sequence`，要求至少包含当前Resource。

前三个查询必须只返回预期Resource ID；Temporal结果必须包含它。四个响应都要求：

- current snapshot精确等于authority head，`resource_index_generation`等于active expectation；
- `index_watermarks["resource-current"]`等于active catalog/runtime delta watermark；
- `actual_access_operator`及physical plan分别为`ExactIndexLookup`、`RangeIndexLookup`、`PrefixIndexLookup`、
  `TemporalIndexLookup`；
- 非degraded、无degradation reason、candidate/scanned行数存在且不超过计划硬上限；
- tenant隔离和最终Resource对象仍由Engine权威读取复核，不能只相信posting。

四个typed响应以独立domain tag写入`WindowOracle`，但不虚增计划中的query operation计数。已有全文、向量、Claim图和图分析oracle继续
累计执行；图分析在固定快照后的窗口允许且必须以既有typed stale health失败关闭，不能因第五槽而读取旧结果。Resource的
build/activate/reclaim提交不得推进stale图分析的catalog watermark；20窗口终态必须保持图分析catalog watermark为364、runtime
watermark为455、首次失效trigger为365，从而证明跨索引轮换没有把陈旧派生结果伪装成已追平。

### 4. 非持久代际的完整性合同

通用生命周期执行器对`persistent_artifact = false`不再跳过校验，而是要求：

- catalog generation没有artifact绑定；
- `Database::verify`包含同index/generation的scrub记录，数据库整体valid；
- integrity depth精确为`Structural`，checked files/pages/bytes全部为0；
- 20窗口集成中的checked entries必须非零。

这与持久provider要求`FullArtifact`形成互斥合同。把驻留Scalar伪造为空文件artifact、把Structural写成FullArtifact，或完全不执行scrub
都会失败。重开/restore必须从权威Resource重建generation 2并再次通过相同四通道oracle与Structural scrub。

### 5. 第五槽生命周期、恢复与精确head

沿用provider-neutral build/activate/reclaim三提交状态机。默认20窗口精确head序列为：

`20, 44, 64, 91, 111, 135, 155, 182, 202, 226, 246, 273, 293, 317, 337, 364, 384, 408, 428, 455`

第20窗口中，业务与Memory先把head从428推进到452；Resource Scalar build固定base snapshot 452，build/activate/reclaim后
runtime/catalog delta watermark精确为455。最终必须证明：

- 前五槽均只有一个active generation 2，Resource descriptor为`builtin.scalar`/format 1.0/Domain Resource/规范`{}`，且无artifact；
- 五槽累计typed oracle通过，Resource四种physical operator均由generation 2执行；
- build、activate、reclaim三个已提交前缀矩阵扩展为五槽共15个case，重开后只补齐计划事实；
- 原数据库关闭重开与同窗backup/restore后，五槽查询和完整数据库verify重复通过。

### 6. 模块边界

- `registry.rs`只拥有稳定slot、显式Scalar profile和规范配置；
- `resource_oracle.rs`拥有Resource查询构造与typed响应校验；
- `oracle.rs`只编排累计expectation，不复制查询算法；
- `retrieval.rs`在既有query操作内吸收四个证明，不改变operation计数；
- `resource_rotation_tests.rs`复用`rotation_test_support.rs`执行20窗口，不复制worker；
- Scalar Provider继续独占posting、区间树、候选预算、内存估算与结构校验。

所有正式源文件尽量保持在3,000行以内；若Resource oracle继续增长，应按query family拆分，而不是扩大executor或Engine单体文件。

## 实施与门禁顺序

1. 独立提交本ADR和需求追踪状态；
2. 实现`ScalarV1` profile、deterministic Resource typed字段和负例/golden测试；
3. 实现四通道公开typed oracle与非持久Structural完整性合同；
4. 扩展五槽×三前缀恢复矩阵，完成20窗口、原库重开和同窗backup/restore集成；
5. 执行全workspace/all-target/all-feature、strict Clippy、production build、正式文档/架构、五语言SDK、MCP E2E、固定
   GCC 14.2.0 x86-64构建与ARM64交叉门禁；
6. 另行执行Scalar专属独立进程故障、非tmpfs大规模内存/延迟报告、双原生和长期长稳。

步骤1～5只关闭第五槽软件切片；步骤6、其余三个槽、图分析周期重建及完整Production Complete profile仍保持`Partial`。

## 实施结果

实现提交`99df03a`完成第五槽软件切片。显式`ScalarV1`、计划派生Resource字段、四通道公开typed oracle、非持久Structural scrub、
五槽共15个已提交前缀和20窗口重开/backup/restore均已落地。Scalar构建器在finish时冻结构建水位为`base_seq`，后续增量只推进
`delta_seq`，因此第20窗口精确报告452/455。catalog按`ConsistencyCapability`批量推进同步索引，eventually-consistent派生代际
不会被其他索引生命周期提交抬高watermark；目标代际自身activate/rollback/reclaim显式推进，首次stale trigger保持稳定。

完整证据见[Resource Scalar轮转验证记录](../SOAK_PRODUCTION_RESOURCE_SCALAR_INDEX_LIFECYCLE_VERIFICATION.md)。

## 不采用

- 不因规范配置是`{}`就继续复用语义含糊的`Empty`枚举；
- 不用`search_resources`返回正确对象替代physical operator和generation证据；
- 不把无artifact的同步驻留索引伪装成磁盘制品或声称HDD收益；
- 不只查询Exact而遗漏Range、Prefix、Temporal三个已声明能力；
- 不把交叉编译、虚拟盘短测或现有Provider单测外推为双原生、大规模内存和长期认证。

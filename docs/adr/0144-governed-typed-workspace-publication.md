# ADR-0144：受治理的类型化工作区原子发布

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0083、0093、0140～0143

## 问题

Retention代际必须把四个强类型权威流构建成八个不可变文件，并在Manifest可见前从Store实际staging回读完成完整性与关系校验。
原有`publish_external`只接受通用`IndexDeltaSource`和`ExternalIndexBuilder`，若把Retention四表编码成通用字段，会丢失版本、
时间和父子关系的类型合同；若Provider自行管理临时目录和rename，又会绕过ArtifactStore的容量准入、设备治理、失败清理与耐久屏障。

同时，通用发布层不能依赖Retention类型。后续其他多文件Provider也需要复用同一个原子工作区，而不复制本地文件系统实现。

## 决策

### 1. Provider-neutral工作区SPI

`index-api/workspace_publish.rs`定义以下最小合同：

- `ArtifactWorkspacePlan`冻结scratch字节/条目、final字节/文件数和生命周期workspace峰值；
- `ArtifactWorkspaceProducer`在任何staging创建或source执行前校验Manifest seed，并只通过`ArtifactBuildWorkspace`写scratch/final；
- `ArtifactWorkspaceVerification`报告校验文件、记录、页、字节、完整深度和规范BLAKE3证明；
- `ArtifactWorkspaceBuildOutput`保存Provider类型化receipt，调用方必须以预期类型取回，类型不匹配失败关闭；
- `ArtifactWorkspacePublishedArtifacts`同时返回Manifest、Provider校验输出和Store实际workspace I/O/峰值收据。

SPI不解释业务记录，不暴露路径，也不承诺某个Provider已完成authority证明。已有external index路径转换为同一个
`ArtifactWorkspacePlan`，继续保持原有source exhaustion、watermark和`ExternalBuildReceipt`复核。

### 2. 一个本地原子发布内核

`LocalArtifactStore::publish_workspace`复用现有同设备staging所有权和以下固定顺序：

1. 校验key、descriptor/config摘要、Provider seed绑定和计划；
2. 在创建目录和读取Provider source前，按最大workspace字节及同时存活文件数取得设备容量permit；
3. 创建Store拥有的临时目录，由workspace逐次执行受限scratch/final写、重开和删除；
4. Provider返回后要求scratch集合为空、final集合精确、校验收据不超过冻结计划；
5. 写入并同步Manifest，执行staging目录同步、同父目录原子rename和父目录同步；
6. 任一步失败或panic都由Store owner回收临时目录；rename后父目录同步不确定则隔离该代际。

实际scratch峰值是同时存活字节/条目的高水位，不能用累计写入量替代。通用workspace收据因此显式保存
`scratch_peak_bytes`与`scratch_peak_entries`；顺序构建四张表时，已删除run不会继续占用峰值。

### 3. Retention类型化发布器

`RetentionGenerationWorkspaceProducer`绑定一个精确Manifest seed、authority head/source digest、四表external generation请求、
共享父内存资源、外排scratch capability以及代际scrub配置。构造阶段必须证明：

- authority head等于四表generation base，Manifest base/delta也都等于该head；
- Manifest generation等于冻结构建计划generation；
- build与scrub使用相同generation配置和同一个共享内存账户；
- authority source digest是规范小写BLAKE3；
- workspace计划来自已冻结的八文件generation计划。

执行阶段先顺序构建四表，再从Store staging完成八文件强摘要回读、四文件对完整scrub和可达关系证明。构建记录数、scrub记录数、
完整文件数及`full_artifact`必须一致。发布证明摘要绑定Manifest seed的format/index/provider/descriptor/config/watermark、authority
binding、外排run-chain和scrub计数，因此不能把同一Provider receipt移植到另一代际或配置。

`FullArtifact`仍只证明派生八文件。receipt保留`authority_cross_check_required=true`；Engine必须在Catalog Ready/CAS前用同一
authority snapshot证明未调度父对象、历史Artifact URI/digest及旧Evidence真实性。

### 4. 资源、HDD与加速边界

构建与scrub共享父内存账户；Store final回读另由Artifact load子池准入。所有文件访问继续经DeviceIoGovernor和共通positioned I/O，
capacity permit覆盖staging全生命周期。集成测试目录必须位于仓库所在持久文件系统，不能放在`/tmp`；功能测试的持久虚拟盘通过
不等于物理HDD性能认证。

CRC保持格式稳定的IEEE算法并复用共通portable/hardware自检dispatch；压缩通过版本化codec registry。SIMD、Direct I/O、
`io_uring`、批量合并读或并行scrub只有在原生x86-64与ARM64正确性矩阵、独占物理HDD cold/warm 30对、1/4/16并发、故障取消、
P95/P99、CPU、RSS和物理读写放大同时通过后才允许成为默认路径。

## 模块拆分

- `index-api/workspace_publish.rs`：通用计划、Producer、校验与类型化receipt；
- `index-artifact-local/external_workspace.rs`：本地workspace所有权和原子发布；
- `retention-paged/publication/producer.rs`：Retention identity、authority binding与构建/校验编排；
- `retention-paged/publication/tests.rs`：持久目录build→scrub→publish→Manifest reopen集成测试。

每个生产文件尽量保持500～1,500行，3,000行为硬门禁；业务算法不进入Store模块。

## 验收

1. seed或计划不匹配在staging/source执行前失败；
2. scratch累计写量大于同时峰值时，收据仍精确报告生命周期高水位；
3. 成功发布恰有八个final，执行八次final open，回读量包含摘要pass和语义/关系pass；
4. 类型化Retention receipt绑定authority、seed、构建和校验证明，错误下转类型失败关闭；
5. 发布后以Manifest digest重开范围快照，再次完成八文件摘要及代际FullArtifact；
6. scratch目录、父内存和容量permit在成功/错误/unwind后归零；
7. 全工作区测试、strict Clippy、formal docs、架构、production E2E和3,000行门禁通过；
8. 原生x86-64/ARM64互开和独占物理HDD报告完成前，不关闭对应生产门禁。

## 后续边界

本ADR关闭通用原子workspace SPI和Retention类型化发布适配，不关闭Engine Catalog Ready/CAS、authority交叉证明、base+delta runtime、
worker/API、backup/restore、物理HDD、原生ARM64及长期稳定性门禁。

## 不采用

- 不把四表版本化记录降格为通用字符串字段；
- 不允许Provider自行rename或写Manifest；
- 不以累计scratch写入量冒充并发存活峰值；
- 不在校验完成前暴露generation；
- 不把持久虚拟盘功能测试解释为物理HDD性能结论。

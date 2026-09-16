# ADR-0213：停服副本的不可变 generation 安装与原子推进

状态：Accepted；停服安装主路径与generation发布故障门禁已实现

## 背景

来源端已经能从经验证seed备份建立耐久身份，并把固定WAL区间导出为连续、带任期与摘要链的不可变package。接收端已有
provider-neutral `ReplicationReceiverState`，但尚不能把package变成可查询的数据库generation。

直接向正在服务的副本目录追加WAL不可接受：包中途失败会留下部分前缀，恢复可能把它当成新的可见head；单独更新
receiver state又会与物理数据库head撕裂。仅复制目录后由运维改命令行路径也没有耐久的活动代权威，崩溃后无法确定旧代或新代。

本决策交付单主异步复制的停服安装路径。它不允许在线修改活动generation，不把异步链描述成RPO=0，也不执行旧主隔离或自动提升。

## 决策

### 1. 受管副本根与唯一发布点

受管副本根不是数据库目录，固定布局为：

```text
replica-root/
├── REPLICA-FORMAT
├── REPLICA-LOCK
├── REPLICA-CURRENT
├── generations/
│   └── g-<installed-head>-<generation-digest-prefix>/
│       ├── GENERATION.json
│       ├── RECEIVER.json
│       └── database/
└── staging/
```

`REPLICA-CURRENT`只保存受限ASCII generation目录名和自身格式版本。初始化、安装、verify和服务解析都先取得根级锁；服务以共享的
generation lease固定一次解析结果，停服安装要求取得独占锁，因此首版不支持在线切换。

generation目录发布后不可修改。`RECEIVER.json`与database物理文件属于同一个generation；活动权威只有
`REPLICA-CURRENT`，不存在根级“最新receiver”第二真相。切换使用固定`REPLICA-CURRENT.next`，完整写入并sync后原子replace，再sync
副本根。崩溃恢复只接受CURRENT引用且完整验证的旧代或新代，不按最大head扫描猜测活动代。

数据库现有`LOCK`文件是稳定inode，普通可写打开会写入进程号。私有staging恢复可以改写并最终把该文件纳入generation摘要；generation
发布后，受管只读打开必须采用existing-only/no-write锁模式，只取得内核文件锁，不truncate、不写进程号、不创建文件。根级锁先于数据库锁
取得，二者持有到服务关闭。普通直目录打开继续使用既有兼容行为，不能把会改写`database/LOCK`的入口用于受管generation。

所有目录和文件必须是real directory/regular file，拒绝符号链接、特殊文件、绝对路径、`.`/`..`、重复成员、前缀冲突和未知根级成员。
generation名称由内容派生，不能由远端或用户提供路径。

### 2. generation与receiver envelope

`GENERATION.json`采用有界、拒绝未知字段的canonical JSON，至少固定：

- format version、generation ID与父generation digest；
- seed digest、lineage、当前source与term；
- installed head、last package digest、receiver revision；
- database文件的规范相对路径、长度和BLAKE3；
- receiver文件长度/BLAKE3、文件数、总字节和generation canonical digest。

`RECEIVER.json`保存完整`ReplicationReceiverState`、单调revision及其domain-separated canonical digest。协议状态机增加完整`validate`和
canonical digest；term/source/head/package/seed/revision任一损坏均失败。generation字段与receiver字段必须逐项相等，数据库
`verify.commit_seq`必须等于installed head。

初始generation只能来自完整验证的seed备份。其receiver head等于seed base、last digest等于seed canonical digest、revision为1；
seed中保存的备份Manifest摘要必须与输入精确字节一致。已有直目录`replica-seed`保持兼容，但不能被误称为受管连续副本；新增显式
受管初始化入口。

初始化入口把`DatabaseConfig.data_dir`解释为受管根而非数据库目录，且要求最终服务模式为`ReadOnlyReplica`。它先验证输入备份的精确
Manifest字节，再由同一设备governor把备份一次复制到尚不存在的私有`database/`；随后用目标生产配置进行私有可写恢复、完整verify并关闭
所有句柄。最终物理文件集合必须来自已验证备份清单加恢复阶段显式创建的固定控制文件，目录盘点只用于拒绝额外成员，不能把扫描所得未知
文件偷偷纳入权威。重复初始化只有在seed、receiver和初始generation完全相等时才幂等成功。

### 3. 安装计划与连续性冻结

一次安装请求由调用方提供package source和目标`last_commit_seq`，不提供新的身份、term、previous digest或generation ID。安装器：

1. 取得根独占锁，完整验证CURRENT generation、receiver及database head；
2. 从receiver head开始逐包调用`next_batch`，以`ReplicationReceiverState::admit`验证lineage/source/term/seed、连续区间和摘要链；
3. 在任何复制或staging前冻结完整package列表、最终receiver、record/page/encoded/decoded字节上限、目标文件容量上界、内存上界与deadline；
4. `last_commit_seq`必须恰好落在最后一个package边界，不隐式截断package；缺包、未来包、重复起点、过量package或目标head漂移均失败；
5. 已安装的最后同摘要package是幂等成功，不建立新generation。

package清单有配置硬上限；累计记录、页、payload、decoded bytes、generation文件数与路径字节全部checked计算。资源不足必须在私有namespace
创建前拒绝。安装过程中不再次读取“当前下一包”改变计划，避免远端inventory变化引入非确定输入。

计划器持有每个`ReplicationBatch`的独占快照以及同生命周期的父内存reservation；每批按固定控制开销和页描述符上界计费，少1 B即在
建立staging前失败，错误退出和plan析构必须归还全部额度。package数量、record、page、encoded及decoded累计量分别受
`ReplicationInstallConfig`硬上限约束。计划摘要使用固定大端整数、domain separation、按顺序的package digest与最终receiver digest，
不得混入指针宽度、主机字节序、路径或时间；x86-64与ARM64必须命中同一golden digest。目标等于当前head时形成不访问source的空计划，
目标落在package内部、source提前结束或返回不推进head的package均在任何磁盘写入前失败。

### 4. 单次物理复制与WAL追加

当前generation由其已验证文件清单而不是目录扫描提供复制源。文件按规范路径和物理大小排序，大文件使用受治理顺序copy；每个源文件在
复制时复核长度/BLAKE3，目标sync后再有界回读验证。目标设备按allocation unit、全部数据库文件、WAL最坏增长、控制文件、目录和
emergency reserve一次性准入；capacity permit持有到generation完成发布。

复制目标是同一设备上的私有`staging/install-*`，不是最终generation。随后只对该私有database取得数据库独占锁，并通过专用离线适配器
处理冻结package：

- 每页经source SPI读取到受父内存约束的复用buffer，验证codec、decoded长度、CRC、Raw frame、commit连续性和完整package payload摘要；
- 每个Raw frame的payload必须反序列化为`DurableRecord`，逻辑commit与frame/WAL序号一致，并重新canonical编码逐字节相等；
- WAL增加“已验证canonical payload”内部入口，直接追加原字节，避免反序列化后重新序列化产生另一种持久表达；
- package之间保持连续，全部append后sync；失败只污染私有staging，绝不推进CURRENT或旧receiver。

执行前按计划中的最大encoded页与最大decoded页checked求和，并一次性持有父资源池reservation；canonical比较buffer在整个追加阶段复用，
页buffer使用由该预留额度担保的局部硬上限并逐package释放。因此内存少1 B、WAL起始head不一致或deadline已过期均在读取首个package页和
追加首条记录之前失败。每包返回record/encoded coverage，最终累计回执、WAL head、计划目标与最终receiver必须完全一致后才能sync并进入恢复。

禁止通过正常业务API重放package，因为它会重新执行授权、幂等键入口和序号分配，无法证明与来源WAL是同一事务历史。

### 5. 正常恢复、强验证与发布

WAL追加完成后关闭写句柄，以目标生产配置重开私有database，让既有恢复路径重建State、Storage、Catalog、Outbox和索引overlay。安装器执行：

1. `Database::verify`及完整活动制品scrub；
2. commit head、每包coverage回执与最终receiver head交叉核对；
3. 以现有物理备份视图能力冻结最终数据库文件集合及每文件强摘要，不扫描目录猜测authority；
4. 耐久发布`RECEIVER.json`，再发布绑定全部文件的`GENERATION.json`，逐层sync staging；
5. 将完整staging以no-replace rename安装为内容寻址generation并sync`generations/`；
6. 原子replace `REPLICA-CURRENT`并sync副本根。

步骤5后、步骤6前崩溃只留下未引用的完整generation；重开验证后可按相同计划幂等复用，不能自动选为CURRENT。步骤6的directory sync结果
不确定时当前进程fence并要求重开；重开只信任CURRENT内容。旧generation至少保留到显式回收，首版不在安装成功路径同步删除。

generation store在Manifest create/write/sync、成员与目录sync、generation rename、`generations/` sync、CURRENT temporary
create/write/sync、replace前、replace后及根目录sync共13个边界提供仅测试构建可见的故障控制器。每个边界必须执行I/O错误、unwind与绕过
析构的独立进程`exit(86)`三类门禁。replace调用前实例进入保守fence；只有根目录sync及其故障钩子均成功后才解除，因此错误或unwind不能让
同一实例基于不确定可见性继续工作。重开清理私有staging和CURRENT temporary，但不删除完整孤儿generation，也不按最大head自动提升。

服务启动新增受管根入口：在持有服务锁期间解析CURRENT、完整验证generation envelope和receiver与database head，然后以
`ReadOnlyReplica`和existing-only/no-write数据库锁打开`database/`。服务句柄同时拥有根锁、generation路径与数据库句柄，避免路径在
打开期间重新解析。普通`--data-dir`行为保持兼容，不把任意目录自动解释成受管副本。

### 6. 模块与复用边界

```text
crates/replication-api/
└── receiver_state.rs       # receiver validate/admit/install/digest/revision

crates/replication-local/
├── receiver_control.rs     # bounded RECEIVER envelope
├── generation_manifest.rs  # provider-neutral generation identity/inventory
├── generation_store/       # root lock, manifest-driven clone, install, CURRENT
└── package_reader.rs       # bounded verified page/frame visitor

src/engine/replication/install/
├── mod.rs                  # public stopped-installer request/receipt and SPI
├── advance.rs              # root lease, clone/apply/recover/publish orchestration
├── plan.rs                 # frozen package/resource plan
├── wal_apply.rs            # canonical DurableRecord/WAL adapter
└── verify.rs               # normal recovery, physical view and head proof
```

文件均尽量小于3,000行。协议状态机不依赖Engine；本地层不解释业务record；Engine适配器不复制package连续性、CRC、路径安全、容量或原子
发布算法。文件copy、hash、CRC、canonical JSON、设备governor、父内存、容量和publication health复用共通组件。

### 7. HDD、压缩与跨架构门禁

首版安装按物理路径顺序执行单次generation复制、顺序package读取和顺序WAL追加，默认queue depth 1，避免同一HDD上的并发随机寻道。
普通事务WAL继续逐frame同步；隔离staging使用显式deferred-sync入口，跨segment轮转仍同步被封存文件，最后一次sync成功且完整恢复验证后才允许发布，
从而把HDD稳定写屏障从逐record降到逐segment加最终屏障，任一失败则丢弃整个私有namespace。
恢复阶段已有随机读取必须单独计量。package压缩只通过版本化codec registry；解压前预准入encoded/decoded/session上限。CRC复用共通runtime，
x86-64与ARM64硬件路径必须与portable结果逐字节一致。

`io_uring`、Direct I/O、并行文件copy、reflink和自定义SIMD都不是默认要求。只有在相同数据、durability、强验证、内存、CPU和前台干扰下，
由持久物理HDD的cold/warm、queue depth 1/2/4 A/B证明端到端收益，才能作为可回退backend启用；tmpfs、热页缓存或虚拟盘结果不能关闭门禁。

## 验收门禁

1. seed初始化、三批连续安装、空轮询、重复最后包、重启续装、停服只读查询和安装后备份恢复形成production E2E。
2. 错lineage/source/seed、旧/未来term、gap/overlap/重排、同区间异摘要、页/record/manifest损坏在staging发布前失败。
3. 每个create/write/sync/rename/generation install/CURRENT replace/directory sync的error、panic与独立进程exit只恢复旧或完整新代。
4. package列表、页buffer、decoded record、恢复、文件inventory、内存与容量少1 B均有前置拒绝或私有失败，所有额度最终归零。
5. CURRENT、generation、receiver、database head与完整逻辑hash五向一致；未知或未引用generation不能自动激活。
6. 安装期间第二服务/installer无法取得锁；活动服务的数据库与WAL字节保持不变。
7. 源/目标在持久盘，报告单次copy、package read、WAL write/fsync、恢复、scrub和CURRENT sync，并测前台停服时长。
8. 原生x86-64与ARM64双向消费同一seed/package/generation fixture并运行完整功能门禁；交叉编译或架构标签不能代替。

## 未关闭范围

- 在线generation切换、query lease和自动旧代回收；
- package网络下载、分块断点ledger、双向认证与跨区域带宽治理；
- promotion、外部旧主fencing、自动failover、同步复制、共识、多写和分片。

完成本ADR后可形成可验证的停服异步副本追赶，但仍不等同于自动高可用。

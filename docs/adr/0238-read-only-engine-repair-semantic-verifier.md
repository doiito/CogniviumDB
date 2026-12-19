# ADR-0238：只读Engine修复语义验证适配器与零写入证明

- 状态：Partial implementation；真实适配器、发布E2E与x86-64零写认证已实现，全链路资源和双原生认证仍开放
- 日期：2026-09-22
- 关联：ADR-0207、0221、0225、0235、0237

## 1. 问题与已观察的实现事实

ADR-0237的本地repair发布已经强制调用object-safe语义验证端口，但当前实际测试仅使用专用测试
verifier；不能将其视为真实Engine语义证明。现有managed replica的`Database::open_inner`使用
`ExistingReadOnly`数据库锁并执行`verify()`，然而其启动链路还会调用WAL open、recovery pack
reconcile及WAL segment reconcile。WAL的`OpenMode::Existing`在发现有效前缀后的尾部字节时会
`set_len`，两个reconcile都可能删除不活动文件。即使这些操作对普通服务恢复有用，也违反repair
候选的不可变约束。当前`verify()`亦没有将打开、恢复、索引scrub和代表性查询的全部驻留内存、
backend读取、metadata与deadline绑定到同一repair父能力；仅把事后全局计数差写入receipt会受
并发污染，不能构成生产级资源证明。

因此不得以`Database::open`和一个合成receipt直接实现真实适配器。本ADR先冻结零写入打开、
内容/领域证明与资源收据的边界，再逐项实现和认证。

## 2. 模块和复用边界

```text
crates/wal/src/
  recovery.rs                 # ExistingReadOnly扫描：不得truncate/sync/建文件
  namespace.rs                # 严格只读inventory与活动文件证明
src/engine/
  initialization.rs           # ExistingReadOnly数据库锁和不修改LOCK的打开
  replication/repair_semantic.rs  # Engine-owned适配器与profile
  verification.rs             # 复用真实索引、Storage、WAL、领域验证原语
crates/resource-governor/src/
  ...                         # operation-local读/metadata收据及父内存子域
```

复制内核不得反向依赖Engine。适配器位于上层Engine crate，实现
`GenerationRepairSemanticVerifier`，只接受显式`ReadOnlyReplica`配置和请求中已验证的候选路径；
不得暴露测试用空验证器或自动放行降级。每个源码文件仍受3,000行硬门禁。

## 3. 零写入打开合同

新增与普通恢复模式有区别的WAL`ExistingReadOnly`能力：

1. 只打开已存在的Manifest和活动segment，使用只读fd；不得创建目录/文件、执行`set_len`、
   `write`、`sync_data`、`sync_all`或目录sync，也不得清理临时/不活动文件。
2. 已发布Manifest覆盖的sealed段逐字节强验证；current段必须与其有效前缀长度完全相等。
   如出现可恢复尾字节，返回专属稳定错误并保留原始字节，绝不在验证器里修复。
3. 底层WAL对象带不可复制的只读状态，append/rotation/checkpoint/manifest publication在任何I/O
   前失败关闭；Engine写入门禁仍保留，不以单一上层检查承担安全性。
4. Engine只读打开跳过有删除副作用的recovery pack/WAL reconcile，改为严格只读inventory和
   active依赖检查；未知、符号链接和损坏成员失败关闭，不自动删除。其他会修改候选的启动维护
   同样必须被逐项审计、禁用或替换。
   索引artifact provider另设`open_existing_read_only_with_resources`：只验证已存在目录，不创建
   空目录也不sync；缺失的可选空目录允许，但活动artifact的读取仍须由catalog验证。provider句柄
   对publish、streaming/external/workspace发布、quarantine及sweep在任何I/O前拒绝，避免上层
   索引恢复路径意外修改候选。这个底层拒绝不能替代Engine对损坏活动artifact的失败关闭。
5. `LOCK`文件只以共享读锁打开，不截断、不写PID；验证前后对Manifest列出的全部文件及
   `LOCK`、目录成员再次取得身份。跨进程真正不可变依赖generation隔离与外部写者排除；
   元数据身份只能检测同一尝试的意外修改，不代替内容校验。

零写入E2E必须以只读权限目录、完整目录树逐文件强摘要/元数据快照和独立系统调用跟踪三重
证据覆盖clean、WAL尾字节、旧segment、临时pack、未知成员和异常退出；任何写系统调用都失败。
不能仅用“打开前后文件大小相同”冒充零写入证明。

## 4. 语义证明合同

适配器必须在同一个固定候选目录下依序完成：

1. `source_manifest.receiver`与`RECEIVER.json`的身份和状态一致，父链、source、term及head
   与当前repair request相同；候选目录不允许重新解析为另一个generation。
2. 以只读Engine模式重放WAL/pack并打开Storage和活动索引；`Database::verify()`完整验证
   WAL、Storage、索引scrub及领域约束，`commit_seq`精确等于receiver installed head。
3. 复用`with_physical_backup_plan`冻结实际使用的所有database成员，按路径、长度和摘要身份
   与source Manifest的`database/`集合双向相等；不能仅凭数据库可打开就接受多余或缺失文件。
4. 最小代表性查询使用固定、无副作用的查询组合和确定性oracle，至少触达权威读取、索引候选
   与结果复核。若generation中没有相应实体，必须有明确可验证的空域证明而非跳过。
5. receipt中的`database_format`绑定实际持久FORMAT/版本，`authority_digest`绑定恢复后的
   commit head、格式、WAL权威root、Storage/索引已验证身份及代表性查询摘要；不得用
   `Digest::blake3(RECEIVER.json)`冒充数据库权威摘要。

任何阶段的错误、panic、deadline或资源上限必须保持候选字节不变、CURRENT仍指向旧代，并释放
全部父资源。数据库打开或验证器暂时无法证明某一领域时，返回失败，不降低proof层级。

## 5. 父资源、截止时间与性能

`GenerationRepairSemanticProfile`在admission前由Engine按当前配置、source Manifest和
权威文件上界确定，不接受无限默认值。适配器使用repair父`SharedMemoryBudget`派生Engine
retained-memory子域；Open/Recovery/Storage/Index/Query的峰值从同一账户准入，不能另建
不计费的进程父池。设备I/O收据采用operation-local workload ID，逐次记录logical/backend
读取、metadata、seek、sync；后台或其他线程的全局差值不得归入本次proof。所有内部I/O
使用同一deadline并在每个阻塞点检查，不只在函数开头/结尾检查。

HDD执行保持顺序WAL/Storage校验优先，索引scrub和代表性查询对随机读设置独立硬上限。
Merkle内容强校验已经由repair内核完成，Engine不重复扫描同一payload作第二遍文件Hash；
Engine只读取其语义所必需的页、WAL和索引结构。收益需在`${PERSISTENT_DIR}`持久卷先以logical/
backend收据验证，再经独占物理HDD cold/warm及前台干扰至少30对A/B裁决，不启用未经证明
的SIMD、Direct I/O或`io_uring`变更。

## 6. 硬门禁与交付顺序

1. WAL只读模式与Engine打开零写入认证；正常可写恢复路径字节兼容，既有恢复故障矩阵不退化。
2. 共享父内存、operation-local I/O/metadata收据及deadline可证明；精确少1和并发隔离测试。
3. Engine真实语义适配器、物理inventory双向比较及代表性查询oracle；同头/错头、格式、
   WAL/Storage/索引损坏、缺失/额外文件和候选修改全部失败关闭。
4. 完整repair发布/恢复E2E使用真实Engine verifier，测试verifier只保留单元故障认证用途。
5. 独立进程exit、磁盘满、权限拒绝、低内存、deadline和并发读服务/旧代lease；物理HDD与
   原生x86-64/ARM64生成/消费/恢复互换仍为最终生产门禁。

在这些门禁通过前，ADR-0237只证明本地通用发布状态机和测试端口，不宣称真实Engine repair
已生产就绪。

## 7. 当前实现边界

WAL已增加`ExistingReadOnly`：现有Manifest和segment只读打开，current存在可恢复尾字节时返回
`WAL_READ_ONLY_TAIL`而不截断；只读句柄的append、rotation、retention publication和reclaim
在I/O前返回`WAL_READ_ONLY`，`sync`为不触盘的空操作。单元测试覆盖正常打开、尾字节保留、
只读写入口以及retired segment不被回收，并确认同一目录的字节映射不变。普通`Existing`尾部恢复
仍按原有协议截断。

Engine的`ReadOnlyReplica`入口现在选择WAL `ExistingReadOnly`并跳过recovery pack/WAL回收；本机
持久卷测试证明损坏尾部被拒绝且字节保留，以及未引用WAL segment不被删除。这仍不是Engine零写入
证明。索引artifact provider已增加只读打开，Engine只读分支使用它；provider在发布、隔离、清扫前
失败关闭，且不会创建或同步可选空目录。单元测试覆盖已有artifact可读、缺失目录不创建以及修改
入口拒绝；但当前Engine索引恢复可能把失败的隔离操作记为pending，未来真实语义适配器还须把活动
artifact损坏升级为验证失败。Engine只读分支也不再打开投影迁移scratch；需要迁移的旧格式因缺少
写能力而失败关闭，本机持久卷测试证实缺失scratch不会被重新创建。Storage只读打开及有界内存
WAL重放已按ADR-0239接入，正常候选的完整目录树字节对拍通过；
ADR-0240已使活动索引artifact损坏/缺失及已回收artifact残留在只读启动时失败关闭，
不再把底层拒绝隔离转成pending/fallback。每个provider的完整故障矩阵、父资源收据、source
Manifest双向物理清单已由ADR-0241接入受管副本打开；ADR-0242又使clean独立CLI verify通过
系统调用级零写入门禁，但repair候选和失败分支的同等级证明仍需完成。因此真实repair语义适配器不得接入当前
`Database::open_inner`只读分支，直到第6节的完整零写入、资源和E2E门禁落实。
ADR-0243已提供可注入的父内存数据库根和隔离的设备操作账本；现有只读Engine测试证明该注入
可用且极小操作预算失败关闭；同设备bootstrap治理I/O可通过严格runtime路由归属，设备
身份resolver及直接I/O尚未全部归属到同一receipt。
ADR-0247已交付不授权发布的只读候选核心预检：候选数据namespace、receiver、真实Engine
verify、installed head和provider清单在同一预付费内存/观测设备范围内核验。
ADR-0248已补固定head的Resource/Claim权威见证、空域证明和资源索引精确候选oracle；
ADR-0249将已验证格式、数据库成员摘要、Engine/索引校验和查询oracle绑定为局部
数据库权威身份，不重复payload全量Hash。
ADR-0250令repair预检的Engine verify内部阶段共享绝对deadline，索引scrub取
请求与配置超时之较早值，Storage逐活跃成员、到期表逐对象及WAL/pack逐记录检查；
单页解码CPU和打开阶段的所有循环仍未完成硬门禁。
ADR-0260已将上述核心证明接成真实`GenerationRepairSemanticVerifier`，绑定来源代、显式
profile、只读operation observer和绝对deadline，并通过本地完整Flat repair发布/重开E2E。
ADR-0266已完成原生x86-64的repair语义成功/损坏/锁失败系统调用零写矩阵并接入双原生CI；ADR-0267又封印CURRENT/Manifest/generation验证I/O及operation父内存峰值，ADR-0268继续组合完整repair的本地读写和extent逻辑传输。完整transport wire、resolver和当前提交ARM64结果仍未完成。

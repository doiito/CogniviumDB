# ADR-0387：可扩展 Retention 代际控制面与有界发布

- 状态：Partial；Catalog基础`d8268777`、逻辑/可变SPI`5d15a885`/`ca62a535`、打开注册表/动态Active`08d23376`已实现并专项验证；已随`39ab5add`合入，新组合待验，公开控制/build/lease仍待实现
- 日期：2026-10-07
- 关联：原始方案 23.5；ADR-0134～0154、ADR-0350
- 审查基线：主线软件 `75d95455`；独立开发分支 `c9f652ff` 的相关 Retention 模块同样缺少公开代际控制面

## 1. 问题与目标

2026-10-09后续ADR-0428已交付可传输续页及紧凑Catalog读取前置，新14/相关94
通过，见[验证](../RETENTION_READ_FOUNDATION_VERIFICATION.md)。后续ADR-0429已接通
专属鉴权、公共Engine/HTTP list/get/health和父费用wire，新26/相关107及真实
daemon重启调用通过，见[公开读取验证](../RETENTION_PUBLIC_READ_VERIFICATION.md)。
SDK/MCP读取后续ADR-0430～0432已专项通过，ADR-0433历史父费/WAL前准入及
ADR-0434内部exact-seed隔离/原源重建也已专项通过，见[恢复验证](../RETENTION_INTERRUPTED_PUBLICATION_VERIFICATION.md)。
公开Ready编排及完整写生命周期尚未接线；下面的完整目标和未关闭前提保持不变。

后续ADR-0435已交付四项目录硬限制、WAL前配额拒绝及恢复最终head准入，
新21/相关128共149不同用例及strict/static/原cross通过，见[验证](../RETENTION_CATALOG_LIMITS_VERIFICATION.md)。
历史/config包含墓碑，过去瞬态峰值不误拒绝已回收终态；长稳窗口计划预检及
公开写编排仍未接线，不把本前置单元视为全部控制面完成。

后续ADR-0436已接通公开Rust/HTTP register/fail、规范选项SPI、管理身份及
短try-commit准入，新32/相关261共293不同用例及真实daemon写/TERM重启、
strict/static/原cross通过，见[验证](../RETENTION_REGISTRATION_FAILURE_VERIFICATION.md)。
Storage prepare后精准到期交错、完整公共Ready/进程矩阵、build单permit及
其他写生命周期/五SDK/MCP管理写仍开放，原始完整范围与硬门禁不变。

后续ADR-0437已实现每DB昂贵操作共享准入并接入Active重开，补齐重验错误/
unwind的attempt清理；14新增/151相关共165不同用例及strict/static/原cross
通过，见[验证](../RETENTION_OPERATION_ADMISSION_VERIFICATION.md)。尚未将完整
build/Ready生命周期接入该permit，不把前置单元等同公开构建或完整生产认证。

后续ADR-0438已实现原生固定源build→Ready、单permit/共享账本、exact-seed隔离
及原幂等提交；22新增测试含WAL20/进程33/prepare后过期3场景通过，后者补齐
0436精准期限缺口。其余172相关通过，runtime默认并发28通过/1项原期限失败，
旧/新隔离成功不关闭根因；strict/static/原cross通过，见[实际验证](../RETENTION_BUILD_READY_VERIFICATION.md)。
HTTP build未开放、完整L2未关闭，不合主线，不把原生专项等同完整生产交付。

后续ADR-0439已以真实零I/O反例证明确定冗余工作，再实施可选源回放预检，
使耗尽预算拒绝不先写工作区。5新/209相关共214不同用例、当前候选原默认
runtime29及Ready20/33/3、strict/static/原cross通过，见[最新验证](../RETENTION_REPLAY_PREFLIGHT_VERIFICATION.md)。
旧并发失败保留；不从当前候选通过推断全部间歇根因已修复，HTTP构建及
完整生命周期/客户端/生产认证目标保持不变。

保留策略已有四表分页制品、External Sort、强校验发布、Catalog WAL 事件、连续 delta、active runtime、
Artifact/Chunk/Claim 原子删除和 Deletion Ledger。它们不能等同于完整可用的产品生命周期：

1. `engine/retention_runtime/tests.rs` 仍通过私有构建器和手工 Catalog 事件准备 active generation；
   公开 API 仅有 `reap_retained_artifacts` 等业务动作，普通嵌入式/HTTP 使用者没有完整代际管理入口。
2. `retention_runtime/state.rs` 直接持有 `Arc<PagedRetentionOverlayProvider>`，catch-up 直接依赖
   `RetentionDeltaStore`；现有 `RetentionProvider` 是读接口，不是可替换的构建/打开/增量工厂。
3. `RetentionCatalog::records()` 克隆全部历史记录及最多 64 KiB 的每代 config；备份也使用该路径。
   不应把这种枚举复制到 health、分页管理、选择下一 generation 和 reclaim。
4. `open_active_candidate` 只接受 Active；不能为验证 Ready/Retired 而临时伪造 Active Catalog 状态。
5. backup 的 `ArtifactExportView` 只保存路径及证明，不自行拥有代际 lease。当前安全性来自
   `with_physical_backup_plan` 覆盖整个复制期间的 commit guard；不能在新增回收入口时破坏该约束。
6. `lock_commit` 是阻塞锁。构建、全量 scrub 和长距离追平若全部在锁内执行，会阻塞前台写入。

目标是完整交付 register/build/publish、activate、catch-up、rollback、reclaim、list/get、health、scrub 和
明确的失败代管理，并从 Rust、HTTP、SDK、MCP 贯通；同时保持算法可替换、资源上界、幂等和崩溃恢复。
本 ADR 不把设计或私有测试接线记为完成，也不提前开放 `production-complete`。

## 2. 范围与持久真相

Retention Catalog 继续代表**数据库级**派生投影；四表内所有业务记录仍带 tenant，reaper 的候选、依赖和
权威二次复核继续严格按 tenant 隔离。generation 回收不等于 Artifact 业务删除，更不等于备份物理删除证明。

复用现有六类 IntegrationOperation、统一 WAL/Storage authority 和状态机；另增加一个专用于 Failed 代际
废弃的 `DiscardFailedRetentionGenerations` 事件，不建立第二份任务真相：

```text
register -> Building -> publish -> Ready -> activate -> Active
                 |                  |                    |
                 +---- fail --------+                    +-- 被替换 -> Retired
                         |                                             |
                       Failed -> discard -> Reclaimed  rollback --------+ / reclaim -> Reclaimed
```

Published artifact 仍使用受保留的逻辑 namespace `retention`。由共通 ArtifactKey 构造器验证归属；
外部请求不得传路径、文件名、Manifest digest、publication proof、source digest 或自定 generation。
索引管理不能借用该 namespace 绕过 Retention Catalog。

既有 provider config/page wire 不因添加控制面而升级；逻辑类型搬迁必须保持规范字节和 golden 不变。
新增 Integration variant 由统一耐久记录严格解析，旧 reader 遇到未知操作失败关闭，不静默丢弃。
后续确需改变 wire 时另行设计明确版本，不为尚未发布的产品添加猜测式兼容分支。

## 3. 可扩展架构及依赖方向

### 3.1 逻辑合同与物理格式分离

`retention-api` 负责四表逻辑 key/value、record、source visitor、delta mutation/batch、lineage 与读/增量 SPI。
将现有相应逻辑类型下沉并由原模块 re-export；有序 key 的规范身份编码和 lineage 算法只保留一份。
页布局、locator、codec、树、External Sort plan 和八文件命名仍属于 `retention-paged`，不泄漏给 Engine 调度。
数据源返回逻辑 record；provider 自己计算编码 shape，其他算法不被迫接受分页树的物理参数。

增量接口至少提供 `apply`、watermark、lineage、容量/工作内存估计和父预算身份复核。一次 apply 必须
all-or-error；空业务 mutation 的控制提交也推进连续水位。不能只修改 atomic watermark 而跳过 lineage。

新增 `retention-runtime` 作为 provider-neutral 工厂注册、计划准入、构建/open/verify 的共通执行层：

- `RetentionGenerationProvider`：稳定 provider ID、格式/能力、选项规范化、绑定 generation/head、
  typed source profiling、build/open 内存计划、workspace producer 和 verified mutable instance；
- `PreparedRetentionBuild`：对象安全、不可变 descriptor/config/source binding/资源上界，拥有固定 source；
  provider 私有计划和 publication receipt 的解释封装在 adapter 内，不在 Engine 按 provider 字符串分支；
- `GovernedRetentionInstance`：持有实际父预算 reservation、artifact read lease、已验证的 provider 实例及证明；
  只有实际实例销毁后才归还 retained memory，不把逻辑计数清零当成 RSS 已回收。

注册表最多 64 个编译期可信工厂，以稳定 ID 唯一注册、构造后冻结。重复注册先拒绝且不替换旧值；未知 ID、
未知格式、能力缺项、无父预算或非规范 config 在文件 I/O 前拒绝。增加算法无需更改 Engine 生命周期分支。
首个 adapter 封装既有 `retention.paged`，内存 oracle 不得冒充具有 PersistentGeneration/FullArtifact 能力。

建议依赖方向如下，架构门禁必须验证无反向边：

```text
common / types / resource-api
             ^
        retention-api           index-api / page-codec / external-sort
             ^                               ^
        retention-runtime -------------------+
             ^
        retention-paged
             ^
        Engine composition root

retention-control-api -> retention-api / common / types
HTTP / SDK contract / MCP -> retention-control-api（不依赖分页算法）
retention-catalog -> retention-api（不依赖 runtime、control 或 paged）
```

`resource-api` 不反向引用 retention-api/catalog，避免现有 retention-api → resource-api 的依赖环。
生命周期 enum 下沉到 retention-api 后由 catalog re-export；公开 DTO 使用独立 control crate，不复制内部
Catalog 全结构或泄漏私有 provider config。构造器只在 composition root 注入 codec、父预算和受治理 I/O。

### 3.2 文件拆分

```text
crates/retention-api/src/         model、source、delta、provider；不含页算法
crates/retention-runtime/src/     registry、plan、admission、build、open、receipt
crates/retention-control-api/src/ request、response、validation、wire tests
crates/retention-paged/src/       原分页实现；新增 factory adapter，不复制 External Sort
src/engine/retention_control/    mod、register、build、activate、catch_up、reclaim、read、identity
src/engine/retention_runtime/    安装/逐提交同步/故障隔离，改持有受治理 SPI 实例
src/api/retention.rs             鉴权后的 DTO 分派；不含构建/状态转换算法
```

`engine.rs` 只添加模块声明、配置/字段和 composition；不继续堆积算法。新模块优先控制在数百行，
任何文件尽量不超过 3,000 行；测试按合同拆文件，不通过排除测试来绕过行数门禁。

## 4. 公开接口与易用性

| 操作 | Rust/HTTP 合同 | 持久影响 |
|---|---|---|
| 登记 | `register_retention_generation` / `POST /v1/retention/generations` | 一次 Building 提交，分配 generation、冻结 provider/config/target head |
| 构建并发布 | `build_retention_generation` / `POST /v1/retention/generations/{id}/build` | 完成构建、发布、重开、FullArtifact 后一次 Ready 提交 |
| 激活 | `activate_retention_generation` / `POST /v1/retention/activate` | expected-active CAS；一次切换提交 |
| 回滚 | `rollback_retention_generation` / `POST /v1/retention/rollback` | 仅 Retired，追平到当前 head 后 CAS；一次提交 |
| 追平 | `catch_up_retention_generation` / `POST /v1/retention/catch-up` | 易失候选/active runtime 的受治理重建；不伪造 Catalog 提交 |
| 回收计划 | `plan_retention_reclamation` / `POST /v1/retention/reclaim-plan` | 有界只读选择；空集合不提交 |
| 回收 | `reclaim_retention_generations` / `POST /v1/retention/reclaim` | 显式非空 generation 集合的单次原子提交，后续物理动作独立报告 |
| 终止失败代 | `fail_retention_generation` / `POST /v1/retention/generations/{id}/fail` | Building/Ready 的显式管理转换；Active/Retired 不允许 |
| 废弃失败代 | `discard_failed_retention_generations` / `POST /v1/retention/discard-failed` | 显式非空 Failed 集合，单次废弃事件后才允许物理隔离 |
| 目录与状态 | `retention_generations`、`retention_generation`、`retention_health` / 对应 GET | 只读；无 payload 扫描，无隐式 catch-up |
| 校验 | `scrub_retention_generation` / `POST /v1/retention/generations/{id}/scrub` | 只读 lease 下的显式完整校验；不自动激活/回收 |

登记和 build 分为两次显式持久动作，避免长构建持有全局提交锁，也使崩溃后 Building 状态可解释。
Python sync/async 与 TypeScript 提供 `create_retention_generation` 易用 helper：由一个调用者 key 派生
有界、域分离的 register/build 子 key，顺序执行并返回两次收据；不自动激活、不在超时后无限重试。
低层 API 仍可单独调用/恢复，helper 必须明确它不是两个阶段合并的一次原子事务。

请求全部 deny-unknown-fields；provider options 为带版本的规范 JSON，最大 64 KiB；内存、工作量、I/O、
deadline 和回收上限只能收紧服务器硬限制。单次分页/回收最多 256 条；默认分页 64 条；空回收请求拒绝。
使用既有 SDK 的整数精度、错误/重试和受限响应读取合同，不静默把 u64 截断为 JavaScript number。

所有耐久 mutation 使用现有 Integration 幂等账本，摘要包含操作版本、管理身份、generation、CAS、规范
options 和全部语义限制。先检查既有 key，再做重操作；同 key 内容漂移冲突。重放返回原 commit/原操作
响应，不从当前可能已 Retired/Reclaimed 的记录拼造旧响应。多 generation 结果从原耐久 operation 做
有界读取；health/current state 另行返回，不能混为幂等响应。

新增 `retention.read` / `retention.manage` 为数据库级权限，Action 位仅追加，不重排现有 bit。只有受信
system 管理身份可调用全库控制面；必须同时具备相应显式能力或已声明的全权限 owner 身份。
reader/writer/index_admin/operator 不因名字或旧 resource.manage 自动取得新权限。鉴权在 JSON 解析和
文件访问前完成；subject 来自实际 principal，不以请求体 tenant 或内部 `system` 字符串代替审计主体。
tenant 级 reaper 保持原权限和数据隔离。MCP 默认不暴露管理写工具；显式 allowlist 后才可使用。

## 5. 登记、构建、发布和失败恢复

登记在短 commit guard 内完成：静态校验及幂等检查 → 读取 next generation/固定 head → 工厂绑定规范
config → Building 事件 → 返回。构建 target 必须是实际存在的非零 authority head，沿用当前 source 合同；
全新 head=0 返回明确未就绪错误、不制造虚假的源摘要。head>0 且四表为空必须能构建合法空代际。
登记不扫描四表或创建最终制品，config 由服务端绑定 generation/head，客户端不能注入派生身份。

build 入口获取有界非排队 permit（每数据库最多一个昂贵 Retention build/open 准备动作）并冻结 Building
record。在 state/commit 锁外获取该 target 的固定 authority snapshot，复核 coverage，生成 source binding
和四表 profile。历史源不可用或已损坏时失败，不以当前 head 的数据替代。snapshot/历史读取的保护必须覆盖
profile、build 和最终 source 复核，不能假设只保存 head 数字就保留了历史。

执行顺序：

1. 静态 limits、父预算、profiler 工作内存先准入；扫描使用同一绝对 deadline 和累计工作/I/O 账本。
2. source shape 得到后，在创建 scratch/final 前冻结精确 memory、scratch、final、workspace 和设备容量计划。
3. 复用 External Sort、scratch 所有权、codec registry、Store staging、原子无覆盖安装和目录 fsync。
4. staging 完整结构/关系 scrub；发布收据必须匹配冻结 seed、四表计数、authority 和 config。
5. 从最终 namespace range 重开并执行 FullArtifact，证明发布后实际可读；这次必要重开验证不能用 staging
   的内存 receipt 代替。其结果封装为只属于该 artifact identity 的证明对象。
6. 再取得短 commit guard，复核原 Building 身份、幂等 key 和健康状态；一次 Ready 事件提交 artifact binding。

有界非排队 `try_lock_commit` 复用 writable/readiness/WAL 健康检查，锁忙返回稳定 retryable busy，不在
HTTP executor 内无限等待或忙循环。准备阶段已经消耗的 deadline 不因进入发布/验证阶段重新计时。

失败处理：

- transient memory/I/O/deadline/busy 不自动把 Building 变成 Failed；释放本次拥有的 scratch、permit 和内存，
  同 key 可重试。显式终止才写 Failed，并保存有界脱敏错误码。
- 发布后、Ready 前崩溃可能留下未绑定最终目录。重试必须匹配原 Building 的完整 seed/identity、验证所有
  文件与 authority 后才能采用；未知或冲突内容失败关闭，不覆盖/删除其他 generation，不静默换新 generation。
- 若旧 publication receipt 不能从受验证内容确定性重建，则隔离该**确切未绑定**制品，再按同冻结源重建；
  完成此恢复规则与故障测试前不得开放 API。禁止仅凭文件存在就补写 Ready。
- WAL append 结果不确定时沿用数据库 fence/reopen；不向客户端报告成功，也不先删可能已被提交引用的制品。
- Failed 且仍有 artifact binding 的制品继续参与 backup，直到独立 discard 事件证明已废弃；不能把它
  塞入只允许 Retired 的 reclaim 事件或当作孤儿删除。

## 6. 激活、回滚、追平和证明复用

候选 opener 显式区分 Ready、Retired 和 Active 重开前提；不修改临时 Catalog state 来通过旧 Active 检查。
先在锁外完整打开 base 并追平到固定 head，候选尚不可见；再于短提交锁内验证 expected-active CAS、候选
identity 和最新 head。最后增量追平有独立的小工作上限；差距过大则释放锁重新准备，整个重试仍受原期限
及总工作预算约束。不能在锁内从 base 重扫长期历史。

控制切换本身也占一个 commit。通过共通 Integration prepare/commit 边界构造**同一条**待持久化记录，
把该控制提交的空 delta batch 先应用到隔离候选；Catalog 的 verified_through 必须等于它自己的 commit。
只有 WAL/Storage/Catalog 成功后才安装该候选。安装失败或提交结果不确定时 fence，不能恢复旧指针却声称
已完成新代激活。旧 verified handle 在准备期间保持可用，旧 lease 自然释放后才允许物理回收。

原生启动首次 FullArtifact 和 catch-up 需要证明 base、authority chain 和 delta lineage。已经拥有该证明的
进程内实例可持有不可伪造、不可反序列化的 verified-prefix token，绑定 runtime epoch、generation、Manifest、
config、base/source digest、verified head 和 lineage。后续 catch-up 从 token 的 head 接续校验，不重复扫描
已证明的全量前缀；输入 token、父预算、provider watermark 任一不匹配即拒绝。

该 token 只证明已验证前缀和当前实例身份，不证明磁盘旧页此刻健康；显式 scrub、重开/恢复及失效 token
仍走完整验证。不能用 Merkle root 或一次旧 hash 代替未读历史字节的健康检查。健康探测只报告当前已知
Catalog/runtime 水位、lag、phase 和脱敏错误，不做隐式全库 hash。

## 7. 有界 Catalog、lease 与回收

Catalog 新增有界原语，不让调用者 `records().sort().take()`：

- `next_generation`：BTreeMap 末项 checked+1；溢出失败，无全历史复制；
- summary：维护总数/各状态数和 retained bytes，checked arithmetic；转换失败不改变计数；
- bounded page：按 generation range 遍历，限制**检查数**、返回数和编码字节；筛选不命中也推进扫描 cursor；
- bound-artifact visitor：只读 key/Manifest binding，无 config 克隆；backup 保持原一致性锁；
- reclaim-plan：相同有界扫描规则，返回已检查位置、eligible/busy/未满足 grace 原因，不持久化猜测结果。

分页 cursor 绑定 Catalog revision 与请求过滤条件。跨页期间目录发生转换则明确冲突并重启，避免把不同
状态快照拼成一个精确清单。Catalog revision 只随目录变化，不因普通业务提交失效；目录幂等重放不增量。

Catalog metadata 与输出缓冲均纳入父内存预算。显式限制 live/building/history entries、config 总字节；
Reclaimed tombstone 仍占历史空间，不能为了腾空间删除幂等和 recovery 真相。上限耗尽须在登记 WAL 前
背压；长稳 plan 用最大窗口/登记次数预检预算，不能开跑后才发现计划必然超界。历史归档如需改变耐久
表示，另行设计分页 authority，而不是在本切片添加无证明的内存淘汰。

共享 Artifact generation lease 以 `(ArtifactKey, Manifest digest)` 为身份，提供读 pin 与独占回收 claim；
检查与 claim 必须在同一状态机中原子完成，禁止 `Arc::strong_count` 检查后再删的竞态。复用/扩展共通
artifact 资源层，不能在 retention、index 和 backup 各造不互通的 lease 表。新 lock order 和所有异常释放
用测试冻结；read/scrub/build/reopen 句柄都必须持有相应 pin。

reclaim 请求显式列出最多 256 个唯一有序 generation。锁内全部验证 Retired、非 active、退休早于提交、
grace、backup/reader/build pin 和 identity；任何一项不满足则整批不提交，不静默跳过后报告成功。
先写 Reclaimed WAL，再按精确 key 隔离物理目录；失败留下可重试债务。重放同 key 返回原逻辑结果，
物理进展另报告 pending/quarantined/purged bytes。启动和后台仅根据耐久 Reclaimed 记录做有界协调。
空计划允许返回无候选，但不能调用空集合 Catalog reclaim，更不能虚报 commit 或回收字节。

Failed 废弃复用同一显式集合/lease/幂等/物理协调流程，但使用独立事件，原 reclaim 的 Retired 前提不放宽。
全部对象必须为 Failed 且非 active；转为 Reclaimed 后保留原 failure_code 和可选 artifact binding 作为来源证明。
Catalog 对 Reclaimed 分别校验退休回收和失败废弃两种合法形态：后者允许未产出 artifact，但必须保留合法
failure_code/reclaimed_at；绝不允许直接插入伪造终态。重放必须先经过原 Failed 事件再应用 discard。
无 artifact 的失败代只有逻辑废弃，不报告隔离或物理删除字节。该事件同样纳入 checkpoint/backup/恢复测试。

backup 继续复制每个未 Reclaimed 且有 binding 的代际，缺失/坏摘要导致备份失败；源 generation 回收
不能触碰已发布备份。现有覆盖复制全程的 commit guard 在有等效 pin 证明及竞争测试前不移除。
quarantine grace 复用现有 3,600..31,536,000 秒限制；清扫保留逐项数量、目录安全和 I/O/容量边界。

## 8. 性能、HDD 与可观测性

阶段计时至少分为 admission/lock wait、source profile、sort/spill/merge、final write、staging scrub、published
reopen、catch-up、Catalog commit、runtime install、reclaim/quarantine。记录行数、实际读写字节/调用数、
峰值预留、scratch/final、候选/检查数量；只含稳定标识和计数，不记录原文、凭据或用户文件路径。

目录 get/next/summary 不读取制品；page 的工作量 O(log N + examined_limit)、输出内存 O(page_limit)，
backup 的目录枚举额外内存 O(1)，不声称整个 BackupPlan 因此变为 O(1)。默认 build 并发 1，避免 HDD
多代 External Sort 争抢。profile 四表当前是多次权威 visitor，先准确观测，不为了减少扫描复制全库到内存。

所有 reservation 来自已有父预算，不额外创建孤立大预算；旧 active、新候选、scratch、verification 和在途
response 的重叠峰值必须一起准入。设备容量保护使用真实 allocation unit、应急预留和共通 governor；
释放逻辑 reservation 不代表物理临时文件已删除，两个指标分别验证。

CRC、BLAKE3、压缩和 SIMD 继续使用共通 registry 与已验证的 portable/hardware dispatch；本 ADR 不新增
持久编码分叉，不默认启用 io_uring/Direct I/O，也不声称控制面重构本身改善了磁盘吞吐。

在固定源码、相同 authority/config/预算下进行至少 30 对交替 A/B：1/1,024/65,536 代目录、空/稀疏/密集
四表、短/长 delta，比较克隆分配、实际扫描数、锁占用、吞吐、P50/P95/P99、RSS、读写放大与资源归零。
短 steady catch-up 应只检查新增区间；full scrub 必须仍读取其声明范围。无结果/失败样本不能从 SLA 分母
排除。编译可用 tmpfs；数据、scratch、备份和报告使用持久盘。共享 Virtual Disk 只给工程证据，物理 HDD
cold/warm/mixed 和原生 ARM64 的独立报告仍是硬门禁。

## 9. 测试、集成与发布门禁

1. SPI/registry：第二个独立测试 provider 覆盖 build/open/apply；重复/未知/缺能力在 I/O 前拒绝，
   预算身份和 descriptor/config/shape 漂移反例；搬迁后的 key/record/lineage/page golden 逐字节不变。
2. Catalog：空表、generation 溢出、page limit/字节界、筛选零命中、cursor 漂移、并发转换、计数守恒、
   visitor 中断/错误、无 config 全量克隆；所有失败保持原目录及 revision。
3. 幂等/状态：登记/Ready/激活/回滚/回收/Failed 每个提交前缀即时和重启重放；同 key 不同请求、错误
   expected-active、同代双构建、只读副本、源丢失及取消都不得产生额外代际/提交。
4. 故障：scratch、final、scrub、Store rename/fsync、Ready WAL、activation WAL/Storage、install、
   Reclaimed WAL 和 quarantine 各边界的 Error/panic/独立 Exit/TERM/KILL；证明旧 active 可用边界、
   不确定提交 fence、无悬空引用、原 generation 可恢复或可审计失败以及资源释放。
5. 权威语义：至少双 tenant、到期/未到期/legal hold、Chunk/Evidence/Claim 依赖、更新/删除/无关提交；
   Ready build → 激活 → 在线 delta → 第二代 → 回滚 → 回收 → checkpoint/reopen → backup/restore，
   每步 due/dependencies 与独立 authority oracle 相同，Deletion Ledger 不丢失且不伪造物理删除 proof。
6. 竞争：前台写入与长 build、CAS 变化、scrub/reclaim、backup/reclaim、旧 reader 与新 active；
   用 barrier/fault rendezvous 证明顺序，禁止用任意 sleep 让并发测试碰巧通过。
7. 接口：鉴权先于 body/I/O、跨 tenant 管理拒绝、真正的 audit subject、HTTP 取消/过载、OpenAPI/共享
   endpoint 清单、Rust/Python/TypeScript typed 对拍、五 SDK/ABI 清单与真实 daemon/MCP E2E。
8. 组合：固定 Rust 1.98.1、GCC `/usr/local/gcc-14.2.0` 和既定 ARM64 musl 工具链；fmt、架构、正式文档、
   文件行数、全 workspace/all-target/all-feature、strict Clippy、production 实际产物绑定整链重验。
9. 非功能：上述配对性能、进程 RSS、物理 HDD、原生 x86-64/ARM64 和跨架构制品互换、安全/fuzz/长稳；
   交叉编译不能替代原生执行，功能通过不能覆盖性能失败或基础设施未启动的 CI。

## 10. 按依赖推进的实施计划

1. 提交本设计与需求追踪；不改变正在运行的 `c9f652ff` 正式模型性能样本源码。
2. 实现独立 Catalog 有界查询/计数/visitor 合同及反例，替换备份复制式枚举；不先暴露未安全接通的 API。
3. 下沉逻辑 SPI、加入 immutable registry/分页 adapter/受治理 instance、拆分 candidate opener，证明原字节
   和原 reaper/backup/runtime 语义不变。
4. 实现短锁登记、锁外构建、发布恢复与完整幂等收据；随后实现 activation/rollback/verified-prefix catch-up。
5. 接通共通 lease、有界 reclaim/失败代管理、health/list/scrub 与启动协调，完成组合故障/竞争证据。
6. 接通 HTTP、SDK 易用 helper、MCP 显式工具、端点清单及真实 E2E，再做性能与双架构门禁。
7. 下一项详细设计把公开生命周期接入 Production Complete 的 retention 周期，并解决既有 reaper 的
   “单候选原子提交、整次响应随重试变化”与 WindowProgram 精确重放账本之间的合同；不得靠空 reaper
   或调用私有 fixture 冒充覆盖。连同 typed recovery、容量/daemon、backup 有界回收等余项一起关闭后，
   才能考虑开放完整 profile 并进行真实 24h/7d/30d 认证。

每一步分别报告已设计、已实现、分支专项、完整组合和生产认证，不将本 ADR 的完整接口目标缩减为容易
通过的单个 smoke。物理/原生基础设施不足时继续做可执行的软件工作，但对应硬门禁保持未完成。

## 当前实现进展（2026-10-07）

设计先以 `d1a2684c` 提交并推送，`e69461bc` 再先行细化第11节的分页/统计合同。随后仅在主线工作树编写
第 2 步的部分代码：独立 `read.rs` 提供 checked next-generation 和借用式 artifact inventory visitor，备份改用
visitor，保持整个复制期间的一致性锁；`page.rs` 实现三重有界分页、实例/revision/filter绑定续页与返回页
内存所有权；`statistics.rs` 为原状态转换维护原子统计/revision。未改变允许的生命周期转换或持久 wire，
Catalog 常驻历史整体父预算、工厂 SPI 和公开控制面仍未交付。

已编写 28 项新增目录测试及 2 项持久目录备份测试，覆盖 generation 溢出、Failed/Reclaimed 的 inventory 边界、
借用身份、visitor 失败/panic/poison、分页的三重上限/游标/parent-child内存、全状态统计/失败原子性/溢出、
Failed binding 的复制/恢复及缺失制品拒绝。既有checkpoint/重启/backup测试增加统计一致性断言；两项新增
备份测试使用 Catalog 专用 fixture，只证明备份引用集合，不替代真实分页 runtime 验收。
`e43ca14a`先行细化非阻塞准入后，再实现锁忙 retryable 拒绝及 poison 区分；新增竞争测试保证释放 writer，
六态完整目录在 336 种过滤/检查数/输出数/编码上限组合下做对照。

正式模型实验于01:35:43 UTC取得终态后才启动本次验证，未修改其受测分支或并行编译干扰采样。
Catalog全组件32项、Engine目录/备份5项及真实分页runtime 1项通过；全workspace严格Clippy、固定GCC
ARM64交叉、格式/架构/正式文档通过，链01:38:22 UTC退出0，随后源码提交为`d8268777`。
见[有界目录验证](../RETENTION_CATALOG_READ_VERIFICATION.md)的工作树文件哈希、实际产物与持久介质边界。
这是基础合同专项通过，**不代表完整公开生命周期、新完整组合、目录性能或生产认证完成**。

## 11. Catalog 分页/统计的先行细化

在实现下一部分前冻结如下内部合同，HTTP wire 仍由独立 control 层接通：

- `summary()` 返回固定大小 Copy 值：revision、total、六种 lifecycle 数量、provider config 的逻辑字节总数、
  未 Reclaimed artifact 的引用字节总数。字节是逻辑 inventory，不是 allocator/RSS 或空间删除证明。
  每次成功 Catalog mutation 只增加一次 revision（批量回收亦然）；先在局部副本 checked 计算全部统计，
  再一起更新记录/active/统计。失败和只读操作均不改变它；WAL 顺序重放确定性重建同一统计。
- `page(request, memory, work)` 默认返回64条、最多检查256条；硬上限返回256条、检查4,096条。
  检查数含筛选掉的记录，逐条消费同一个 ResourceBudget 的 candidate/deadline，避免结果上限冒充工作上限。
- 返回的 metadata 行仅含固定大小 generation/state/target/base/delta、可选 artifact 字节和生命周期 commit，
  以及 has_failure；不复制 config、完整 descriptor、摘要字符串或 failure 文本。详情通过单代 get 查询。
  行的紧凑 JSON 数组编码有独立、测试冻结的保守字节上界；不把该值称为整个 HTTP envelope 的实际字节数。
- page 在分配 Vec 前从调用者父池预留实际计划容量及固定控制开销，返回的不可 Clone page 拥有 reservation。
  rows 只借用访问，不提供丢失 reservation 的 into-Vec 接口；不足一行编码上界的请求拒绝，而不是返回永不
  前进的空续页。分页容量取条数与编码字节预算的较小值。
- page 使用非阻塞 Catalog 读锁准入；锁忙返回 retryable `RETENTION_CATALOG_BUSY`，不在进入第一次
  deadline 检查后无限等待锁。锁忙/poison/cursor拒绝均先于输出分配与 candidate 消耗，不加隐藏等待队列。
  旧备份 inventory visitor 仍保持其独立的一致性锁合同，不以此改动取消复制保护。
- continuation 绑定不可伪造的进程内 Catalog 实例标识、revision、筛选条件和最后完成检查的位置。
  标识是独立 Arc identity，移动 Catalog 不改变身份；cursor 无 Deserialize/public constructor，不能用于另一
  Catalog，即使 revision 和记录相同。它是进程内迭代合同，不是 HTTP 授权凭证；未来 HTTP 必须用有界
  continuation 服务绑定数据库/管理身份，不能直接把该 cursor 当作可跨进程 token。
- 无命中页面仍按已检查条数推进；通过最大 generation 判断是否还有后缀，不偷读额外一条而漏记工作。
  到达返回上限后不额外消费下一条。异常不返回部分页，但真实已检查数量仍从共享预算扣除，所有 page
  内存释放。跨 mutation 的旧 cursor 明确冲突，不能混合两版目录。

测试须覆盖六态统计/回收多项只增一次 revision、失败原子性/计数溢出、跨 Catalog/过滤/修订号拒绝、
稀疏命中与零命中连续分页、检查/输出/字节三重边界、parent/child 生命周期、deadline/工作不足、
最大整数与全部状态的 JSON 上界。Catalog 常驻历史 metadata 的整体父预算准入仍属后续未完成项，
不能用 page 的内存治理声称整个 Catalog 已受治理。

补充审查门禁：锁忙竞争测试必须有超时回收和 writer guard 无条件释放，不能让错误的阻塞实现挂死整组；
固定六态集合在多种 filter、examined/result/encoded 限额组合下与完整目录 oracle 对照，每页内存归零，
所有 continuation 检查位置最终精确覆盖同一目录且不漏项/重复。

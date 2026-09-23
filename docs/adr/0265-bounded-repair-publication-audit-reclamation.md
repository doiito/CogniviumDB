# ADR-0265：修复发布终态审计检查点与有界Journal回收

- 状态：Implemented；代码与本地自动化门禁已通过，双原生架构和物理HDD认证继续作为发布外部门禁
- 日期：2026-09-23
- 关联：ADR-0224、0235、0237、0263、0264

## 1. 问题与目标

ADR-0237把修复发布的不可逆步骤记录在workspace外双槽journal中，并故意保留
`CurrentVisible`终态journal，避免在调用方收到发布receipt前丢失唯一恢复证据。该选择关闭了发布原子性，
但不能作为长期运行方案：每次修复永久留下一个目录和三个控制文件，`staging/`枚举、启动校验、容量和
inventory成本会随历史修复次数增长；CURRENT继续推进后，旧终态journal也不能再用“CURRENT正好等于
source”这一瞬时事实验证。

本决策补齐以下生产合同：

1. 在回收终态journal前形成独立、耐久、规范且可读回的审计确认；
2. 本地审计状态和待回收命名空间均有常量空间上界，不建立无界历史目录；
3. 任意Error、panic或进程退出后，重开只接受可证明的旧状态或新状态；
4. 相同execution的恢复调用在journal已回收后仍可重新验证generation并返回一致receipt；
5. 旧版本遗留的终态journal在CURRENT已推进到其认证后代时仍可安全迁移，而非阻断打开；
6. 新增读写、allocation、metadata和deadline全部进入物理执行计划，不使用隐含余量。

审计检查点只保存最近一次已经确认的修复发布。完整长期审计历史由调用方持久化返回receipt或导出到外部
不可变审计系统；本地数据库不以无限增长的文件集合冒充外部WORM审计。

## 2. 模块边界

新增独立模块，继续执行单文件不超过3,000行的硬门禁：

```text
generation_store/
  repair_publish_audit.rs   # 固定最新检查点、规范摘要、原子发布、读回和恢复
  repair_publish_journal.rs # journal事实校验、终态快照和受控退休名称
  repair_publication.rs     # 发布/恢复编排，不拥有wire编码
```

`repair_publish_audit`不依赖Engine verifier实现，只持有复制层可验证身份。`repair_publication`在生成审计记录
前负责重新验证generation内容和语义，并在journal退休后才解除当前store的publication fence。普通generation
发布不写修复审计记录。

## 3. 固定最新审计检查点

根目录新增两个受控文件名：

```text
REPLICA-REPAIR-AUDIT.json
REPLICA-REPAIR-AUDIT.next
```

最终文件是canonical JSON，严格拒绝未知字段并受`max_control_bytes`限制。记录至少绑定：

- 格式版本和单调本地audit sequence；
- 前一audit digest（首条为空），形成可由外部receipt续接的摘要链；
- execution、basis/source generation和source receiver state digest；
- 旧generation名称、目标generation名称；
- publication bootstrap digest、终态slot digest和journal sequence；
- semantic profile digest及semantic receipt digest；
- Manifest文档digest、原执行deadline和记录自身digest。

自身digest使用独立domain和长度前缀编码逐字段计算，不把JSON字段顺序或平台表示作为身份。sequence为1时
前驱必须为空；后续发布必须以当前最终文件的sequence加1并绑定其digest。相同execution重试只接受逐字段
等价的已有记录，不允许覆盖为冲突身份。

发布协议为：清理并同步遗留`.next`；create-new `.next`；完整写入；sync文件；原子replace最终文件；sync根
目录；重新打开最终文件并逐字段/规范字节读回。replace前开始保持store fence，任何不确定结果都要求重开。
最终文件大小恒定受配置上限约束，长期空间为一个文件，不随修复次数增长。

## 4. Journal终态确认与退休

只有同时满足以下条件，journal才可进入退休：

1. bootstrap和两个相邻slot通过完整格式、摘要和名称绑定校验；
2. 选中slot严格为`CurrentVisible`；
3. candidate/workspace不存在，最终generation名称、规范Manifest和精确namespace与bootstrap一致；
4. CURRENT等于该source，或CURRENT的完整认证父链包含该source；后一条件只用于迁移已经成功、随后继续推进的
   旧终态journal，不能把`GenerationMoved`等非终态阶段向前猜测；
5. 当前审计检查点逐字段匹配该journal，或已按第3节发布并读回一个匹配检查点；
6. 调用路径已持有同一replica root独占锁，期间CURRENT和generation namespace不能并发变化。

退休名称为：

```text
staging/repair-publish-gc-<64位小写execution摘要>-<规范UUIDv7>/
```

协议依次执行no-replace rename、sync `staging/`、删除最多三个已由journal inventory证明的普通文件及目录、
再次sync `staging/`。启动恢复可仅凭严格名称和真实目录类型删除已经进入GC命名空间的部分残留；未知前缀、
非规范摘要/UUID、符号链接或特殊文件一律失败关闭。单个journal的成员数固定为三，因此递归删除不会把攻击者
构造的无界目录树纳入受信回收路径；实现应使用逐成员有界删除，而不是无界`remove_dir_all`。

正常发布和公开恢复API都只退休本次一个journal。启动迁移在完整枚举和验证所有私有命名空间后，按
source installed head、generation名称和execution摘要的稳定顺序处理，单次最多256个终态journal/GC残留；
超过上限返回稳定limit错误而不先做部分迁移。这个硬上限与全局`max_inventory_entries`同时生效。

## 5. 崩溃状态机

`CurrentVisible`之后增加以下耐久边界：

```text
terminal journal durable
  -> audit next created/written/synced
  -> audit replaced/root synced/read back
  -> journal renamed to private GC/staging synced
  -> bounded members removed/staging synced
```

- audit替换前退出：journal仍是权威证据，重开重新发布audit；
- audit replace后、root sync前退出：重开读取最终文件；若完整且匹配则继续，否则journal仍在且失败关闭保留证据；
- audit已耐久、journal rename前退出：两者共存，重开验证后继续退休；
- rename后退出：最终audit已经耐久，严格GC名称可完成删除；
- 删除任一成员后退出：启动按固定成员白名单删除余项并同步；
- 最终目录删除后、staging sync前退出：不存在journal是可接受结果，因为audit及generation已经耐久。

在journal被回收后，`recover_generation_repair_publication(execution)`从最新audit恢复：校验execution、加载并
完整证明目标generation、核对Manifest/receiver并重新执行调用方semantic verifier。新语义receipt的耗时、
读取量等观测字段允许与首次执行不同；audit中保留的原receipt digest是首次发布证据，不冒充新执行的digest。
恢复最后返回与原发布相同的旧/新generation、journal和audit身份以及本次新语义receipt。若最新audit属于其他execution，API返回明确的
“本地幂等窗口已推进”冲突，不扫描历史generation猜测执行身份。

## 6. 资源计划v7

execution plan升级为v7并显式增加：

- 一个最大`max_control_bytes` audit next allocation；最终audit已存在时replace仍按同时存在的next计费；
- audit旧记录读取、候选编码、最终读回的控制字节和resident峰值；
- audit create/write/sync/replace/root sync/readback；journal rename、staging双sync和最多三个成员unlink/rmdir；
- 启动迁移是独立maintenance操作，不从历史workspace借用已释放permit，但仍逐请求经过同一device governor。

CURRENT.next和AUDIT.next顺序存在，容量峰值可以复用同一控制文件allocation，但设备写入必须分别计数。
计划摘要domain升级为v7；旧v6在途workspace不得被新二进制静默解释为v7，升级前必须完成或显式清理旧任务。
这项格式变化不改变generation Manifest、Merkle sidecar或已发布generation的跨架构内容。

## 7. 验证门禁

1. audit codec golden、canonical round-trip、逐字段篡改、未知字段、超限、sequence/前驱和digest负例；
2. 相同execution幂等、不同身份冲突、旧audit摘要链和最终读回；
3. audit六个发布边界与journal退休四个边界的Error、panic、独立进程exit；
4. 每个case重开后CURRENT和generation完整，公开recover可重复返回相同receipt，journal/GC均最终消失；
5. CURRENT推进到认证后代的遗留终态journal可迁移；非后代、缺失generation、损坏Manifest或特殊GC成员零删除失败；
6. 257个待迁移项目在任何删除前触发上限；256个以内按稳定顺序收敛；
7. v7资源计划的audit容量、读写和metadata任一上限少1均在workspace I/O前拒绝；
8. 完整workspace测试、strict Clippy、release构建、架构/正式文档/toolchain门禁；x86-64与ARM64原生CI；
9. 持久硬盘上的修复发布/重开延迟与metadata请求基线，不使用`/tmp`结果替代HDD证据。

## 8. 实现与验证证据

- 固定最新audit、摘要链、v7资源计划、后代认证迁移、严格GC命名空间和256项启动回收上限均已实现；
- 修复发布41个故障注入位置分别通过Error、panic和独立进程exit矩阵，重开后收敛到完整可验证状态；
- `cognivium-replication-local`全目标175项测试通过，修复HTTP E2E 6项通过；
- 完整workspace全目标/全feature测试、strict Clippy、release全目标构建、格式、架构、正式文档和工具链门禁通过；
- 257项拒绝、审计损坏、未知GC成员以及CURRENT推进到认证后代等关键负路径均有自动化测试；
- 本地执行环境为原生x86-64。ARM64原生CI和物理HDD时延/metadata基线仍须在对应硬件执行，测试程序明确拒绝
  使用`/tmp`等内存文件系统报告替代该证据。

## 9. 不在本决策内

- 外部WORM审计、签名时间戳和跨主机审计汇聚；
- 自动failover、共识、同步复制或跨副本全局journal；
- 以io_uring、Direct I/O、自定义SIMD或更改压缩默认值掩盖控制路径开销；这些仍需独立双架构及物理HDD证据。

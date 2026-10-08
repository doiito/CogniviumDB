# WAL前绑定回收整批准入验证

- 日期：2026-10-08
- 先行设计：ADR-0412/0414及本轮ADR-0415 fad94ce2，组合故障细化df936055
- 实现：83b13ed0；夹具修正b7c6fecc/ef73e544；健康判定修复35f9ae69
- 状态：独立分支功能单元及对应验证通过，未合入主线；不是全产品L3/N认证

## 已实现的生产合同

独立artifact_reclamation模块统一generic Retention Retired、Failed及Index
回收。Catalog借用式selected visitor不复制历史/config；Index readonly
canonical preflight与apply共用Retired成员规则。身份Vec与claim Vec从原
LocalArtifactStore load账户/原父池预付，一次fallible容量分配，最多256项。
全部实际exclusive claim及key/Manifest digest绑定取得后才构造audit/outbox、
准备Storage和append WAL；失败Drop首项等全部保护，原状态及幂等不提交。
共用一次deadline，并与实际outer observer更紧期限相交，不补充配额或读payload。

已知提交、应用、同步和完整Storage/WAL健康成功后消费claim，不重取自己的锁。
WAL错误/unwind/不确定、发布或同步故障只释放保护并保留必要物理内容。
新物理收据更新一次指标；Index finish排除同次fresh提交，再与历史债务报告
合并，避免丢失字节、立即二次隔离或重复pending。Index政策选中集合在WAL
前canonical排序，修复多代逆序payload导致apply后不一致的缺口。既有已知
reader skip、commit-age/保留策略、请求摘要/replay及wire保留。

## 实际阶段，保留全部失败

### 首次构建

b7c6fecc，证据adr-0415.batch.14Rb9wGP，handle41593于13:21:48 UTC
终态101。fmt通过，构建因测试跨模块disk_files可见性失败；没有执行本轮
测试。原源码/runner在修改前复核通过。ef73e544只修复测试helper可见性。

### 整批功能单元L1/L2

ef73e544，证据adr-0415.corrected.MUayzPNp，handle35521于13:24:34 UTC
终态0。实际五个lib由Cargo JSON绑定、inventory匹配，默认并发执行；没有
重复已执行子集。覆盖如下：

| 实际范围 | 通过 | 忽略 |
|---|---:|---:|
| 原8aeeaf3c独立escaped source失败反例 | 1 | 0 |
| 新整批原子性/预算/真实Index/WAL error与unwind | 7 | 0 |
| Index Catalog（新3项及其余） | 16 | 1 |
| Retention Catalog（新1项及其余） | 49 | 0 |
| governor（新期限交集1项及其余） | 80 | 4 |
| LocalArtifactStore完整lib | 107 | 4 |
| 选中的Retention/持久Index/Memory/Index HTTP消费者 | 29 | 0 |

本阶段289通过/9忽略，五包all-target/all-feature strict通过。原反例的后续
WAL/Storage/Catalog/delivery/幂等及全盘字节不变、last-drop后同key成功与replay、
绑定Failed隔离/Ready保护断言现在真正执行并通过，不抹除8aeeaf3c旧失败。
新真实双绑定第二项忙/Manifest损坏证明首claim释放；原load父池只剩1字节、
candidate/I/O/deadline及readonly拒绝零FS；sealed逃逸账本消费只报pending。
真实持久Index双代回收字节由实际文件长度对拍，不重计指标。WAL FrameWritten/
DataSynced各Error/Panic四场景保持原内容并释放保护，重开恢复真实提交。

### 真实Retired组合及新故障反例

9aa1651f，证据adr-0415.stage3.WdbZvOdV，handle26462于13:30:41 UTC
构建101，测试缺少ArtifactStore trait import，实际两项未运行。55d277bd
只修复import。证据adr-0415.stage3-case.stdue9iW，handle93871于13:32:33 UTC
终态101：真实健康四表build factory、三代激活、双Retired加Active、第二项
独立source拒绝及释放后重试、精确字节、Active查询、checkpoint/backup/
restore/replay的一项通过；Storage post-WAL BeforeReplace故障的一项失败。

失败明确为Storage已fenced却仍隔离6,230 bytes，预期quarantined_bytes=0；
这证明仅Engine atomic ready不是完整健康判断。原反例/源文件/runner/程序
摘要在修复前复核并保留，不能将本阶段记作通过。

### 健康修复及缺失消费者补验

35f9ae69改为共通Database.is_ready，纳入实际Storage与WAL健康。证据
adr-0415.health.lFlZpLT4，handle73110于13:35:48 UTC终态0：

- 原Storage故障反例1通过：逻辑提交仍真实成功、fresh Index pending精确2、
  零隔离字节、指标仅加2、原artifact可读、故障期间重试拒绝；重开协调后
  同key重放保持原commit，不制造新提交。
- 健康Retired组合1通过，新条件仍允许正确隔离且Active与恢复/备份正常。
- 受影响完成/Retention Catalog Engine合同18通过，补缺的通用资源/Context/
  Memory feedback/consolidation/semantic及publication调用方31通过。
- fmt/architecture/formal、Root all-target/all-feature strict与原固定GCC14.2.0/
  musl脚本的全workspace ARM64 cross通过。

本阶段51通过/0忽略；与首轮有重复覆盖且源码不同，不相加声称新HEAD完整
workspace通过。首轮未受影响模块继续绑定ef73e544，不重新跑整组289项。
Rust1.98.1、原GCC/交叉链、jobs2、8GiB容量保护、原期限/cap/默认并发不变。
TMPDIR为持久ext4/Virtual Disk，不是物理HDD；cross不是原生ARM64运行。
每阶段冻结HEAD/源码/新文件集，实际程序初次绑定、终态复核，后续构建可以
覆盖warm target，历史结果仍按该阶段原身份而非当前程序路径复用。

阶段账本SHA256依次为：

```text
batch.14Rb9wGP        5618ae3b0fc1fb53f18df8d074ed3a86faa774fb69f6bdfff443e776ef1c11f8
corrected.MUayzPNp    eb5816dd9070813837ab4c85939f989027b1c569ec30eb34c55de92998e56b8c
stage3.WdbZvOdV       0dddf096404681814d482c18c1c6b7400c3092cb3e4483ee77ba8b23420c8736
stage3-case.stdue9iW   f16f16dc55a8f8b0492c160572e990a225b053cfb53694ea1dffe83980de509c
health.lFlZpLT4       df4e750aa0cb2972f27b73098e3f7a0c619b2a558a41df9c2f9e9812af5f0ea5
```

## 仍未关闭

随后ADR-0416补齐generic Failed的实际退出/TERM/KILL、七目录边界Error/Panic
及公共Index Error、独立reader四种结束，见[实际矩阵](RECLAMATION_TRANSITION_MATRIX_VERIFICATION.md)。
该有限覆盖不替代所有生命周期组合或真实断电。有界全局quarantine债务/
恢复、旧Index政策全历史选择预算、Catalog常驻历史父预算、Ready-before-WAL
收养/恢复及公开Retention HTTP/SDK/MCP生命周期仍未完整交付。
原主线ab409263完整L3的RecoveryPack 1ms准入失败未关闭；新稳定主线组合的
L3、真实模型/质量/RSS/性能、双原生及互换、物理HDD、安全/长稳仍待验证。
隔离不等于purge/free space，Manifest绑定不等于当前FullArtifact健康。
全产品仍execution_ready=false，不能用本功能单元通过替代原始全部生产需求。

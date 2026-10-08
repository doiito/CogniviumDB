# ADR-0417：有界回收恢复会话及命名空间耐久屏障

- 日期：2026-10-08
- 状态：Accepted / Local及Engine接线已实现，组合消费者期限失败仍开放；全局分页续跑待实现
- 基线：retention-runtime-spi a434ec13；继承0412/0415/0416
- 最终范围：有界全局债务恢复；按底层会话、Catalog分页、Engine续跑逐步交付

## 问题与账本选择

现有Index恢复用contains=false直接跳过，未证明先前rename的两个父目录完成
sync。Failed/Retired的全局债务协调和旧全历史clone同样尚未闭环。
Catalog的Reclaimed和原artifact identity本已通过WAL/checkpoint耐久保存，
可作为恢复债务的权威账本；隔离目录保存物理转换结果。再加每项intent文件
会增加HDD的write/file-sync/parent-sync以及清理同步，仍需Catalog交叉核对。
本设计复用现有权威账本，不增加长期lease表、持久格式或新兼容路径。

已移动项的同步债务无需扫描所有quarantine成员或重新hash payload：只要
在真实独占命名空间保护下完成generations与quarantine两个父sync，先前
移动可见性就得到耐久补偿。之后原目录缺失只能返回AbsentAfterBarrier，
不报告新隔离bytes、FullArtifact健康、purge或free space。仍在原处的项须
取得实际exclusive并复核Catalog key/digest，再隔离。错误保留可重试债务。

## 模块与SPI

新增ArtifactReclamationRecovery SPI，独立文件；ArtifactStore新增默认
unsupported的begin_reclamation_recovery。返回借用Store和原&mutResourceBudget
的不可Clone/Deserialize会话；整个会话独占借用预算，调用方不能为每项重置
candidate/I/O。reconcile(key,digest,reason)消费一次candidate，返回
Quarantined(receipt)或AbsentAfterBarrier；未知适配器不可假装同步成功。

Local独立reclamation_recovery与quarantine_namespace模块。会话持命名空间
真实OS exclusive、原captured write governor/context/绝对deadline、原load
父池费用与&mut预算。普通/预付/bound隔离、uncertain publish、purge均采用
相同namespace锁协议，不能留下绕过屏障的本地正常写路径。

底层nofollow目录open及dev/inode比较抽成共享protected_directory工具。
namespace guard保留两个真实父目录FD；sync在原governed metadata闭包中
作用于已验证FD，不跟随替换后的软链接。before/after hook复用0416实际
同步边界；并发保护不能替代身份复核或硬件断电证明。

## 资源、锁顺序与期限

会话收费在所有path/Box/FD/I/O前；固定namespace控制和路径费用由原load
账户reserve_reconcile，保留直到guard及会话释放，不创建新池。
普通exclusive费用补足namespace/path控制工作；PreparedQuarantine在准备
阶段一次预付，消费时仅剩1字节仍不再申请namespace内存。Shared reader
保护费用不增加未使用的quarantine工作域。bound claim既有固定工作包络
复核足够，仍逐Manifest临时收费，不把费用移到孤立账户。

begin拒绝零candidate、readonly、sealed及过期，再捕获原账户；deadline取
调用者与原observer更紧值并冻结。所有reconcile、身份读取、rename及sync
使用同一捕获账户/context/窗口，即使逃逸到另一线程仍不换账户或延长期限。
共通Manifest parser增加内部operation参数，普通export/claim行为不变。

普通隔离为generation exclusive → namespace exclusive；恢复会话先namespace
exclusive → generation exclusive。两者均OS try-lock，冲突立即返回retryable
busy并释放部分owner，不等待另一把锁，避免反向阻塞形成死锁。
session直接复用已持有namespace的内部move，不重取自身namespace锁。
所有费用在对应FD/路径/Box释放之后Drop；unwind/进程退出释放保护。

begin成功需两个父目录真正sync完成；任何失败不返回会话/成功屏障。
reconcile在原预算先扣candidate，治理存在性metadata；缺失时复核父目录
身份后返回AbsentAfterBarrier；存在时复用已准入candidate的bound factory，
完整绑定后移动、双sync并返回原精确字节。原目录检测不是无预算contains。

## 分步实现与验证

1. 提交本设计，先实现SPI、namespace协议与捕获账户的Local会话。L1验证
   真实已移动但原sync失败的屏障重试、4个sync边界Error/Panic、绑定source
   正常移动/错误digest/独立reader忙、累计candidate/I/O、父池不足零FS、
   只读/sealed/更紧期限、逃逸账户、namespace竞争和prepared一字节合同。
2. 用共通SPI替换现有Index writable恢复的contains/quarantine判断，至少
   证明旧反例：原目录缺失但屏障失败仍pending；成功补偿后不重复bytes。
   read-only模式仍不创建、rename或sync；不把旧全历史clone声称有界完成。
3. 继续设计Catalog借用式有界debt page/cursor及父收费选择集合，覆盖Index
   与Retention Retired/Failed；实现Engine共享后台续跑、重启游标重建、
   pending重试/准确指标及受限purge。消除全历史clone与无限namespace扫描
   后才声明有界全局协调完成；公开生命周期控制面仍独立交付。

稳定单元一次L2：Index API/Local、prepared/claim/实际fault矩阵、Engine
reclamation/startup/immutable consumers及strict/default/cross；中间修改先
原失败项，不重复workspace/production/全SDK/E2E。后续稳定主线再L3。
新namespace协议需实际并发/跨进程验证，保留原deadline/cap/并发和有限场景数。
性能仅先记录固定sync与metadata工作量；双原生/HDD/混合干扰与原30对N认证
仍开放，没有测量不宣称固定收益。全部原始生产目标保持，execution_ready=false。

## 首轮模块反例后的细化

d942544f新恢复11项/1 child忽略通过，但原Local模块105通过/2失败/4忽略：
shared guard的ARTIFACT_CLAIM_MODE被namespace费用检查遮蔽；旧inventory精确
计量仍为65+6，而新协议实际65+25。先保持失败/源码/程序证据，再修复：
claim的只读mode验证提前且不做I/O；随后仍在namespace下复核source inode。

私有父目录FD不会被替换/提取；open阶段各取一次dev/inode存成固定identity，
后续只治理named metadata并比较该identity，不重复fstat不变FD。两父路径每次
revalidate仍2次准入，错误/替换失败关闭；保留before rename及每次sync复核。
消除6次重复fstat，消费单项共65+19：namespace open/try-lock/首次identity7，
source identity2，三组namespace复核6，inventory open1，rename1，双sync2。
原测试改为该逐项审计的精确19，不改任何运行quota/cap/deadline或inventory
4097边界/64-entry量子。定点重跑两个原失败，再补未执行API/strict；新session
测试因共享identity工具改动再次验证。未受影响105项继续绑定原实际候选。

## Engine接线细化（实现前）

Local c63bc314实际handle65654于14:53:47 UTC终态0，源码/runner/两个程序SHA
复核一致：恢复11通过/1 child忽略，原失败2通过，直接消费者31通过/1 child
忽略，API44通过，组件strict通过；不将其记为Engine、全局债务或L3/N通过。

先添加真实公共Index两代回收的反例：Renamed处panic，WAL/Storage/Catalog已
commit，第一代已移动未sync、第二代仍在原处。随后注入BeforeGenerationsSync
错误，要求恢复报告pending=2、新隔离count/bytes=0，第二代仍原位；原实现
会跳过第一代并移动第二代后才sync失败，不能将其记作恢复完成。保存实际
失败后才接线，不以人工构造Catalog或伪receipt替代真实耐久请求。

把历史Index恢复提取为indexes/reclamation_recovery独立模块，保留原入口。
只读模式继续contains检测且绝不启动write session。写模式先筛选Reclaimed
且artifact存在的记录，保留index filter和fresh excluded_commit；空集不做
sync。非空集启动一个借用预算的session，begin错误令整个选择集pending，
不进入逐项move；成功后逐项传Catalog原key/digest，只计Quarantined精确
receipt，AbsentAfterBarrier不计新bytes。unsupported适配器失败关闭，不
回退旧无绑定quarantine。Manifest不符/reader忙/窗口耗尽均保留pending。

两个真实调用方显式传绝对Deadline：启动和历史请求分别用原governor
default_wait_millis建立一次窗口；Local捕获原outer observer取更紧值。
预算candidate等于本次已选择的实际记录数量，I/O checked_mul实际数量与
现有MAX_MANIFEST_BYTES+1，不引入无限allowance或每项重置。超过整数范围
返回稳定错误。当前all_records的历史clone、state读锁跨I/O、扫描成本仍
明确开放，在第3步借用分页/父收费选择集合中消除，不能宣称全局有界完成。

L1先跑上述原反例，再验证digest拒绝、独立reader busy、deadline拒绝和
不可变零写、无债务零sync。稳定L2覆盖原8个batch、Retired/Failed相关合同、
0416真实fault/process矩阵、启动与immutable consumers，root严格default/
all-features及固定ARM64 cross。不重复全workspace/production/全SDK/E2E。

实际按25909ed1先设计、234aceaf验证旧pending=1/2反例101，再3a0da8fc接线。
815c319b新合同5和原batch/88场矩阵14通过/1 child忽略，Retention11通过/
1期限失败；精确原程序单项诊断通过不能关闭原默认并发组合失败。补缺16项
启动/请求、18项默认消费者、strict/default及原cross终态0；具体受测身份、
全部真实失败与未执行项见[验证记录](../RECLAMATION_RECOVERY_SESSION_VERIFICATION.md)。
本设计第3步仍待实现，不声明有界全局债务或全产品完成。

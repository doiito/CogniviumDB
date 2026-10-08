# ADR-0408：共通制品代际读保护与独占物理回收

- 日期：2026-10-08
- 状态：5fe73630先行设计，c68a678f物理基础13项L1通过；740aad98细化/c21f5519备份接线7项L1通过，strict通过；L2/组合与非功能未完成
- 基线：74e5d6ab；主线同一源码L3独立冻结运行，不修改它
- 关联：ADR-0387共享lease目标；全部公开生命周期及生产认证目标保持不变

## 当前缺口和最终合同

现有range snapshot只拥有数据文件描述符，独立克隆source不拥有snapshot内存预约；
quarantine没有读保护，索引逻辑回收依赖strong_count检查且后续才做物理隔离。
ExportView要求调用者自行pin；备份目前依赖覆盖复制全程的数据库commit guard。
不能把上述安排称为跨Store/跨进程共享claim，也不能提前移除备份一致性锁。

最终要求是所有真实索引、Retention、scrub、export/backup读取共享同一代际保护；
逻辑回收在WAL前获得明确identity的独占claim，物理隔离/删除必须持有它。失败、
展开、进程退出后释放，未知/不确定身份失败关闭，不能先检查引用数再另行删除。

## 共通物理保护设计

采用已发布generation目录自身的OS文件锁，不创建第二份不互通的内存lease表、
sidecar或长期增长的锁文件。目录inode稳定穿过原子隔离rename，且不依赖可能已
损坏/缺失的Manifest；同根的独立Store实例、路径别名和独立进程自然共用锁域。
Manifest digest仍必须在共享锁保护内验证，不能把目录锁代替制品完整性证明。

1. 共通file-lock拥有型guard采用非阻塞shared/exclusive，不等待或忙循环。
2. 本地Store的独立generation_lock模块先从实际load父池预约固定guard及路径
   工作空间，再以受治理metadata操作执行NOFOLLOW/DIRECTORY/CLOEXEC打开、
   OS try-lock和打开后path/descriptor inode复核；不是mtime/长度身份。
3. 锁忙返回retryable ARTIFACT_GENERATION_BUSY；不支持的平台/文件系统明确
   失败，不静默降级到本进程引用数。Unix实现覆盖Linux x86-64/ARM64，非Unix
   暂时返回明确unsupported，不能据此声称其它平台通过。
4. export_view在读Manifest和枚举之前获取shared guard并拥有它；eager open保持
   guard直到所有文件读取/校验完成。完整复制出的eager payload不再依赖磁盘。
5. range snapshot和每个独立ArtifactByteSource共享guard及实际retained reservation；
   snapshot销毁不能提前解除source保护或归还其内存。出错不产生半开snapshot。
6. quarantine在任何rename前获取exclusive并复核目录；持有至两个父sync及回执。
   sweep对确切quarantine目录同样获取exclusive，持有至删除及父sync；锁忙报错，
   不把未删内容计作purged。未知年龄/不安全目录原拒绝规则不改变。
7. uncertain publish在最终目录原子安装失败路径也使用共通exclusive；如被reader
   持有则不移动，沿用原未确定状态，不报告成功或覆盖他人目录。

没有共享全局mutex及每次读取锁；锁只在generation打开/隔离/清扫取得，positioned
read及SIMD内核保持原路径。不改文件/Manifest格式、必要fsync、budget/deadline。
OS锁只协调遵守本协议的库/进程，不能防止具有文件系统写权限的外部恶意篡改；
摘要/范围/安全目录校验及数据库独占进程锁仍保留。获取OS锁前不得持有另一代际
独占claim等待它；try-lock忙立即退出，所有锁顺序和原consumer回归显式验证。

## 后续真实生命周期接线（不能因基础模块通过而关闭）

物理pin基础完成后，备份需要持有同一guard覆盖整个实际复制，且新增pin集合内存
必须计入现有父预算，不能只把ExportView pin提早drop；commit guard在证明等效
一致性前不移除。Index/Retention公开逻辑回收需要有界显式集合、preWAL all-or-error
claim、runtime释放策略和耐久后可重试物理债务，不能直接删掉旧strong_count检查
后声称完整解决。生命周期API/SDK/MCP、grace/Ready恢复和历史预算继续按ADR-0387实现。

## 验证层级及顺序

先提交设计，再增加旧实现拒绝不了的真实read-versus-quarantine反例，保留失败，
再实施共通模块和真实physical调用方。L1包括独立Store、source escape、snapshot
clone、两个reader、错误/unwind释放、NOFOLLOW/身份改变、内存拒绝零I/O及锁忙
零rename/零sync。实际文件位于持久TMPDIR，不用tmpfs测试证明HDD速度。

功能单元完成做L2 artifact/file-lock及runtime/Engine/备份直接消费者、原发布
故障矩阵与严格检查；目录锁跨进程退出/kill及原ARM64交叉分开记账。主线0407
运行期间不并行做同盘重型故障/性能测量；本轮小迭代只L0/L1，合适节点一次L2。
正式双原生、物理HDD、性能配对、安全与长期门禁独立，不能用软件模块通过替代。

## 备份所有权细化（在对应实现之前）

实际publisher消费BackupPlan后逐文件复制，Engine原export view会在构建清单时
销毁，不能只在PhysicalBackupPlan外层放pin而让可被移动的plan丢失保护。
新增backup-local独立source_owners模块：BackupPlan拥有可选的有界类型擦除
Arc owner集合，最多原max_files（硬上限65,536），不反向依赖制品算法或Engine。
调用者显式提供已有父预算；没有父预算的计划拒绝附加owner，不生成独立预算。

集合容量增长在分配前预约旧Vec与新Vec重叠峰值，fallible reserve后按实际capacity
复核保留费用；错误/unwind释放，完整复制/目标复核/最终发布之前不drop owners。
原BackupSource及磁盘Manifest wire不改。ExportView提供只读opaque source_owner
克隆接口，无法拿出lock/file或改保护身份；Engine构建清单先把该owner放入plan，
再加入真实文件。仍保留原commit guard、一致性语义和外部Storage/replication leases。

L1新增集合上限/无父预算/内存拒绝/实际capacity/Drop及publisher复制错误/验证
panic所有权释放；Engine真实清单在导出局部view已销毁后仍能拒绝另一Store隔离，
计划drop后才允许。完整备份恢复、Retention与索引消费者及真实故障属于后续L2；
不在这一局部迭代重跑主线workspace、production或多配置E2E。

实际旧反例失败及两个单元的输入/程序/阶段终态见
[共享保护验证](../SHARED_ARTIFACT_PROTECTION_VERIFICATION.md)。基础L1不等于
跨进程/native ARM64、完整backup恢复、逻辑WAL前claim或全产品验收完成。

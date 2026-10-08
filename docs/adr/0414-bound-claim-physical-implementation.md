# ADR-0414：绑定claim的物理实现细节

- 日期：2026-10-08
- 状态：先行设计后Stage1已实现并验证；generic原反例旧失败保留，随后ADR-0415接线修复及组合专项通过
- 基线：0a094e4a；复用已验证的ADR-0413期限工具

## 模块与身份

新增index-api/reclamation_claim SPI；Local独立reclamation_claim、bound_manifest
及quarantine_inventory模块。claim不Clone/序列化，持有实际exclusive目录
guard、收费的key/digest和调用者原deadline。目录guard保存锁模式，只有
exclusive可以交给共享隔离函数；持锁重验路径inode，不通过重新加锁授权。

bound_manifest抽取export原canonical body/seed key/摘要校验与原工作费用。
载入结果持有manifest working reservation，直到export消费或claim提取
固定身份后释放。不保留原始bytes到claim，不把Manifest绑定称为payload健康。
读Manifest的open和fd metadata纳入治理，NOFOLLOW/CLOEXEC/NONBLOCK防止
叶节点变成symlink/FIFO时跟随或阻塞；核对原观察与fd的inode和长度。
claim从原ResourceBudget扣除一项candidate及Manifest长度+一字节EOF探针，
预算消费先于数据读取。原export不引入新请求期限，保持已有格式和内存边界。

## 隔离、内存与失败

统一普通/预付/已持有exclusive的真实rename与两父sync代码。普通隔离继续
原checked_tree_bytes行为；claim使用同一绝对deadline的有界平面inventory，
64项一组metadata admission、最多原4097项，不读payload、不递归、不积累
目录Vec/排序表。实际regular file长度计数，损坏/嵌套/过量内容无法证明字节
时只返回零字节，不把Catalog估计当实际回收量；治理/期限失败则不继续移动。
独占claim的初始收费覆盖key/digest/Box/Arc/guard和固定inventory工作区与
路径并存，原load父池准入先于分配/FS，隔离不再申请guard内存。

同步rename/sync不能硬中断：迟到或sync失败不返回成功receipt，也不撤销
已发生的移动。调用者必须保留物理pending并继续恢复/债务处理，不能按
逻辑Reclaimed虚报purged空间；有界全局债务与启动恢复是后续仍开放工作。

## 验证层级

Stage1 L1：独立Store/逃逸source忙，claim阻止新reader/export/backup pin，
消费不自锁、原父池只剩1字节仍能隔离、丢弃/unwind释放；wrong key/digest/
canonical重算身份/损坏Manifest拒绝且无payload读取；NOFOLLOW；candidate/
I/O/Manifest内存/deadline及更紧outer限制；锁后路径inode变化拒绝；损坏
payload仍只证明绑定身份。成功字节由实际平面inventory对拍，不当作purge。
然后一次SPI/Local及实际消费者L2、strict/固定cross；不为每个编辑重跑L3。
Stage1通过仍不关闭generic Retired/Failed/Index WAL前all-or-error或公开API。

## 逃逸claim的作用域绑定

claim可Send且可能在原scoped operation返回后消费；只保存deadline会丢失
原outer累积I/O账本。因此共通governor增加capture_write_operation：复用
实际observer/domain且验证write允许、未sealed/过期，不安装新scope或配额。
exclusive guard持有该handle和原IoContext，隔离即使换线程/退出TLS也继续
扣原账本；新scope若与原observer冲突则拒绝，不静默切换。最后Drop释放
observer真实父内存。readonly scope不得取得回收exclusive或发生rename。
现有shared默认路径不额外捕获observer，不改变escaped reader旧生命周期。

真实phase及保留失败见[验证记录](../BOUND_RECLAMATION_CLAIM_VERIFICATION.md)。

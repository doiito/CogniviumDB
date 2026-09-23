# ADR-0239：Storage不可变打开与有界内存WAL重放

- 状态：Partial implementation；Storage只读打开和内存重放已接入Engine，完整零写入/资源认证仍开放
- 日期：2026-09-22
- 关联：ADR-0238、0237、0112

## 1. 问题与边界

`ReadOnlyReplica`已使用只读WAL和索引artifact句柄，但`LocalStorage::open_with_resources`仍创建
`base/`，同步Manifest与目录，并在启动时隔离或清扫文件。Engine恢复时还把尚未checkpoint的WAL
记录通过通用`prepare/publish`写入Storage；该路径在内存压力或freeze阈值到达时可能发布新文件。
只跳过启动清理不能形成候选零写入证明，也不能简单拒绝所有WAL尾部：正常generation可以合法包含
未checkpoint但已提交的记录。

## 2. 接口和模块边界

Storage新增`open_existing_read_only_with_resources`，返回带不可复制只读状态的同一provider。
通用`StorageEngine::prepare/publish/checkpoint/checkpoint_range`以及公开flush/compact/reclaim在该状态下
于任何I/O前返回`STORAGE_READ_ONLY`。Engine恢复仅可调用单独的
`replay_read_only_verified(batch, receipt)`；该入口只接受只读句柄、连续commit与精确durable LSN，
复用已校验batch构造和delta root安装，但永不执行freeze、compaction、reclaim或目录同步。
内存容量不足时失败关闭，不做文件回退。普通可写路径的已发布格式、恢复顺序和维护策略不变。

`lifecycle`增加只读namespace验证：`base/`不存在时只允许空Manifest；存在时必须是真目录，活动
Manifest列出的文件与实际目录成员双向相等，可选空`quarantine/`不得有成员，任何临时、orphan、
符号链接或未知文件失败关闭。扫描沿用现有目录条目与metadata预算；不复用会创建目录或清扫的
`reconcile_startup`。该策略适用于不可变repair候选；可写恢复仍处理合法遗留文件。

## 3. Engine恢复合同

Engine只读分支使用Storage只读打开；`RecoveryProof::restore`对WAL中高于Storage checkpoint head
的每条已证明记录，调用同一个`storage_record_batch`后执行内存重放，而不是通用发布。投影迁移需要
文件输出时继续失败关闭，不能在只读候选上迁移。Storage内存delta最终head必须等于WAL/pack验证
head，领域覆盖、索引恢复与代表性查询仍按ADR-0238继续验证。

## 4. 验证门禁

1. 只读打开对缺失空base、正常Manifest、非法成员、符号链接、非空quarantine、错文件分别验证；
   前后完整文件内容与namespace相等，不能只看逻辑head。
2. checkpoint前WAL尾部在只读打开后可查询，且不产生Base/Run/Manifest；低内存重放返回稳定错误，
   候选字节不变；普通可写重开仍可恢复和flush。
3. 所有外部写接口的只读拒绝发生在I/O前；未checkpoint尾部跨多个freeze阈值时仍只使用受预算的
   内存delta，不得静默增长或切换为磁盘维护。
4. Engine全库回归、独立故障注入、只读权限目录和系统调用跟踪属于ADR-0238最终门禁；本ADR的
   单元测试不能单独证明完整Engine零写入。

此设计不改变Manifest或WAL持久格式。原生x86-64和ARM64必须对同一候选得到相同逻辑结果。

## 5. 当前实现与剩余门禁

`LocalStorage`已提供只读打开和严格namespace检查，未创建`base/`、quarantine，也未调用
publication seal或startup reconcile。普通写接口在I/O前返回`STORAGE_READ_ONLY`；
`replay_read_only_verified`只安装受既有delta预算约束的内存候选，不触发freeze/compaction。
Engine的`RecoveryProof::restore`对只读候选改走该入口。Storage新增测试覆盖缺失空base、跨freeze
阈值重放、内存不足、错receipt、orphan、非空quarantine和符号链接；Engine在本机持久卷对
候选完整文件内容与目录成员做打开/verify前后对拍，并确认WAL尾部可查询。

这些是功能与末态不变证明，不是系统调用级零写入证明。活动索引损坏的只读失败语义由ADR-0240
另行实现；ADR-0260已把父内存、已治理operation-local I/O与deadline接入真实Engine适配器，
尚需覆盖普通堆、全部直接I/O/metadata、独立进程故障和双架构门禁。未完成前不得宣称
ADR-0238的真实repair语义验证器生产就绪。

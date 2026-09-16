# ADR-0215：副本确认水位与复制包安全回收

状态：Accepted；协议、本地控制、回收与 Engine E2E 已实现，完整发布故障认证进行中

## 背景

ADR-0212～0214 已交付来源身份、连续 package 链、停服 generation 安装、版本化页 codec 与发布故障认证。
来源 spool 仍只能增长：接收端安装完成并不自动授权来源删除 package，而按时间、数量或磁盘压力直接删除会让落后副本失去
连续链。HDD 场景尤其不能用无界目录扫描和无界历史包换取实现简单。

## 决策

### 1. 确认是受约束的协议状态，不是一个裸序号

协议新增稳定 `ReplicaId`、`ReplicationAcknowledgement` 和 `ReplicationRetentionState`。确认同时绑定：

- replica、lineage、source、term 和 seed digest；
- 已安装 commit head 与该 head 的 package digest；
- receiver state revision。

源端只接受已登记的必需副本。相同确认幂等；head 或 receiver revision 回退、同 head 不同摘要、未来 head、旧/未来 term、
错误 source/lineage/seed 均失败关闭。中间 head 的摘要必须从本地已完整验证的不可变 package 得到；seed head 使用 seed digest，
当前 exported head 还要与 source authority 的锚摘要一致。

登记集合是安全策略。首个副本通过显式 API 创建 retention authority；普通数据库 open 不隐式登记副本。当前版本只允许增加
必需副本，不提供便捷删除操作，避免误操作缩小保护集合。未来移除必须另有外部隔离证明、双确认和审计设计。

### 2. 回收水位

只有登记集合非空且每个成员都有确认时，回收水位才是所有确认 head 的最小值。没有成员、任一成员未确认或 retention authority
不存在时不得回收。候选 package 必须满足：

1. `last_commit_seq <= floor`；
2. 不是 source state 当前 `last_package_digest` 锚包；
3. identity、term、seed 与当前 source state 一致；
4. manifest 与 payload 已完整验证。

因此备份仍能带走当前 source 锚，落后副本仍能从自己的确认点读取下一包。确认代表该副本及其备份策略已经接管早期恢复责任；
它不等价于同步复制提交确认，也不改变来源事务 RPO。

### 3. 耐久发布和删除顺序

`RETENTION.json` 使用有界 canonical envelope、状态摘要和单调 revision。初始化及更新沿用 create-new temporary、完整写、file sync、
原子安装/替换、directory sync；replace 后失败会 fence 当前 runtime，必须 reopen。`RETENTION.next` 永不单独成为 authority。

回收在来源 operation lease 内执行：

1. 固定并复核 source 与 retention authority；
2. 有界枚举并完整验证所有候选；
3. 将单个 package 原子 rename 为私有 `.gc-*` 名称并 sync `packages/`；
4. 删除私有目录，再次 sync `packages/`；
5. 继续下一个候选。

确认必须先耐久，回收才能开始。任一点崩溃至多留下 `.gc-*` 私有目录；重开只清理该命名空间，不会把它恢复成可下载 package，
也不会删除未达到已耐久水位的包。实际释放空间不计入确认事务成功条件。

### 4. 资源与模块边界

- retention JSON 受 control memory、control file size、设备 capacity 和 metadata/I/O governor 约束；
- package inventory 继续受 `max_inventory_entries` 限制；不建立无界内存目录；
- 小控制文件不使用压缩、SIMD、Direct I/O 或 `io_uring`；数据包 CRC/解码继续使用共通 runtime dispatch；
- source operation 是 Engine 最外层锁，随后才允许 control、retention 和 package store 操作；backup 使用同一锁并包含 retention authority；
- 协议状态机位于 `replication-api`，本地持久化位于独立 `retention.rs`，回收位于独立 `reclamation.rs`，不得回填单体
  `engine.rs`。

## 验收门禁

1. 登记、幂等登记、未知副本、0成员、未完全确认和多副本最小水位有纯状态机测试。
2. seed/current/intermediate head 确认均核对权威摘要；回退、同 head 异摘要、跨身份/term、未来 head失败。
3. retention create/replace 每个持久边界覆盖 error、panic 与独立进程退出；结果只能是完整旧或完整新 authority。
4. 回收逐 rename/sync/remove/sync 故障；重开后公开 inventory 连续且 `.gc-*` 可协调。
5. Engine E2E 覆盖两个必需副本的不同进度、重启、备份恢复、继续导出和落后副本续装。
6. 真实物理 HDD 报告分离 manifest/payload 验证、目录 rename/sync 和空间释放；`/tmp`、tmpfs、共享虚拟盘不能关闭门禁。
7. 原生 x86-64 与 ARM64 运行相同 golden、故障矩阵和 E2E；交叉编译或模拟标签不能替代原生认证。

## 未关闭范围

本 ADR 不提供网络传输认证、在线 generation 切换、提升仲裁、旧主隔离、同步提交确认、对象存储 lifecycle 或物理介质/原生
ARM64 认证。没有这些证据时高可用和最终生产发布状态仍为 Partial。

# ADR-0123：Claim 生命周期转换内核与冲突解析边界

- 状态：Implemented；durable conflict relation/batch transition pending
- 日期：2026-09-13
- 关联：ADR-0015、0045、0114

## 问题

Claim 已具备双时态版本、单项 CAS 转换、WAL、审计、Outbox 与磁盘权威投影，但转换合法性仍散落
在 Engine 写路径中。现有判断拒绝规范要求的 `Contested -> Verified` 解析，又允许调用方在非
`Superseded` 目标上携带 `superseded_by`；替代目标只检查同租户存在，未约束为当前、非终态和
相同 `(subject, predicate)` 事实槽位。恢复、迁移投影和在线写入没有共享同一状态机内核，损坏的
历史记录可能被恢复路径解释为合法版本。

后续持久化冲突边、批量撤销和增量真值维护都依赖严格且可复用的 Claim 生命周期语义。若直接把
这些能力继续写入 `engine/knowledge.rs`，会扩大模块职责并使 API、WAL replay、对象投影和迁移
之间产生不同规则。

## 决策

### 纯状态转换内核

新增独立 `engine/claim_lifecycle.rs`，只负责无 I/O、无锁、无状态分配的转换判断。Engine 在 WAL
前调用它返回客户端输入/冲突错误；durable replay、在线 authority projection 和 epoch migration
再次调用同一内核，并把不合法记录视为 corruption。内核不读取数据库，不拥有事务或对象。

合法边固定为：

| 当前状态 | 合法目标 |
|---|---|
| Proposed | Verified、Rejected |
| Verified | Contested、Rejected、Superseded、Expired |
| Contested | Verified、Rejected、Superseded、Expired |
| Rejected、Superseded、Expired | 无 |

同状态写入不是幂等重放。幂等只由 `(tenant, Idempotency-Key)` 与原持久化响应处理；用新 key
重复提交同状态转换返回 conflict，不制造空版本。每次转换继续关闭旧 system interval 并在同一
commit 建立新版本；valid interval 不被系统时间转换隐式改写。

### 替代引用约束

只有目标为 `Superseded` 时 `superseded_by` 才允许且必须存在。在线准入还必须验证替代 Claim：

- ID 不能与被替代 Claim 相同；
- 属于同一 tenant，`system_to` 为空且状态为 `Verified` 或 `Contested`；
- `(subject, predicate)` 与被替代 Claim 完全一致。

该约束把 replacement 定义为同一事实槽位的新候选，而不是任意图边。对象值可以相同或不同；
相同值仍可表达证据、来源或有效期更替。任何其他目标携带替代 ID 在 WAL、storage prepare 和
commit sequence 分配前拒绝。

### 冲突解析语义

`Contested -> Verified` 表示已有反证争议已由新增支持或人工裁决解决，不创建新的逻辑 Claim ID；
原因、actor、audit 和 Outbox 仍是强制字段。`Verified -> Verified` 不可用作修改接口，业务内容
变化必须创建新 Claim 并使用 `Superseded` 关联。

本 ADR 只冻结并实现生命周期内核。持久化 contradiction relation 将使用独立 relation domain，
以无序 Claim pair 的规范 identity、open/resolved 状态、support/refute Evidence、创建/解析 commit
和裁决来源保存；它不得复用字符串形式的检索期 `conflicts`。批量撤销将使用一个有上限的 durable
batch operation，在单一 WAL/authority/storage commit 中原子关闭全部 Claim，而不是循环调用
单项接口。这两项需要后续格式 ADR 和迁移设计，不能通过临时内存集合替代。

## 故障与兼容边界

- 现有合法 WAL JSON 与对象格式不变；本次不增加 durable 字段或格式版本。
- 新 writer 不再产生历史上可能出现的宽松转换；replay 和 projection 对非法边 fail closed。合法
  的既有 `Verified -> Contested/Rejected/Superseded/Expired` 记录保持兼容。
- replacement 的跨对象约束只在在线准入检查，因为旧 durable operation 只保存 replacement ID、
  不含其不可变快照。状态边和 `superseded_by` 形状在所有 replay/projector 路径强制验证。
- WAL 持久化后的任何错误遵循既有 publication fence；索引同步失败只降级 ready，不撤销提交。

## 验证门禁

1. 穷尽六状态笛卡尔积，证明仅表中 10 条边合法；终态、self-transition 和非法恢复记录失败。
2. `Contested -> Verified` 经过在线提交、时间旅行、authority snapshot、WAL reopen 和索引同步。
3. 非替代目标携带 replacement、缺失/self/跨租户/终态/跨事实槽 replacement 均在 WAL 前失败，
   commit head、WAL bytes、幂等表和 authority 不变；合法 replacement 可重开。
4. epoch migration 与在线 authority projection 对非法状态边 fail closed，不能生成对象 closure。
5. 默认、all-features、strict Clippy、架构与正式文档门禁通过；每个源码与正式文档文件保持
   3,000 行以内。

## 不采用

- 不继续在 handler、Engine 和 migration 中复制 `matches!` 规则；
- 不把同状态重写当作幂等，也不绕过原 Idempotency-Key 合同；
- 不把检索时发现的 `(subject, predicate)` 字符串直接宣称为持久冲突图；
- 不以循环单项提交冒充原子批量撤销；
- 不为转换状态机引入虚调用、后台线程或全局锁。

## 实现与验证结果

转换内核已作为独立模块接入在线写入、durable replay、authority projection 和 epoch migration
projector。`Contested -> Verified` 的三代 system-time 版本可从固定磁盘快照查询并在 WAL 重开后
保持；八类非法 replacement 请求均在 WAL 与 storage head 改变前拒绝。非法 durable self-edge 在
内存 replay 和磁盘 prepare 中 fail closed，迁移 projector 在产生 closure/replacement row 前拒绝。

2026-09-13 的 all-features 回归通过 175 个库测试（2 个显式介质基准 ignored）、全部 binary、
integration 和 process/crash 测试；后续完整门禁提交前还会执行 strict Clippy、架构与正式文档
检查。本结果只关闭生命周期状态机，不把检索期冲突字符串标记为 durable conflict relation，也不
把单项转换标记为批量原子撤销。

# ADR-0155：Deletion Revision 单域转移内核与 Proof Provider 边界

- 状态：Accepted
- 日期：2026-09-14
- 关联：ADR-0052、0058、0124～0127、0153～0154

## 问题

Deletion Ledger revision 1只证明逻辑不可见。后续 authority、WAL/PITR、索引、cache、snapshot lease和
backup六个域由不同后端维护。如果每个worker自行clone并改写record，容易出现intent漂移、revision跳号、
已确认域回退、一次提交偷改多个域、未来水位证明或不同架构产生不同状态。

当前后端也尚不能安全确认任何物理域：普通Storage compaction保留历史版本；recovery pack仍包含可重放
记录；retired index、cache、lease和backup inventory没有统一封闭水位。架构必须允许它们继续pending，不能
为了让状态看起来完整而生成空proof。

## 决策

### 1. 纯转移内核

`deletion-api`提供不执行I/O的规范转移：

- 前后record都必须通过完整结构验证；
- `format_version`、`deletion_id`和整个`intent`逐字段不可变；
- `revision`恰好加一，`revision_commit_seq`严格增加且不得早于intent source commit；
- 一次revision只允许一个pending域转为acknowledged；
- acknowledged域的proof逐字节不可变，不允许回退为pending或替换证明；
- 本阶段ack转移不得同时改变hold；hold建立/解除使用后续独立、显式转移；
- proof的`through_commit_seq`不得晚于发布该revision的commit，防止“证明未来状态”。

`acknowledge_domain`只生成满足上述规则的候选record；`validate_successor`同时供在线提交、WAL replay、
Storage projection和迁移验证复用。整数使用checked arithmetic，耗尽时失败关闭。

### 2. Provider与持久状态分离

纯内核只验证通用形状和状态单调性，不把一个格式正确的digest当作物理事实。每个物理域必须由注册的
`DeletionProofProvider`在固定commit guard和后端snapshot上验证，输出：

- 固定domain和proof kind；
- provider/format identity；
- 已验证的`through_commit_seq`；
- 绑定deletion ID、target digest、后端generation/inventory/coverage的canonical digest；
- 实际I/O、候选数、deadline和资源收据。

Engine只接受registry查得且domain一致的provider结果。客户端、HTTP和SDK不提供任意proof写入口。
未知provider/format、provider域冲突、验证期间authority head变化或预算耗尽均保持pending。

### 3. 提交与调度

后续在线接入使用一个新的内部durable operation，携带expected revision和规范next record。Storage projection
从固定head按deletion ID精确读取previous，调用同一`validate_successor`后，将durable record、ledger
revision和pending schedule mutation放在一个MutationBatch中。State不常驻复制完整ledger。

pending schedule采用独立、可分页的HDD有序结构，不能扫描Engine State、完整Storage type或全WAL寻找任务。
调度键绑定domain、next-at、source commit和deletion ID；完成、重试、hold和恢复均通过同一事务更新。

### 4. HDD与硬件路径

proof provider复用共通positioned I/O、页CRC、BLAKE3、codec runtime、device governor和物理I/O收据。
CRC的portable/auto硬件dispatch在x86-64与ARM64保持相同结果；压缩只用于经页面/块边界证明有收益的制品。
`io_uring`、Direct I/O或新增SIMD内核必须在相同字节、相同顺序、相同故障语义下完成物理HDD消融，不能
改变revision格式或用`/tmp`结果作发布依据。

## 模块边界

- `deletion-api`：record验证、单域ack生成和successor验证；
- `engine/deletion_ledger/provider.rs`：后续provider trait、registry与verified token；
- `engine/deletion_ledger/reconcile.rs`：固定snapshot、预算、提交和重试；
- `deletion-paged`：后续HDD pending schedule，不依赖Engine业务对象；
- 各后端adapter：只暴露封闭coverage/inventory证明，不直接改写ledger。

每个文件保持3,000行以内；新域或算法通过registry扩展，不在Engine大文件增加provider分支。

## 硬门禁

1. intent、ID、目标摘要、source commit任一变化都不能形成successor；
2. revision跳号、commit不增、future proof、一次多域变化、ack回退或proof替换全部失败；
3. 相同previous+provider proof+commit在x86-64/ARM64产生相同next bytes；
4. online、replay、Storage projection和migration使用同一转移函数；
5. provider失败、超时、资源不足和未知格式不写WAL、不改变ledger/schedule；
6. HDD报告包含cold/warm、1/4/16并发、fsync、P95/P99、leaf physical I/O和混合干扰；
7. 在实际provider覆盖全部六域前，任何record都不能被误报为物理擦除完成。

## 实施顺序

1. 交付纯revision内核、篡改/边界/确定性测试；
2. 增加内部durable revision operation和固定head Storage CAS；
3. 交付paged pending schedule及reconcile runtime；
4. 依次接入authority、index/cache/lease、WAL/PITR和backup inventory provider；
5. 执行故障、备份恢复、双worker、物理HDD和双原生架构认证。

## 不采用

- 不允许provider直接序列化完整next record；
- 不允许一次revision批量“确认所有域”；
- 不允许修改或删除旧proof来掩盖coverage回退；
- 不用格式正确的随机digest、文件不存在或零活跃lease计数替代完整后端证明。

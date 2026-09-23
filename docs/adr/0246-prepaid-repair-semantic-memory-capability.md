# ADR-0246：repair语义验证的预付费父内存能力

- 状态：Partial implementation；预付费能力已接入真实Engine适配器，普通堆的完整计费仍开放
- 日期：2026-09-22
- 关联：ADR-0237、0238、0243、0245

## 1. 问题

repair admission已从调用方`SharedMemoryBudget`一次预留完整`execution_plan.resident_bytes`，
其中`maximum_resident_bytes`是序列化临时区峰值的一部分，而不是可再向原父预算
申请一次的额外额度。真实Engine verifier若再从原父预算申请，会重复计费并误拒绝；
若另建无关内存根，回调退出后可能超过已预留额度，且receipt的峰值不具父能力来源。
发布恢复与同名碰撞的再次语义验证也必须沿同一资源合同执行。

## 2. 内存能力模型

`MemoryReservation::into_prepaid_budget`消费不可复制的reservation，创建上限恰为
原reservation字节数的子账本；reservation由该账本持有，直到最后一个账本、child
或其allocation释放。子账本内的实际allocation只在预付费额度内计次，不再次向
原父预算收费；原父预算上的完整预留持续存在，因此其他工作不能挪用额度。
`prepaid_capacity`沿祖先链取硬上限的最小值，且必须找到原reservation；仅有
`is_prepaid`不足以证明一个标称较大的child已被足额赞助。

`GenerationRepairAdmission`将整笔resident预留转换为预付费根，并建立上限恰为
profile `maximum_resident_bytes`的语义child。每次调用verifier先从该child原子预留
完整语义额度，再转成独立计量的预付费账本，使并发调用不能争用同一额度，也使恢复和
碰撞的后一次收据不继承前一次峰值。该内部预留不会再次向原调用方父预算计费。
workspace的构建、准备发布、恢复
和碰撞验证均向`GenerationRepairSemanticRequest`传入此child。恢复没有活动
admission时，从调用方父预算先预留journal记录的resident总量，再建立同样的child。
journal校验历史receipt时仍有活动workspace与其child；request始终携带内存能力，
`verify_repair_semantics`在调用verifier前必须拒绝非预付费、标称上限不匹配或
实际赞助容量不足的能力。

## 3. 终态与验收

真实verifier可把Engine retained-memory根挂到request能力下，receipt驻留峰值由该次
调用child的`usage().peak`产生。通用端口拒绝声明的`resident_bytes`小于本次已测
峰值的收据；成功返回时调用child的`used`必须为零，避免异步工作在receipt
签发后继续使用已授权资源。不能把父预算的整笔预留量冒充实际峰值。当前通用测试verifier仍可
提供其他语义字段，但不能规避此可测下界。

现有common和replication-local单元测试证明原父预算只收费一次，克隆/child超出
admission生命周期仍保持赞助reservation，最后owner释放后归零；恰好上限和少1
失败；普通独立根、祖先赞助不足的伪大child、共享额度的并发争用失败关闭；低报
峰值与返回后仍保留
allocation均被拒绝；恢复及碰撞
路径都传入预付费能力，并复用发布故障矩阵验证。当前测试verifier的普通堆分配没有
全部改为显式内存账本，因此这里并不声称真实驻留内存的完整证明。真实Engine全链路
内存、I/O、deadline及性能证明仍需后续适配器实现。

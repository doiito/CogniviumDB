# ADR-0240：不可变副本活动索引的启动完整性合同

- 状态：Partial implementation；只读活动artifact严格打开已实现，完整物理inventory和语义收据仍开放
- 日期：2026-09-22
- 关联：ADR-0207、0238、0239

## 1. 问题

普通可写数据库在启动时遇到活动索引artifact损坏，会隔离该artifact并选择权威数据回退或待重建；
这是服务可用性策略。不可变repair候选却不能把“可回退查询正确”当作“候选数据库语义完整”：
现有`build_indexes`的四类持久活动索引分支会吞下非内存错误并继续开放查询；底层只读
artifact句柄虽拒绝quarantine，错误仍被转成pending。`reconcile_reclaimed_artifacts`也会把
不可隔离的已回收artifact记为pending。真实语义验证器若沿用该路径，会接受未证明的候选。

## 2. 启动策略与模块边界

`indexes`定义显式`IndexStartupMode::{WritableRecovery,ImmutableReplica}`，由Engine访问模式唯一选择。
注册表、provider验证、artifact校验、catch-up、索引verify和水位检查共用同一实现，不复制另一套
简化索引构建。`WritableRecovery`保持现有隔离、回退和待重建行为；`ImmutableReplica`对目录中
每个活动且绑定artifact的索引，任何open、校验或catch-up失败均原样返回，不执行quarantine或
悄悄换为临时索引。没有catalog活动artifact的内存索引仍可按原权威状态构建；合法的旧水位
按现有catch-up验证，不能仅因“落后于当前head”拒绝。

已回收的catalog artifact若仍出现在候选物理namespace，`ImmutableReplica`须失败关闭而非记
pending；provider的`contains`错误也传播。可写恢复继续尽力隔离。此策略只约束启动完整性，
不替代repair source Manifest与数据库物理清单的双向比较，也不为任意新index算法添加隐式特例。

## 3. 门禁

1. 相同损坏活动artifact：只读打开失败、目录内容及成员不变；可写打开仍按既有策略隔离并精确
   回退。缺失artifact、Manifest绑定冲突和catch-up失败也必须严格失败。
2. 正常活动BM25、向量、图、Memory及分页provider的只读重开与verify通过；候选WAL尾部
   仍可按验证后的权威记录在内存catch-up。
3. 已回收artifact实际存在和`contains`错误拒绝只读候选；本地故障矩阵、完整Engine回归、
   source Manifest双向inventory、系统调用级零写入和双原生认证依ADR-0238继续执行。

## 4. 当前实现边界

`IndexStartupMode`已接入Engine：不可变副本对四类持久活动索引的artifact/open/catch-up/verify
错误直接失败，不执行隔离或待重建回退；固定的`claim-current`与`resource-current`若意外携带
未消费的artifact绑定也失败关闭。catalog已回收artifact若仍存在，或`contains`无法判断，
只读启动直接拒绝。可写恢复路径保持原有隔离与权威回退。

本机持久卷测试已使用同一BM25和分页全文fixture分别证明健康只读打开、缺失/损坏只读失败且
文件与quarantine不变、可写重开隔离并精确回退；另用已回收generation重新出现的fixture证明
只读拒绝而可写reconcile正常。图、图分析、分页向量及Memory fulltext provider已分别通过健康
只读重开和单文件损坏拒绝；其余provider的完整故障矩阵、source Manifest双向物理
清单、操作级资源收据、系统调用级零写入与双原生认证仍未完成。真实repair语义验证器不可因此启用。
受管副本generation发布/回收独立进程退出测试及真实服务在线切换/渐进scrub进程E2E已回归通过；
这些测试证明既有路径未退化，不冒充损坏索引在独立进程下的完整故障矩阵。

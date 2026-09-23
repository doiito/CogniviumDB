# ADR-0241：Provider中立物理清单与Generation Manifest双向绑定

- 状态：Partial（物理清单双向绑定并接入真实repair语义适配器；全资源/零写认证未完成）
- 日期：2026-09-22
- 关联：ADR-0221、0237、0238、0240

## 1. 已确认的问题

`with_physical_backup_plan`是Engine生成受管副本时使用的provider权威成员清单，但索引artifact
枚举此前只列出四个固定ID。已激活的`memory-fulltext`以及任何绑定了持久artifact的Memory
temporal等catalog记录因此可能
缺席备份和generation，导致恢复后被可写启动降级，或被新引入的严格只读索引启动拒绝。任何
固定ID白名单都与可扩展IndexProvider架构矛盾，不能充当未来repair语义验证的物理权威。

## 2. 枚举修正

物理备份通过`IndexCatalog::visit_bound_artifacts`按key顺序遍历每个非`Reclaimed`且带artifact
绑定的记录；visitor在catalog只读锁下消费借用的身份与摘要，遇错立即停止，不预先克隆
完整`GenerationRecord`集合。外层一致性读屏障和Engine state读锁原本已覆盖artifact导出I/O，
新增catalog只读锁不改变提交可见性；visitor不得反向调用catalog写入口。
按catalog中的IndexId/generation构造唯一ArtifactKey，沿用现有`add_artifact_generation`的
Manifest与文件强校验、预算和重复路径拒绝。retention artifact继续由独立catalog枚举，防止
两个catalog的身份域混淆。没有artifact的内存索引不产生物理成员。该规则不按provider名字
特判，新增算法只需履行通用ArtifactStore合同。

## 3. 双向绑定原语

repair语义验证器不得把“Engine能打开”当成source Manifest已绑定同一物理数据库。现阶段复用
`freeze_generation_files`：在同一个`with_physical_backup_plan`读屏障内，逐个访问
固定FORMAT/CURRENT、WAL、Storage、Replication、Index/Retention artifact及私有
`LOCK`/备份`MANIFEST`；受管generation构建、受管副本只读打开及安装前校验共用此枚举，
不各写一套白名单。后续真实repair适配器也应复用；将中间`Vec`进一步改成流式visitor，
仍待父级内存计费与性能实证后裁决。

验证原语对source Manifest中`database/`成员逐条执行：规范路径、文件长度以及provider已有的
expected digest相等；没有provider expected digest的WAL/LOCK等依赖前序repair full proof与
Engine verify，但不能仅凭长度宣称内容健康。source里多余成员、plan里缺失成员及source外
未知数据库成员全部失败关闭。比较使用排序清单和有界计数，不二次读取完整payload；
`generation_store`的精确namespace proof负责全目录额外成员，Engine负责provider权威集合。
该比较已接入受管副本只读打开及安装前检查，但尚未接入repair workspace语义回调，不能据此
宣称repair语义门禁已完成。

## 4. 门禁与状态

1. Memory fulltext以及任何已绑定的Memory temporal/retired artifact进入备份并可恢复；原有四类索引、retention
   和无artifact内存索引结果不变。构建清单的x86-64/ARM64成员和摘要排序相同。
2. source Manifest与Engine物理清单对正确、缺失、额外、错长度、错provider digest和错误head；
   比较不得调用第二次完整payload Hash。
3. 完整零写入、operation-local读与metadata收据、父内存治理、deadline、独立进程及HDD认证
   沿用ADR-0238门禁。本ADR只建立物理集合证明，不单独完成真实repair语义验证器。

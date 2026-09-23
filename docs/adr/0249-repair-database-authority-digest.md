# ADR-0249：repair候选数据库权威身份摘要

- 状态：Partial implementation；权威身份已接入真实语义收据，完整资源/零写认证仍开放
- 日期：2026-09-22
- 关联：ADR-0238、0241、0247、0248

## 1. 目的与信任边界

ADR-0247/0248已有真实Engine、provider清单和代表性查询的局部证明，但还没有将这些
证明汇成数据库权威身份。新增版本化`RepairAuthorityProof`，供后续真实repair语义
适配器构造receipt。它只接受已完成Engine verify及数据库物理清单双向比较的候选，
绝不替代外层对来源Manifest和Merkle内容的强认证，也不单独授权发布。

## 2. 摘要输入及顺序

在同一个只读Engine操作中，先检查实际持久`FORMAT`/`CURRENT`已通过Engine打开校验，
再确认来源Manifest对应成员的长度和摘要与当前格式常量一致。必须有唯一的
`database/wal/MANIFEST.json`成员，并与固定`CURRENT`指向一致。当前格式身份使用
固定、版本化短标识；以后持久格式升级须新增摘要版本，不把任意未验证文件文本
写入receipt。

`authority_digest`使用域分离、无歧义长度前缀和整数大端编码，按固定顺序绑定：
已验证commit head、格式身份、全部`database/`成员的有序路径/长度/摘要、WAL
Manifest摘要、Engine `VerificationReport`的事务和领域计数、每个活动索引scrub
的身份/深度/工作量，以及ADR-0248的查询oracle版本和摘要。索引总计数必须与
逐索引计数一致，重复或无序的索引身份失败关闭。来源Manifest的receiver/发布
控制文件不进入数据库身份；receiver一致性已由核心证明单独检查。

只扫描至多65,536条已验证Manifest元数据，不重新Hash任何payload。循环定期检查
同一deadline；使用增量Hasher和固定常量空间。返回格式、成员数/字节数、WAL
Manifest摘要及权威摘要；这些字段属于局部proof，不能充作完整repair资源收据。

## 3. 验收和后续

本机持久卷真实backup→seed已验证重开摘要稳定、固定格式身份、无写入；单元测试
改变数据库成员摘要、索引scrub证据或查询摘要时摘要变化，缺失/错误
FORMAT、CURRENT、WAL Manifest、head不一致及索引汇总不一致时失败关闭。
完整逻辑读取量、
metadata/直接I/O、实际驻留峰值及repair发布/恢复E2E仍按ADR-0238继续实现。

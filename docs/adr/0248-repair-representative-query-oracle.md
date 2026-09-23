# ADR-0248：repair只读候选的代表性查询oracle

- 状态：Partial implementation；固定oracle已接入真实语义收据，完整资源/平台认证仍开放
- 日期：2026-09-22
- 关联：ADR-0238、0243、0246、0247

## 1. 目标与非目标

ADR-0247的核心证明已检查WAL、Storage、活动索引和物理成员，但还没有运行代表性
查询。本阶段在同一个只读Engine、预付费父内存、观测设备句柄和deadline内增加固定
oracle；返回独立的版本化摘要与见证信息，供未来真实repair语义收据引用。它仍不
补足metadata/直接I/O、全链路逻辑读取量或发布控制证明，不独立授权发布。

## 2. 选择与复核

Oracle在已验证的当前head选择确定性见证：从内存中的当前Resource和Claim中按
`(tenant,id)`字典序选择最小项。只克隆有界身份，且在磁盘I/O前释放Engine state锁。
对每个非空领域，用固定head的Storage权威point读取，流式序列化为带字节上限的
摘要，与WAL恢复后的resident值比较；失败即拒绝。若没有活跃Resource或当前Claim，
使用Storage当前head的对应流式访问端口确认确实没有该领域的活跃值，不能只因
resident容器为空而跳过。

Resource存在时，用活动`resource-current`索引的`Exact(id)`查询得到候选，要求
描述符领域/Exact能力、watermark不低于head、候选集合自身合法且恰好包含一个
所选id；随后对该候选做独立Storage权威point复核。空Resource领域则以固定
不存在的`(tenant,id)`键查询同一索引，要求候选为空，并已由Storage空域证明
佐证。只读索引不可用、降级或预算耗尽时失败关闭，不把fallback伪装成候选证明。
对有效但不能提供此能力的配置，未来可增加版本化oracle策略，不得静默降级。

## 3. 限额、摘要与架构

显式`RepairQueryOracleLimits`控制索引候选行数、索引查询逻辑I/O字节和每个权威见证的
序列化字节上限；无无限默认。物理读取另由外层设备observer计量。对象摘要用流式写入，不能先构造无界JSON字节数组。
索引查询使用同一deadline的`ResourceBudget`，前后均检查截止时间；Engine及
查询结果必须在封闭设备observer前释放。摘要使用域分离与版本号，绑定head、
空域/正例标记、见证身份与内容摘要、索引描述符/水位和候选结果。只把实际
`governed_io`视为部分设备收据，不冒充完整`backend_read_bytes`。

## 4. 验收与剩余门禁

本机持久卷用真实backup→seed验证Resource/Claim正例、无Resource和全空域、
重开后摘要稳定、候选缺失或多余、权威与resident不一致、序列化上限少1、
索引查询预算上限、deadline和候选树零写入。已完成本机持久卷真实backup→seed的
Resource/Claim正例、全空域、稳定摘要、见证序列化少1字节、零上限拒绝及目录树
字节对拍；候选缺失/多余由固定候选集单元测试覆盖。全工作区`--all-targets`
串行回归、生产配置构建、本机HTTP E2E、Clippy、架构及正式文档门禁通过；
并行复制发布故障矩阵仍偶发根锁竞争，不能据串行通过注销该问题。索引工作预算耗尽、全流程
deadline和独立系统调用级零写入故障矩阵仍待追加。性能检查记录固定点读取、索引候选、
空域扫描的logical/backend收据；在完整请求计量与物理HDD、双原生认证前，
不得宣称生产级repair语义验证完成。

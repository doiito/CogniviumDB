# ADR 0330：耐久 Memory Feedback 与显式巩固状态机

- 状态：Implemented Core；发布级故障/规模/双原生/物理盘门禁保持开放
- 日期：2026-09-29
- 依赖：ADR-0001、0085、0086、0103、0113

## 背景

现有Memory域已实现Working/Episodic/Procedural/Reflective、TTL、乐观版本、system-time历史、全文/时间联合检索、
WAL、审计、Outbox、备份恢复和租户隔离，但没有反馈权威或巩固事务。直接根据检索次数更新权重会把流行度误当正确性；
让请求自报“可信用户”或“外部已验证”会形成反馈投毒入口；先写派生Memory再分别写来源关系则会产生无法恢复的半事务。

技术方案要求Episode可形成带来源的Lesson，强化必须同时具有成功任务、明确反馈和独立验证，并且单次点赞、引用次数或
Agent自评不得改变事实状态。数据库不执行反思模型，不自主生成内容，也不把Memory直接晋升成Verified Claim。

## 决策

实现两个同租户、WAL耐久且可恢复的显式状态机：

1. `MemoryFeedbackRecord`是不可变反馈事实。目标可以是固定版本Memory、固定system version Claim、固定commit Evidence，
   或绑定query/answer digest与snapshot的QueryAnswer。目标身份在提交锁内解析并冻结，不能只保存漂移的裸ID。
2. actor subject、授权级别、policy generation和security-context digest来自已认证principal，不接受body自报。
   `memory.write`只能产生`authenticated`反馈；`memory.manage`才可产生`reviewed`反馈。actor kind只是有界声明，
   不提升授权级别。
3. 每个`(tenant,target,actor subject)`只允许一条反馈；修正必须由新治理流程追加裁决，不能覆盖历史。每个目标最多
   256个feedback，提交前通过有序目录计数，避免反馈洪泛导致无界恢复或巩固。
4. feedback signal为`helpful/unhelpful/correct/incorrect/task_succeeded/task_failed/harmful/duplicate`。reason限制
   16 KiB；Evidence最多32项，可选ExecutionReceipt必须同租户。`task_succeeded`必须绑定status为`succeeded`的
   receipt；失败或负向signal不得伪装成成功证明。
5. `MemoryConsolidationRecord`以单一Integration/WAL事务原子保存完整proof和目标Memory。来源使用1～64个精确
   `(memory_id, version)`，同tenant、同agent且提交时仍为当前非删除版本；target必须是全新ID，避免覆盖手工知识。
6. `derive_lesson`要求2～64个Episodic来源、至少一个非来源agent的正向authenticated/reviewed反馈、没有任一来源的
   负向反馈，目标固定为Reflective。它产生Lesson，不声明事实正确。
7. `reinforce_procedure`要求至少一个Procedural来源、至少两个不同且非来源agent的正向主体、至少一个reviewed反馈、
   至少一个带`succeeded` receipt的`task_succeeded`反馈、至少一个reviewed反馈绑定Evidence，并且没有任何负向反馈；
   目标固定为Procedural。调用方不能省略不利feedback：内核在固定提交头从目标有序目录读取全部反馈。
8. proof保存policy ID/version、source refs、完整feedback IDs、receipt/evidence IDs、authority snapshot和规范BLAKE3摘要；
   replay从先前耐久记录重算全部门禁及摘要，任何不一致视为corruption。
9. 派生Memory的`source_digest`固定为proof digest，并追加结构化`MemoryDerivation`。Memory索引仍从同一事务delta更新；
   audit与Outbox分别产生`memory.feedback.recorded`和`memory.consolidated`。失败、panic或恢复不得出现只有proof或只有
   target Memory的状态。
10. 反馈永不直接改变Claim status/confidence、Memory检索权重或TTL。需要DerivedClaim时，客户端必须把巩固记录作为
    可追溯输入送入既有Observation/Gate/Promotion路径；现有确定性知识门禁仍是唯一事实晋升入口。

## 模块边界

- `resource-api`只定义严格wire、枚举、尺寸上限和纯验证，不访问Engine状态；
- `engine/memory_feedback.rs`负责目标冻结、主体唯一性、引用验证及不可变提交；
- `engine/memory_consolidation.rs`负责proof和原子目标构造；ADR-0331的独立plan/memory模块负责两遍feedback扫描、
  去重、checked内存计划及父池准入；
- `engine/persistence.rs`只编排Integration replay，并调用两个模块的确定性验证/应用函数；
- HTTP授权先于JSON body；SDK endpoint、OpenAPI、C ABI按追加版本同步，不复用已有operation ID；
- 新生产Rust文件尽量不超过3000行，测试与业务实现分文件。

## API

```text
POST /v1/memory-feedback
POST /v1/memory-feedback/reviewed
GET  /v1/memory-feedback/{id}
POST /v1/memory-feedback/search
POST /v1/memory-consolidations
GET  /v1/memory-consolidations/{id}
```

所有写接口要求`Idempotency-Key`。普通/reviewed feedback分别要求`memory.write`/`memory.manage`，巩固要求
`memory.manage`，读取要求`memory.read`。search必须具有1～256 limit、exclusive cursor、deadline和固定目标过滤；
不提供全租户无条件feedback导出。

## 资源、恢复与安全合同

- body集合、reason、content/text、source/feedback/evidence/receipt数量均在状态锁和WAL前检查；所有乘加使用checked
  arithmetic，巩固按ADR-0331先取得process父池额度再执行数据量相关fallible allocation，proof直接流式写入BLAKE3；
- target有序目录使feedback查找为`O(log N + K)`，`K<=256`；巩固最多读取64×256项并受deadline限制；
- 幂等重试返回原commit；相同actor/target的不同key返回Conflict；跨tenant、旧version、已删除/过期来源、未知引用、
  self-only反馈、负向反馈、伪造成功status和proof漂移全部失败关闭；
- checkpoint、WAL replay、backup/restore、只读副本和索引catch-up必须重建相同feedback/consolidation目录与摘要；
- reason/content可能含敏感数据，日志与错误不得回显；指标只保存低基数累计量；物理擦除继续走Deletion Ledger，不能
  把逻辑删除或索引更新声称为介质擦除。

## 验收门禁

1. wire边界、未知枚举/字段、尺寸少一/等于上限、规范digest和跨架构golden；
2. ordinary/reviewed授权分离、主体不可伪造、pre-body拒绝、tenant和固定version负例；
3. feedback唯一性、256上限、receipt/evidence引用、正负signal矩阵和确定性有序search；
4. lesson/reinforcement全部必要条件逐项少一失败，并证明省略负向feedback无效；
5. 单事务Memory/proof/audit/Outbox/index delta、幂等、WAL replay、checkpoint、backup/restore和重启E2E；
6. 每个持久边界的Error/panic/process-exit故障矩阵，失败代不可见且同key可重试；
7. 10k/100k/1m feedback偏斜、64×256最坏巩固、父内存/RSS、deadline与持久盘I/O门禁；
8. workspace all-targets/all-features test、strict Clippy、架构/正式文档、x86-64/ARM64及SDK/MCP回归。

## 非目标和发布边界

本ADR不执行LLM摘要、不依据访问频率自动巩固、不实现推荐系统或Agent任务调度，也不自动生成Verified Claim。
首个实现先关闭耐久feedback、显式Lesson/Procedure巩固及公共接口；领域质量、协同作弊检测模型、Deletion物理provider、
原生ARM64性能和物理HDD cold/warm/干扰仍是独立发布门禁。

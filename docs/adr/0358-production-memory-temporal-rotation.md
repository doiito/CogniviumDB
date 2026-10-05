# ADR 0358：Production Complete Memory时间与属性索引轮转

- 状态：Implemented；29窗口/21前缀专项通过，完整合并回归待验收
- 日期：2026-10-05
- 关联：ADR-0088、0350～0357

## 计划与范围

在第六槽验证完成后接通第七槽`memory-temporal`。先固定本设计，再实现共通查询证明、接入生命周期、执行定向测试及完整回归。
复用已有`builtin.scalar`的Memory领域Exact/Range能力和provider-neutral生命周期执行器。该索引从权威Memory重建，为驻留索引；
不制造持久artifact。功能可用、生产轮转软件验证、物理性能及长稳认证分别追踪，第八槽与完整profile仍须继续实现。

## 模块设计

### 明确的provider配置

注册表将第七槽的通用`Empty`改为既有`ScalarV1`，规范配置精确为`{}`，domain为Memory、format 1.0、artifact标志为false。
`ScalarV1`描述算法版本而非业务领域，Resource与Memory共享配置解析、posting实现、内存治理和Structural scrub合同。
删除已无使用者的`Empty`分支，注册表测试核对两个不同domain的Scalar槽均保持稳定逻辑ID和顺序。

### 共通的Memory查询证明

复用ADR-0357的`MemoryWitness`，继续从不可变mutation推导完整预期记录。当前event time使用每窗口1,000,000个逻辑时间槽；
WorkloadPlan已限制每类操作不超过1,000,000，因此合法ordinal为0～999,999，窗口之间不存在事件时间碰撞。
只保存当前窗口一个代表性durable witness，额外内存不随历史增长。

将Memory全文oracle中的响应共通校验提取到独立模块，拥有snapshot/effective time、完整记录、返回数量、候选预算、历史路径
和当前索引intersection证明。全文与时间oracle分别拥有请求矩阵及自身backend计数要求。用显式枚举表达全文或时间查询合同，
避免大量boolean参数组合；缺失witness、缺失对应generation、非法trace组合都失败关闭。
`ActiveIndexExpectations`只编排代际和witness；任意Memory槽激活后都绑定同一计划witness，恢复回调复用相同验证入口。

### 时间与属性请求矩阵

公开`Database::search_memories`请求均使用显式`effective_at = 0`，固定durable记录无TTL，结果与测试运行时钟无关。
当前请求不带text，使用计划中的limit、max_candidates及deadline上限：

1. kind加`[event_time, event_time + 1)`：范围与类型交集必须只返回预期durable记录；
2. agent、kind和同一范围：增加属性Exact路径，仍只返回完整预期记录；
3. 错误tenant、确定性不存在agent、另一种durable kind：分别必须为空；
4. `[event_time - 1, event_time)`：证明右边界排除预期时间点，必须为空；
5. 固定durable commit seq的历史查询：返回同一版本，operator为`authority_version_scan`且reason为`HISTORICAL_SNAPSHOT`。

减法、加法及数值转换都checked。另一种kind从三个durable kind中选择，不能用Working作为负例，因为同一bundle的Working记录
具有相同event time。当前查询必须为`memory_index_intersection`，temporal generation/watermark等于active expectation；
`fulltext_candidates`为None，证明未请求全文候选；attribute/temporal/intersection和authority计数必须存在并受预算约束。
计划绑定的唯一event time及kind给出精确的一行或零行oracle；完整对象仍由权威读取复核。

分别采样纯时间查询前后的分页全文directory/data read计数，必须保持不变。Scalar本身是驻留索引，不能要求文件读取非零。
全文槽继续独立执行其基座/增量及真实分页读取验证，不能用时间查询的成功替代全文证明。
响应纳入既有WindowOracle摘要，不虚增计划operation计数。

## 生命周期与恢复验收

### 共通接口与trace精确含义

新增`indexes/memory_query.rs`负责计划预算、请求骨架、绑定检查及响应合同；`MemoryIndexExpectation`保存generation/base/watermark，
`MemoryQueryPath`显式区分FullText、Temporal和Historical。响应校验只保留“应有结果”这一布尔事实，不使用多个布尔开关选择物理路径。
全文与时间模块各自负责查询矩阵和后端计数，共通负例放在独立`memory_query_tests.rs`，第七槽轮转放在独立测试模块。

当前Memory公开trace会同时报告已捕获的全文及时间索引代际，即使请求没有text。Temporal合同因此要求全文代际有效、watermark
等于固定head，但`fulltext_candidates`必须为None；读取隔离由整个时间查询矩阵前后的directory/data calls、bytes和校验页计数不变
独立证明，不能把代际字段存在误判为发生全文读取。FullText合同仍须有有界全文候选，Historical则不得报告任何当前索引字段。

### 与目录优化的验证顺序

ADR-0359先完成独立目录测试和配对CPU门槛，再合入；本槽保留独立共通校验及29窗口/21前缀专项。两者的完整workspace、生产构建
和E2E可以对包含两项实现的同一明确revision统一执行，但必须继续覆盖原来的六槽25窗口/18前缀及普通提交/WAL/备份恢复回归。
旧revision上的第六槽软件验收不能替代新revision的回归结果，合并实现的任何失败都必须修复后重新验证相关范围。

默认第28窗口从head 610开始，业务和Memory/TTL后为634；build、activate、reclaim后分别为635、636、637。
Memory temporal active generation 2、base snapshot 634、delta watermark 637；第29窗口写入后head为657，base保持634，
delta推进657。要求目录与runtime均匹配，artifact不存在，Structural scrub的entries非零而files/pages/bytes均为0。

集成测试执行29窗口，在第28窗口即时重放三提交，保留其计划witness；第29窗口分别验证旧记录和新记录，随后backup/restore及
原库重开重复七槽累计证明。Memory全文generation 2、向量量化基座证明及图分析stale首次trigger合同必须继续保持。
已提交前缀矩阵扩展为七槽共21case。Memory temporal前缀case必须包含真实计划Memory写入，不使用空索引冒充查询恢复验证。

验证顺序为：共通校验负例、范围边界及租户隔离、29窗口/21前缀、引擎Memory与Scalar回归、全workspace/all-target/all-feature、
strict Clippy、production build、架构/正式文档、SDK/MCP/daemon E2E及GCC 14.2.0 ARM64交叉检查。所有测试文件放在持久目录。
实现与测试文件按职责拆分，每文件尽量小于3,000行。

## 开放门禁

时间索引专属进程故障/并发重建、TTL批次与reader交错、候选预算压力、百万规模RSS及延迟分布；物理HDD/NVMe恢复和前台干扰、
near-full/ENOSPC与硬件断电；原生x64/ARM64互产互读及24h/7d/30d；learned-sparse槽、图分析周期重建和完整production profile。

# 技术方案评估与优化结论

## 结论

原方案的产品边界、证据优先模型、单一提交序列、派生索引可重建、双时态和“先单机正确再扩展”的方向合理，能够避免向量、图、全文各自成为事实孤岛。其最大问题不是方向，而是一次性交付面过宽：存储引擎、查询语言、语义标准、多个检索内核、多语言 SDK、管理端和高可用同时展开，会让恢复正确性和安全门禁失去明确的最短闭环。

本实现采用以下优化：

1. 以端到端垂直切片替代按组件铺开。每个版本必须从写入、WAL、恢复、索引、读取、审计到备份形成闭环。
2. 首版以 append-only WAL 为耐久真相，内存索引全部可重建；在数据规模证明需要前，不引入多套独立日志与复杂 compaction。
3. 先提供严格且显式的 API，而不是早期承诺完整通用查询语言。查询表达能力逐步增加，但权限和时间语义从第一天统一。
4. 先用精确向量扫描建立正确性 oracle。近似索引必须在固定 Recall、过滤选择率和快照水位下通过门禁后才能启用。
5. 自动晋升只允许确定性规则；“高置信度”不能替代证据定位、来源可信度和字段约束。
6. 把安全主张拆为当前可验证能力和部署责任。Preview 已提供租户隔离、可注入认证/授权 SPI、静态摘要 key、细粒度 capability/RBAC、purpose/workspace/resource-domain 约束、输入限额和审计；TLS/mTLS、OIDC/撤销、对象关系级 ABAC、KMS、外部不可变审计归档和双人 break-glass 仍是开放门禁，不能只写成部署建议后视为产品完成。
7. 把 30 天稳定性、跨版本升级、渗透测试和灾备演练视为发布认证流程，而不是代码提交即可完成的声明。

## 当前 Production Preview 的验收边界

已纳入：严格提交、分段 WAL 与 checkpoint 恢复、幂等写、Claim/Evidence、双时态 current view、租户隔离、确定性门禁、全文/向量/图混合检索、答案验证、Resource/Entity/Artifact/Chunk 账本、持久 Memory、ExternalProvenanceRef、ExecutionReceipt、带 durable consumer cursor 的 CDC/Outbox、审计、离线校验、备份、HTTP E2E 和基准脚本。

持久 BM25/ANN/Claim 图已作为显式启用的 generation provider 完成不可变制品发布、重开校验、增量追平、并发切换、回滚、备份恢复、损坏隔离和精确降级闭环；默认仍保持精确或权威 oracle，直到分层规模与目标介质认证完成。

Storage Engine v2 已把单文件 JSON checkpoint 替换为可验证列式 row group，并完成独立持久 run envelope、自动 freeze、Manifest v4 多 Base 范围目录与连续覆盖证明、稳定 k-way MVCC 批量 scan、流式分层 compaction、任意 target run 拆分、选择性 point decode、内容寻址数据库级 hard-budget cache、有序 row-group lower-bound seek、v1/v2/v3 迁移、pinned view、reader/backup lease、启动 orphan 协调、两阶段物理回收、bytes/entry admission、Base/Run有界文件输出、共享region与文件随机访问source、结构化阶段指标和 100k/1m persistent-workspace oracle 基线。checkpoint/compaction 编码只保留一个 row group；typed property 列和目标介质并发/冷缓存认证继续推进。

未宣称完成：完整通用查询语言、JSON-LD 规范全覆盖、列式 typed property projection、在线副本、加密存储、多语言 SDK、30 天 soak 认证以及独立安全审计。精确状态和每项门禁见 [REQUIREMENTS_TRACEABILITY.md](REQUIREMENTS_TRACEABILITY.md)。

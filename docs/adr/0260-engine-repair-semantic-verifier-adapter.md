# ADR-0260：真实 Engine repair 语义验证适配器

- 状态：已实现并通过本机真实候选及完整 Flat repair 发布 E2E；全链路资源与平台认证仍开放
- 日期：2026-09-23
- 关联：ADR-0237、0238、0243、0246～0250、0254～0256

## 1. 目标与信任边界

通用 generation repair 发布内核要求 object-safe 的
`GenerationRepairSemanticVerifier`，但此前只有测试实现；Engine 已有的候选核心证明
尚不能直接进入发布语义。本阶段增加 Engine 所有的生产适配器，把 receiver、只读
Engine verify、provider 物理清单、代表性查询 oracle 和数据库权威摘要组合成规范
`GenerationRepairSemanticReceipt`。

适配器在构造时绑定一个已验证来源 Manifest 的 generation/receiver 摘要、
`ReadOnlyReplica` 数据库配置、运行时和显式资源配置。调用时来源摘要、profile、
候选身份或只读角色不一致均在候选 Engine 打开前失败。适配器不接受无限默认值，
也不提供跳过 oracle、降低索引证明或回退到空 verifier 的模式。

## 2. 资源与截止时间合同

配置同时携带语义 limits、设备 operation limits 和 query oracle limits。构造阶段要求：

- semantic resident 至少覆盖 Engine retained-memory hard limit 与固定 operation observer；
- semantic logical/backend read 上限均不小于 operation data 准入上限；
- semantic metadata 上限不小于 operation metadata 上限；
- query 与所有 limits 非零且可表示；profile 使用固定版本前缀，身份后缀以域隔离摘要
  绑定 child I/O/query 策略，并由 profile 规范摘要继续绑定全部语义上限。

每次验证从 workspace 已预付费的 invocation memory 构造真实候选核心证明；设备句柄
必须是只读 observer，成功收据拒绝任何 write/unclassified 完成字节。逻辑读取记录为
已准入的数据请求字节，backend 记录实际完成读取字节，metadata 记录 operation ledger
计数，resident 取该 invocation 账本峰值。语义执行使用“请求绝对 deadline”和
`maximum_elapsed_micros`形成的较早截止点；elapsed 转换溢出或超过上限失败关闭。

这些字段是当前已治理通道的真实收据。设备 identity 初次解析、尚未迁移的直接 metadata
调用及普通堆分配仍不在 operation/prepaid 账本内，因此本适配器关闭真实语义正确性缺口，
但不把该局部资源收据宣称为最终全链路生产资源认证。后续必须继续治理这些通道并取得
系统调用级零写入、物理 HDD 和双原生证据。

## 3. 模块与失败语义

适配器位于 Engine `replication` 模块，复制基础 crate 不反向依赖 Engine。公开配置、
构造器和 verifier 类型通过 Engine API 导出；算法实现单独成文件并保持远低于 3,000 行。
Engine 错误转换为稳定的 repair semantic 错误：deadline 保留专属代码，backpressure
保留可重试属性，内容/身份错误不可重试且不泄露 bearer 或本地任意文件内容。

成功 receipt 的 database format 与 authority digest 必须直接来自同一次候选核心证明，
不能由配置或调用方填写。收据返回前候选 Database 和所有 operation 句柄必须释放，observer
完成 seal；通用 verifier 包装器随后检查没有遗留内存并复核 receipt digest/limits。

## 4. 验收

本机持久路径已用真实 backup→managed seed 候选验证：有效来源生成稳定、非零的真实 Engine
receipt；候选目录字节不变；错误来源绑定、可写配置、资源交叉上限、deadline 和低预算均
失败关闭，child I/O/query配置变化会改变profile摘要。完整 Flat generation A→B E2E 已将
适配器接入repair workspace文件执行、语义验证、journal/CURRENT发布及只读Engine重开，
目标head从1推进至2且来源generation逐字节不变。全 workspace测试、严格Clippy、release
构建及架构/正式文档门禁在本提交前必须通过。

ADR-0265已完成终态journal回收；ADR-0266又以独立认证入口和有界syscall审计完成原生x86-64的
repair语义成功/损坏/锁负路径零写矩阵，ADR-0267继续封印CURRENT/Manifest/generation验证I/O和operation父内存峰值，ADR-0268组合完整repair的本地读写和extent逻辑传输。resolver、完整transport wire、物理HDD 30对与当前提交ARM64结果仍是后续硬门禁，不能由本机功能测试替代。ADR-0261已在真实socket Flat
repair中复用本适配器完成发布，ADR-0262已交付远端Merkle规划，ADR-0263交付自动入口，ADR-0264
完成真实HTTP range发布和退出恢复矩阵。

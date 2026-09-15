# ADR 0178：Schema 绑定的 Authority Key-Space 准入

- 状态：Implemented
- 日期：2026-09-15
- 前置：[ADR-0176](0176-bounded-typed-scan-continuation.md)、
  [ADR-0177](0177-engine-typed-paged-authority-ordering.md)

## 问题

Engine typed 页计划当前把通用存储配置的 4,096-byte ResourceID 上限乘以 K+1。256-row 页因此在任何
source I/O 前保守预留约 1.01 MiB candidate metadata，但实测 v1 Resource/Claim authority 页的
retained 候选仅 31,008 B。该上限对用户 ResourceID 是必要的，对已经用固定摘要隐藏租户和逻辑 ID 的
内部 authority key-space 则过度保守，降低并发准入并可能触发不必要的完整查询回退。

不能改为按实测平均长度、读取后补账或先分配再准入：这些做法会在异常键、父池竞争和大并发下失去
硬上限。也不能把某个 magic number 留在 query planner，因为 key grammar 与版本属于 authority 格式。

## 决策

### 版本化 Key-Space 合同

authority 格式模块为每个对象 key 版本定义唯一 grammar：固定前缀、对象 domain、分隔符和固定长度
identity digest。生成函数和最大 encoded byte 计算必须引用同一常量。typed schema 注册模块按
`schema_id + schema_version` 暴露只读 `AuthorityCandidateKeySpace`；当前只注册 Resource v1 与 Claim v1。

Key-space 返回的是单个规范物理 ResourceID 的最大 UTF-8/owned byte 数，不依赖 tenant 或逻辑 ID 长度，
因为两者只进入固定长度 digest。新增对象域、key版本或非固定摘要编码必须显式注册新合同并增加 golden
测试，不能继承 v1 上限。

### 计划与失败语义

Engine 页计划以 `checked_mul(K+1, key_space.max_resource_id_bytes)` 计算 candidate ID 总准入，并继续
加上 K+1 slots 与 point-batch scratch。若 schema 没有 key-space 合同，或合同上限超过 storage 的格式
上限，typed 计划在 source I/O 前整体不可用并走既有 authority fallback；不能猜测或截断。

collector 仍逐项检查原始 ID 长度、克隆后的实际 allocation 与总字节。格式损坏或伪造的目标-schema键
超过已绑定合同会失败关闭，不能返回部分页。storage 通用 API、磁盘格式、continuation query digest和
其他调用方的 4,096-byte 上限均不改变。

### 可观测与扩展

沿用 `candidate_admitted_bytes` 与 `candidate_retained_bytes`，使保守上限和实际所有权可直接比较；不新增
高基数标签。key-space 是 authority/schema 边界的纯值合同，query planner 不解析字符串，storage 也不
依赖 Engine domain。

## 模块边界

- `engine/authority/format.rs`：生成 grammar 与固定长度公式；
- `engine/authority/typed.rs`：schema/version 到 key-space 的显式注册映射；
- `engine/query/storage_typed/plan.rs`：只消费 key-space 值并完成 checked 页计划；
- storage candidate collector：保留通用运行时复核，不感知 authority grammar。

## 验证门禁

1. Resource/Claim 规范 key 的实际字节等于或小于注册上限；最大 tenant/逻辑 ID 不改变物理键长度。
2. 未知 schema/version、上限为零、storage 格式上限较小和乘法溢出均在 source I/O 前拒绝 typed 计划。
3. K=1/256 边界和 300-row Engine 串页保持相同结果、页数、continuation及无 permit 泄漏。
4. 全 workspace测试、strict Clippy、production全目标、正式文档与3,000行架构门禁通过。
5. clean revision 上复用4,096行/8租户/三codec/七场景×30对持久报告；结果摘要、页链、logical/backend
   I/O必须与ADR-0177一致，candidate admitted峰值应从约1.01 MiB降到由公式证明的范围。
6. 物理HDD cold/warm/mixed与原生x86-64/ARM64仍为发布硬门禁；warm虚拟盘结果不授权改变codec、
   SIMD、`io_uring`或Direct I/O默认。

## 非目标

- 不缩短或重排磁盘 ResourceID；
- 不改变逻辑结果顺序、wire pagination或查询内存其他域；
- 不用概率分布替代最坏情况准入；
- 不宣称降低 reservation 等于降低单查询实际 RSS 或设备延迟。

## 实现与证据

实现提交 `c57863dbb931a081d51780666dad8b8a25d1f268` 将 key grammar 与长度公式收敛到同一组常量，
由 typed schema/version 注册表向 planner 提供只读合同。Resource v1 的规范物理键严格为 89 B；未知
schema/version 或合同不适配通用格式上限时，在任何 source I/O 前返回既有完整 authority 路由。

干净提交上的持久盘复测覆盖三 codec、七场景、每臂 30 个交替样本。21 个场景的结果摘要、页链、
候选/authority/closure logical/backend I/O 和除本决策字段外的完整 typed trace 与 ADR-0177 逐项一致；
`candidate_admitted_bytes` 从 1,062,944 B 降至 33,145 B（-96.88%），实际 retained 保持 31,008 B，
保守倍率从 34.28x 收敛至 1.069x。跨轮 P50 变化为 -1.76%～+9.03%，共享 warm 虚拟盘且非同轮
old/new 配对，不能归因于本次计算，也不构成延迟收益或回归判定。

完整命令、哈希、环境边界与开放门禁见
[Authority Key-Space 准入验证](../AUTHORITY_KEYSPACE_ADMISSION_VERIFICATION.md)。物理 HDD 与当前提交的
原生 x86-64/ARM64 认证仍未关闭。

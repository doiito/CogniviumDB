# ADR-0185：有界原子 Claim 批量终态转换

- 状态：Implemented；physical HDD/native ARM64 certification pending
- 日期：2026-09-15
- 关联：ADR-0015、0123、0137、0156

## 问题

Claim 生命周期已经支持单项 CAS 转换，但生产撤销、批量失效与后续冲突裁决不能用客户端循环
单项请求实现。循环会产生多个 WAL 与 authority commit，中途失败会暴露部分结果，也会放大 HDD
同步写、审计与 Outbox 开销。无界批量同样不可接受：请求、WAL JSON、对象 projection、统计更新
和 retention Evidence 边都可能造成不可控内存、CPU 与 I/O。

## 决策

### 接口与规范形状

增加 `POST /v1/knowledge/claims/batch-transitions`。请求包含共享的目标状态、actor、reason，以及
每项 `(claim_id, expected_system_from)`。批量只允许转为 `Rejected` 或 `Expired`，不承担
`Superseded` 的逐项 replacement 语义；其他生命周期转换继续使用单项接口。

请求必须非空且最多包含 64 项。Engine 在分配 commit sequence、storage prepare 和 WAL append
之前完成租户、存在性、CAS、终态、生命周期边、重复 ID、字符串长度和资源预算验证。项目按
`claim_id` 升序规范化后进入 durable operation；重复 ID 直接拒绝，不静默合并。

响应复用 `ManagementResponse`。`resource_id` 是以 tenant、规范项目列表、目标状态为输入的稳定
批次标识；相同 `(tenant, Idempotency-Key)` 重放返回原响应并标记 replay。一个批次只产生一个
audit 与一个 outbox，audit 的 `object_ids` 是规范排序后的全部 Claim ID。

### 单提交原子性

新增 durable `ClaimBatchTransition` operation，保存规范排序的每项 CAS、共享目标状态和原因。
一个操作使用一个 commit sequence、一个 WAL record 和一个 storage `MutationBatch`：每个 Claim
在同一 sequence 关闭旧 system-time 版本并建立新版本。storage prepare 在 WAL 前完成；publish
沿用既有 publication fence。

在线 authority projector、WAL replay 与内存 apply 共享同一批次验证内核。apply 必须先只读地
验证全部目标、开放历史版本和统计前置条件并构造 next 集合，全部成功后才修改 state，禁止在
发现后部坏项之前改动前部 Claim。durable 项目若为空、超限、未严格排序、重复、跨 tenant、CAS
不符或包含非法状态边，一律视为 corruption 并 fail closed。

### 多维资源边界

64 项是请求/WAL/object projection 的独立硬上限。除此之外，在线准入按固定快照求所有目标
`evidence_ids.len()` 之和，必须不超过运行时 `maximum_delta_mutations_per_commit`。retention
projector 对批次的 old/new/actual 三组分别使用同一上限，并在生成 delta 前证明 post-commit
authority 与预期一致。因此批次不能提交一个按配置必然无法同步的 retention delta。

authority 每项产生一个 closure 和一个 next object；再加 durable/history/coverage 元数据仍由
storage 自身 `max_batch_rows` 和 encoded-byte 上限二次准入。任一资源拒绝发生在 WAL 前，commit
head、authority、审计、Outbox 和幂等表均不改变。

### 模块边界

批次的规范化、资源计数、在线错误分类与 durable corruption 校验放入新的
`engine/claim_batch_transition.rs`，不继续扩大 `engine/knowledge.rs`。API 只做认证、header 提取
与调用；authority、retention、persistence 各自负责自己的 projection，不复制 HTTP 规则。

## 兼容性与恢复

- `ManagementOperation` 使用 tagged JSON 新增 variant，既有单项 WAL 保持字节与语义兼容；
- 老 reader 不承诺读取新 writer 数据，format capability/preflight 继续阻止不支持的部署接管；
- 新 reader 同时恢复单项与批量 operation；批量记录的规范顺序属于 durable 合同；
- backup/restore、时间旅行和固定 authority snapshot 通过已有 WAL 与双时态对象机制继承，无旁路
  批处理状态。

## 验证门禁

1. 2 个及 64 个合法目标在同一 commit 转换，旧版本同点关闭，新版本同点开放；WAL、audit、
   Outbox 各一条，重开和 backup/restore 后一致。
2. 空、65 项、重复、非法目标、缺失/跨租户、终态、stale CAS、retention Evidence 预算超限均在
   WAL 前失败，并证明 commit/storage head/WAL bytes/幂等表不变。
3. 构造未排序、重复、后部非法和状态非法 durable record，证明 replay、authority prepare 和
   state apply 不产生部分修改。
4. retention delta 覆盖混合来源状态、零差异与上限边界，并核对 after authority。
5. HTTP 权限、Idempotency-Key、错误映射与 E2E；默认/all-features、strict Clippy、正式文档、
   x86_64 原生门禁通过；ARM64 原生门禁继续是发布硬条件。
6. 新增与修改文件保持 3,000 行以内；真实介质性能验证不使用 `/tmp`，批量同步写收益在持久盘
   报告中单独记录，未满足设备身份时不得宣称物理 HDD 结论。

## 不采用

- 不循环调用单项 transition；
- 不允许部分成功或逐项 commit sequence；
- 不把仅有 Claim 数量的限制冒充完整资源治理；
- 不让 retention 在 commit 后才首次发现确定性的批量上限违规；
- 不为批次复制第二套生命周期状态机，也不把 HTTP DTO 写入 storage crate。

## 实现与验证结果

实现新增独立 batch transition 模块、tagged durable operation、HTTP/OpenAPI 和 Rust/Go/Java 8
endpoint helper。在线写入先规范化并完成生命周期、CAS、Evidence 边、storage rows 与长度准入；
replay 先验证 operation/audit/outbox 完整 envelope，再以统计影子副本、唯一开放历史定位和预留容量
完成两阶段 apply。authority、retention 与 epoch migration 均消费相同 operation；迁移按 Claim identity
展开事件，storage 仍以一个 MutationBatch 发布。

x86-64 功能门禁覆盖 1/64/65 项、重复、后部 stale、storage/retention 上限、WAL 与 storage head
零副作用、重开、HTTP 幂等、retention after-authority 对拍及 migration event 展开。16 Claim 的
30 对交替顺序持久 ext4 A/B 中，batch 在 30/30 对更快，wall 配对比中位数 0.0543、P95
0.2211；耐久提交从 16 降到 1，平均 WAL 增长从 14,893 B 降到 3,285 B。设备是 WSL2
`${TEST_BLOCK_DEVICE}` Virtual Disk，不是物理 HDD；CPU tick 粒度不足，不能据此给出 CPU 改善结论。

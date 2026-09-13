# ADR-0133：Evidence 对 Artifact 的版本绑定引用

- 状态：Implemented（软件路径）；法规擦除与双原生发布认证开放
- 日期：2026-09-14
- 关联：ADR-0045、0059、0113～0116

## 问题

Artifact 已经是带 tenant、乐观版本、系统时间区间和 tombstone 的 durable Resource，但 Evidence 仍只
保存调用方提供的 `artifact_uri` 与 `content_hash`。两者之间没有受数据库验证的直接身份关系：相同
URI 可以被多个对象或版本复用，调用方也可能提交与已登记 Artifact 不一致的摘要。仅增加一个可变
`artifact_id` 仍不足以证明 Evidence 当时引用的确切内容版本。

该关系必须在知识事务写 WAL 之前完成验证，并在 ingest、review promotion、恢复、文件权威投影、
查询与备份中保持同一语义。实现不能要求恢复时把全部 Artifact 历史重新复制到新的内存图，也不能
让旧 WAL/备份因新字段缺失而不可读。

## 决策

### 1. 公开输入与持久模型

`EvidenceInput` 增加可选 `artifact_id`。未提供时保持既有外部证据语义；提供时启用强绑定。Evidence
增加可选的 `ArtifactEvidenceRef`：

~~~rust
pub struct ArtifactEvidenceRef {
    pub artifact_id: String,
    pub artifact_version: u64,
    pub artifact_system_from: u64,
}
~~~

三个字段是一个不可分割值，不使用彼此独立的 `Option`。旧记录通过 `#[serde(default)]` 解码为
`None`；新 writer 不反向改写历史记录。公开 JSON 输出包含 `artifact_ref`，查询字段增加
`artifact_id`、`artifact_version` 与 `artifact_system_from`，未绑定记录对应字段不存在。

### 2. 写前解析与一致性

在持有全局 commit guard 后，以当前 durable head 捕获文件权威快照并解析 `(tenant, artifact_id)`：

- 对象必须存在、同 tenant、未删除且 payload kind 必须为 Artifact；
- Artifact 的 `uri` 与 EvidenceInput `artifact_uri` 完全相同；
- Artifact 的 `content_digest` 与 EvidenceInput `content_hash` 完全相同；
- `artifact_version > 0`，`artifact_system_from <= current durable head`，系统区间在当前快照可见。

成功后把版本绑定复制到同一 `TransactionRecord` 的 Observation；产生 Evidence 时再复制同一绑定，
然后执行 storage prepare 与 WAL append。
任何失败都发生在 WAL、storage、index、audit/outbox mutation 之前。自动提交 ingest 把不合法绑定表示为
稳定 `INVALID_ARTIFACT_REFERENCE` gate violation并持久化 Rejected Observation；promotion 必须重新解析
当前 Artifact，失败时直接拒绝且不提交任何记录。ReviewRequired Observation 不能把旧校验结果当作
promotion 时的 authority。

### 3. 恢复与投影验证

知识记录的结构验证要求：Evidence 与 Observation 的可选 artifact ID 相同；有 ID 时 Evidence 必须有
绑定，没 ID 时旧兼容 Evidence 不得伪造绑定。版本号和 system-from 必须非零且不晚于 Evidence commit。
在线投影与 migration 对同一不变量失败关闭。

恢复不以当前 Artifact 是否已被更新或 tombstone 判定历史 Evidence 损坏。绑定的是当时版本，后续
生命周期变化合法；深度 `Database::verify` 则通过文件权威按
`(tenant, artifact_id, artifact_system_from)` 定点验证该历史版本存在、version/URI/digest一致。该
历史验证必须使用受父级内存与 I/O governor约束的 authority point read，不扫描完整 Resource 集合。

### 4. 生命周期语义

普通 Artifact update/delete 不级联修改 Evidence。Evidence 保留精确历史版本绑定，因此 logical
tombstone 不产生悬空语义。未来保留策略或法规擦除若物理删除历史版本，必须先处理 Claim/Evidence、
WAL、Base/Run、备份及审计证明；本 ADR 不把普通 tombstone冒充物理擦除。

Chunk 的 `artifact_id` 继续表示当前资源完整性约束，Evidence 的版本绑定不能由 Chunk 关系推导。

### 5. 模块边界与资源约束

- `model.rs`只定义 wire/durable value；
- 新的 `engine/artifact_evidence.rs`负责 authority解析、gate violation及深度绑定验证；
- `knowledge.rs`只编排 ingest/promotion并接收已解析绑定；
- `authority/write.rs`验证事务内部不变量，不自行扫描 State；
- query字段映射、统计字段和测试分别留在现有模块。

所有字符串长度沿用 Resource ID上限；不新增全量 map、反向表或无界 collection。一次解析只保留一个
ResourceObject，分配与 positioned read受现有父预算管理。文件继续保持3,000行以内。

## 实施顺序

1. 增加模型、兼容解码与纯验证 helper；
2. 接入 ingest/promotion 的写前 authority解析和事务内部校验；
3. 接入 query字段、统计与深度 verify；
4. 增加 restart、checkpoint、backup/restore、旧记录兼容及HTTP E2E；
5. 执行 workspace、strict Clippy、架构、正式文档与双架构门禁。

## 验收门禁

1. 同 tenant正确 Artifact产生精确 `id/version/system_from`绑定并可查询、重启和备份恢复。
2. 缺失、跨 tenant、非 Artifact、已删除、URI不符、digest不符不会产生 Evidence/Claim；ingest 只
   持久化可审计的 Rejected Observation，promotion 在 WAL 前失败且无副作用。
3. review期间 Artifact更新或删除后promotion失败；未变化时promotion绑定当时当前版本。
4. Artifact后续更新或tombstone不改变旧 Evidence；历史版本深度verify仍成功。
5. 篡改任何绑定字段、Evidence/Observation关系或历史Artifact内容时verify失败关闭。
6. 无 `artifact_id` 的旧fixture、WAL和backup保持可读，输出 `artifact_ref=null`。
7. x86-64与ARM64产生相同canonical JSON/存储字节和错误码；本功能不引入架构专用代码。
8. 全工作区测试、E2E、production build、正式文档及单文件3,000行门禁通过。

## 不采用

- 不只保存可漂移的Artifact ID；
- 不按URI或digest猜测Artifact身份；
- 不在恢复时要求当前Artifact仍为live；
- 不让Artifact tombstone隐式级联删除历史Evidence；
- 不为该点查维护第二份无界常驻反向关系图。

## 实现与当前证据

模型以可选 `artifact_id` 输入及不可分割的 `ArtifactEvidenceRef` 保持旧 JSON/WAL 兼容；独立
`engine/artifact_evidence.rs`完成当前文件权威解析、ingest gate、promotion漂移检查、事务内部与恢复
重放验证。Evidence关系binder、统计字段和projection支持三个绑定字段。定向测试覆盖正确绑定、篡改、
缺失/跨tenant/非Artifact/删除/URI/digest负路径、Artifact后续update/tombstone、review竞态、旧JSON、
checkpoint、restart和backup restore；生产HTTP E2E在完整恢复后再次提交绑定Evidence并查询精确版本。

全workspace/all-targets、all-features strict Clippy、production build、Rust/Go/Java SDK、C ABI、架构、
正式文档及进程E2E均通过。该点查没有新增CRC/codec、批量I/O或架构专用kernel，不以共享虚拟盘结果
声称HDD收益。Artifact保留策略worker、法规物理擦除/legal hold/backup删除证明、独立进程级绑定损坏
矩阵以及当前提交的原生x86-64/ARM64发布任务仍保持开放。
